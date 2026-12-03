from __future__ import annotations

"""Base relational provider abstraction."""

import io
import json
import math
import re
from typing import Any, List, Optional

from ...core.models import ProviderInfo
from ...core.protocols import ContextProvider, SupportsDescribe
from ..indexed_table import indexed_table
from ..contract import RelationalQueryContract
from ..models import (
    AggregationSpec,
    EntityDescriptor,
    ComparisonFilter,
    GroupBySpec,
    QueryResult,
    RelationalQuery,
    RelationDescriptor,
    SchemaRequest,
    SchemaResult,
    SemanticOnlyRequest,
    SemanticOnlyResult,
)
from ..types import SelectorsDict


class RelationalDataProvider(ContextProvider, SupportsDescribe):
    """Base relational data provider operating on structured selectors.

    Subclasses must avoid invoking LLMs internally and should handle only
    structured JSON selectors defined by :class:`RelationalRequest`.
    """

    name: str = "relational"
    entities: List[EntityDescriptor]
    relations: List[RelationDescriptor]

    def __init__(self, name: str, entities: List[EntityDescriptor], relations: List[RelationDescriptor]):
        self.name = name
        self.entities = entities
        self.relations = relations

    @staticmethod
    def _normalize_string(value: Any) -> str:
        """
        Normalize string for soft comparison:
        - cast to string
        - strip leading/trailing whitespace
        - lower-case
        - collapse internal whitespace sequences to a single space
        """
        s = str(value)
        s = s.strip()
        s = s.lower()
        s = re.sub(r"\s+", " ", s)
        return s

    def _comparison_literal(self, root: str, clause: ComparisonFilter) -> Any:
        """Bind an exact signed integer only for equality on a declared root integer field."""
        text = clause.value
        if clause.op != "=" or not isinstance(text, str):
            return text
        entity, field = clause.entity, clause.field
        if entity is None and "." in field:
            entity, field = field.split(".", 1)
        if entity is not None and entity != root:
            return text
        if len(text) > 20 or not re.fullmatch(r"0|-?[1-9][0-9]*", text):
            return text
        descriptor = next((table for table in self.entities if table.name == root), None)
        if descriptor is None or not any(
            col.name == field and col.type.lower() in {"int", "integer", "bigint", "smallint"}
            for col in descriptor.columns
        ):
            return text
        value = int(text)
        return value if -(2**63) <= value < 2**63 else text

    def _calendar_month_prefix(
        self, root: str, clause: ComparisonFilter, *, case_sensitive: bool
    ) -> str | None:
        """Bind a soft equality at month precision on a declared root date."""
        value = clause.value
        if case_sensitive or clause.op != "=" or not isinstance(value, str):
            return None
        month = value.strip()
        if not re.fullmatch(r"(?!0000)[0-9]{4}-(0[1-9]|1[0-2])", month):
            return None
        entity, field = clause.entity, clause.field
        if entity is None and "." in field:
            entity, field = field.split(".", 1)
        if entity not in (None, root):
            return None
        descriptor = next((table for table in self.entities if table.name == root), None)
        if descriptor and any(col.name == field and col.type.lower() == "date" for col in descriptor.columns):
            return month + "-"
        return None


    def _row_count_projection(self, req: RelationalQuery) -> AggregationSpec | None:
        """A bare row count and plain root projections request a summary and a page.

        The count covers the filtered root before pagination. Limit and offset
        affect the returned rows only. The adapter must first rule out a literal
        physical column named by the COUNT operand.
        """
        if req.group_by or req.relations or req.semantic_clauses or not req.select or len(req.aggregations) != 1:
            return None
        measure = req.aggregations[0]
        if not measure.allows_row_count():
            return None
        table = next((table for table in self.entities if table.name == req.root_entity), None)
        if table is None:
            return None
        fields = {column.name for column in table.columns}
        labels = set()
        for selected in req.select:
            field = selected.expr
            if "." in field:
                entity, field = field.split(".", 1)
                if entity != req.root_entity:
                    return None
            label = selected.alias or field
            if not field.isidentifier() or field not in fields or label in labels:
                return None
            labels.add(label)
        return measure

    def _dependent_root_projection(self, req: RelationalQuery) -> tuple[str, list[GroupBySpec]] | None:
        """Classify a grouping refinement whose adapter must prove the root PK."""
        if len(req.group_by) != 1 or not req.select:
            return None
        table = next((table for table in self.entities if table.name == req.root_entity), None)
        keys = [column.name for column in table.columns if column.role == "primary_key"] if table else []
        if len(keys) != 1 or not keys[0].isidentifier():
            return None
        key = keys[0]
        group = req.group_by[0]
        if (group.entity not in (None, req.root_entity)
                or group.field not in {key, f"{req.root_entity}.{key}"} or group.alias not in (None, key)):
            return None
        fields = {column.name for column in table.columns}
        measures = {measure.alias or f"{measure.agg}_{measure.field}" for measure in req.aggregations}
        additions = []
        seen = {key}
        for selected in req.select:
            field = selected.expr
            if "." in field:
                entity, field = field.split(".", 1)
                if entity != req.root_entity:
                    continue
            if field not in fields or not field.isidentifier():
                continue
            if selected.alias not in (None, field) or field in measures:
                return None
            if field not in seen:
                additions.append(GroupBySpec(entity=req.root_entity, field=field))
                seen.add(field)
        return (key, additions) if additions else None

    # --- ContextProvider API ---
    def fetch(self, feature_name: str, selectors: Optional[SelectorsDict] = None, **kwargs) -> Any:
        """Fetch relational data according to structured JSON selectors.

        Parameters
        ----------
        selectors:
            JSON-serializable selector payload (:class:`SelectorsDict`) constructed by the
            planner/LLM. The payload **must** include a string ``"op"`` indicating the
            operation type (e.g. ``"schema"``, ``"semantic_only"``, ``"query"``); accepted
            shapes for each operation are described by the JSON Schema emitted from
            :meth:`describe` via ``ProviderInfo.selectors_schema``. The provider raises a
            ``ValueError`` if ``"op"`` is missing.
        **kwargs:
            Runtime hints or options that are not part of the planner contract and may be
            non-JSON-serializable; passed through without interpretation.
        """
        selectors = selectors or {}
        op = selectors.get("op")
        if op is None:
            raise ValueError("Relational selectors must include 'op' field.")

        if op == "schema":
            SchemaRequest.model_validate(selectors)
            return self._handle_schema()
        if op == "semantic_only":
            req = SemanticOnlyRequest.model_validate(selectors)
            fields = self._contract().semantic_fields(req.entity, req.fields)
            req = req.model_copy(update={"fields": fields})
            return self._handle_semantic_only(req)
        if op == "query":
            req = RelationalQuery.model_validate(selectors)
            req = self._contract().validate_query(req)
            for clause in req.semantic_clauses:
                primary = getattr(self, "primary_keys", {}).get(clause.entity)
                if primary is not None and primary not in self._declared_columns(clause.entity):
                    raise ValueError("Semantic primary key must be a declared column")
            return self._handle_query(req)
        raise ValueError(f"Unsupported op: {op}")


    def _contract(self) -> RelationalQueryContract:
        return RelationalQueryContract(self.entities, self.relations)

    def _declared_columns(self, entity: str) -> set[str]:
        return self._contract()._declared_columns(entity)

    def _declared_literal(self, root: str, field: str, roles: dict[str, str]) -> bool:
        return self._contract()._declared_literal(root, field, roles)

    def _joined_count_role(self, req: RelationalQuery, spec: AggregationSpec) -> str | None:
        return self._contract()._joined_count_role(req, spec)

    def _direct_operand_role(self, req: RelationalQuery, spec: AggregationSpec) -> str | None:
        return self._contract()._direct_operand_role(req, spec)

    def serialize(self, obj: Any) -> str:
        """Return the LLM-facing textual form of provider outputs.

        The BaseGraphAgent stores both this text (for prompt inclusion) and the
        original ``obj`` inside :class:`fetchgraph.core.ContextItem.raw` so that
        agent tools can reuse structured results without re-fetching.
        """
        if isinstance(obj, SchemaResult):
            entities = ", ".join(e.name for e in obj.entities)
            relations = ", ".join(r.name for r in obj.relations)
            return f"Schema: entities=({entities}); relations=({relations})"
        if isinstance(obj, SemanticOnlyResult):
            parts = [f"{m.entity}:{m.id} ({m.score:.2f})" for m in obj.matches[:10]]
            return "Semantic matches: " + "; ".join(parts)
        if isinstance(obj, QueryResult):
            lines: List[str] = []
            matched = obj.meta.get("matched_groups")
            if type(matched) is int and matched > len(obj.rows):
                lines.append(f"Matched groups before pagination = {matched}")
            for row in obj.rows[:10]:
                parts = [f"{k}={v}" for k, v in row.data.items()]
                for rk, rv in row.related.items():
                    parts.append(f"{rk}=" + ",".join(f"{k}:{v}" for k, v in rv.items()))
                lines.append(" | ".join(parts))
            if obj.aggregations:
                agg_parts = [f"{k}={v.value}" for k, v in obj.aggregations.items()]
                lines.append("Aggregations: " + ", ".join(agg_parts))
            if len(obj.rows) > 10:
                lines.append(f"... trimmed {len(obj.rows) - 10} rows ...")
            return "\n".join(lines) or "(empty result)"
        return str(obj)

    def serialize_complete_table(self, obj: Any, *, max_chars: int) -> str | None:
        """Return a complete rectangular row set in the available preview space."""
        if getattr(self.serialize, "__func__", None) is not _DEFAULT_SERIALIZE:
            return None
        if not isinstance(obj, QueryResult) or len(obj.rows) <= 10:
            return None
        first = obj.rows[0]
        width = len(first.data)
        # Even one-character cells require separators, row brackets and column names.
        if not width or len(obj.rows) * (2 * width + 2) > max_chars:
            return None
        columns = tuple(first.data)
        if any(type(column) is not str for column in columns):
            return None
        stream = io.StringIO()

        def write_array(values) -> bool:
            stream.write("[")
            for index, value in enumerate(values):
                if index:
                    stream.write(",")
                left = max_chars - stream.tell()
                kind = type(value)
                if left < 1 or (kind is str and len(value) > left):
                    return False
                if kind is int and value.bit_length() > left * 4:
                    return False
                if value is not None and kind not in (bool, str, int, float):
                    return False
                if kind is float and not math.isfinite(value):
                    return False
                try:
                    cell = json.dumps(value, ensure_ascii=False, allow_nan=False)
                    if kind is str:
                        cell.encode("utf-8")  # reject unpaired surrogates in the LLM-bound text
                except ValueError:
                    return False
                if len(cell) > left:
                    return False
                stream.write(cell)
            stream.write("]")
            return True

        stream.write(f'{{"returned_rows":{len(obj.rows)},"columns":')
        if not write_array(columns):
            return None
        stream.write(',"rows":[')
        for index, row in enumerate(obj.rows):
            if row.related or row.entity != first.entity or len(row.data) != width:
                return None
            if any(k != expected for k, expected in zip(row.data, columns)):
                return None
            if index:
                stream.write(",")
            if not write_array(row.data.values()):
                return None
        stream.write("]")
        matched = obj.meta.get("matched_groups")
        if type(matched) is int and matched > len(obj.rows):
            stream.write(f',"matched_groups":{matched}')
        if obj.aggregations:
            stream.write(',"aggregations":[')
            for index, (label, measure) in enumerate(obj.aggregations.items()):
                if index:
                    stream.write(",")
                if not write_array((label, measure.value)):
                    return None
            stream.write("]")
        stream.write("}")
        return stream.getvalue() if stream.tell() <= max_chars else None

    def serialize_indexed_table(self, obj: Any, selectors: dict, *, max_chars: int) -> str | None:
        """Try a complete indexed representation of an explicit primary-key/measure projection."""
        if (getattr(self.serialize, "__func__", None) is not _DEFAULT_SERIALIZE
                or getattr(self.serialize_complete_table, "__func__", None) is not _DEFAULT_COMPLETE_TABLE
                or not isinstance(obj, QueryResult) or not obj.rows or obj.aggregations):
            return None
        root = selectors.get("root_entity")
        if (selectors.get("op") != "query" or root != obj.rows[0].entity or selectors.get("relations")
                or selectors.get("group_by") or selectors.get("aggregations")):
            return None
        selected = selectors.get("select")
        if not isinstance(selected, list) or len(selected) != 2:
            return None
        tables = [table for table in self.entities if table.name == root]
        if len(tables) != 1:
            return None
        cols = tables[0].columns
        primary = [col.name for col in cols if col.role == "primary_key" and col.type.lower() in {"int", "integer"}]
        if len(primary) != 1 or sum(col.role == "primary_key" for col in cols) != 1:
            return None
        fields = {}
        for projected in selected:
            if not isinstance(projected, dict) or set(projected) - {"expr", "alias"}:
                return None
            expr = projected.get("expr")
            if not isinstance(expr, str):
                return None
            physical = expr.removeprefix(f"{root}.")
            matches = [col for col in cols if col.name == physical]
            label = projected.get("alias") or physical
            if (len(matches) != 1 or "." in physical or type(label) is not str
                    or matches[0].type.lower() not in {"int", "integer", "float", "real", "double"}):
                return None
            fields[physical] = label
        if len(fields) != 2 or primary[0] not in fields or tuple(fields.values()) != tuple(obj.rows[0].data):
            return None
        key = fields.pop(primary[0])
        measure, = fields.values()
        return indexed_table(obj, key, measure, max_chars)

  # --- SupportsDescribe API ---
    def describe(self) -> ProviderInfo:
        """
        Описать возможности провайдера и схему селекторов для планировщика.

        - selectors_schema: JSON Schema для допустимых selectors.
        - examples: примеры селекторов с реальными именами сущностей/связей.
        - description: краткое текстовое описание домена (entities/relations + hints).
        """

        # --- 1) Базовые схемы запросов ---
        schema_req = SchemaRequest.model_json_schema()
        semantic_req = SemanticOnlyRequest.model_json_schema()
        query_schema = RelationalQuery.model_json_schema()

        entity_names = [e.name for e in self.entities]
        relation_names = [r.name for r in self.relations]

        # Патчим enum для root_entity и relations в RelationalQuery
        q_props = query_schema.get("properties", {})
        if "root_entity" in q_props:
            q_props["root_entity"]["enum"] = entity_names
        if "relations" in q_props and isinstance(q_props["relations"].get("items"), dict):
            q_props["relations"]["items"]["enum"] = relation_names

        # Патчим enum для entity в SemanticOnlyRequest
        s_props = semantic_req.get("properties", {})
        if "entity" in s_props:
            s_props["entity"]["enum"] = entity_names

        selectors_schema = {
            "oneOf": [
                schema_req,
                semantic_req,
                query_schema,
            ]
        }

        # --- 2) Текстовое описание домена (entities/relations) ---
        schema_config = getattr(self, "_schema_config", None)

        # базовая шапка
        if schema_config and schema_config.description:
            header = schema_config.description
        else:
            header = "Реляционный провайдер данных."

        # сущности
        entity_lines: List[str] = []
        for e in self.entities:
            cols = e.columns or []
            pk_cols = [c.name for c in cols if getattr(c, "role", None) == "primary_key"]
            sem_cols = [c.name for c in cols if getattr(c, "semantic", False)]
            parts = [e.label or e.name]
            if pk_cols:
                parts.append(f"PK: {', '.join(pk_cols)}")
            if sem_cols:
                parts.append(f"semantic: {', '.join(sem_cols)}")
            # planning_hint из SchemaConfig, если есть
            hint = ""
            if schema_config:
                for ec in schema_config.entities:
                    if ec.name == e.name and ec.planning_hint:
                        hint = ec.planning_hint
                        break
            if hint:
                parts.append(hint)
            entity_lines.append(f"- {e.name}: " + "; ".join(parts))

        # связи
        relation_lines: List[str] = []
        for r in self.relations:
            rel_desc = f"- {r.name}: {r.from_entity}.{r.join.from_column} -> {r.to_entity}.{r.join.to_column} ({r.cardinality})"
            text_parts = [rel_desc]
            if r.semantic_hint:
                text_parts.append(r.semantic_hint)
            if schema_config:
                for rc in schema_config.relations:
                    if rc.name == r.name and rc.planning_hint:
                        text_parts.append(rc.planning_hint)
                        break
            relation_lines.append(" — ".join(text_parts))

        # общие подсказки
        provider_hints: List[str] = []
        if schema_config:
            provider_hints = schema_config.planning_hints or []

        description_parts: List[str] = [header]
        if entity_lines:
            description_parts.append("Сущности:")
            description_parts.extend(entity_lines)
        if relation_lines:
            description_parts.append("Связи:")
            description_parts.extend(relation_lines)
        if provider_hints:
            description_parts.append("Подсказки для планировщика:")
            description_parts.extend(f"- {h}" for h in provider_hints)

        description = "\n".join(description_parts)

        # --- 3) Авто-примеры селекторов ---
        examples: List[str] = []

        # schema
        examples.append(json.dumps({"op": "schema"}, ensure_ascii=False))

        # простой query по первой сущности
        if entity_names:
            e0 = entity_names[0]
            cols0 = (self.entities[0].columns or [])
            col0 = cols0[0].name if cols0 else "id"
            examples.append(json.dumps(
                {
                    "op": "query",
                    "root_entity": e0,
                    "select": [{"expr": f"{e0}.{col0}"}],
                    "limit": 10,
                },
                ensure_ascii=False,
            ))
            examples.append(json.dumps(
                {
                    "op": "query",
                    "root_entity": e0,
                    "case_sensitivity": False,
                    "filters": {
                        "type": "comparison",
                        "field": col0,
                        "op": "=",
                        "value": "Marketing",
                    },
                    "limit": 20,
                },
                ensure_ascii=False,
            ))

        # semantic_only по первой семантической сущности
        sem_entity: Optional[str] = None
        for e in self.entities:
            if any(getattr(c, "semantic", False) for c in e.columns or []):
                sem_entity = e.name
                break
        if sem_entity:
            examples.append(json.dumps(
                {
                    "op": "semantic_only",
                    "entity": sem_entity,
                    "fields": [col.name for e in self.entities if e.name == sem_entity
                               for col in e.columns if col.semantic],
                    "query": "<поисковый запрос на естественном языке>",
                    "top_k": 30,
                },
                ensure_ascii=False,
            ))

        # query с relation, если есть
        if relation_names:
            rel0 = self.relations[0]
            root = rel0.to_entity  # условно берём to_entity как root
            examples.append(json.dumps(
                {
                    "op": "query",
                    "root_entity": root,
                    "relations": [rel0.name],
                    "limit": 20,
                },
                ensure_ascii=False,
            ))

        # если в SchemaConfig заданы кастомные examples — переопределяем
        if schema_config and schema_config.examples:
            examples = schema_config.examples

        return ProviderInfo(
            name=self.name,
            description=description,
            capabilities=["schema", "row_query", "aggregate", "semantic_search"],
            selectors_schema=selectors_schema,
            examples=examples,
        )

    # --- protected methods ---
    def _handle_schema(self) -> SchemaResult:
        return SchemaResult(entities=self.entities, relations=self.relations)

    def _handle_semantic_only(self, req: SemanticOnlyRequest) -> SemanticOnlyResult:  # pragma: no cover - abstract
        raise NotImplementedError

    def _handle_query(self, req: RelationalQuery) -> QueryResult:  # pragma: no cover - abstract
        raise NotImplementedError


# Custom serializers own their textual projection, including any redactions.
_DEFAULT_SERIALIZE = RelationalDataProvider.serialize
_DEFAULT_COMPLETE_TABLE = RelationalDataProvider.serialize_complete_table

__all__ = ["RelationalDataProvider"]
