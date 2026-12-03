"""Pure schema admission shared by retrieval and native provider boundaries.

A normalized selector is not an execution capability. This contract checks its
input scope against declared metadata without consulting or opening the source.
"""
from __future__ import annotations

import re
from typing import Sequence

from .models import (
    AggregationSpec, ComparisonFilter, EntityDescriptor, LogicalFilter,
    RelationDescriptor, RelationalQuery,
)
from .normalize import _parse_agg_field


_COLUMN_REFERENCE = re.compile(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)?")


def _references_declared_aggregate(expression: str, req: RelationalQuery) -> bool:
    """Recognize a redundant projection of an existing, separately validated measure."""
    parsed = _parse_agg_field(expression)
    if parsed is None:
        return False
    operation, operand = parsed
    if not _COLUMN_REFERENCE.fullmatch(operand):
        return False
    root_prefix = f"{req.root_entity}."
    return sum(
        measure.agg == operation
        and measure.field.removeprefix(root_prefix) == operand.removeprefix(root_prefix)
        for measure in req.aggregations
    ) == 1


class RelationalQueryContract:
    def __init__(self, entities: Sequence[EntityDescriptor], relations: Sequence[RelationDescriptor]):
        self.entities = entities
        self.relations = relations

    def semantic_fields(self, entity: str, requested: list[str]) -> list[str]:
        declared = self._declared_columns(entity)
        if requested:
            if not set(requested) <= declared:
                raise ValueError("Semantic search fields must be declared columns")
            return requested
        fields = [column.name for table in self.entities if table.name == entity
                  for column in table.columns if column.semantic]
        if not fields:
            raise ValueError("Semantic search requires explicit declared fields or declared semantic columns")
        return fields

    def _joined_count_role(self, req: RelationalQuery, spec: AggregationSpec) -> str | None:
        """Eligible alternative to a missing root operand on an explicitly joined scalar count."""
        if (spec.agg != "count" or len(req.aggregations) != 1 or req.select or req.group_by
                or req.semantic_clauses or req.offset or req.limit == 0):
            return None
        return self._direct_operand_role(req, spec)


    def _direct_operand_role(self, req: RelationalQuery, spec: AggregationSpec) -> str | None:
        """Candidate role for a bare operand after the adapter checks the physical root."""
        if (not spec.field.isascii() or not spec.field.isidentifier() or len(req.relations) != 1
                or spec.field.lower() in {"rowid", "oid", "_rowid_"}):
            return None
        roles = [edge for edge in self.relations if edge.name == req.relations[0]]
        if len(roles) != 1:
            return None
        edge = roles[0]
        ends = {edge.from_entity, edge.to_entity}
        if (len(ends) != 2 or req.root_entity not in ends or edge.name == req.root_entity
                or not edge.name.isidentifier()):
            return None
        peer, = ends - {req.root_entity}
        if any(table.name == peer and any(col.name == spec.field for col in table.columns)
               for table in self.entities):
            return edge.name
        return None


    def _declared_columns(self, entity: str) -> set[str]:
        matches = [table for table in self.entities if table.name == entity]
        if len(matches) != 1:
            raise ValueError(f"Unknown or ambiguous declared entity: {entity!r}")
        return {column.name for column in matches[0].columns}


    def _declared_literal(self, root: str, field: str, roles: dict[str, str]) -> bool:
        """Choose literal lowering from declarations, never physical extra columns."""
        entity = root
        if "." in field:
            entity, field = field.split(".", 1)
        entity = roles.get(entity, entity) if entity != root else root
        tables = [table for table in self.entities if table.name == entity]
        return len(tables) == 1 and field in {column.name for column in tables[0].columns}


    def validate_query(self, req: RelationalQuery) -> RelationalQuery:
        """Admit declared input columns and generated outputs before any backend work."""
        root = req.root_entity
        self._declared_columns(root)
        roles: dict[str, str] = {}
        connected = {root}
        for name in req.relations:
            edges = [edge for edge in self.relations if edge.name == name]
            if not edges:
                raise KeyError(f"Relation {name!r} not found")
            if len(edges) != 1:
                raise ValueError("Multiple relations share the same name; set distinct relation.name in schema.")
            if name in roles:
                raise ValueError(f"Duplicate relation key {name!r} in joins")
            edge = edges[0]
            if (edge.join.from_column not in self._declared_columns(edge.from_entity)
                    or edge.join.to_column not in self._declared_columns(edge.to_entity)):
                raise ValueError("Relation join keys must be declared columns")
            if edge.from_entity in connected:
                peer = edge.to_entity
            elif edge.to_entity in connected:
                peer = edge.from_entity
            else:
                raise ValueError(f"Disconnected declared relation: {name!r}")
            roles[name] = peer
            connected.add(peer)

        def columns_for(entity: str) -> set[str]:
            if entity == root:
                return self._declared_columns(root)
            if entity in roles:
                return self._declared_columns(roles[entity])
            peers = [peer for peer in roles.values() if peer == entity]
            if len(peers) == 1:
                return self._declared_columns(entity)
            if peers:
                keys = [name for name, peer in roles.items() if peer == entity]
                raise ValueError(f"Ambiguous reference '{entity}'. Use relation key: {keys}")
            raise ValueError(f"Unknown query entity: {entity!r}")

        def column(field: str, entity: str | None = None, short: str | None = None) -> None:
            if entity is None and "." in field:
                entity, field = field.split(".", 1)
            declared = columns_for(entity or root)
            if field not in declared and (short is None or short not in declared):
                raise ValueError(f"Undeclared column: {(entity or root)!r}.{field!r}")

        outputs = {measure.alias or f"{measure.agg}_{measure.field}" for measure in req.aggregations}
        if req.group_by and not req.aggregations:
            outputs.add("count")
        for selected in req.select:
            if selected.expr not in outputs and not _references_declared_aggregate(selected.expr, req):
                column(selected.expr)
        for group in req.group_by:
            column(group.field, group.entity, group.repeated_qualifier_field())
        for measure in req.aggregations:
            if measure.allows_row_count() and measure.field not in self._declared_columns(root):
                continue
            try:
                column(measure.field)
            except ValueError:
                factors = measure.product_fields()
                if factors is not None:
                    for factor in factors:
                        column(factor)
                    continue
                role = (self._direct_operand_role(req, measure) if req.group_by
                        else self._joined_count_role(req, measure))
                if role is None:
                    raise
                column(measure.field, role)

        def filters(clause) -> None:
            if isinstance(clause, LogicalFilter):
                for child in clause.clauses:
                    filters(child)
            elif isinstance(clause, ComparisonFilter):
                if (clause is req.filters and clause.entity is None
                        and clause.field not in self._declared_columns(root)
                        and req.aggregate_output_filter() is not None):
                    return
                column(clause.field, clause.entity)

        filters(req.filters)
        bound_semantic = []
        for clause in req.semantic_clauses:
            fields = self.semantic_fields(clause.entity, clause.fields)
            columns_for(clause.entity)
            for field in clause.fields:
                column(field, clause.entity)
            bound_semantic.append(clause if clause.fields else clause.model_copy(update={"fields": fields}))
        return req.model_copy(update={"semantic_clauses": bound_semantic}) if req.semantic_clauses else req

