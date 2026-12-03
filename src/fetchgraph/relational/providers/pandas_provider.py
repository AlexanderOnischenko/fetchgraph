from __future__ import annotations

"""Pandas-backed relational provider for in-memory datasets."""

from difflib import SequenceMatcher
from typing import (
    Any,
    Dict,
    Hashable,
    List,
    Mapping,
    MutableMapping,
    Optional,
    Set,
    Tuple,
    cast,
)

import numpy as np
import pandas as pd  # type: ignore[import]
from pandas.api import types as pdt

from ..models import (
    AggregationResult,
    ComparisonFilter,
    EntityDescriptor,
    FilterClause,
    GroupBySpec,
    LogicalFilter,
    QueryResult,
    RelationalQuery,
    RelationDescriptor,
    RowResult,
    SemanticClause,
    SemanticOnlyResult,
)
from ..semantic.backend import SemanticBackend
from .base import RelationalDataProvider


# Request operation names map to fixed reduction names. Unknown text never
# reaches attribute lookup or pandas aggregation as a callable name.
_PANDAS_AGGREGATE_FUNCTIONS: Dict[str, str] = {
    "count": "count",
    "sum": "sum",
    "min": "min",
    "max": "max",
    "median": "median",
}


class PandasRelationalDataProvider(RelationalDataProvider):
    """Pandas-backed relational provider for in-memory datasets.

    >>> import pandas as pd
    >>> customers = pd.DataFrame({"id": [1, 2], "name": ["Alice", "Bob"]})
    >>> orders = pd.DataFrame({"id": [10, 11], "customer_id": [1, 2], "total": [100, 200]})
    >>> from ..models import ColumnDescriptor, EntityDescriptor, RelationDescriptor, RelationJoin
    >>> entities = [
    ...     EntityDescriptor(name="customer", columns=[ColumnDescriptor(name="id", role="primary_key"), ColumnDescriptor(name="name")]),
    ...     EntityDescriptor(name="order", columns=[ColumnDescriptor(name="id", role="primary_key"), ColumnDescriptor(name="customer_id", role="foreign_key"), ColumnDescriptor(name="total", type="int")]),
    ... ]
    >>> relations = [
    ...     RelationDescriptor(
    ...         name="order_customer",
    ...         from_entity="order",
    ...         to_entity="customer",
    ...         join=RelationJoin(from_entity="order", from_column="customer_id", to_entity="customer", to_column="id"),
    ...     )
    ... ]
    >>> provider = PandasRelationalDataProvider(
    ...     name="orders_rel",
    ...     entities=entities,
    ...     relations=relations,
    ...     frames={"customer": customers, "order": orders},
    ... )
    >>> req = RelationalQuery(root_entity="order", relations=["order_customer"], limit=5)
    >>> res = provider.fetch("demo", selectors=req.model_dump())
    >>> len(res.rows)
    2
    >>> res.rows[0].related["customer"]["name"]
    'Alice'
    """

    def __init__(
        self,
        name: str,
        entities: list[EntityDescriptor],
        relations: list[RelationDescriptor],
        frames: MutableMapping[str, pd.DataFrame],
        semantic_backend: Optional[SemanticBackend] = None,
        primary_keys: Optional[Mapping[str, str]] = None,
    ):
        super().__init__(name, entities, relations)
        self.frames = frames
        self.semantic_backend = semantic_backend
        self.primary_keys = primary_keys or {}
        self._entity_index: Dict[str, Any] = {e.name: e for e in entities}

    def _get_frame(self, entity: str) -> pd.DataFrame:
        if entity not in self.frames:
            raise KeyError(f"No dataframe provided for entity '{entity}'")
        frame = self.frames[entity]
        declared = self._declared_columns(entity)
        projected = frame.loc[:, frame.columns.isin(declared)]
        if not projected.columns.is_unique:
            raise ValueError("Ambiguous declared column labels in dataframe")
        return projected

    def _pk_column(self, entity: str) -> Optional[str]:
        if entity in self.primary_keys:
            return self.primary_keys[entity]
        desc = self._entity_index.get(entity)
        if not desc:
            return None
        for col in desc.columns:
            if col.role == "primary_key":
                return col.name
        return None

    def _resolve_column(self, df: pd.DataFrame, root_entity: str, field: str, entity: Optional[str] = None) -> str:
        ent = entity
        fld = field
        if ent is None and "." in field:
            ent, fld = field.split(".", 1)
        if ent is None or ent == root_entity:
            if fld in df.columns:
                return fld
        prefixed = f"{ent}.{fld}" if ent else fld
        prefixed_alt = f"{ent}__{fld}" if ent else fld
        for candidate in (prefixed_alt, prefixed):
            if candidate in df.columns:
                if ent not in (None, root_entity) and candidate in self._declared_columns(root_entity):
                    raise ValueError(f"Ambiguous materialized reference: {ent}.{fld}")
                return candidate
        raise KeyError(f"Column not found for entity '{ent or root_entity}': {fld}")

    def _collect_referenced_entities(self, req: RelationalQuery) -> Set[str]:
        referenced: Set[str] = set()

        def add_entity(ent: Optional[str]):
            if ent and ent != req.root_entity:
                referenced.add(ent)

        def entity_from_field(field: str) -> Optional[str]:
            return field.split(".", 1)[0] if "." in field else None

        for expr in req.select:
            add_entity(entity_from_field(expr.expr))

        def walk_filter(clause: Optional[FilterClause]):
            if clause is None:
                return
            if isinstance(clause, LogicalFilter):
                for sub in clause.clauses:
                    walk_filter(sub)
                return
            add_entity(clause.entity or entity_from_field(clause.field))

        walk_filter(req.filters)

        for semantic in req.semantic_clauses:
            add_entity(semantic.entity)

        for group in req.group_by:
            add_entity(group.entity or entity_from_field(group.field))

        for agg in req.aggregations:
            fields = (agg.field,) if agg.field in self._declared_columns(req.root_entity) else (
                agg.product_fields() or (agg.field,)
            )
            for field in fields:
                add_entity(entity_from_field(field))

        return referenced

    def _normalize_series(self, series: pd.Series) -> pd.Series:
        """Normalize string-like series for soft comparison."""
        if not (pdt.is_string_dtype(series) or series.dtype == "object"):
            return series

        return (
            series.astype(str)
            .str.strip()
            .str.lower()
            .str.replace(r"\s+", " ", regex=True)
        )

    def _normalize_value(self, value: Any) -> Any:
        """Normalize scalar or iterable value(s) for soft comparison."""
        if isinstance(value, str):
            return self._normalize_string(value)
        if isinstance(value, (list, tuple, set)):
            return [self._normalize_string(v) if isinstance(v, str) else v for v in value]
        return value

    def _fuzzy_mask(self, normalized_series: pd.Series, needle: str, base_mask: pd.Series) -> pd.Series:
        """
        Return an additional mask with values that are "close enough" to needle.
        Only applied for case_sensitivity=False and string series.
        """
        if len(normalized_series) > 5000:
            return base_mask

        extra_mask = base_mask.copy()

        for idx, val in normalized_series.loc[~base_mask].items():
            if not isinstance(val, str):
                continue
            if len(val) < 3:
                continue
            ratio = SequenceMatcher(None, val, needle).ratio()
            if ratio >= 0.85:
                extra_mask.at[idx] = True

        return extra_mask

    def _apply_comparison(
        self,
        series: pd.Series,
        op: str,
        value: Any,
        *,
        case_sensitive: bool,
    ) -> pd.Series:
        if op == "is_null":
            return series.isna()
        if op == "is_not_null":
            return series.notna()

        is_string_series = pdt.is_string_dtype(series) or series.dtype == "object"

        def _is_string_like(val: Any) -> bool:
            if isinstance(val, str):
                return True
            if isinstance(val, (list, tuple, set)):
                return all(isinstance(v, str) for v in val)
            return False

        if (not case_sensitive) and is_string_series and _is_string_like(value) and op in {"=", "!=", "in", "not_in", "like", "ilike"}:
            s = self._normalize_series(series)
            v = self._normalize_value(value)

            if op == "=":
                mask = s == v
                if isinstance(v, str):
                    mask = self._fuzzy_mask(s, v, mask)
                return mask
            if op == "!=":
                return s != v
            if op == "in":
                mask = s.isin(v)
                if isinstance(v, (list, tuple, set)):
                    for item in v:
                        if isinstance(item, str):
                            mask = self._fuzzy_mask(s, item, mask)
                return mask
            if op == "not_in":
                return ~s.isin(v)
            if op in {"like", "ilike"}:
                if isinstance(v, (list, tuple)):
                    pattern_value = v[0] if v else ""
                elif isinstance(v, set):
                    pattern_value = next(iter(v), "")
                else:
                    pattern_value = v
                pattern = str(pattern_value)
                return s.str.contains(pattern, case=False, regex=False)

        if op == "=":
            if isinstance(value, int) and pdt.is_float_dtype(series):
                return series.astype(object) == value
            return series == value
        if op == "!=":
            return series != value
        if op == ">":
            return series > value
        if op == "<":
            return series < value
        if op == ">=":
            return series >= value
        if op == "<=":
            return series <= value
        if op == "in":
            return series.isin(value)
        if op == "not_in":
            return ~series.isin(value)
        if op == "like":
            return series.astype(str).str.contains(str(value), case=True, regex=False)
        if op == "ilike":
            return series.astype(str).str.contains(str(value), case=False, regex=False)
        raise ValueError(f"Unsupported comparison operator: {op}")

    def _apply_filters(
        self,
        df: pd.DataFrame,
        root_entity: str,
        clause: Optional[FilterClause],
        *,
        case_sensitive: bool = False,
    ) -> pd.DataFrame:
        if clause is None:
            return df
        if isinstance(clause, ComparisonFilter):
            col = self._resolve_column(df, root_entity, clause.field, clause.entity)
            series = df[col]
            if isinstance(series, pd.DataFrame):
                series = series.squeeze()
            series = cast(pd.Series, series)
            prefix = self._calendar_month_prefix(root_entity, clause, case_sensitive=case_sensitive)
            if prefix is not None:
                return df.loc[series.astype("string").str.startswith(prefix, na=False)]
            value = clause.value
            if pdt.is_integer_dtype(series.dtype) or pdt.is_float_dtype(series.dtype):
                value = self._comparison_literal(root_entity, clause)
            mask = self._apply_comparison(series, clause.op, value, case_sensitive=case_sensitive)
            mask = cast(pd.Series, mask).fillna(False).astype(bool)
            return df.loc[mask]
        if isinstance(clause, LogicalFilter):
            if clause.op == "and":
                for sub in clause.clauses:
                    df = self._apply_filters(df, root_entity, sub, case_sensitive=case_sensitive)
                return df
            masks = [self._apply_filters(df, root_entity, sub, case_sensitive=case_sensitive).index for sub in clause.clauses]
            if not masks:
                return df
            combined = masks[0]
            for idx in masks[1:]:
                combined = combined.union(idx)
            return df.loc[combined]
        return df

    def _apply_semantic_clauses(self, df: pd.DataFrame, root_entity: str, clauses: List[SemanticClause]) -> pd.DataFrame:
        if not clauses:
            return df
        if not self.semantic_backend:
            raise RuntimeError("Semantic backend is not configured")

        result_df: pd.DataFrame = df
        has_scores = False

        for clause in clauses:
            pk = self._pk_column(clause.entity)
            if not pk:
                raise ValueError(f"Primary key not defined for entity '{clause.entity}'")

            matches = self.semantic_backend.search(clause.entity, clause.fields, clause.query, clause.top_k)
            if clause.threshold is not None:
                matches = [m for m in matches if m.score >= clause.threshold]

            if not matches and clause.mode == "filter":
                result_df = result_df.iloc[0:0]
                continue

            if not matches:
                continue

            has_scores = True
            match_ids = [m.id for m in matches]
            scores = {m.id: m.score for m in matches}

            if "__semantic_score" not in result_df.columns:
                result_df = result_df.assign(__semantic_score=0.0)

            col = self._resolve_column(result_df, root_entity, pk, clause.entity)
            col_series = cast(pd.Series, result_df[col])
            if clause.mode == "filter":
                result_df = result_df.loc[col_series.isin(match_ids)].copy()
                col_series = cast(pd.Series, result_df[col])
                score_series = cast(pd.Series, result_df["__semantic_score"])
                result_df = result_df.assign(
                    __semantic_score=score_series + col_series.map(scores).fillna(0)
                )
            elif clause.mode == "boost":
                score_series = cast(pd.Series, result_df["__semantic_score"])
                result_df = result_df.assign(
                    __semantic_score=score_series + col_series.map(scores).fillna(0)
                )

        if has_scores:
            result_df = result_df.sort_values(by="__semantic_score", ascending=False)

        return result_df

    def _relation_by_name(self, name: str):
        for r in self.relations:
            if r.name == name:
                return r
        raise KeyError(f"Relation '{name}' not found")

    def _perform_join(
        self, df: pd.DataFrame, relation, root_entity: str, referenced_entities: Set[str],
        joined_roles: dict[str, str], ambiguous_labels: set | None,
    ) -> pd.DataFrame:
        left_entity: Optional[str] = None
        right_entity: Optional[str] = None
        left_field: Optional[str] = None
        right_field: Optional[str] = None

        if relation.from_entity == relation.to_entity:
            left_entity = relation.from_entity
            right_entity = relation.to_entity
            left_field = relation.join.from_column
            right_field = relation.join.to_column
        elif relation.from_entity == root_entity or relation.from_entity in joined_roles.values():
            left_entity = relation.from_entity
            right_entity = relation.to_entity
            left_field = relation.join.from_column
            right_field = relation.join.to_column
        elif relation.to_entity == root_entity or relation.to_entity in joined_roles.values():
            left_entity = relation.to_entity
            right_entity = relation.from_entity
            left_field = relation.join.to_column
            right_field = relation.join.from_column
        else:
            raise ValueError(f"Neither entity of relation '{relation.name}' present in dataframe")

        if left_entity is None or right_entity is None or left_field is None or right_field is None:
            raise ValueError(f"Relation '{relation.name}' is missing join information")

        right_alias = relation.name or right_entity
        if right_alias in joined_roles:
            raise ValueError(f"Duplicate relation key {right_alias!r}")
        source_role = left_entity
        if left_entity != root_entity and left_entity not in joined_roles:
            sources = [role for role, entity in joined_roles.items() if entity == left_entity]
            if len(sources) != 1:
                raise ValueError(f"Ambiguous join source {left_entity!r}")
            source_role = sources[0]
        joined_roles[right_alias] = right_entity
        left_col = self._resolve_column(df, root_entity, left_field, source_role)
        right_df = self._get_frame(right_entity).copy()
        right_df["__merge_key"] = right_df[right_field]
        # Pandas' typing expects the key and value to share the same hashable type,
        # so keep the mapping generic instead of fixing the value to ``str``.
        rename_map: Dict[Hashable, Hashable] = {
            col: f"{right_alias}__{col}" for col in right_df.columns if col != "__merge_key"
        }
        right_df = right_df.rename(columns=rename_map)

        if right_alias != right_entity and right_entity in referenced_entities:
            for original_col in rename_map.values():
                original_col_str = str(original_col)
                entity_prefixed = original_col_str.replace(f"{right_alias}__", f"{right_entity}__", 1)
                if entity_prefixed not in df.columns and entity_prefixed not in right_df.columns:
                    right_df[entity_prefixed] = right_df[original_col_str]
                elif ambiguous_labels is not None:
                    ambiguous_labels.add(entity_prefixed)
        collisions = df.columns.intersection(right_df.columns)
        if len(collisions):
            raise ValueError(f"Ambiguous materialized join columns: {list(collisions)!r}")
        # Pandas normally matches missing keys to each other. SQL equality joins
        # keep each side's missing rows distinct, including for outer joins.
        marker = object()
        left_keys = [left_col]
        right_keys = ["__merge_key"]
        if df[left_col].isna().any() and right_df["__merge_key"].isna().any():
            df = df.copy()
            df[marker] = df[left_col].isna()
            right_df[marker] = False
            left_keys.append(marker)
            right_keys.append(marker)
        join_type = relation.join.join_type
        if join_type in {"right", "outer"}:
            df = self._preserve_null_extended_integers(df)
        if join_type in {"left", "outer"}:
            right_df = self._preserve_null_extended_integers(right_df)
        merged = df.merge(
            right_df,
            how=join_type,
            left_on=left_keys,
            right_on=right_keys,
            suffixes=("", f"_{right_entity}"),
        )
        merged = merged.drop(columns=[marker], errors="ignore")
        merged = merged.drop(columns=[col for col in merged.columns if col.endswith("__merge_key")], errors="ignore")
        return merged

    @staticmethod
    def _preserve_null_extended_integers(frame: pd.DataFrame) -> pd.DataFrame:
        """Use nullable integers before merge can pad wide integral columns."""
        exact_limit = 2**53
        nullable_types = {}
        for label, values in frame.select_dtypes(include="integer").items():
            if values.gt(exact_limit).any() or values.lt(-exact_limit).any():
                nullable_types[label] = "UInt64" if pdt.is_unsigned_integer_dtype(values.dtype) else "Int64"
        return frame.astype(nullable_types) if nullable_types else frame

    def _apply_select(self, df: pd.DataFrame, root_entity: str, select: List):
        if not select:
            return df
        cols: List[str] = []
        labels: List[str] = []
        for expr in select:
            if "." in expr.expr:
                ent, fld = expr.expr.split(".", 1)
                col = self._resolve_column(df, root_entity, fld, ent)
            else:
                col = self._resolve_column(df, root_entity, expr.expr)
            cols.append(col)
            labels.append(expr.alias or col)
        selected = df[cols].copy()
        selected.columns = labels
        return selected

    def _handle_query(self, req: RelationalQuery):
        df = self._get_frame(req.root_entity).copy()
        refinement = self._dependent_root_projection(req)
        if refinement is not None:
            key, additions = refinement
            if df[key].isna().any() or not df[key].is_unique:
                raise ValueError("Root projection requires a unique non-null primary key")
            req = req.model_copy(update={"group_by": [*req.group_by, *additions]})
        base_columns = list(df.columns)
        related_columns: Dict[str, Tuple[str, str]] = {}
        requested = self._collect_referenced_entities(req)
        referenced_entities = set(requested)
        for rel_name in req.relations:
            relation = self._relation_by_name(rel_name)
            for ent in (relation.from_entity, relation.to_entity):
                if ent != req.root_entity:
                    referenced_entities.add(ent)

        joined_roles: dict[str, str] = {}
        # A repeated qualifier may need a physical-name fallback after joins.
        # Remember labels that Pandas suffixed or an entity synonym could not own.
        ambiguous_labels = set() if any(g.repeated_qualifier_field() for g in req.group_by) else None
        # Reserve explicit relation keys for their own columns.
        referenced_entities.difference_update(req.relations)
        for rel_name in req.relations:
            relation = self._relation_by_name(rel_name)
            df = self._perform_join(df, relation, req.root_entity, referenced_entities, joined_roles, ambiguous_labels)
        for entity in requested - joined_roles.keys():
            if list(joined_roles.values()).count(entity) > 1:
                raise ValueError(f"Ambiguous reference {entity!r}; use an explicit relation key")

        df = self._apply_semantic_clauses(df, req.root_entity, req.semantic_clauses)

        physical_filter = (isinstance(req.filters, ComparisonFilter)
                           and req.filters.field in self._declared_columns(req.root_entity))
        group_filter = None if physical_filter else req.aggregate_output_filter()
        if req.filters and group_filter is None:
            df = self._apply_filters(df, req.root_entity, req.filters, case_sensitive=req.case_sensitivity)

        row_count = self._row_count_projection(req)
        if row_count is not None and row_count.field in self._declared_columns(req.root_entity):
            row_count = None
        totals = {}
        if row_count is not None:
            label = row_count.alias or f"{row_count.agg}_{row_count.field}"
            totals[label] = AggregationResult(key=label, value=len(df))
        elif req.group_by or req.aggregations:
            return self._aggregate(df, req, joined_roles, ambiguous_labels, group_filter,
                                   observed_groups=refinement is not None)

        if req.select:
            base_columns = []
            for expr in req.select:
                if "." in expr.expr:
                    ent, fld = expr.expr.split(".", 1)
                else:
                    ent, fld = req.root_entity, expr.expr

                if ent == req.root_entity:
                    col = self._resolve_column(df, req.root_entity, fld, ent)
                    base_columns.append(expr.alias or col)
                else:
                    col = self._resolve_column(df, req.root_entity, fld, ent)
                    field_alias = expr.alias or fld
                    related_columns[expr.alias or col] = (ent, field_alias)

            df = self._apply_select(df, req.root_entity, req.select)

        if req.offset:
            df = df.iloc[req.offset :]
        if req.limit is not None:
            df = df.iloc[: req.limit]

        rows = [
            self._row_from_series(row, base_columns, req.root_entity, related_columns or None)
            for _, row in self._materialization_frame(df).iterrows()
        ]
        return QueryResult(rows=rows, aggregations=totals, meta={"relations_used": req.relations})

    def _group_column(self, df: pd.DataFrame, root: str, group: GroupBySpec, roles: dict[str, str],
                      ambiguous_labels: set | None) -> str:
        short = group.repeated_qualifier_field()
        entity = group.entity
        if short is None or entity is None:
            return self._resolve_column(df, root, group.field, entity)
        if entity == root:
            physical = self._get_frame(root).columns
            field = group.field if group.field in self._declared_columns(root) else short
            if field not in physical or field not in df.columns:
                raise KeyError(f"Missing physical group column {root}.{field}")
            return field
        if entity not in roles and list(roles.values()).count(entity) != 1:
            raise ValueError(f"Unresolved group role {entity!r}")
        physical = self._get_frame(roles.get(entity, entity)).columns
        field = group.field if group.field in self._declared_columns(roles.get(entity, entity)) else short
        name = f"{entity}__{field}"
        if field not in physical or name not in df.columns or (ambiguous_labels is not None and name in ambiguous_labels):
            raise KeyError(f"Missing or ambiguous group column {entity}.{field}")
        return name

    def _aggregate(self, df: pd.DataFrame, req: RelationalQuery, joined_roles: dict[str, str],
                   ambiguous_labels: set | None, group_filter: ComparisonFilter | None = None,
                   *, observed_groups: bool = False):
        product_columns: dict[int, Hashable] = {}
        for position, spec in enumerate(req.aggregations):
            factors = spec.product_fields()
            if factors is None:
                continue
            if self._declared_literal(req.root_entity, spec.field, joined_roles):
                continue
            columns = [self._resolve_column(df, req.root_entity, factor) for factor in factors]
            if not all(pdt.is_numeric_dtype(df[column].dtype) for column in columns):
                raise ValueError("Product operands require numeric columns")
            marker = object()
            left, right = df[columns[0]], df[columns[1]]
            if pdt.is_integer_dtype(left.dtype) and pdt.is_integer_dtype(right.dtype):
                # Fixed-width integer multiplication can wrap before the reduction.
                left, right = left.astype(object), right.astype(object)
            df[marker] = left * right
            product_columns[position] = marker
        if req.group_by:
            group_cols = [self._group_column(df, req.root_entity, g, joined_roles, ambiguous_labels) for g in req.group_by]
            grouped = df.groupby(group_cols, dropna=False, observed=observed_groups)
            agg_kwargs: Dict[str, Any] = {}
            for position, spec in enumerate(req.aggregations):
                alias = spec.alias or f"{spec.agg}_{spec.field}"
                if spec.allows_row_count() and spec.field not in self._declared_columns(req.root_entity):
                    # Group size includes nulls even when the group key is null.
                    agg_kwargs[alias] = pd.NamedAgg(column=group_cols[0], aggfunc="size")
                    continue
                field, role = spec.field, None
                physical = self._get_frame(req.root_entity).columns
                if field not in self._declared_columns(req.root_entity):
                    role = self._direct_operand_role(req, spec)
                    if role is not None:
                        if f"{role}__{field}" in physical:
                            raise ValueError(f"Ambiguous aggregate field {field!r}")
                col = product_columns.get(position)
                if col is None:
                    col = self._resolve_column(df, req.root_entity, field, role)
                func: Any
                if spec.agg == "count_distinct":
                    func = lambda s: s.nunique(dropna=True)
                elif spec.agg == "avg":
                    func = "mean"
                else:
                    func = _PANDAS_AGGREGATE_FUNCTIONS.get(spec.agg)
                    if func is None:
                        raise ValueError(f"Unsupported aggregation operation: {spec.agg!r}")
                agg_kwargs[alias] = pd.NamedAgg(column=col, aggfunc=func)
            if agg_kwargs:
                agg_df = grouped.agg(**agg_kwargs)
                for alias, measure in agg_kwargs.items():
                    if measure.aggfunc == "sum":
                        agg_df[alias] = agg_df[alias].where(grouped[measure.column].count() > 0)
                agg_df = agg_df.reset_index()
            else:
                size_series = cast(pd.Series, grouped.size())
                agg_df = size_series.reset_index(name="count")
            if group_filter is not None:
                agg_df = self._apply_filters(agg_df, req.root_entity, group_filter, case_sensitive=req.case_sensitivity)
            metadata: Dict[str, Any] = {"group_by": group_cols, "relations_used": req.relations}
            if group_filter is not None:
                metadata["matched_groups"] = len(agg_df)
            if req.offset:
                agg_df = agg_df.iloc[req.offset :]
            if req.limit is not None:
                agg_df = agg_df.iloc[: req.limit]
            rows = [
                RowResult(entity=req.root_entity, data=row.to_dict())
                for _, row in self._materialization_frame(agg_df).iterrows()
            ]
            return QueryResult(rows=rows, meta=metadata)

        agg_results: Dict[str, AggregationResult] = {}
        for position, spec in enumerate(req.aggregations):
            alias = spec.alias or f"{spec.agg}_{spec.field}"
            if spec.allows_row_count() and spec.field not in self._declared_columns(req.root_entity):
                agg_results[alias] = AggregationResult(key=alias, value=len(df))
                continue
            field, role = spec.field, None
            if field not in self._declared_columns(req.root_entity):
                role = self._joined_count_role(req, spec)
                if role is not None:
                    physical = self._get_frame(req.root_entity).columns
                    if f"{role}__{field}" in physical:
                        raise ValueError(f"Ambiguous count field {field!r}")
                    if f"{role}__{field}" not in df.columns:
                        raise KeyError(f"Missing physical count column {role}.{field}")
            col = product_columns.get(position)
            if col is None:
                col = self._resolve_column(df, req.root_entity, field, role)
            if spec.agg == "count_distinct":
                value = df[col].nunique(dropna=True)
            elif spec.agg == "count":
                value = df[col].count()
            elif spec.agg == "avg":
                value = df[col].mean()
            elif spec.agg == "sum":
                value = df[col].sum(min_count=1)
            elif spec.agg == "min":
                value = df[col].min()
            elif spec.agg == "max":
                value = df[col].max()
            elif spec.agg == "median":
                value = df[col].median()
            else:
                raise ValueError(f"Unsupported aggregation operation: {spec.agg!r}")
            agg_results[alias] = AggregationResult(key=alias, value=value)
        return QueryResult(aggregations=agg_results, meta={"relations_used": req.relations})

    @staticmethod
    def _materialization_frame(frame: pd.DataFrame) -> pd.DataFrame:
        """Keep integers exact when Pandas builds rows with a shared numeric dtype."""
        integer_positions = [i for i, dtype in enumerate(frame.dtypes) if pdt.is_integer_dtype(dtype)]
        if not integer_positions or frame.empty:
            return frame
        row_dtype = frame.to_numpy(copy=False).dtype
        if row_dtype.kind not in "fc":
            return frame
        exact_limit = 1 << (np.finfo(row_dtype).nmant + 1)
        for position in integer_positions:
            values = frame.iloc[:, position]
            if values.gt(exact_limit).any() or values.lt(-exact_limit).any():
                # Convert from the source columns, before iterrows promotes the values.
                return frame.astype(object)
        return frame

    def _row_from_series(
        self,
        row: pd.Series,
        base_columns: List[str],
        root_entity: str,
        related_fields: Optional[Dict[str, Tuple[str, str]]] = None,
    ) -> RowResult:
        data = {col: row[col] for col in base_columns if col in row.index}
        related: Dict[str, Dict[str, Any]] = {}
        for col in row.index:
            if col in base_columns:
                continue
            if isinstance(col, str):
                if related_fields and col in related_fields:
                    ent, fld = related_fields[col]
                    related.setdefault(ent, {})[fld] = row[col]
                    continue
                if col.startswith("__"):
                    continue
                if "__" in col:
                    ent, fld = col.split("__", 1)
                    if ent:
                        related.setdefault(ent, {})[fld] = row[col]
        return RowResult(entity=root_entity, data=data, related=related)

    def _handle_semantic_only(self, req):
        if not self.semantic_backend:
            raise RuntimeError("Semantic backend is not configured")
        matches = self.semantic_backend.search(req.entity, req.fields, req.query, req.top_k)
        return SemanticOnlyResult(matches=matches)
