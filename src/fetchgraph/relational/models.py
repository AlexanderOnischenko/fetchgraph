from __future__ import annotations

"""Pydantic models for relational providers.

The module defines the schemas for describing entities/relations, incoming
requests, and outgoing responses that relational providers exchange. These
models are intentionally LLM-agnostic and rely solely on structured JSON
inputs/outputs.
"""

import re
from typing import Any, Dict, List, Literal, Optional, get_args

from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, field_validator, model_validator


AggregationOperation = Literal["count", "count_distinct", "sum", "avg", "min", "max", "median"]
AGGREGATION_OPERATIONS: tuple[AggregationOperation, ...] = get_args(AggregationOperation)
ComparisonLiteral = str | int | FiniteFloat | bool | None


class _RelationalSelector(BaseModel):
    """Unknown request fields are errors, never silently discarded constraints."""

    model_config = ConfigDict(extra="forbid")


class ColumnDescriptor(BaseModel):
    """Describe a column in an entity/table."""

    name: str
    type: str = "text"
    role: Optional[str] = None
    semantic: bool = False


class EntityDescriptor(BaseModel):
    """Describe an entity/table."""

    name: str
    label: Optional[str] = None
    columns: List[ColumnDescriptor] = Field(default_factory=list)


class RelationJoin(BaseModel):
    """Join configuration between entities."""

    from_entity: str
    from_column: str
    to_entity: str
    to_column: str
    join_type: Literal["inner", "left", "right", "outer"] = "left"


class RelationDescriptor(BaseModel):
    """Describe relation between two entities."""

    name: str
    from_entity: str
    to_entity: str
    cardinality: Literal["1_to_1", "1_to_many", "many_to_1", "many_to_many"] = "1_to_many"
    join: RelationJoin
    semantic_hint: Optional[str] = None


class SelectExpr(_RelationalSelector):
    """Returned expression."""

    expr: str
    alias: Optional[str] = None


class ComparisonOp(str):
    """Symbolic comparison operator alias."""


class ComparisonFilter(_RelationalSelector):
    """Basic comparison filter."""

    type: Literal["comparison"] = "comparison"
    entity: Optional[str] = None
    field: str
    op: Literal["=", "!=", ">", "<", ">=", "<=", "in", "not_in", "like", "ilike", "is_null", "is_not_null"]
    value: ComparisonLiteral | List[ComparisonLiteral]

    @field_validator("op", mode="before")
    @classmethod
    def canonical_operation(cls, operation: Any) -> Any:
        return operation.strip().lower() if isinstance(operation, str) else operation

    @model_validator(mode="after")
    def bind_null_predicate(self) -> ComparisonFilter:
        op = self.op.lower()
        if op in {"is_null", "is_not_null"}:
            if self.value is not None:
                raise ValueError("A NULL predicate does not accept a comparison value")
            self.op = op
        elif op in {"in", "not_in"}:
            if not isinstance(self.value, list):
                raise ValueError("Membership requires a list of literal values")
        elif isinstance(self.value, list):
            raise ValueError("A scalar comparison requires one literal value")
        return self


class LogicalFilter(_RelationalSelector):
    """Logical combination of filters."""

    type: Literal["logical"] = "logical"
    op: Literal["and", "or"] = "and"
    clauses: List["FilterClause"] = Field(min_length=1)


FilterClause = ComparisonFilter | LogicalFilter

LogicalFilter.model_rebuild()


class SemanticClause(_RelationalSelector):
    """Semantic search clause for an entity."""

    entity: str
    fields: List[str] = Field(default_factory=list)
    query: str
    top_k: int = 100
    mode: Literal["filter", "boost"] = "filter"
    threshold: Optional[float] = None


class AggregationSpec(_RelationalSelector):
    """Aggregation specification.

    ``agg`` is a closed vocabulary of operation names. It is never a SQL
    fragment or a host function name: the planner-facing JSON Schema and the
    runtime boundary must advertise and accept only operations implemented by
    the relational providers.
    """

    field: str
    agg: AggregationOperation
    alias: Optional[str] = None

    @field_validator("agg", mode="before")
    @classmethod
    def require_supported_operation(cls, operation: Any) -> Any:
        """Canonicalize case and reject anything outside the provider vocabulary."""
        if isinstance(operation, str):
            operation = operation.strip().lower()
        if not isinstance(operation, str) or operation not in AGGREGATION_OPERATIONS:
            raise ValueError(f"Unsupported aggregation operation: {operation!r}")
        return operation

    def allows_row_count(self) -> bool:
        """These bare COUNT operands denote rows if no literal root column exists."""
        return self.agg == "count" and self.field in {"*", "1"}

    def product_fields(self) -> tuple[str, str] | None:
        """Recognize exactly two column factors after literal field binding fails."""
        identifier = r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)?"
        match = re.fullmatch(rf"\s*({identifier})\s*\*\s*({identifier})\s*", self.field)
        return (match[1], match[2]) if match else None

    @model_validator(mode="before")
    @classmethod
    def bind_distinct_modifier(cls, data: Any) -> Any:
        if not isinstance(data, dict) or "is_distinct" not in data:
            return data
        spec = dict(data)
        distinct = spec.pop("is_distinct")
        if type(distinct) is not bool or spec.keys() - {"field", "agg", "alias"}:
            raise ValueError("is_distinct requires a boolean and a plain aggregation specification")
        agg = spec.get("agg")
        if not distinct:
            if agg == "count_distinct":
                raise ValueError("is_distinct=false conflicts with count_distinct")
            return spec
        if agg == "count_distinct":
            return spec
        if agg != "count":
            raise ValueError("is_distinct=true is supported only on count")
        # Lower into the existing reduction while retaining its original public output key.
        field = spec.get("field")
        if not isinstance(field, str) or not field:
            raise ValueError("Distinct count requires a physical field")
        spec["agg"] = "count_distinct"
        if spec.get("alias") in (None, ""):
            spec["alias"] = f"count_{field}"
        return spec


class GroupBySpec(_RelationalSelector):
    """Group by specification."""

    entity: Optional[str] = None
    field: str
    alias: Optional[str] = None

    def repeated_qualifier_field(self) -> str | None:
        """Alternative spelling to try only after checking the literal physical name."""
        qualifier, dot, name = self.field.partition(".")
        if dot and qualifier == self.entity and name and "." not in name:
            return name
        return None


class RelationalQuery(_RelationalSelector):
    """Main relational query request."""

    op: Literal["query"] = "query"
    root_entity: str
    select: List[SelectExpr] = Field(default_factory=list)
    filters: Optional[FilterClause] = None
    relations: List[str] = Field(default_factory=list)
    semantic_clauses: List[SemanticClause] = Field(default_factory=list)
    group_by: List[GroupBySpec] = Field(default_factory=list)
    aggregations: List[AggregationSpec] = Field(default_factory=list)
    limit: Optional[int] = 1000
    offset: Optional[int] = 0
    case_sensitivity: bool = False
    """
    If False (default), string comparisons are performed in a "soft" mode:
    - case-insensitive
    - trimmed
    - tolerant to minor differences (see provider docs)
    If True, providers should use strict, case-sensitive comparisons.
    """

    @model_validator(mode="after")
    def distinct_count_outputs(self) -> RelationalQuery:
        outputs: dict[str, tuple[str, str]] = {}
        for spec in self.aggregations:
            label = spec.alias or f"{spec.agg}_{spec.field}"
            operation = (spec.agg, spec.field)
            previous = outputs.get(label)
            if previous and previous != operation and "count_distinct" in (previous[0], spec.agg):
                raise ValueError("A distinct count needs a separate output name from another measure")
            outputs[label] = operation
        return self

    def aggregate_output_filter(self) -> ComparisonFilter | None:
        """Bind a numeric comparison on one explicit measure after grouping.

        The caller first resolves physical root columns, which retain priority.
        Qualified and compound predicates keep their existing row-level meaning.
        """
        clause = self.filters
        if not self.group_by or not isinstance(clause, ComparisonFilter):
            return None
        if clause.entity is not None or not clause.field.isidentifier():
            return None
        if clause.op not in {"=", "!=", ">", "<", ">=", "<="} or type(clause.value) not in {int, float}:
            return None
        labels = [measure.alias or f"{measure.agg}_{measure.field}" for measure in self.aggregations]
        if not any(measure.alias == clause.field for measure in self.aggregations):
            return None
        if labels.count(clause.field) != 1:
            raise ValueError("An aggregate filter requires a unique output name")
        if any(clause.field in {group.field, group.alias, group.field.rsplit(".", 1)[-1]} for group in self.group_by):
            raise ValueError("An aggregate filter conflicts with a group output")
        return clause


class SchemaRequest(_RelationalSelector):
    """Request schema description."""

    op: Literal["schema"] = "schema"


class SemanticOnlyRequest(_RelationalSelector):
    """Request semantic search results only."""

    op: Literal["semantic_only"] = "semantic_only"
    entity: str
    fields: List[str] = Field(default_factory=list)
    query: str
    top_k: int = 100


RelationalRequest = SchemaRequest | SemanticOnlyRequest | RelationalQuery


class RelatedEntityData(BaseModel):
    """Data for a related entity returned with a row."""

    entity: str
    data: Dict[str, Any]


class RowResult(BaseModel):
    """Single row result including related entities."""

    entity: str
    data: Dict[str, Any]
    related: Dict[str, Dict[str, Any]] = Field(default_factory=dict)


class AggregationResult(BaseModel):
    """Aggregation result."""

    key: str
    value: Any


class QueryResult(BaseModel):
    """Result of a relational query."""

    rows: List[RowResult] = Field(default_factory=list)
    aggregations: Dict[str, AggregationResult] = Field(default_factory=dict)
    meta: Dict[str, Any] = Field(default_factory=dict)


class SchemaResult(BaseModel):
    """Schema description result."""

    entities: List[EntityDescriptor] = Field(default_factory=list)
    relations: List[RelationDescriptor] = Field(default_factory=list)


class SemanticMatch(BaseModel):
    """Single semantic match."""

    entity: str
    id: Any
    score: float


class SemanticOnlyResult(BaseModel):
    """Semantic-only search result."""

    matches: List[SemanticMatch] = Field(default_factory=list)


RelationalResponse = SchemaResult | SemanticOnlyResult | QueryResult


__all__ = [
    "AGGREGATION_OPERATIONS",
    "AggregationOperation",
    "AggregationResult",
    "AggregationSpec",
    "ColumnDescriptor",
    "ComparisonFilter",
    "ComparisonOp",
    "EntityDescriptor",
    "FilterClause",
    "GroupBySpec",
    "LogicalFilter",
    "RelatedEntityData",
    "RelationDescriptor",
    "RelationJoin",
    "RelationalQuery",
    "RelationalRequest",
    "RelationalResponse",
    "RowResult",
    "SchemaRequest",
    "SchemaResult",
    "SelectExpr",
    "SemanticClause",
    "SemanticMatch",
    "SemanticOnlyRequest",
    "SemanticOnlyResult",
]
