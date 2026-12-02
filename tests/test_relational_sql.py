from __future__ import annotations

import sqlite3
from typing import Any, List

import pytest

pd = pytest.importorskip("pandas")

from fetchgraph.relational import (
    AggregationSpec,
    ColumnDescriptor,
    ComparisonFilter,
    EntityDescriptor,
    GroupBySpec,
    LogicalFilter,
    RelationalQuery,
    RelationDescriptor,
    RelationJoin,
    SelectExpr,
    SemanticClause,
    SemanticMatch,
    SqlRelationalDataProvider,
)


class FakeSemanticBackend:
    def __init__(self, matches: list[SemanticMatch]):
        self.matches = matches

    def search(self, entity: str, fields, query: str, top_k: int = 100):
        return self.matches[:top_k]


def _make_provider(semantic_backend=None) -> SqlRelationalDataProvider:
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE "customer" (
            "id" INTEGER PRIMARY KEY,
            "name" TEXT,
            "notes" TEXT
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE "order" (
            "id" INTEGER PRIMARY KEY,
            "customer_id" INTEGER,
            "total" INTEGER,
            "status" TEXT
        )
        """
    )
    cur.executemany(
        'INSERT INTO "customer" (id, name, notes) VALUES (?, ?, ?)',
        [
            (1, "Alice", "pharma buyer"),
            (2, "Bob", "retail"),
        ],
    )
    cur.executemany(
        'INSERT INTO "order" (id, customer_id, total, status) VALUES (?, ?, ?, ?)',
        [
            (101, 1, 120, "shipped"),
            (102, 2, 80, "pending"),
            (103, 1, 200, "pending"),
        ],
    )
    conn.commit()

    entities = [
        EntityDescriptor(
            name="customer",
            columns=[
                ColumnDescriptor(name="id", role="primary_key"),
                ColumnDescriptor(name="name"),
                ColumnDescriptor(name="notes"),
            ],
        ),
        EntityDescriptor(
            name="order",
            columns=[
                ColumnDescriptor(name="id", role="primary_key"),
                ColumnDescriptor(name="customer_id", role="foreign_key"),
                ColumnDescriptor(name="total", type="int"),
                ColumnDescriptor(name="status"),
            ],
        ),
    ]
    relations = [
        RelationDescriptor(
            name="order_customer",
            from_entity="order",
            to_entity="customer",
            join=RelationJoin(
                from_entity="order", from_column="customer_id", to_entity="customer", to_column="id"
            ),
        ),
        RelationDescriptor(
            name="order_customer_ref",
            from_entity="order",
            to_entity="customer",
            join=RelationJoin(
                from_entity="order", from_column="customer_id", to_entity="customer", to_column="id"
            ),
        ),
    ]

    return SqlRelationalDataProvider(
        name="orders_rel_sql",
        entities=entities,
        relations=relations,
        connection=conn,
        semantic_backend=semantic_backend,
    )


def _make_provider_without_relation_names() -> SqlRelationalDataProvider:
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE "customer" (
            "id" INTEGER PRIMARY KEY,
            "name" TEXT,
            "notes" TEXT
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE "order" (
            "id" INTEGER PRIMARY KEY,
            "customer_id" INTEGER,
            "total" INTEGER,
            "status" TEXT
        )
        """
    )
    cur.executemany(
        'INSERT INTO "customer" (id, name, notes) VALUES (?, ?, ?)',
        [
            (1, "Alice", "pharma buyer"),
            (2, "Bob", "retail"),
        ],
    )
    cur.executemany(
        'INSERT INTO "order" (id, customer_id, total, status) VALUES (?, ?, ?, ?)',
        [
            (101, 1, 120, "shipped"),
            (102, 2, 80, "pending"),
            (103, 1, 200, "pending"),
        ],
    )
    conn.commit()

    entities = [
        EntityDescriptor(
            name="customer",
            columns=[
                ColumnDescriptor(name="id", role="primary_key"),
                ColumnDescriptor(name="name"),
                ColumnDescriptor(name="notes"),
            ],
        ),
        EntityDescriptor(
            name="order",
            columns=[
                ColumnDescriptor(name="id", role="primary_key"),
                ColumnDescriptor(name="customer_id", role="foreign_key"),
                ColumnDescriptor(name="total", type="int"),
                ColumnDescriptor(name="status"),
            ],
        ),
    ]
    relations = [
        RelationDescriptor(
            name="",
            from_entity="order",
            to_entity="customer",
            join=RelationJoin(
                from_entity="order", from_column="customer_id", to_entity="customer", to_column="id"
            ),
        ),
        RelationDescriptor(
            name="",
            from_entity="order",
            to_entity="customer",
            join=RelationJoin(
                from_entity="order", from_column="customer_id", to_entity="customer", to_column="id"
            ),
        ),
    ]

    return SqlRelationalDataProvider(
        name="orders_rel_sql_nameless",
        entities=entities,
        relations=relations,
        connection=conn,
    )


def _make_provider_with_table_names() -> SqlRelationalDataProvider:
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE "cust_table" (
            "id" INTEGER PRIMARY KEY,
            "name" TEXT
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE "ord_table" (
            "id" INTEGER PRIMARY KEY,
            "customer_id" INTEGER
        )
        """
    )
    cur.executemany(
        'INSERT INTO "cust_table" (id, name) VALUES (?, ?)',
        [
            (1, "Alice"),
            (2, "Bob"),
        ],
    )
    cur.executemany(
        'INSERT INTO "ord_table" (id, customer_id) VALUES (?, ?)',
        [
            (101, 1),
            (102, 2),
        ],
    )
    conn.commit()

    entities = [
        EntityDescriptor(
            name="customer",
            columns=[
                ColumnDescriptor(name="id", role="primary_key"),
                ColumnDescriptor(name="name"),
            ],
        ),
        EntityDescriptor(
            name="order",
            columns=[
                ColumnDescriptor(name="id", role="primary_key"),
                ColumnDescriptor(name="customer_id", role="foreign_key"),
            ],
        ),
    ]
    relations = [
        RelationDescriptor(
            name="order_customer",
            from_entity="order",
            to_entity="customer",
            join=RelationJoin(
                from_entity="order", from_column="customer_id", to_entity="customer", to_column="id"
            ),
        ),
    ]

    return SqlRelationalDataProvider(
        name="orders_rel_sql_custom",
        entities=entities,
        relations=relations,
        connection=conn,
        table_names={"customer": "cust_table", "order": "ord_table"},
    )


def _make_text_provider() -> SqlRelationalDataProvider:
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE "team" (
            "id" INTEGER PRIMARY KEY,
            "name" TEXT
        )
        """
    )
    cur.executemany(
        'INSERT INTO "team" (id, name) VALUES (?, ?)',
        [
            (1, "Marketing"),
            (2, "marketing "),
            (3, "Маркетинг"),
            (4, "sales"),
        ],
    )
    conn.commit()

    entities = [
        EntityDescriptor(
            name="team",
            columns=[
                ColumnDescriptor(name="id", role="primary_key"),
                ColumnDescriptor(name="name"),
            ],
        )
    ]

    return SqlRelationalDataProvider(
        name="teams_rel_sql",
        entities=entities,
        relations=[],
        connection=conn,
    )


def _make_provider_with_self_relation() -> SqlRelationalDataProvider:
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE "order" (
            "id" INTEGER PRIMARY KEY,
            "parent_id" INTEGER,
            "total" INTEGER
        )
        """
    )
    cur.executemany(
        'INSERT INTO "order" (id, parent_id, total) VALUES (?, ?, ?)',
        [
            (1, None, 100),
            (2, 1, 50),
        ],
    )
    conn.commit()

    entities = [
        EntityDescriptor(
            name="order",
            columns=[
                ColumnDescriptor(name="id", role="primary_key"),
                ColumnDescriptor(name="parent_id", role="foreign_key"),
                ColumnDescriptor(name="total", type="int"),
            ],
        )
    ]
    relations = [
        RelationDescriptor(
            name="parent_order",
            from_entity="order",
            to_entity="order",
            join=RelationJoin(
                from_entity="order", from_column="parent_id", to_entity="order", to_column="id"
            ),
        )
    ]

    return SqlRelationalDataProvider(
        name="orders_self_rel_sql",
        entities=entities,
        relations=relations,
        connection=conn,
    )


def test_select_with_join_returns_related_data():
    provider = _make_provider()
    req = RelationalQuery(root_entity="order", relations=["order_customer"], limit=5)
    res = provider.fetch("demo", selectors=req.model_dump())

    assert len(res.rows) == 3
    assert res.rows[0].related["customer"]["name"] == "Alice"


def test_default_select_self_join_uses_relation_key_alias():
    provider = _make_provider_with_self_relation()
    req = RelationalQuery(root_entity="order", relations=["parent_order"], limit=5)
    res = provider.fetch("demo", selectors=req.model_dump())

    ids = [row.data["id"] for row in res.rows]
    assert ids == [1, 2]

    child = next(row for row in res.rows if row.data["id"] == 2)
    assert child.data["id"] == 2
    assert child.related["parent_order"]["id"] == 1


def test_table_name_mapping_is_used():
    provider = _make_provider_with_table_names()
    req = RelationalQuery(root_entity="order", relations=["order_customer"], limit=5)
    res = provider.fetch("demo", selectors=req.model_dump())

    assert [row.data["id"] for row in res.rows] == [101, 102]
    assert res.rows[0].related["customer"]["name"] == "Alice"


def test_filters_with_logical_clause():
    provider = _make_provider()
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer"],
        filters=LogicalFilter(
            op="or",
            clauses=[
                ComparisonFilter(entity="order", field="total", op=">", value=150),
                LogicalFilter(
                    op="and",
                    clauses=[
                        ComparisonFilter(entity="order", field="status", op="=", value="pending"),
                        ComparisonFilter(entity="customer", field="name", op="like", value="Ali"),
                    ],
                ),
            ],
        ),
    )
    res = provider.fetch("demo", selectors=req.model_dump())

    ids = [row.data["id"] for row in res.rows]
    assert ids == [103]


def test_in_filter_requires_sequence_value():
    provider = _make_provider()
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer"],
        filters=ComparisonFilter(entity="order", field="id", op="in", value="123"),
    )

    with pytest.raises(TypeError, match="list or tuple"):
        provider.fetch("demo", selectors=req.model_dump())


def test_group_by_with_aggregations():
    provider = _make_provider()
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer"],
        group_by=[GroupBySpec(entity="customer", field="name")],
        aggregations=[AggregationSpec(field="total", agg="sum", alias="total_spend")],
    )
    res = provider.fetch("demo", selectors=req.model_dump())

    totals = {row.data["customer__name"]: row.data["total_spend"] for row in res.rows}
    assert totals == {"Alice": 320, "Bob": 80}


def test_semantic_filter_respects_threshold():
    backend = FakeSemanticBackend(
        [
            SemanticMatch(entity="customer", id=1, score=0.9),
            SemanticMatch(entity="customer", id=2, score=0.3),
        ]
    )
    provider = _make_provider(semantic_backend=backend)
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer"],
        semantic_clauses=[
            SemanticClause(entity="customer", fields=["notes"], query="pharma", mode="filter", threshold=0.8),
        ],
    )
    res = provider.fetch("demo", selectors=req.model_dump())

    assert [row.data["customer_id"] for row in res.rows] == [1, 1]


def test_semantic_boost_sorts_by_score_and_threshold():
    backend = FakeSemanticBackend(
        [
            SemanticMatch(entity="customer", id=2, score=0.9),
            SemanticMatch(entity="customer", id=1, score=0.4),
        ]
    )
    provider = _make_provider(semantic_backend=backend)
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer"],
        semantic_clauses=[
            SemanticClause(entity="customer", fields=["notes"], query="buyers", mode="boost", threshold=0.5),
        ],
        select=[SelectExpr(expr="id")],
    )
    res = provider.fetch("demo", selectors=req.model_dump())

    assert [row.data["id"] for row in res.rows] == [102, 101, 103]


def test_semantic_filter_sorts_by_score_before_limit():
    backend = FakeSemanticBackend(
        [
            SemanticMatch(entity="customer", id=2, score=0.9),
            SemanticMatch(entity="customer", id=1, score=0.4),
        ]
    )
    provider = _make_provider(semantic_backend=backend)
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer"],
        semantic_clauses=[
            SemanticClause(entity="customer", fields=["notes"], query="buyers", mode="filter"),
        ],
        select=[SelectExpr(expr="id")],
        limit=2,
    )

    res = provider.fetch("demo", selectors=req.model_dump())

    assert [row.data["id"] for row in res.rows] == [102, 101]


def test_semantic_boost_applies_with_grouping_and_aggregations():
    backend = FakeSemanticBackend(
        [
            SemanticMatch(entity="customer", id=2, score=0.9),
            SemanticMatch(entity="customer", id=1, score=0.4),
        ]
    )
    provider = _make_provider(semantic_backend=backend)
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer"],
        group_by=[GroupBySpec(entity="customer", field="id")],
        aggregations=[AggregationSpec(field="total", agg="sum", alias="total_spend")],
        semantic_clauses=[
            SemanticClause(entity="customer", fields=["notes"], query="buyers", mode="boost"),
        ],
    )

    res = provider.fetch("demo", selectors=req.model_dump())

    totals = {row.data["customer__id"]: row.data["total_spend"] for row in res.rows}
    assert totals == {2: 80, 1: 320}


def test_semantic_scores_are_aggregated_for_non_pk_grouping():
    backend = FakeSemanticBackend(
        [
            SemanticMatch(entity="customer", id=2, score=0.9),
            SemanticMatch(entity="customer", id=1, score=0.4),
        ]
    )
    provider = _make_provider(semantic_backend=backend)
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer"],
        group_by=[GroupBySpec(entity="order", field="status")],
        aggregations=[AggregationSpec(field="total", agg="sum", alias="total_spend")],
        semantic_clauses=[
            SemanticClause(entity="customer", fields=["notes"], query="buyers", mode="boost"),
        ],
    )

    res = provider.fetch("demo", selectors=req.model_dump())

    statuses = [row.data["status"] for row in res.rows]
    assert statuses == ["pending", "shipped"]

def test_semantic_boost_with_filters_keeps_parameter_order():
    backend = FakeSemanticBackend(
        [
            SemanticMatch(entity="customer", id=2, score=0.9),
            SemanticMatch(entity="customer", id=1, score=0.4),
        ]
    )
    provider = _make_provider(semantic_backend=backend)
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer"],
        filters=ComparisonFilter(entity="order", field="status", op="=", value="pending"),
        semantic_clauses=[
            SemanticClause(entity="customer", fields=["notes"], query="buyers", mode="boost"),
        ],
        select=[SelectExpr(expr="id")],
    )

    res = provider.fetch("demo", selectors=req.model_dump())

    assert [row.data["id"] for row in res.rows] == [102, 103]


def test_repeated_entity_join_uses_unique_aliases():
    provider = _make_provider()
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer", "order_customer_ref"],
        filters=ComparisonFilter(entity="order_customer_ref", field="name", op="=", value="Bob"),
    )

    res = provider.fetch("demo", selectors=req.model_dump())

    assert [row.data["id"] for row in res.rows] == [102]
    assert res.rows[0].related["order_customer"]["name"] == "Bob"
    assert res.rows[0].related["order_customer_ref"]["notes"] == "retail"


def test_ambiguous_entity_reference_raises():
    provider = _make_provider()
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer", "order_customer_ref"],
        select=[SelectExpr(expr="customer.name")],
    )

    with pytest.raises(ValueError, match="Ambiguous reference 'customer'.*order_customer"):
        provider.fetch("demo", selectors=req.model_dump())


def test_disambiguation_via_relation_key_succeeds():
    provider = _make_provider()
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer", "order_customer_ref"],
        select=[SelectExpr(expr="order_customer.name"), SelectExpr(expr="order_customer_ref.name")],
    )

    res = provider.fetch("demo", selectors=req.model_dump())

    related_keys = res.rows[0].related.keys()
    assert "order_customer" in related_keys
    assert "order_customer_ref" in related_keys


def test_entity_reference_allowed_when_single_join():
    provider = _make_provider()
    req = RelationalQuery(
        root_entity="order",
        relations=["order_customer"],
        select=[SelectExpr(expr="customer.name")],
    )

    res = provider.fetch("demo", selectors=req.model_dump())

    assert res.rows[0].related["customer"]["name"] == "Alice"


def test_duplicate_nameless_relations_raise():
    provider = _make_provider_without_relation_names()
    req = RelationalQuery(
        root_entity="order",
        relations=["", ""],
        select=[SelectExpr(expr="customer.name")],
    )

    with pytest.raises(ValueError, match="set distinct relation.name"):
        provider.fetch("demo", selectors=req.model_dump())


def test_sql_soft_string_filter_is_case_insensitive_and_trimmed():
    provider = _make_text_provider()
    req = RelationalQuery(
        root_entity="team",
        case_sensitivity=False,
        filters=ComparisonFilter(field="name", op="=", value="MARKETING"),
    )

    res = provider.fetch("demo", selectors=req.model_dump())

    assert [row.data["name"] for row in res.rows] == ["Marketing", "marketing "]


def test_sql_soft_string_filter_uses_like_for_similarity():
    provider = _make_text_provider()
    req = RelationalQuery(
        root_entity="team",
        case_sensitivity=False,
        filters=ComparisonFilter(field="name", op="=", value="market"),
    )

    res = provider.fetch("demo", selectors=req.model_dump())

    assert [row.data["name"] for row in res.rows] == ["Marketing", "marketing "]


def test_sql_case_sensitive_string_filter_remains_strict():
    provider = _make_text_provider()
    req = RelationalQuery(
        root_entity="team",
        case_sensitivity=True,
        filters=ComparisonFilter(field="name", op="=", value="MARKETING"),
    )

    res = provider.fetch("demo", selectors=req.model_dump())

    assert [row.data["name"] for row in res.rows] == []


def test_sql_soft_string_filter_falls_back_for_non_scalar_value():
    provider = _make_text_provider()
    params: List[Any] = []

    column = provider._column_ref("team", "name")
    sql = provider._build_comparison(column, "=", ["Marketing", "marketing"], params, case_sensitive=False)

    assert sql == f"{column} = ?"
    assert params == [["Marketing", "marketing"]]


@pytest.mark.parametrize("grouped", [False, True], ids=["rows", "groups"])
def test_sqlite_offset_without_limit_preserves_the_remaining_page(grouped):
    provider = _make_provider()
    selectors = {"op": "query", "root_entity": "order", "limit": None}
    if grouped:
        selectors["group_by"] = [{"field": "status"}]
        selectors["aggregations"] = [{"agg": "sum", "field": "total"}]
    all_rows = provider.fetch("demo", selectors).rows
    assert len(all_rows) > 1
    assert provider.fetch("demo", {**selectors, "offset": 1}).rows == all_rows[1:]
    assert provider.fetch("demo", {**selectors, "offset": len(all_rows)}).rows == []
    assert provider.fetch("demo", {**selectors, "offset": 1, "limit": 1}).rows == all_rows[1:2]
    assert provider.fetch("demo", {**selectors, "offset": 1, "limit": 0}).rows == []

