import sqlite3

import pandas as pd
import pytest

from fetchgraph.relational import (
    ColumnDescriptor,
    EntityDescriptor,
    PandasRelationalDataProvider,
    RelationDescriptor,
    RelationJoin,
    SqlRelationalDataProvider,
)


@pytest.fixture(params=["pandas", "sqlite"])
def provider(request):
    frames = {
        "orders": pd.DataFrame({"id": [1, 2, 3], "amount": [100, 200, 300]}),
        "items": pd.DataFrame({
            "order_id": [1, 1, 2], "member": [10, 10, None],
            "quantity": [2, 3, None], "amount": [7, 8, 9],
        }),
    }
    entities = [
        EntityDescriptor(name=name, columns=[
            ColumnDescriptor(name=column) for column in frame if not (name == "orders" and column == "amount")
        ])
        for name, frame in frames.items()
    ]
    relations = [
        RelationDescriptor(
            name=name, from_entity="items", to_entity="orders",
            join=RelationJoin(from_entity="items", from_column="order_id", to_entity="orders", to_column="id"),
        )
        for name in ("lines", "other_lines")
    ]
    with sqlite3.connect(":memory:") as db:
        for name, frame in frames.items():
            frame.to_sql(name, db, index=False)
        if request.param == "pandas":
            yield PandasRelationalDataProvider("db", entities, relations, frames)
        else:
            yield SqlRelationalDataProvider("db", entities, relations, db)


def query(provider, aggregations, relations=None):
    return provider.fetch("orders", {
        "op": "query", "root_entity": "orders", "relations": ["lines"] if relations is None else relations,
        "group_by": [{"field": "id"}], "aggregations": aggregations,
    })


def test_grouped_operands_bind_to_the_already_joined_peer_with_original_output_names(provider):
    result = query(provider, [
        {"field": "member", "agg": "count"},
        {"field": "member", "agg": "count_distinct", "alias": "unique_members"},
        {"field": "quantity", "agg": "sum", "alias": "units"},
    ])
    by_id = {row.data["id"]: row.data for row in result.rows}
    assert by_id[1] == {"id": 1, "count_member": 2, "unique_members": 1, "units": 5}
    for key in (2, 3):
        assert by_id[key]["count_member"] == by_id[key]["unique_members"] == 0
        assert pd.isna(by_id[key]["units"])


def test_undeclared_physical_root_column_cannot_shadow_a_declared_joined_operand(provider):
    result = query(provider, [{"field": "amount", "agg": "sum", "alias": "amount"}])
    values = {row.data["id"]: row.data["amount"] for row in result.rows}
    assert values[1] == 15 and values[2] == 9
    assert pd.isna(values[3])


@pytest.mark.parametrize("field", ["items.quantity", "lines.quantity"])
def test_explicit_entity_or_relation_qualifier_keeps_its_binding(provider, field):
    rows = query(provider, [{"field": field, "agg": "sum", "alias": "units"}]).rows
    assert next(row.data["units"] for row in rows if row.data["id"] == 1) == 5


@pytest.mark.parametrize("relations", [[], ["lines", "other_lines"]])
def test_binding_does_not_invent_a_join_or_choose_between_roles(provider, relations):
    with pytest.raises((KeyError, ValueError, sqlite3.OperationalError)):
        query(provider, [{"field": "quantity", "agg": "sum"}], relations)
