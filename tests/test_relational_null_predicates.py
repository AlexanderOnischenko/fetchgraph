import sqlite3

import pandas as pd
import pytest

from fetchgraph.relational import ColumnDescriptor, EntityDescriptor, PandasRelationalDataProvider, RelationDescriptor, RelationJoin, SqlRelationalDataProvider
from fetchgraph.relational.normalize import normalize_relational_selectors


@pytest.fixture(params=["pandas", "sqlite"])
def provider(request):
    frame = pd.DataFrame({"id": [1, 2, 3, 4], "value": [None, "", "null", "x"]})
    entities = [EntityDescriptor(name="records", columns=[
        ColumnDescriptor(name="id", type="int"), ColumnDescriptor(name="value", type="text"),
    ])]
    details = pd.DataFrame({"record_id": [2, 3, 3], "entry_id": [10, 11, 12]})
    entities.append(EntityDescriptor(name="details", columns=[
        ColumnDescriptor(name="record_id", type="int"), ColumnDescriptor(name="entry_id", type="int"),
    ]))
    relation = RelationDescriptor(name="entries", from_entity="records", to_entity="details",
        join=RelationJoin(from_entity="records", from_column="id", to_entity="details", to_column="record_id", join_type="left"))
    if request.param == "pandas":
        yield PandasRelationalDataProvider("db", entities, [relation], {"records": frame, "details": details})
    else:
        with sqlite3.connect(":memory:") as db:
            frame.to_sql("records", db, index=False)
            details.to_sql("details", db, index=False)
            yield SqlRelationalDataProvider("db", entities, [relation], db)


def matches(provider, predicate):
    query = {"op": "query", "root_entity": "records", "select": [{"expr": "id"}], "filters": predicate}
    return sorted(row.data["id"] for row in provider.fetch("find", normalize_relational_selectors(query)).rows)


@pytest.mark.parametrize(("op", "matches_ids"), [("is_null", [1]), ("is_not_null", [2, 3, 4])])
def test_presence_predicate_distinguishes_null_from_empty_and_literal_text(provider, op, matches_ids):
    assert matches(provider, {"field": "value", "op": op}) == matches_ids
    assert matches(provider, {"field": "value", "op": op.upper(), "value": None}) == matches_ids


def test_presence_predicate_preserves_other_bound_parameters(provider):
    predicate = {"type": "logical", "op": "or", "clauses": [
        {"type": "comparison", "field": "id", "op": "=", "value": 2},
        {"type": "comparison", "field": "value", "op": "is_null"},
        {"type": "comparison", "field": "id", "op": "=", "value": 4},
    ]}
    assert matches(provider, predicate) == [1, 2, 4]


def test_null_predicate_does_not_discard_an_operand(provider):
    raw = {"op": "query", "root_entity": "records",
           "filters": {"type": "comparison", "field": "value", "op": "is_null", "value": "x"}}
    with pytest.raises(ValueError):
        provider.fetch("find", normalize_relational_selectors(raw))


def test_direct_provider_can_execute_canonical_unary_filter(provider):
    query = {"op": "query", "root_entity": "records", "select": [{"expr": "id"}],
             "filters": {"field": "value", "op": "IS_NULL", "value": None}}
    assert [row.data["id"] for row in provider.fetch("find", query).rows] == [1]
    query["filters"]["op"] = "="
    del query["filters"]["value"]
    with pytest.raises(ValueError):
        provider.fetch("find", query)


@pytest.mark.parametrize(("op", "expected"), [("is_null", [1, 4]), ("is_not_null", [2, 3, 3])])
def test_left_join_presence_preserves_unmatched_rows_and_multiplicity(provider, op, expected):
    query = {"op": "query", "root_entity": "records", "relations": ["entries"],
             "select": [{"expr": "id"}], "filters": {"entity": "details", "field": "entry_id", "op": op}}
    assert sorted(row.data["id"] for row in provider.fetch("find", normalize_relational_selectors(query)).rows) == expected
