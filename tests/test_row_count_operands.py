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
    """Nullable keys and an unmatched peer distinguish row count from COUNT(field)."""
    frames = {
        "asset": pd.DataFrame(
            {"key": [1, 2, 3], "kind": ["A", "A", None], "v": [None, 7, None]}
        ),
        "tag": pd.DataFrame({"asset_id": [1, 1, 2], "tag": [None, "x", None]}),
        "legacy": pd.DataFrame({"k": ["a", "a"], "1": [None, 7], "*": [8, None]}),
    }
    # Omit the literal columns from legacy's descriptor; the database remains authoritative.
    desc = [
        EntityDescriptor(
            name=name,
            columns=[ColumnDescriptor(name=c) for c in frame if c not in {"*", "1"}],
        )
        for name, frame in frames.items()
    ]
    relation = RelationDescriptor(
        name="asset_tags",
        from_entity="asset",
        to_entity="tag",
        join=RelationJoin(
            from_entity="asset",
            from_column="key",
            to_entity="tag",
            to_column="asset_id",
        ),
    )
    with sqlite3.connect(":memory:") as db:
        for name, frame in frames.items():
            frame.to_sql(name, db, index=False)
        if request.param == "pandas":
            yield PandasRelationalDataProvider("probe", desc, [relation], frames)
        else:
            yield SqlRelationalDataProvider("probe", desc, [relation], db)


def query(provider, field, **kwargs):
    selectors = {
        "op": "query",
        "root_entity": "asset",
        "aggregations": [{"agg": "count", "field": field, "alias": "n"}],
        **kwargs,
    }
    return provider.fetch("count", selectors)


@pytest.mark.parametrize("field", ["*", "1"])
def test_row_count_uses_filtered_join_grain_including_nulls(provider, field):
    filters = {"type": "comparison", "field": "key", "op": ">", "value": 1}
    assert query(provider, field, relations=["asset_tags"]).aggregations["n"].value == 4
    assert (
        query(provider, field, relations=["asset_tags"], filters=filters)
        .aggregations["n"]
        .value
        == 2
    )
    assert (
        query(provider, field, filters={**filters, "value": 9}).aggregations["n"].value
        == 0
    )
    aggs = [
        {"agg": "count", "field": field, "alias": "rows"},
        {"agg": "count", "field": "v", "alias": "values"},
    ]
    grouped = query(
        provider,
        field,
        relations=["asset_tags"],
        group_by=[{"field": "kind"}],
        aggregations=aggs,
    )
    assert {
        None if pd.isna(r.data["kind"]) else r.data["kind"]: (
            r.data["rows"],
            r.data["values"],
        )
        for r in grouped.rows
    } == {None: (1, 0), "A": (3, 1)}


@pytest.mark.parametrize("field", ["*", "1"])
def test_count_preserves_literal_root_column(provider, field):
    assert query(provider, field, root_entity="legacy").aggregations["n"].value == 1
    grouped = query(provider, field, root_entity="legacy", group_by=[{"field": "k"}])
    assert grouped.rows[0].data["n"] == 1


@pytest.mark.parametrize(
    "agg,field",
    [("sum", "*"), ("count_distinct", "1"), ("count", "asset.*"), ("count", "1+0")],
)
def test_count_shorthand_requires_exact_unqualified_operand(provider, agg, field):
    with pytest.raises((KeyError, ValueError, sqlite3.OperationalError)):
        query(provider, field, aggregations=[{"agg": agg, "field": field}])
