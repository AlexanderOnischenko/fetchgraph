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


@pytest.mark.parametrize("grouped", [False, True], ids=["projection", "grouped"])
@pytest.mark.parametrize("first_key", [100, -(2**53)-3, 2**53], ids=["small", "wide-negative", "wide-positive"])
def test_mixed_numeric_rows_preserve_integer_identity(grouped, first_key):
    keys = [first_key, first_key + 1, first_key + 3]
    amounts = [1.5, 2.5, 3.5]
    frame = pd.DataFrame({"id": keys, "amount": amounts})
    entities = [EntityDescriptor(name="entries", columns=[
        ColumnDescriptor(name="id", type="int"),
        ColumnDescriptor(name="amount", type="float"),
    ])]
    query = {"op": "query", "root_entity": "entries"}
    if grouped:
        query.update(group_by=[{"field": "id"}], aggregations=[{"agg": "sum", "field": "amount", "alias": "amount"}])
    else:
        query.update(select=[{"expr": "id"}, {"expr": "amount"}])
    with sqlite3.connect(":memory:") as con:
        frame.to_sql("entries", con, index=False)
        providers = (
            SqlRelationalDataProvider("sql", entities, [], con),
            PandasRelationalDataProvider("pandas", entities, [], {"entries": frame}),
        )
        for provider in providers:
            rows = provider.fetch("find", query).rows
            assert sorted((int(row.data["id"]), row.data["amount"]) for row in rows) == list(zip(keys, amounts))


@pytest.mark.parametrize("join_type", ["left", "right", "outer"])
def test_outer_join_preserves_wide_integer_values_before_materialization(join_type):
    wide = 2**53 + 1
    entries = pd.DataFrame({"key": [1, 2], "owner": [wide, wide + 2]})
    details = pd.DataFrame({"parent": [1, 3], "id": [wide + 4, wide + 6]})
    frames = {"entries": entries, "details": details}
    entities = [
        EntityDescriptor(name=name, columns=[ColumnDescriptor(name=column, type="int") for column in frame])
        for name, frame in frames.items()
    ]
    relation = RelationDescriptor(
        name="entry_details", from_entity="entries", to_entity="details",
        join=RelationJoin(
            from_entity="entries", from_column="key", to_entity="details", to_column="parent", join_type=join_type,
        ),
    )
    query = {
        "op": "query", "root_entity": "entries", "relations": ["entry_details"],
        "select": [{"expr": "entries.owner"}, {"expr": "entry_details.id"}],
    }
    provider = PandasRelationalDataProvider("pandas", entities, [relation], frames)
    actual = set()
    for row in provider.fetch("find", query).rows:
        owner, detail = row.data.get("owner"), row.related.get("entry_details", {}).get("id")
        actual.add(tuple(None if pd.isna(value) else int(value) for value in (owner, detail)))
    expected = {(wide, wide + 4)}
    if join_type in {"left", "outer"}:
        expected.add((wide + 2, None))
    if join_type in {"right", "outer"}:
        expected.add((None, wide + 6))
    if join_type == "left":
        with sqlite3.connect(":memory:") as con:
            for name, frame in frames.items():
                frame.to_sql(name, con, index=False)
            assert expected == set(con.execute(
                "SELECT e.owner, d.id FROM entries e LEFT JOIN details d ON e.key = d.parent"
            ))
    assert actual == expected
