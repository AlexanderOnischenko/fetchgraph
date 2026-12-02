import sqlite3

import pandas as pd
import pytest

from fetchgraph.relational import (
    ColumnDescriptor, EntityDescriptor, PandasRelationalDataProvider, SqlRelationalDataProvider,
)


@pytest.mark.parametrize("backend", ["pandas", "sqlite"])
@pytest.mark.parametrize("bad_key", [None, "duplicate", "null"])
@pytest.mark.parametrize("categorical", [False, True])
def test_grouped_primary_key_preserves_dependent_root_projection(backend, bad_key, categorical):
    keys = [1, 2] if bad_key is None else [1, 1] if bad_key == "duplicate" else [1, None]
    frame = pd.DataFrame({"id": keys, "name": ["first", "second"], "amount": [1.5, 2.5]})
    if categorical:
        frame["name"] = pd.Categorical(frame["name"], categories=["first", "second", "unused"])
    entities = [EntityDescriptor(name="entries", columns=[
        ColumnDescriptor(name="id", type="int", role="primary_key"),
        ColumnDescriptor(name="name", type="text"),
        ColumnDescriptor(name="amount", type="float"),
    ])]
    query = {"op": "query", "root_entity": "entries", "group_by": [{"field": "id"}],
             "select": [{"expr": "entries.id"}, {"expr": "name"}, {"expr": "amount"}],
             "aggregations": [{"field": "id", "agg": "count", "alias": "n"}]}
    with sqlite3.connect(":memory:") as db:
        frame.to_sql("entries", db, index=False)
        provider = (PandasRelationalDataProvider("db", entities, [], {"entries": frame})
                    if backend == "pandas" else SqlRelationalDataProvider("db", entities, [], db))
        if bad_key:
            with pytest.raises(ValueError, match="primary key"):
                provider.fetch("group", query)
        else:
            result = provider.fetch("group", query)
            assert [r.data for r in result.rows] == [
                {"id": 1, "name": "first", "amount": 1.5, "n": 1},
                {"id": 2, "name": "second", "amount": 2.5, "n": 1},
            ]
