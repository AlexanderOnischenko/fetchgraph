import sqlite3

import pandas as pd
import pytest

from fetchgraph.relational import (
    ColumnDescriptor, EntityDescriptor, PandasRelationalDataProvider,
    RelationDescriptor, RelationJoin, SqlRelationalDataProvider,
)


@pytest.mark.parametrize(("kind", "expected"), [("inner", 1), ("left", 3), ("right", 3), ("outer", 5)])
def test_equality_join_preserves_unmatched_null_rows(kind, expected):
    frames = {name: pd.DataFrame({"key": pd.array([1, None, None], dtype="Int64"),
                                  "seq": [1, 2, 3]}) for name in ("lhs", "rhs")}
    entities = [EntityDescriptor(name=n, columns=[ColumnDescriptor(name=c) for c in frame])
                for n, frame in frames.items()]
    edge = RelationDescriptor(name="other", from_entity="lhs", to_entity="rhs", join=RelationJoin(
        from_entity="lhs", from_column="key", to_entity="rhs", to_column="key", join_type=kind))
    provider = PandasRelationalDataProvider("p", entities, [edge], frames)
    req = {"op": "query", "root_entity": "lhs", "relations": ["other"],
           "select": [{"expr": "seq"}, {"expr": "other.seq"}]}
    result = provider.fetch("join", req)
    assert len(result.rows) == expected
    assert sum(pd.notna(row.data["seq"]) and pd.notna(row.related["other"]["seq"])
               for row in result.rows) == 1
    if kind in {"left", "inner"} or sqlite3.sqlite_version_info >= (3, 39):
        with sqlite3.connect(":memory:") as db:
            for name, frame in frames.items():
                frame.to_sql(name, db, index=False)
            sql = SqlRelationalDataProvider("sql", entities, [edge], db)
            assert len(sql.fetch("join", req).rows) == expected
