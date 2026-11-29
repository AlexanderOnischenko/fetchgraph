import sqlite3

import pandas as pd
import pytest

from fetchgraph.relational import (
    ColumnDescriptor, EntityDescriptor, PandasRelationalDataProvider, SqlRelationalDataProvider,
)


@pytest.fixture(params=["sqlite", "pandas"])
def provider(request):
    frame = pd.DataFrame({
        "key": pd.array([12, 112, None, -8, 9007199254740993], dtype="Int64"),
        "code": ["012", "112", "none", "neg", "big"],
    })
    entities = [EntityDescriptor(name="records", columns=[
        ColumnDescriptor(name="key", type="integer"), ColumnDescriptor(name="code", type="text")
    ])]
    if request.param == "pandas":
        yield PandasRelationalDataProvider("db", entities, [], {"records": frame})
    else:
        with sqlite3.connect(":memory:") as db:
            frame.to_sql("records", db, index=False)
            yield SqlRelationalDataProvider("db", entities, [], db)


@pytest.mark.parametrize(("field", "value", "expected"), [
    ("key", "12", ["012"]), ("key", 12, ["012"]), ("key", "-8", ["neg"]),
    ("key", "9007199254740993", ["big"]), ("key", "9", []),
    ("code", "012", ["012"]),
])
def test_integer_equality(provider, field, value, expected):
    result = provider.fetch("lookup", {
        "op": "query", "root_entity": "records", "select": [{"expr": "code"}],
        "filters": {"field": field, "op": "=", "value": value},
    })
    assert [row.data["code"] for row in result.rows] == expected


@pytest.mark.parametrize("invalid", ["01", "12x", "9223372036854775808", "1.1"])
def test_invalid_integer_predicate_is_rejected(provider, invalid):
    with pytest.raises(ValueError, match="integer|Integer"):
        provider.fetch("lookup", {"op": "query", "root_entity": "records",
                                  "filters": {"field": "key", "op": "=", "value": invalid}})


def test_float_storage_does_not_round_a_large_integer_predicate():
    frame = pd.DataFrame({"key": [float(2**53), None]})
    entity = EntityDescriptor(name="records", columns=[ColumnDescriptor(name="key", type="int")])
    provider = PandasRelationalDataProvider("db", [entity], [], {"records": frame})
    result = provider.fetch("lookup", {
        "op": "query", "root_entity": "records",
        "filters": {"field": "key", "op": "=", "value": str(2**53 + 1)},
    })
    assert result.rows == []
