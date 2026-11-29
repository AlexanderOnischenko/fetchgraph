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


@pytest.mark.parametrize("spelling", ["012", "+12", "12.0", "12e0", " 12 "])
def test_other_spellings_preserve_backend_strict_comparison(provider, spelling):
    result = provider.fetch("lookup", {
        "op": "query", "root_entity": "records", "case_sensitivity": True,
        "select": [{"expr": "code"}], "filters": {"field": "key", "op": "=", "value": spelling},
    })
    expected = ["012"] if isinstance(provider, SqlRelationalDataProvider) else []
    assert [row.data["code"] for row in result.rows] == expected


@pytest.mark.parametrize(("dtype", "boundary"), [("float64", 2**53), ("Float32", 2**24), ("float16", 2**11)])
def test_float_storage_does_not_round_a_large_integer_predicate(dtype, boundary):
    frame = pd.DataFrame({"key": pd.array([float(boundary), None], dtype=dtype)})
    entity = EntityDescriptor(name="records", columns=[ColumnDescriptor(name="key", type="int")])
    provider = PandasRelationalDataProvider("db", [entity], [], {"records": frame})
    result = provider.fetch("lookup", {
        "op": "query", "root_entity": "records",
        "filters": {"field": "key", "op": "=", "value": str(boundary + 1)},
    })
    assert result.rows == []


@pytest.mark.parametrize("strict", [False, True])
def test_text_storage_preserves_string_lookup_despite_integer_descriptor(strict):
    entity = EntityDescriptor(name="records", columns=[ColumnDescriptor(name="key", type="int")])
    frame = pd.DataFrame({"key": ["12", "112", "unknown"]})
    provider = PandasRelationalDataProvider("db", [entity], [], {"records": frame})
    result = provider.fetch("lookup", {
        "op": "query", "root_entity": "records", "case_sensitivity": strict,
        "filters": {"field": "key", "op": "=", "value": "12"},
    })
    assert [row.data["key"] for row in result.rows] == ["12"]
