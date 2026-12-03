import json
import sqlite3

import pytest

pytest.importorskip("jsonschema")
pytest.importorskip("httpx")

from fetchgraph import FetchGraph, RetrievalError
from fetchgraph.retrieval.engine import RetrievalEngine


@pytest.fixture(params=["csv", "sqlite"])
def configured_scope(tmp_path, request):
    kind = request.param
    data = tmp_path / "data"
    data.mkdir()
    (data / "orders.csv").write_text("id,private\n1,secret-one\n2,secret-two\n")
    database = tmp_path / "data.sqlite"
    with sqlite3.connect(database) as db:
        db.execute("CREATE TABLE orders(id INTEGER, private TEXT)")
        db.executemany("INSERT INTO orders VALUES (?, ?)", [(1, "secret-one"), (2, "secret-two")])
        db.execute("CREATE TABLE hidden(secret TEXT)")
        db.execute("INSERT INTO hidden VALUES ('not-declared')")
    schema = tmp_path / "schema.json"
    schema.write_text(json.dumps({"name": "shop", "entities": [{
        "name": "orders", "source": "orders.csv" if kind == "csv" else "orders",
        "columns": [{"name": "id", "type": "int", "pk": True}],
    }], "relations": []}))
    path = tmp_path / "fetchgraph.toml"
    location = f'data_dir = "{data}"' if kind == "csv" else f'database = "{database}"'
    path.write_text(f'''version = 1
[profiles.local]
base_url = "http://127.0.0.1:8080/v1"
model = "scripted"
[sources.shop]
kind = "{kind}"
description = "Declared public fields"
{location}
schema = "{schema}"
inference_profiles = ["local"]
default_profile = "local"
''')
    return path


def model_plan(monkeypatch, selectors):
    async def infer(self, profile, stage, instruction, data):
        assert stage == "plan"
        return json.dumps({"context_plan": [{"provider": "shop", "selectors": selectors}]})

    monkeypatch.setattr(RetrievalEngine, "infer", infer)


@pytest.mark.parametrize("changes", [
    {"select": [{"expr": "private"}]},
    {"root_entity": "hidden", "select": [{"expr": "secret"}]},
    {"filters": {"field": "private", "op": "=", "value": "secret-one"}},
    {"aggregations": [{"field": "id", "agg": "max((select secret from hidden)) --"}]},
    {"aggregations": [{"field": "id * private", "agg": "sum"}]},
    {"filtres": {"field": "id", "op": "=", "value": 1}},
])
def test_public_api_rejects_out_of_scope_plans_before_source_fetch(configured_scope, monkeypatch, changes):
    model_plan(monkeypatch, {"op": "query", "root_entity": "orders", **changes})
    monkeypatch.setattr(RetrievalEngine, "fetch", lambda *args: pytest.fail("Rejected plan reached source fetch"))
    with pytest.raises(RetrievalError) as result:
        FetchGraph(configured_scope).retrieve("Read data")
    assert result.value.code == "INVALID_PLAN"


def test_public_default_projection_omits_physical_extras(configured_scope, monkeypatch):
    model_plan(monkeypatch, {"op": "query", "root_entity": "orders"})
    result = FetchGraph(configured_scope).retrieve("Read public rows")
    assert [item.data["data"] for item in result.evidence] == [{"id": 1}, {"id": 2}]
    assert "secret-one" not in result.model_dump_json()
    assert "secret-two" not in result.model_dump_json()


def test_public_row_count_uses_the_same_contract_as_native_providers(configured_scope, monkeypatch):
    model_plan(monkeypatch, {"op": "query", "root_entity": "orders",
                            "aggregations": [{"field": "*", "agg": "count", "alias": "n"}]})
    result = FetchGraph(configured_scope).retrieve("Count rows")
    assert result.evidence[0].data == {"n": 2}
