import sqlite3

import pandas as pd
import pytest

from fetchgraph.relational import (
    ColumnDescriptor, EntityDescriptor, PandasRelationalDataProvider,
    RelationDescriptor, RelationJoin, SqlRelationalDataProvider,
)


@pytest.fixture(params=["pandas", "sqlite"])
def provider(request):
    frames = {
        "entry": pd.DataFrame({
            "id": [1, 2], "join_id": [10, 20], "x": [2, 3], "cost": [5, 7],
            "private": [900, 901], "metric": [999, 999], "*": [None, 9], "1": [None, 9],
        }),
        "peer": pd.DataFrame({"id": [10, 20], "public": ["p", "q"], "quantity": [7, 8], "secret": [800, 801]}),
        "hidden": pd.DataFrame({"secret": [700]}),
    }
    entities = [
        EntityDescriptor(name="entry", columns=[ColumnDescriptor(name=f, type="int") for f in ["id", "join_id", "x", "cost"]]),
        EntityDescriptor(name="peer", columns=[ColumnDescriptor(name=f) for f in ["id", "public", "quantity"]]),
    ]
    relation = RelationDescriptor(name="r", from_entity="entry", to_entity="peer", join=RelationJoin(
        from_entity="entry", from_column="join_id", to_entity="peer", to_column="id",
    ))
    with sqlite3.connect(":memory:") as db:
        for name, frame in frames.items():
            frame.to_sql(name, db, index=False)
        if request.param == "pandas":
            yield PandasRelationalDataProvider("demo", entities, [relation], frames)
        else:
            yield SqlRelationalDataProvider("demo", entities, [relation], db)


def fetch(provider, **changes):
    return provider.fetch("probe", {"op": "query", "root_entity": "entry", **changes})


@pytest.mark.parametrize("changes", [
    {"root_entity": "hidden", "select": [{"expr": "secret"}]},
    {"select": [{"expr": "private"}]},
    {"select": [{"expr": "entry.private", "alias": "x"}]},
    {"relations": ["r"], "select": [{"expr": "r.secret"}]},
    {"relations": ["r"], "select": [{"expr": "peer.secret"}]},
    {"aggregations": [{"field": "private", "agg": "sum"}]},
    {"aggregations": [{"field": "x * private", "agg": "sum"}]},
    {"group_by": [{"field": "private"}]},
    {"group_by": [{"entity": "entry", "field": "entry.private"}]},
    {"filters": {"field": "private", "op": "=", "value": 900}},
    {"filters": {"op": "and", "clauses": [{"field": "private", "op": ">", "value": 0}]}},
    {"relations": ["r"], "filters": {"entity": "r", "field": "secret", "op": "=", "value": 800}},
    {"semantic_clauses": [{"entity": "entry", "fields": ["private"], "query": "example"}]},
    {"aggregations": [{"field": "entry.*", "agg": "count"}]},
    {"aggregations": [{"field": "*", "agg": "count_distinct"}]},
    {"filtres": {"field": "x", "op": "=", "value": 2}},
    {"select": [{"expr": "id", "raw_sql": "SELECT secret FROM hidden"}]},
    {"filters": {"field": "x", "op": "=", "value": 2, "tenant_id": 42}},
    {"filters": {"field": "id", "op": "in", "value": {"query": "SELECT id FROM hidden"}}},
    {"filters": {"field": "id", "op": "= 1 OR 1=1 --", "value": 0}},
    {"order_by": [{"field": "private"}]},
])
def test_undeclared_inputs_are_rejected_before_backend_work(provider, monkeypatch, changes):
    def unexpected(request):
        pytest.fail("Undeclared input reached the backend")

    monkeypatch.setattr(provider, "_handle_query", unexpected)
    with pytest.raises(ValueError):
        fetch(provider, **changes)


def test_default_projection_contains_only_declared_root_and_joined_columns(provider):
    rows = fetch(provider, relations=["r"]).rows
    assert len(rows) == 2
    for row in rows:
        assert set(row.data) == {"id", "join_id", "x", "cost"}
        for related in row.related.values():
            assert set(related) <= {"id", "public", "quantity"}


@pytest.mark.parametrize("changes", [
    {"root_entity": "hidden", "select": [{"expr": "secret"}]},
    {"aggregations": [{"field": "id", "agg": "max((select secret from hidden)) --"}]},
    {"filters": {"field": "private", "op": "=", "value": 900}},
    {"aggregations": [{"field": "x", "agg": "sum"}, {"unknown": "private"}]},
    {"aggregations": ["sum(x)", "unrecognized(private)"]},
    {"group_by": [{"field": "id"}, 42]},
    {"group_by": 42},
    {"filters": {"field": "x", "op": "=", "value": 2, "tenant_id": 42}},
    {"order_by": [{"field": "x"}]},
    {"select": [{"expr": "id"}], "filters": {"field": "x", "op": "min", "value": None}},
    {"select": [{"expr": "id"}], "filters": {"field": "x", "op": "max", "value": None}},
    {"filters": {"type": "logical", "op": "or", "clauses": [
        [{"field": "x", "op": "=", "value": 2}, {"field": "x", "op": "=", "value": 3}],
        {"field": "x", "op": "=", "value": 99},
    ]}},
])
def test_normalized_plan_still_must_pass_provider_admission(provider, monkeypatch, changes):
    from fetchgraph.core.models import Plan
    from fetchgraph.planning.normalize.plan_normalizer import PlanNormalizer

    selectors = {"op": "query", "root_entity": "entry", **changes}
    plan = Plan.model_validate({"required_context": ["demo"], "context_plan": [
        {"provider": "demo", "selectors": selectors},
    ]})
    normalized = PlanNormalizer.from_providers({"demo": provider}).normalize(plan)
    monkeypatch.setattr(provider, "_handle_query", lambda request: pytest.fail("Normalized unsafe input reached backend"))
    with pytest.raises(ValueError):
        provider.fetch("probe", normalized.context_plan[0].selectors)


def test_composite_admission_cannot_bypass_the_child_schema(provider, monkeypatch):
    from fetchgraph.relational import CompositeRelationalProvider

    composite = CompositeRelationalProvider("all", {"demo": provider})
    monkeypatch.setattr(provider, "fetch", lambda *args, **kwargs: pytest.fail("Invalid query reached child"))
    with pytest.raises(ValueError, match="Undeclared column"):
        fetch(composite, select=[{"expr": "private"}])


def test_values_and_output_labels_are_data_not_sql(provider):
    assert fetch(provider, filters={"field": "x", "op": "=", "value": "0 OR 1=1 --"}).rows == []
    label = 'n" FROM hidden --'
    result = fetch(provider, aggregations=[{"field": "x", "agg": "sum", "alias": label}])
    assert result.aggregations[label].value == 5


def test_materialized_role_collision_never_returns_root_data_as_a_peer_field(provider):
    provider.entities[0].columns.append(ColumnDescriptor(name="r__public"))
    if isinstance(provider, PandasRelationalDataProvider):
        provider.frames["entry"]["r__public"] = ["wrong-root-value", "wrong-root-value"]
        with pytest.raises(ValueError, match="Ambiguous materialized"):
            fetch(provider, relations=["r"], select=[{"expr": "r.public"}])
    else:
        provider.connection.execute('ALTER TABLE entry ADD COLUMN "r__public" TEXT DEFAULT \'wrong-root-value\'')
        rows = fetch(provider, relations=["r"], select=[{"expr": "r.public"}]).rows
        assert [row.related["r"]["public"] for row in rows] == ["p", "q"]


@pytest.mark.parametrize("operand", ["*", "1"])
def test_undeclared_literal_columns_cannot_change_row_count_semantics(provider, operand):
    result = fetch(provider, aggregations=[{"field": operand, "agg": "count", "alias": "n"}])
    assert result.aggregations["n"].value == 2


def test_undeclared_physical_column_cannot_shadow_generated_aggregate_output(provider):
    result = fetch(provider, group_by=[{"field": "id"}],
                   aggregations=[{"field": "*", "agg": "count", "alias": "metric"}],
                   filters={"field": "metric", "op": ">", "value": 1})
    assert result.rows == []
    summary = fetch(provider, select=[{"expr": "private"}],
                    aggregations=[{"field": "x", "agg": "sum", "alias": "private"}])
    assert summary.aggregations["private"].value == 5


def test_declared_qualified_literal_wins_without_reading_its_apparent_product_factors(provider):
    name = "x * peer.secret"
    provider.entities[0].columns.append(ColumnDescriptor(name=name, type="int"))
    if isinstance(provider, PandasRelationalDataProvider):
        provider.frames["entry"][name] = [11, 12]
    else:
        provider.connection.execute(f'ALTER TABLE entry ADD COLUMN "{name}" INTEGER')
        provider.connection.execute(f'UPDATE entry SET "{name}" = id + 10')
    result = fetch(provider, aggregations=[{"field": f"entry.{name}", "agg": "sum", "alias": "n"}])
    assert result.aggregations["n"].value == 23


def test_join_keys_must_be_declared_even_if_physically_present(provider, monkeypatch):
    provider.entities[0].columns = [c for c in provider.entities[0].columns if c.name != "join_id"]
    monkeypatch.setattr(provider, "_handle_query", lambda request: pytest.fail("Join reached backend"))
    with pytest.raises(ValueError, match="join keys must be declared"):
        fetch(provider, relations=["r"])


def test_semantic_only_checks_declared_entity_and_fields_before_backend(provider, monkeypatch):
    monkeypatch.setattr(provider, "_handle_semantic_only", lambda request: pytest.fail("Search reached backend"))
    for entity, fields in [("hidden", []), ("entry", ["private"])]:
        with pytest.raises(ValueError):
            provider.fetch("probe", {"op": "semantic_only", "entity": entity, "fields": fields, "query": "example"})


def test_semantic_default_uses_only_explicitly_declared_semantic_columns(provider):
    calls = []

    class Backend:
        def search(self, entity, fields, query, top_k):
            calls.append((entity, fields))
            return []

    provider.semantic_backend = Backend()
    with pytest.raises(ValueError, match="explicit declared fields"):
        provider.fetch("probe", {"op": "semantic_only", "entity": "entry", "query": "example"})
    assert calls == []
    provider.entities[0].columns[2].semantic = True  # x
    provider.fetch("probe", {"op": "semantic_only", "entity": "entry", "query": "example"})
    assert calls == [("entry", ["x"])]
    provider.primary_keys["entry"] = "private"
    with pytest.raises(ValueError, match="primary key must be a declared column"):
        fetch(provider, semantic_clauses=[{"entity": "entry", "fields": ["x"], "query": "example"}])
    assert len(calls) == 1


def test_sqlite_views_and_folded_physical_names_still_require_declared_selectors():
    with sqlite3.connect(":memory:") as db:
        db.execute("CREATE TABLE source(VALUE INTEGER, private INTEGER)")
        db.execute("INSERT INTO source VALUES (5, 99)")
        db.execute("CREATE VIEW view_source AS SELECT * FROM source")
        provider = SqlRelationalDataProvider("demo", [EntityDescriptor(
            name="entry", columns=[ColumnDescriptor(name="Value", type="int")],
        )], [], db, table_names={"entry": "view_source"})
        assert fetch(provider, select=[{"expr": "Value"}]).rows[0].data == {"Value": 5}
        for field in ["private", "VALUE", "rowid"]:
            with pytest.raises(ValueError, match="Undeclared column"):
                fetch(provider, select=[{"expr": field}])


def test_generic_dbapi_uses_the_same_declared_aggregate_bindings():
    with sqlite3.connect(":memory:") as db:
        db.execute('CREATE TABLE entry (id INTEGER, x INTEGER, "*" INTEGER, "x * x" INTEGER, metric INTEGER)')
        db.execute('INSERT INTO entry VALUES (1, 2, NULL, 100, 999)')

        class Connection:
            def cursor(self):
                return db.cursor()

        entity = EntityDescriptor(name="entry", columns=[
            ColumnDescriptor(name=field, type="int") for field in ("id", "x")
        ])
        provider = SqlRelationalDataProvider("demo", [entity], [], Connection())
        assert fetch(provider, aggregations=[{"field": "*", "agg": "count", "alias": "n"}]).aggregations["n"].value == 1
        assert fetch(provider, aggregations=[{"field": "x * x", "agg": "sum", "alias": "n"}]).aggregations["n"].value == 4
        result = fetch(provider, group_by=[{"field": "id"}],
                       aggregations=[{"field": "*", "agg": "count", "alias": "metric"}],
                       filters={"field": "metric", "op": ">", "value": 1})
        assert result.rows == []


def test_redundant_aggregate_projection_uses_the_existing_measure(provider):
    result = fetch(provider, select=[{"expr": "SUM(entry.x)", "alias": "display_total"}],
                   aggregations=[{"field": "x", "agg": "sum", "alias": "n"}])
    assert result.aggregations["n"].value == 5


@pytest.mark.parametrize("expression,operand", [
    ("MAX(x)", "x"),
    ("SUM(private)", "x"),
    ("SUM(private)", "private"),
    ("SUM(x) + 1", "x"),
])
def test_aggregate_projection_cannot_change_the_measure_or_bypass_column_admission(
    provider, expression, operand
):
    with pytest.raises(ValueError, match="Undeclared column"):
        fetch(provider, select=[{"expr": expression}],
              aggregations=[{"field": operand, "agg": "sum"}])
