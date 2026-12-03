import json
import sqlite3

import pandas as pd
import pytest

from fetchgraph.core.context import BaseGraphAgent, ContextPacker
from fetchgraph.relational import (
    AggregationSpec, ColumnDescriptor, EntityDescriptor, PandasRelationalDataProvider, SqlRelationalDataProvider,
    RelationDescriptor, RelationJoin,
)
from fetchgraph.relational.normalize import normalize_relational_selectors


@pytest.fixture(params=["pandas", "sqlite"])
def provider(request):
    frame = pd.DataFrame({"team": ["a"] * 4 + ["b"] * 3, "member": [2, 2, None, 3, None, None, None]})
    entities = [EntityDescriptor(name="entry", columns=[ColumnDescriptor(name=col) for col in frame])]
    if request.param == "pandas":
        yield PandasRelationalDataProvider("events", entities, [], {"entry": frame})
    else:
        with sqlite3.connect(":memory:") as db:
            frame.to_sql("entry", db, index=False)
            yield SqlRelationalDataProvider("events", entities, [], db)


def fetch(provider, *aggregations, **changes):
    request = {"op": "query", "root_entity": "entry", "aggregations": list(aggregations), **changes}
    return provider.fetch("membership", normalize_relational_selectors(request))


def test_distinct_count_counts_values_and_preserves_multiple_outputs(provider):
    rows = fetch(provider,
                 {"field": "member", "agg": "count", "alias": "visits", "is_distinct": False},
                 {"field": "member", "agg": "count", "alias": "people", "is_distinct": True},
                 {"field": "member", "agg": "count_distinct", "alias": "canonical"},
                 group_by=[{"field": "team"}]).rows
    assert {r.data["team"]: (r.data["visits"], r.data["people"], r.data["canonical"]) for r in rows} == {
        "a": (3, 2, 2), "b": (0, 0, 0),
    }


def test_scalar_count_keeps_implicit_output_name_and_empty_result(provider):
    agg = {"field": "entry.member", "agg": "count", "is_distinct": True}
    assert fetch(provider, agg).aggregations["count_entry.member"].value == 2
    assert fetch(provider, agg, filters={"field": "team", "op": "=", "value": "absent"}).aggregations[
        "count_entry.member"].value == 0


@pytest.mark.parametrize(("spec", "output"), [
    ({"field": "member", "agg": "count", "is_distinct": True, "alias": "people"}, "people"),
    ("COUNT(DISTINCT member)", "count_distinct_member"),
    ({"field": " count( DiStInCt entry.member ) ", "alias": "people"}, "people"),
], ids=["modifier", "expression", "qualified-expression-with-alias"])
def test_agent_executes_explicit_distinct_from_a_json_plan(provider, spec, output):
    selectors = {
        "op": "query",
        "root_entity": "entry",
        "aggregations": [spec],
    }
    plan_text = json.dumps({"context_plan": [{"provider": provider.name, "selectors": selectors}]})
    agent = BaseGraphAgent(
        llm_plan=lambda *_: plan_text,
        llm_synth=lambda *_: "",
        domain_parser=lambda raw: raw,
        saver=lambda *_: None,
        providers={provider.name: provider},
        verifiers=[],
        packer=ContextPacker(2000, lambda text: text),
    )
    plan = agent._plan("Count unique members")
    context = agent._fetch("Count unique members", plan)
    assert context[provider.name].raw.aggregations[output].value == 2


def test_distinct_expression_normalization_requires_one_column_and_preserves_literal_fields():
    forms = [
        "COUNT(member)",
        "COUNT(DISTINCT member, team)",
        "SUM(DISTINCT member)",
        {"agg": "count", "field": "DISTINCT member"},
    ]
    selectors = {"op": "query", "root_entity": "entry", "aggregations": forms}
    measures = normalize_relational_selectors(selectors)["aggregations"]
    assert [(m["agg"], m["field"]) for m in measures] == [
        ("count", "member"),
        ("count", "DISTINCT member, team"),
        ("sum", "DISTINCT member"),
        ("count", "DISTINCT member"),
    ]


@pytest.mark.parametrize("modifier", ["false", "true", 0, 1, None, {}])
def test_modifier_must_be_an_actual_boolean(provider, modifier):
    with pytest.raises(ValueError):
        fetch(provider, {"agg": "count", "field": "member", "is_distinct": modifier})


@pytest.mark.parametrize("invalid", [
    {"agg": "sum", "field": "member", "is_distinct": True},
    {"agg": "count_distinct", "field": "member", "is_distinct": False},
    {"agg": "count", "field": "member", "is_distinct": True, "distinct": False},
    {"agg": "count", "is_distinct": True},
    {"agg": "count", "field": "member", "alias": [], "is_distinct": True},
])
def test_unsupported_or_contradictory_modifiers_fail(provider, invalid):
    with pytest.raises(ValueError):
        fetch(provider, invalid)


def test_typed_and_wire_specs_share_the_same_operation():
    spec = AggregationSpec.model_validate({"field": "member", "agg": "count", "is_distinct": True})
    assert spec.model_dump() == {"field": "member", "agg": "count_distinct", "alias": "count_member"}
    canonical = {"field": "member", "agg": "count_distinct", "alias": None}
    assert AggregationSpec.model_validate({**canonical, "is_distinct": True}).model_dump() == canonical


def test_count_and_distinct_need_distinct_output_names(provider):
    ordinary = {"agg": "count", "field": "member"}
    with pytest.raises(ValueError, match="separate output name"):
        fetch(provider, ordinary, {**ordinary, "is_distinct": True})
    with pytest.raises(ValueError, match="separate output name"):
        fetch(provider, {"agg": "count_distinct", "field": "member", "alias": "count_member"}, ordinary)


def test_sum_preserves_missing_inputs_and_real_zero(provider):
    measures = [{"field": "member", "agg": "sum", "alias": "total"}]
    result = fetch(provider, *measures, group_by=[{"field": "team"}])
    values = {row.data["team"]: row.data["total"] for row in result.rows}
    assert values["a"] == 7
    assert pd.isna(values["b"])
    for team in ("b", "absent"):
        result = fetch(provider, *measures, filters={"field": "team", "op": "=", "value": team})
        assert pd.isna(result.aggregations["total"].value)


def test_unique_aggregate_alias_filters_groups_before_pagination(provider):
    groups = [{"field": "team"}]
    measure = {"field": "member", "agg": "count", "alias": "people"}
    predicate = {"field": "people", "op": ">", "value": 1}
    result = fetch(provider, measure, group_by=groups, filters=predicate, limit=1)
    assert [(row.data["team"], row.data["people"]) for row in result.rows] == [("a", 3)]
    assert fetch(provider, measure, group_by=groups, filters=predicate, offset=1).rows == []
    # A physical field with the same name keeps its row-level meaning.
    result = fetch(provider, {**measure, "alias": "member"}, group_by=groups,
                   filters={"field": "member", "op": ">", "value": 2})
    assert [(row.data["team"], row.data["member"]) for row in result.rows] == [("a", 1)]


def test_ambiguous_aggregate_alias_filter_is_rejected(provider):
    with pytest.raises(ValueError, match="unique output"):
        fetch(provider, {"field": "member", "agg": "count", "alias": "people"},
              {"field": "member", "agg": "sum", "alias": "people"},
              group_by=[{"field": "team"}], filters={"field": "people", "op": ">", "value": 1})


def test_aggregate_filter_does_not_infer_a_numeric_operand(provider):
    with pytest.raises((KeyError, ValueError, sqlite3.OperationalError)):
        fetch(provider, {"field": "member", "agg": "count", "alias": "people"},
              group_by=[{"field": "team"}], filters={"field": "people", "op": "=", "value": "3"})


def test_matched_group_metadata_is_before_paging_and_never_infers_zero(provider):
    measure = {"field": "member", "agg": "count", "alias": "people"}
    query = {"group_by": [{"field": "team"}], "filters": {"field": "people", "op": ">=", "value": 0}}
    first = fetch(provider, measure, **query, limit=1)
    last = fetch(provider, measure, **query, limit=1, offset=1)
    assert len(first.rows) == len(last.rows) == 1
    assert first.meta["matched_groups"] == last.meta["matched_groups"] == 2
    assert "Matched groups before pagination = 2" in provider.serialize(first)
    full = fetch(provider, measure, **query, limit=None)
    assert "Matched groups before pagination" not in provider.serialize(full)
    for limit, offset in [(0, 0), (1, 99)]:
        empty = fetch(provider, measure, **query, limit=limit, offset=offset)
        assert empty.rows == []
        assert empty.meta.get("matched_groups") in (None, 2)


def test_aggregate_alias_is_not_shadowed_by_a_joined_physical_column():
    frames = {
        "entry": pd.DataFrame({"team": ["a"] * 3, "member": [1, 2, 3], "team_id": [1] * 3}),
        "detail": pd.DataFrame({"id": [1], "people": [0]}),
    }
    entities = [
        EntityDescriptor(name=name, columns=[ColumnDescriptor(name=column) for column in frame])
        for name, frame in frames.items()
    ]
    relation = RelationDescriptor(
        name="details", from_entity="entry", to_entity="detail",
        join=RelationJoin(from_entity="entry", from_column="team_id", to_entity="detail", to_column="id"),
    )
    query = {
        "op": "query", "root_entity": "entry", "relations": ["details"],
        "group_by": [{"field": "team"}],
        "aggregations": [{"field": "member", "agg": "count", "alias": "people"}],
        "filters": {"field": "people", "op": ">", "value": 1},
    }
    with sqlite3.connect(":memory:") as db:
        for name, frame in frames.items():
            frame.to_sql(name, db, index=False)
        expected = db.execute(
            "SELECT e.team, COUNT(e.member) FROM entry e LEFT JOIN detail d ON e.team_id=d.id "
            "GROUP BY e.team HAVING COUNT(e.member)>1"
        ).fetchall()
        assert expected == [("a", 3)]
        for provider in (
            PandasRelationalDataProvider("db", entities, [relation], frames),
            SqlRelationalDataProvider("db", entities, [relation], db),
        ):
            assert [(row.data["team"], row.data["people"]) for row in provider.fetch("count", query).rows] == expected
