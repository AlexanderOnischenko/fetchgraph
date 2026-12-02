import sqlite3

import pandas as pd
import pytest

from fetchgraph.relational import (
    AGGREGATION_OPERATIONS,
    AggregationSpec,
    ColumnDescriptor,
    EntityDescriptor,
    PandasRelationalDataProvider,
    RelationalQuery,
    SqlRelationalDataProvider,
)


@pytest.fixture(params=["pandas", "sqlite"])
def provider(request):
    frame = pd.DataFrame({"id": [2, 2, 3]})
    entities = [EntityDescriptor(name="visible", columns=[ColumnDescriptor(name="id", type="int")])]
    with sqlite3.connect(":memory:") as db:
        frame.to_sql("visible", db, index=False)
        db.execute("CREATE TABLE hidden(secret TEXT)")
        db.execute("INSERT INTO hidden VALUES ('outside-configured-schema')")
        if request.param == "pandas":
            yield PandasRelationalDataProvider("demo", entities, [], {"visible": frame})
        else:
            yield SqlRelationalDataProvider("demo", entities, [], db)


def fetch(provider, operation):
    return provider.fetch("probe", {
        "op": "query", "root_entity": "visible",
        "aggregations": [{"field": "id", "agg": operation, "alias": "n"}],
    })


@pytest.mark.parametrize("operation,expected", [
    ("count", 3), ("count_distinct", 2), ("sum", 7), ("avg", 7 / 3),
    ("min", 2), ("max", 3), ("median", 2),
])
def test_supported_operations_keep_their_results_and_aliases(provider, operation, expected):
    assert fetch(provider, operation).aggregations["n"].value == pytest.approx(expected)


@pytest.mark.parametrize("operation", [
    "max((select secret from hidden)) --",
    "sum(id) FROM visible UNION SELECT secret FROM hidden --",
    "load_extension", "pg_sleep", "sum); DROP TABLE visible; --", "unknown",
])
def test_unsupported_operations_are_rejected_before_backend_execution(provider, monkeypatch, operation):
    def unexpected_execution(request):
        pytest.fail("Invalid aggregate reached backend execution")

    monkeypatch.setattr(provider, "_handle_query", unexpected_execution)
    with pytest.raises(ValueError, match="Unsupported aggregation operation"):
        fetch(provider, operation)


def test_planner_schema_advertises_only_supported_operations():
    agg_schema = RelationalQuery.model_json_schema()["$defs"]["AggregationSpec"]["properties"]["agg"]
    assert set(agg_schema["enum"]) == set(AGGREGATION_OPERATIONS)


def test_operation_name_is_canonicalized_at_the_request_boundary(provider):
    assert fetch(provider, " SUM ").aggregations["n"].value == 7


@pytest.mark.parametrize("operation", [
    "unknown",
    "max((select secret from hidden)) --",
])
def test_backends_refuse_operation_names_that_bypass_model_validation(provider, operation):
    request = RelationalQuery.model_construct(
        root_entity="visible",
        aggregations=[AggregationSpec.model_construct(field="id", agg=operation, alias="n")],
    )
    with pytest.raises(ValueError, match="Unsupported aggregation operation"):
        provider._handle_query(request)
