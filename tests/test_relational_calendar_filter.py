import sqlite3

import pandas as pd
import pytest

from fetchgraph.relational import (
    ColumnDescriptor,
    EntityDescriptor,
    PandasRelationalDataProvider,
    SqlRelationalDataProvider,
)


@pytest.fixture(params=["pandas", "sqlite"])
def provider(request):
    frame = pd.DataFrame({
        "id": [1, 2, 3, 4, 5, 6],
        "day": ["2024-02-29", "2024-03-01", "2024-03-31", "2024-04-01", None, "9999-12-31"],
        "code": ["x", "x", "x", "x", "2024-03", "x"],
    })
    entities = [EntityDescriptor(name="events", columns=[
        ColumnDescriptor(name="id", type="int"),
        ColumnDescriptor(name="day", type="date"),
        ColumnDescriptor(name="code", type="text"),
    ])]
    if request.param == "pandas":
        yield PandasRelationalDataProvider("db", entities, [], {"events": frame})
    else:
        with sqlite3.connect(":memory:") as db:
            frame.to_sql("events", db, index=False)
            yield SqlRelationalDataProvider("db", entities, [], db)


def matching_ids(provider, field, value, *, strict=False):
    result = provider.fetch("events", {
        "op": "query",
        "root_entity": "events",
        "select": [{"expr": "id"}],
        "filters": {"op": "=", "field": field, "value": value},
        "case_sensitivity": strict,
    })
    return sorted(row.data["id"] for row in result.rows)


def test_soft_equality_matches_the_calendar_month_of_a_declared_date(provider):
    assert matching_ids(provider, "events.day", "2024-03") == [2, 3]
    assert matching_ids(provider, "day", "2024-02") == [1]
    assert matching_ids(provider, "day", "9999-12") == [6]


def test_calendar_matching_preserves_strict_dates_and_ordinary_text(provider):
    assert matching_ids(provider, "day", "2024-03", strict=True) == []
    assert matching_ids(provider, "day", "2024-03-01", strict=True) == [2]
    assert matching_ids(provider, "code", "2024-03") == [5]
