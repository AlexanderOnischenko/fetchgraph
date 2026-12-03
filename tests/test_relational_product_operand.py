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


@pytest.fixture(params=["pandas", "sqlite"])
def provider(request):
    frames = {
        "entry": pd.DataFrame({
            "team": ["a", "a", "b"], "quantity": [2, None, 3],
            "unit_price": [3, 4, None], "code": ["x", "y", "z"], "price_id": [1, 1, 2],
            "literal * value": [100, 200, 300],
        }),
        "prices": pd.DataFrame({"id": [1, 2], "price": [7, 11]}),
    }
    entities = [
        EntityDescriptor(name=name, columns=[
            ColumnDescriptor(name=column, type="text" if column in {"team", "code"} else "float")
            for column in frame
        ])
        for name, frame in frames.items()
    ]
    edge = RelationDescriptor(
        name="pricing", from_entity="entry", to_entity="prices",
        join=RelationJoin(from_entity="entry", from_column="price_id", to_entity="prices", to_column="id"),
    )
    with sqlite3.connect(":memory:") as db:
        for name, frame in frames.items():
            frame.to_sql(name, db, index=False)
        if request.param == "pandas":
            yield PandasRelationalDataProvider("db", entities, [edge], frames)
        else:
            yield SqlRelationalDataProvider("db", entities, [edge], db)


def query(provider, field, **changes):
    return provider.fetch("totals", {
        "op": "query", "root_entity": "entry",
        "aggregations": [{"agg": "sum", "field": field}], **changes,
    })


@pytest.mark.parametrize("field", ["quantity * unit_price", "entry.quantity * entry.unit_price"])
def test_scalar_product_preserves_nulls_and_default_output_names(provider, field):
    assert query(provider, field).aggregations[f"sum_{field}"].value == 6
    missing = query(provider, field, filters={"field": "team", "op": "=", "value": "absent"})
    assert pd.isna(missing.aggregations[f"sum_{field}"].value)


def test_grouped_product_preserves_aliases_and_all_null_groups(provider):
    result = query(provider, "quantity * unit_price", group_by=[{"field": "team"}],
                   aggregations=[{"agg": "sum", "field": "quantity * unit_price", "alias": "revenue"}])
    groups = {row.data["team"]: row.data["revenue"] for row in result.rows}
    assert groups["a"] == 6
    assert pd.isna(groups["b"])


@pytest.mark.parametrize("field", ["literal * value", "entry.literal * value"])
def test_existing_literal_operator_column_has_priority(provider, field):
    assert query(provider, field).aggregations[f"sum_{field}"].value == 600


@pytest.mark.parametrize("field", ["quantity * pricing.price", "entry.quantity * prices.price"])
def test_product_uses_existing_explicit_relation_or_entity_binding(provider, field):
    assert query(provider, field, relations=["pricing"]).aggregations[f"sum_{field}"].value == 47


@pytest.mark.parametrize("field", [
    "quantity + unit_price",
    "quantity * unit_price * quantity",
    "(quantity * unit_price)",
    "quantity * (unit_price)",
    "quantity * unit_price; DROP TABLE entry",
    "quantity * code",
])
def test_unsupported_syntax_and_nonnumeric_products_are_rejected(provider, field):
    with pytest.raises((KeyError, ValueError, sqlite3.OperationalError)):
        query(provider, field)
    assert query(provider, "quantity").aggregations["sum_quantity"].value == 5


def test_integer_multiplication_does_not_wrap_before_aggregation():
    frame = pd.DataFrame({"x": [2**62], "y": [4]})
    entities = [EntityDescriptor(name="entry", columns=[
        ColumnDescriptor(name=column, type="int") for column in frame
    ])]
    with sqlite3.connect(":memory:") as db:
        frame.to_sql("entry", db, index=False)
        for provider in (
            PandasRelationalDataProvider("db", entities, [], {"entry": frame}),
            SqlRelationalDataProvider("db", entities, [], db),
        ):
            assert query(provider, "x * y").aggregations["sum_x * y"].value == 2**64
