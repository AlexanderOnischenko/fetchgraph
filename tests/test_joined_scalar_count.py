import sqlite3

import pandas as pd
import pytest

from fetchgraph.relational import (ColumnDescriptor, EntityDescriptor, PandasRelationalDataProvider,
                                   RelationDescriptor, RelationJoin, SqlRelationalDataProvider)


@pytest.fixture(params=["pandas", "sqlite"])
def provider(request):
    frames = {"audit": pd.DataFrame({"key": [1, 2, 3]}),
              "entry": pd.DataFrame({"owner": [1, 1, 2], "value": [11, 11, None]})}
    entities = [EntityDescriptor(name=name, columns=[ColumnDescriptor(name=k) for k in df.columns])
                for name, df in frames.items()]
    edge = RelationDescriptor(name="entries", from_entity="audit", to_entity="entry",
                              join=RelationJoin(from_entity="audit", from_column="key",
                                                to_entity="entry", to_column="owner"))
    if request.param == "pandas":
        yield PandasRelationalDataProvider("test", entities, [edge], frames)
    else:
        with sqlite3.connect(":memory:") as db:
            for name, frame in frames.items():
                frame.to_sql(name, db, index=False)
            yield SqlRelationalDataProvider("test", entities, [edge], db)


def count(provider, field, **overrides):
    selectors = dict(op="query", root_entity="audit", relations=["entries"],
                     aggregations=[{"agg": "count", "field": field}])
    return provider.fetch("count", selectors | overrides).aggregations


@pytest.mark.parametrize(("field", "expected"), [("value", 2), ("entries.value", 2), ("key", 4)])
def test_count_counts_nonnulls_with_join_multiplicity(provider, field, expected):
    assert count(provider, field)[f"count_{field}"].value == expected


@pytest.mark.parametrize("overrides", [{"relations": []}, {"select": [{"expr": "key"}]}])
def test_unsupported_scope_stays_unresolved(provider, overrides):
    with pytest.raises((KeyError, ValueError, sqlite3.OperationalError)):
        count(provider, "value", **overrides)


def test_grouped_count_resolves_the_same_explicitly_joined_operand(provider):
    result = provider.fetch("count", {
        "op": "query", "root_entity": "audit", "relations": ["entries"],
        "group_by": [{"field": "key"}], "aggregations": [{"agg": "count", "field": "value"}],
    })
    assert {row.data["key"]: row.data["count_value"] for row in result.rows} == {1: 2, 2: 0, 3: 0}


@pytest.mark.parametrize("full", [True, False])
def test_declared_names_determine_binding_despite_extra_physical_columns(full):
    root = EntityDescriptor(name="shelf", columns=[ColumnDescriptor(name="id")])
    if full:
        root.columns.append(ColumnDescriptor(name="Qty"))
    other = EntityDescriptor(name="box", columns=[ColumnDescriptor(name="qty"), ColumnDescriptor(name="shelf_id")])
    edge = RelationDescriptor(name="boxes", from_entity="shelf", to_entity="box",
                              join=RelationJoin(from_entity="shelf", from_column="id",
                                                to_entity="box", to_column="shelf_id"))
    with sqlite3.connect(":memory:") as db:
        db.executescript("""CREATE TABLE shelf(id INTEGER, Qty INTEGER);
            CREATE TABLE box(shelf_id INTEGER,qty INTEGER);
            INSERT INTO shelf VALUES (1,100),(2,200);
            INSERT INTO box VALUES (1,7),(1,NULL);""")
        provider = SqlRelationalDataProvider("test", [root, other], [edge], db)
        def measure(field):
            return count(provider, field, root_entity="shelf", relations=["boxes"])[f"count_{field}"].value
        assert (measure("qty"), measure("boxes.qty")) == (1, 1)
        if full:
            assert measure("Qty") == 3
        else:
            with pytest.raises(ValueError, match="Undeclared column"):
                measure("Qty")
        with pytest.raises(ValueError, match="Undeclared column"):
            measure("rowid")


def test_missing_peer_column_cannot_bind_a_dotted_root_column(provider):
    if not isinstance(provider, PandasRelationalDataProvider):
        pytest.skip("Pandas column materialization")
    provider.frames["audit"]["entries.value"] = [100, 200, 300]
    provider.frames["entry"] = provider.frames["entry"].drop(columns=["value"])
    with pytest.raises(KeyError):
        count(provider, "value")


def test_non_ascii_physical_names_keep_backend_resolution(provider):
    if not isinstance(provider, PandasRelationalDataProvider):
        pytest.skip("Pandas case-sensitive physical names")
    provider.frames["audit"]["ÄQty"] = [100, 200, 300]
    provider.frames["entry"]["Äqty"] = [7, None, None]
    provider.entities[1].columns.append(ColumnDescriptor(name="Äqty"))
    with pytest.raises((KeyError, ValueError)):
        count(provider, "Äqty")
