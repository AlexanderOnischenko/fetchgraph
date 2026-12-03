import sqlite3

import pandas as pd
import pytest

from fetchgraph.relational import (
    ColumnDescriptor, EntityDescriptor, PandasRelationalDataProvider, RelationDescriptor,
    RelationJoin, SqlRelationalDataProvider,
)


@pytest.mark.parametrize("backend", ["pandas", "sqlite"])
@pytest.mark.parametrize("physical_dotted,declared_dotted", [(False, False), (True, False), (True, True)])
def test_explicit_group_role_may_be_repeated_in_field(backend, physical_dotted, declared_dotted):
    frames = {"ticket": pd.DataFrame({"id": [1, 2, 3], "office_id": [1, 2, 2]}),
              "office": pd.DataFrame({"id": [1, 2], "region": ["east", "west"]})}
    if physical_dotted:
        frames["office"]["issuer.region"] = ["other", "other"]
    entities = [EntityDescriptor(name=name, columns=[ColumnDescriptor(name=field) for field in frame
                                if "." not in field or declared_dotted]) for name, frame in frames.items()]
    edge = RelationDescriptor(name="issuer", from_entity="ticket", to_entity="office",
                              join=RelationJoin(from_entity="ticket", from_column="office_id",
                                                to_entity="office", to_column="id"))
    query = dict(op="query", root_entity="ticket", relations=["issuer"],
                 group_by=[dict(entity="issuer", field="issuer.region")],
                 aggregations=[dict(agg="count", field="id", alias="n")])
    with sqlite3.connect(":memory:") as db:
        for name, frame in frames.items():
            frame.to_sql(name, db, index=False)
        provider = (PandasRelationalDataProvider("demo", entities, [edge], frames) if backend == "pandas"
                    else SqlRelationalDataProvider("demo", entities, [edge], db))
        rows = provider.fetch("count by region", query).rows
        label = "issuer__issuer.region" if declared_dotted else "issuer__region"
        assert {r.data[label]: r.data["n"] for r in rows} == (
            {"other": 3} if declared_dotted else {"east": 1, "west": 2})
        for invalid in ["other.region", "issuer.absent"]:
            query["group_by"] = [dict(entity="issuer", field=invalid)]
            with pytest.raises((KeyError, ValueError, sqlite3.OperationalError)):
                provider.fetch("count by missing group", query)


def test_group_does_not_bind_another_roles_unsuffixed_merge_label():
    frames = {"ticket": pd.DataFrame({"office_id": [1]}),
              "office": pd.DataFrame({"id": [1], "aux__code": ["wrong"]}),
              "depot": pd.DataFrame({"id": [1], "code": ["correct"]})}
    entities = [EntityDescriptor(name=table, columns=[ColumnDescriptor(name=c) for c in frame])
                for table, frame in frames.items()]
    edges = [RelationDescriptor(name=key, from_entity="ticket", to_entity=target,
                                join=RelationJoin(from_entity="ticket", from_column="office_id",
                                                  to_entity=target, to_column="id"))
             for key, target in [("hub", "office"), ("hub__aux", "depot")]]
    provider = PandasRelationalDataProvider("demo", entities, edges, frames)
    with pytest.raises(ValueError, match="Ambiguous materialized join columns"):
        provider.fetch("count", dict(op="query", root_entity="ticket", relations=["hub", "hub__aux"],
                                     group_by=[dict(entity="hub__aux", field="hub__aux.code")]))
