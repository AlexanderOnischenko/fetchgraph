"""Offline group qualifier checks with fresh synthetic identifiers and actual qa_012 plan."""
import argparse
import hashlib
import json
import logging
from pathlib import Path
import sqlite3

import pandas as pd

from examples.demo_qa.provider_factory import build_provider
from examples.demo_qa.runner import build_agent
from fetchgraph.core.models import Plan
from fetchgraph.relational import (ColumnDescriptor, EntityDescriptor, PandasRelationalDataProvider,
                                  RelationDescriptor, RelationJoin, SqlRelationalDataProvider)
from fetchgraph.relational.schema import build_sql_provider_from_schema
from register import DATA, database, sha


def forbid(*args, **kwargs):
    raise AssertionError("model access prohibited")


def row_pairs(result):
    rows = [dict(r.data) for r in result.rows]
    assert all(len(r) == 2 for r in rows)
    return sorted([list(r.values()) for r in rows])


def retail(path):
    plan = Plan.model_validate_json(path.read_bytes())
    pandas, schema = build_provider(DATA, DATA/"schema.yaml")
    sql = """SELECT c.city,COUNT(DISTINCT o.customer_id) FROM orders AS o
             JOIN customers AS c ON c.customer_id=o.customer_id GROUP BY c.city ORDER BY c.city"""
    question = "Сколько уникальных клиентов (distinct customer_id) сделали заказы в каждом городе?"
    with database() as db:
        reference = [list(r) for r in db.execute(sql)]
        out = {"plan_sha256":sha(path), "reference_sql":" ".join(sql.split()), "reference_rows":reference}
        for name, provider in [("pandas",pandas),("sqlite",build_sql_provider_from_schema(db,schema))]:
            try:
                item = build_agent(forbid,provider).agent._fetch(question,plan)[provider.name]
                rows = row_pairs(item.raw)
                out[name] = {"rows":len(rows), "all_city_counts_match":rows==reference,
                             "context_sha256":hashlib.sha256(item.text.encode()).hexdigest()}
            except (ValueError,KeyError,sqlite3.Error) as exc:
                out[name] = {"error_type":type(exc).__name__}
        return out


def edge(name, join_col, peer):
    return RelationDescriptor(name=name, from_entity="shipment", to_entity=peer,
        join=RelationJoin(from_entity="shipment",from_column=join_col,to_entity=peer,to_column="id"))


def exercise(name, root, peers, edges, use, entity, field, expected, hidden=()):
    tables = {"shipment":pd.DataFrame(root),**{name:pd.DataFrame(data) for name,data in peers.items()}}
    descriptors = [EntityDescriptor(name=table,columns=[ColumnDescriptor(name=c) for c in frame if (table,c) not in hidden])
                   for table,frame in tables.items()]
    selector = {"op":"query","root_entity":"shipment","relations":use,"group_by":[{"entity":entity,"field":field}],
                "aggregations":[{"field":"id","agg":"count","alias":"n"}]}
    out = {"witness":name}
    with sqlite3.connect(":memory:") as db:
        for table,frame in tables.items():
            frame.to_sql(table,db,index=False)
        providers = {"pandas":PandasRelationalDataProvider("demo",descriptors,edges,tables),
                     "sqlite":SqlRelationalDataProvider("demo",descriptors,edges,db)}
        for backend, provider in providers.items():
            try:
                pairs = row_pairs(provider.fetch("independent group check", selector))
                out[backend] = {"result":"expected" if pairs==expected else "wrong", "rows":pairs}
            except (ValueError,KeyError,sqlite3.Error) as exc:
                out[backend] = {"result":"rejected","exception":type(exc).__name__}
    return out


def synthetic():
    root = {"id":[1,2,3],"src":[1,1,2],"dst":[2,2,1]}
    peer = {"id":[1,2],"district":["A","B"]}
    edges = [edge("origin","src","port"),edge("dest","dst","port")]
    result = []
    def check(name, r, p, used, entity, field, exp, hidden=()):
        result.append(exercise(name,r,{"port":p},edges,used,entity,field,exp,hidden))
    a,b = [["A",2],["B",1]],[["A",1],["B",2]]
    check("unique entity name",root,peer,["origin"],"port","port.district",a)
    check("explicit repeated-alias origin",root,peer,["dest","origin"],"origin","origin.district",a)
    check("explicit repeated-alias destination",root,peer,["dest","origin"],"dest","dest.district",b)
    check("ambiguous peer",root,peer,["dest","origin"],"port","port.district",None)
    check("missing explicit join with physical root impersonator",
          {**root,"origin__district":["BAD"]*3},peer,[],"origin","origin.district",None)
    check("undeclared short column",root,peer,["dest"],"dest","dest.district",b,[("port","district")])
    check("undeclared literal dotted column",root,{**peer,"dest.district":["literal"]*2},["dest"],
          "dest","dest.district",[["literal",3]],[("port","dest.district")])
    check("undeclared literal dotted root",{**root,"shipment.district":["literal"]*3,"district":["BAD"]*3},
          peer,[],"shipment","shipment.district",[["literal",3]],[("shipment","shipment.district")])
    check("root alias materialized collision",{**root,"dest__district":["BAD"]*3},peer,["dest"],
          "dest","dest.district",b)
    check("missing root short column with root-prefixed physical column",
          {**root,"shipment__district":["BAD"]*3},peer,[],"shipment","shipment.district",None)
    # Both peer columns materialize under the same pandas label. Relation names
    # containing double underscores are valid in the native schema.
    edges2 = [edge("hub","src","port"),edge("hub__aux","dst","depot")]
    details = {"port":{"id":[1,2],"aux__district":["WRONG-1","WRONG-2"]},"depot":peer}
    result.append(exercise("two joined roles collide on materialized name",root,details,edges2,["hub","hub__aux"],
                           "hub__aux","hub__aux.district",b))
    return result


if __name__ == "__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("plan",type=Path)
    args=ap.parse_args()
    logging.disable(logging.CRITICAL)
    print(json.dumps({"qa_012":retail(args.plan),"synthetic":synthetic()},indent=2))
