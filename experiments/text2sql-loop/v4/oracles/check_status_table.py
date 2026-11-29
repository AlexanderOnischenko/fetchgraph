"""Adjudicate native qa_008 status tables against the immutable registration."""
import argparse
from decimal import Decimal
import json
import logging
from pathlib import Path
import re

from examples.demo_qa.provider_factory import build_provider
from examples.demo_qa.runner import build_agent
from fetchgraph.core.models import Plan
from fetchgraph.relational.schema import build_sql_provider_from_schema
from assess import REGISTERED_SHA, forbid_llm
from register import DATA, DEST, database, sha


def verify(directory):
    assert sha(DEST) == REGISTERED_SHA
    oracle = next(c for c in json.loads(DEST.read_text())["cases"] if c["id"] == "qa_008")
    part = oracle["parts"]["by_status"]
    ref = sorted((s, int(n), Decimal(str(total))) for s, n, total in part["rows"])
    assert len(ref) == len({s for s, _, _ in ref}) == 5
    status = json.loads((directory/"status.json").read_text())
    assert status["id"] == "qa_008" and status["status"] == "unchecked" and not status.get("error")
    plan = Plan.model_validate_json((directory/"plan.json").read_text())
    [spec] = plan.context_plan
    sel = spec.selectors
    assert (sel["root_entity"] == "orders" and sel["group_by"] == [{"field":"status"}]
            and not sel.get("relations") and not sel.get("filters") and not sel.get("semantic_clauses"))
    assert [(a["field"],a["agg"]) for a in sel["aggregations"]] == [("order_id","count"),("order_total","sum")]
    keys = [a.get("alias") or f"{a['agg']}_{a['field']}" for a in sel["aggregations"]]
    panda,schema = build_provider(DATA,DATA/"schema.yaml")
    out = {"case":"qa_008","oracle_sha256":REGISTERED_SHA,"run":directory.parent.parent.name,
           "original_assertion":None,"A1_assertion":None,"original_score_delta":0,
           "hashes":{n:sha(directory/n) for n in ("plan.json","context.json","answer.txt","status.json")}}
    archived = json.loads((directory/"context.json").read_text())
    with database() as db:
        assert ref == [(s,int(n),Decimal(str(total))) for s,n,total in db.execute(part["sql"])]
        for backend,provider in [("pandas",panda),("sqlite",build_sql_provider_from_schema(db,schema))]:
            items = build_agent(forbid_llm,provider).agent._fetch(oracle["question"],plan)
            assert set(items) == {provider.name}
            item = items[provider.name]
            assert backend != "pandas" or archived == {provider.name:item.text}
            rows = sorted((r.data["status"],r.data[keys[0]],Decimal(str(r.data[keys[1]]))) for r in item.raw.rows)
            assert len(rows) == 5 and all((s,n)==(t,m) and abs(v-w)<Decimal("0.00000001") for
                                         (s,n,v),(t,m,w) in zip(rows,ref))
            out[backend] = {"denotation":"correct","unique_statuses":5,"count_matches":5,"revenue_matches":5}
    answer = (directory/"answer.txt").read_text().strip()
    assert answer == status["answer"].strip()
    table = [[c.strip() for c in line.strip().strip("|").split("|")] for line in answer.splitlines()]
    # Check headers, order of columns, delimiter line and full coverage to reject
    # repeated groups, reversed numbers or correct values in surrounding text.
    assert len(table) == 7 and table[0][0].lower() == "статус" and "заказ" in table[0][1].lower()
    assert "выручк" in table[0][2].lower() and all(re.fullmatch(r":?-+:?", c) for c in table[1])
    assert all(len(r) == 3 for r in table)
    result = sorted((s,int(n),Decimal(v)) for s,n,v in table[2:])
    assert result == ref
    out["final"] = {"denotation":"correct","format":"table","unique_statuses":5,"count_matches":5,"revenue_matches":5}
    return out


if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("native_case",type=Path)
    logging.disable(logging.CRITICAL)
    print(json.dumps(verify(p.parse_args().native_case),indent=2))
