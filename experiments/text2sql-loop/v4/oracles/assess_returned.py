"""Verify six historical unasserted answers on their frozen SQL requirements, without inference."""
import argparse
from collections import Counter
from decimal import Decimal
import json
import logging
from pathlib import Path
import re

from examples.demo_qa.provider_factory import build_provider
from examples.demo_qa.runner import build_agent
from fetchgraph.core.models import Plan
from fetchgraph.relational.schema import build_sql_provider_from_schema
from register import DATA, database, sha
from register_returned import freeze

ORACLE = Path(__file__).with_name("returned-registration.json")
ORACLE_SHA = "ecd099b9d751d76930dade33908886f09778e4a25b1ad01a5b0848578df9605a"
FIRST = {
    "qa_001":"Planner counts orders at joined line grain and requests scalar aggregates beside row projections. Aggregation returns spend but discards profile, latest order and purchase details.",
    "qa_005":"Planner requests grouped units with LIMIT 10 and no descending order. Both backends return ten groups before synthesis. Sorting those ten cannot recover the other nine leaders.",
    "qa_017":"Planner fetches all customer lines without order ID, order total or selection of the most expensive order. The context contains four extra lines and cannot assign lines back to orders.",
    "qa_019":None, "qa_020":None, "qa_021":None,
}


def as_money(v):
    return Decimal(str(v)).quantize(Decimal(".01"))


def equivalent(v,w,tolerance):
    return abs(Decimal(str(v))-Decimal(str(w))) <= Decimal(tolerance)


def forbidden(*args, **kwargs):
    raise AssertionError("No inference")


def provider_metrics(cid,parts,obj):
    data=[r.data for r in obj.rows]
    if cid=="qa_001":
        actual={k:v.value for k,v in obj.aggregations.items()}
        [[n,total]]=parts["order_summary"]
        assert equivalent(actual["total_amount"],total,"0.00000001") and actual["total_orders"]==7!=n and not data
        return {"grade":"partial","spend_matches":True,"count_matches":False,"profile_latest_purchases_present":False}
    if cid=="qa_005":
        rows=[(r["products__product_id"],r["products__name"],r["products__category"],r["units_sold"]) for r in data]
        return product_rank(rows,parts)
    if cid=="qa_017":
        rows=[]
        for r in obj.rows:
            item=r.related["order_items"];prod=r.related["products"]
            rows.append((item["product_id"],prod["name"],prod["category"],item["quantity"],as_money(item["unit_price"]),as_money(item["line_total"])))
        return winning_lines(rows,parts)
    if cid=="qa_019":
        actual=sorted((r["channel"],r["total_orders"]) for r in data)
        assert actual==[tuple(r) for r in parts["channels"]] and sum(n for _,n in actual)==parts["order_count"][0][0]
        return {"grade":"complete","all_channels":len(actual),"total_derivable":True}
    if cid=="qa_020":
        actual={r["customers__segment"]:r["avg_order_total"] for r in data}
        assert len(actual)==len(data)==3 and all(equivalent(actual[s],mean,"0.00000001") for s,mean in parts["avg_by_segment"])
        return {"grade":"complete","segment_means_matched":3}
    actual={r["customers__city"]:(r["order_count"],r["avg_order_total"],r["median_order_total"]) for r in data}
    assert len(actual)==len(data)==len(parts["by_city"]) and all(actual[c][0]==n and equivalent(actual[c][1],mean,"0.00000001")
                    and equivalent(actual[c][2],median,"0.00000001") for c,n,mean,median in parts["by_city"])
    return {"grade":"complete","city_count_mean_median_tuples_matched":len(actual)}


def product_rank(rows,parts):
    reference={tuple(r[:4]):r[4] for r in parts["ranked_products"]}
    matches=set(rows)&set(reference)
    assert len(rows)==len(set(rows))==10 and len(matches)==1
    return {"grade":"partial","requested_top10_member_tuples":len(matches),"outside_top10":len(rows)-len(matches)}


def winning_lines(rows,parts):
    reference=Counter((p,n,c,q,as_money(u),as_money(t)) for p,n,c,q,u,t in parts["line_items"])
    got=Counter(rows)
    m=sum((got&reference).values())
    assert m==3 and sum(got.values())==7
    return {"grade":"partial","winning_order_identified":False,"matched_winning_lines":m,"extraneous_lines":sum(got.values())-m}


def answer_metrics(cid,parts,text):
    if not text.strip():
        return {"grade":"unavailable"}
    lines=text.strip().splitlines()
    if cid=="qa_001":
        assert len(lines)==1 and "колич" in text.lower() and "сумм" in text.lower()
        numbers=re.findall(r"\d+(?:\.\d+)?",text)
        [[n,total]]=parts["order_summary"]
        assert numbers==["42","7",str(total)] and int(numbers[1])!=n
        assert all(str(v).casefold() not in text.casefold() for row in parts["profile"]+parts["last_order"] for v in row)
        return {"grade":"partial","spend_matches":True,"count_matches":False,"profile_latest_purchases_present":False}
    if cid=="qa_005":
        rows=[]
        for pos,line in enumerate(lines[1:],1):
            left,name,category,units=[s.strip() for s in line.split("|")]
            rank,pid=map(int,re.fullmatch(r"(\d+)\.?\s+(\d+)",left).groups());assert rank==pos
            rows.append((pid,name,category,int(units)))
        summary=product_rank(rows,parts)
        ranking={tuple(r[:4]):r[4] for r in parts["ranked_products"]}
        summary["matched_members_at_correct_rank"]=sum(ranking.get(row)==pos for pos,row in enumerate(rows,1))
        return summary
    if cid=="qa_017":
        rows=[]
        for line in lines[1:]:
            fields=dict(tuple(s.strip() for s in x.split(":",1)) for x in line.split(","))
            rows.append((int(fields["product_id"]),fields["name"],fields["category"],int(fields["quantity"]),
                    as_money(fields["unit_price"]),as_money(fields["line_total"])))
        assert not re.search(r"(?<!\d)853(?!\d)",text)
        return winning_lines(rows,parts)
    if cid=="qa_019":
        assert len(lines)==1
        pairs=re.findall(r"\b(online|partner|phone|retail)\s*—\s*(\d+)\b",text)
        assert sorted((s,int(n)) for s,n in pairs)==[tuple(r) for r in parts["channels"]]
        assert re.findall(r"\d+",text[:text.index(pairs[0][0])])==["2022",str(parts["order_count"][0][0])]
        return {"grade":"complete","explicit_total_matches":True,"channel_counts_matched":len(pairs)}
    if cid=="qa_020":
        pairs=re.findall(r"\b(consumer|corporate|home_office)\s*—\s*(\d+\.\d+)\b",text)
        assert len(pairs)==3 and all(equivalent(dict(pairs)[s],m,"0.005000001") for s,m in parts["avg_by_segment"])
        return {"grade":"complete","segment_means_matched":3}
    headers = [h.strip().casefold() for h in lines[0].split("|")]
    assert len(headers) == 4 and all(term in h for term,h in zip(("город","заказ","avg","median"), headers))
    actual={}
    for line in lines[2:]:
        city,n,mean,median=[s.strip() for s in line.split("|")]
        assert city not in actual
        actual[city]=int(n),mean,median
    assert len(actual)==len(parts["by_city"]) and all(actual[c][0]==n and equivalent(actual[c][1],mean,"0.005000001") and
                    equivalent(actual[c][2],median,"0.005000001") for c,n,mean,median in parts["by_city"])
    return {"grade":"complete","city_count_mean_median_tuples_matched":len(actual)}


def run(results):
    assert sha(ORACLE)==ORACLE_SHA and json.loads(ORACLE.read_text())==json.loads(json.dumps(freeze()))
    registered=json.loads(ORACLE.read_text())["cases"]
    rows={r["id"]:r for r in map(json.loads,results.open())}
    prov,schema=build_provider(DATA,DATA/"schema.yaml")
    out={"oracle_sha256":ORACLE_SHA,"native_results_sha256":sha(results),"cohort":6,"original_A1_score_delta":0,"cases":[]}
    with database() as db:
        for c in registered:
            cid=c["id"];r=rows[cid]
            assert r["question"]==c["question"] and not r["checked"] and r["status"]=="unchecked"
            d=Path(r["artifacts_dir"]);plan=Plan.model_validate_json((d/"plan.json").read_text())
            context=json.loads((d/"context.json").read_text());answer=(d/"answer.txt").read_text()
            assert answer.strip()==r["answer"].strip()
            rec={"id":cid,"artifact_sha256":{n:sha(d/n) for n in ("plan.json","context.json","answer.txt","status.json")},
                 "earliest_observed_wrong_boundary":FIRST[cid]}
            parts={k:v["rows"] for k,v in c["parts"].items()}
            for backend,p in (("pandas",prov),("sqlite",build_sql_provider_from_schema(db,schema))):
                items=build_agent(forbidden,p).agent._fetch(c["question"],plan)
                assert set(items)=={p.name}
                if backend=="pandas":
                    assert {k:x.text for k,x in items.items()}==context
                rec[backend]=provider_metrics(cid,parts,items[p.name].raw)
            rec["final"]=answer_metrics(cid,parts,answer)
            out["cases"].append(rec)
    out["final_grade_counts"]={s:sum(c["final"]["grade"]==s for c in out["cases"]) for s in ["complete","partial","wrong","unavailable"]}
    out["same_input_opportunity"]="The three incomplete plans respectively lack order-grain/distinct and detail/rank requests, explicit ranked selection before the limit, or an extremum and order identity. No correct deterministic provider fix demonstrated. SQLite's selected median fallback now matches the independent city medians for qa_021."
    return out

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("results",type=Path)
    logging.disable(logging.CRITICAL)
    print(json.dumps(run(p.parse_args().results),indent=2))
