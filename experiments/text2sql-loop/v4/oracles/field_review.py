"""Audit the 11 frozen field errors without invoking an inference backend."""
import argparse
from copy import deepcopy
import hashlib
import json
import logging
from pathlib import Path
import re

from examples.demo_qa.provider_factory import build_provider
from examples.demo_qa.runner import build_agent
from fetchgraph.core.context import provider_catalog_text
from fetchgraph.core.models import Plan
from fetchgraph.relational.schema import build_sql_provider_from_schema
from register import DATA, database, sha


CASES = {
    "items_002": "Filter reads aggregate alias before grouping. Requires HAVING and a second count over qualifying groups.",
    "qa_002": "Both unqualified aggregate operands belong uniquely to the explicitly joined order_items table. Qualifying both recovers per-order quantities and counts. Group result omits order metadata and recency order.",
    "qa_003": "SUM of missing order_items.amount. Inferring line_total is a semantic substitution. Grouped result would still omit customer labels and top ordering.",
    "qa_004": "SUM of missing order_items.amount. Grouped product IDs alone omit labels and requested revenue ranking.",
    "qa_007": "COUNT(1) can count rows when no such literal column exists. Joining order items changes the count grain to lines and the second operand is an unbound arithmetic expression. A row count alone cannot answer the question.",
    "qa_013": "WHERE uses a postaggregation count alias. Also requires total nonordering customers and a detail page. Qualifying customer or order fields alone cannot supply these.",
    "qa_014": "COUNT(*) can count rows where in_stock=0. Scalar aggregation discards requested product details. Independent SQL finds three matching IDs.",
    "qa_018": "Arithmetic is encoded as a field. The language has no arithmetic-expression operand. Even a mathematically correct scalar sum omits line-by-product details and the requested reconciliation.",
    "qa_022": "SUM of missing order_items.amount and count of order IDs after joining lines can duplicate orders. Missing full labels and descending ranking.",
    "qa_023": "Unqualified channel and category have unique explicit peers. Fully qualifying both still leaves amount unbound and no ranking by revenue.",
    "qa_024": "SUM of units_sold uses its own result alias as input. No physical operand or explicit ranking; substituting quantity is a semantic choice.",
}


class Captured(Exception):
    pass


def digest(s):
    return hashlib.sha256(s.encode()).hexdigest()


def inspect(archive, results):
    rows = list(map(json.loads, results.open()))
    queue = {r["id"]:r for r in json.loads((Path(__file__).resolve().parents[2]/"v2/failure-queue.json").read_text())}
    provider,schema = build_provider(DATA,DATA/"schema.yaml")
    selected = {r["id"]:r for r in rows if r["status"]=="error" and r["reason"]!="Invalid JSON output (ValueError)"}
    assert set(selected) == CASES.keys()
    catalog = provider_catalog_text({provider.name:provider})
    def present(s, word):
        return bool(re.search(r"(?<!\w)"+re.escape(word)+r"(?!\w)",s))
    fields = sorted({c.name for e in provider.entities for c in e.columns})
    stats = {"initial_results_sha256":sha(results),"catalog_sha256":digest(catalog),
             "catalog_contains_identifier_spelling_anywhere":[f for f in fields if present(catalog,f)],
             "catalog_lacks_identifier_spelling":[f for f in fields if not present(catalog,f)],
             "scoring":"Every case retains its original score. Field-stage evidence earns no asserted or narrative completion."}
    allrows=[]
    with database() as db:
        sqlite = build_sql_provider_from_schema(db,schema)
        for cid, record in selected.items():
            leaf = archive.joinpath(*Path(record["artifacts_dir"]).parts[-3:])
            path = leaf/"plan.json"
            assert path.is_file()
            plan = Plan.model_validate_json(path.read_bytes())
            artifact = {"id":cid,"plan_sha256":sha(path),"asserted":record["checked"],"diagnosis":CASES[cid]}
            def capture(prompt, /, sender):
                assert sender=="generic_plan" and digest(prompt)==queue[cid]["prompt_sha256"]
                artifact["initial_prompt_sha256"]=digest(prompt)
                artifact["line_total_named_in_complete_prompt"]=present(prompt,"line_total")
                artifact["quantity_named_in_complete_prompt"]=present(prompt,"quantity")
                raise Captured
            def no_model(*args,**kwargs):
                raise RuntimeError("model access prohibited")
            try:
                build_agent(capture,provider).agent._plan(record["question"])
            except Captured:
                pass
            assert "initial_prompt_sha256" in artifact
            for backend,p in (("pandas",provider),("sqlite",sqlite)):
                native = build_agent(no_model,p).agent
                try:
                    ctx=native._fetch(record["question"],plan)[p.name].raw
                except Exception as e:
                    artifact[backend]={"outcome":"rejected","error_class":type(e).__name__,"error_sha256":digest(str(e))}
                else:
                    assert cid=="qa_014"
                    values=[a.value for a in ctx.aggregations.values()]
                    count=db.execute("SELECT COUNT(*) FROM products WHERE in_stock=0").fetchone()[0]
                    assert values==[count] and not ctx.rows
                    artifact[backend]={"outcome":"partial","independent_count":count,"requested_detail_rows":count,
                                       "returned_detail_rows":len(ctx.rows)}
                if cid=="qa_002":
                    q=deepcopy(plan)
                    for a in q.context_plan[0].selectors["aggregations"]:
                        a["field"]="order_items."+a["field"]
                    subset=native._fetch(record["question"],q)[p.name].raw.rows
                    ref=db.execute("""SELECT o.order_id,COUNT(i.order_item_id),SUM(i.quantity)
                     FROM orders o LEFT JOIN order_items i USING(order_id) WHERE o.customer_id=42
                     GROUP BY o.order_id ORDER BY o.order_id""").fetchall()
                    assert sorted((r.data["order_id"],r.data["item_count"],r.data["total_quantity"]) for r in subset)==ref
                    artifact[backend]["explicit_qualification"]={"order_counts_and_quantities_matched":len(ref),
                            "returned_order_date":all("order_date" in r.data for r in subset)}
                if cid=="qa_023":
                    q=deepcopy(plan);sel=q.context_plan[0].selectors
                    sel["filters"]["entity"]="orders";sel["group_by"][0]["entity"]="products"
                    try:
                        native._fetch(record["question"],q)
                    except Exception as e:
                        assert "amount" in str(e)
                        artifact[backend]["explicit_qualification"]="still_missing_amount"
                    else:
                        raise AssertionError("unexpected full resolution")
            allrows.append(artifact)
    stats["cases"]=allrows
    return stats


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive",type=Path,help="native runs parent")
    parser.add_argument("results",type=Path)
    ns=parser.parse_args()
    logging.disable(logging.CRITICAL)
    print(json.dumps(inspect(ns.archive,ns.results),indent=2))
