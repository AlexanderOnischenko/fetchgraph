"""Independently reproduce the nine v1-entry mismatch decisions from archived runs."""
from __future__ import annotations

import argparse
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
import re
import sqlite3

import pandas as pd

from examples.demo_qa.provider_factory import build_provider
from fetchgraph.relational.schema import build_sql_provider_from_schema


REFERENCES = {
    "agg_013": "SELECT order_id FROM orders WHERE order_total=(SELECT MAX(order_total) FROM orders)",
    "agg_014": "SELECT order_id FROM orders WHERE order_total=(SELECT MIN(order_total) FROM orders) ORDER BY order_id",
    "agg_035": "SELECT COUNT(*) FROM orders WHERE order_date>='2022-03-01' AND order_date<'2022-04-01'",
    "prod_ext_003": "SELECT product_id FROM products WHERE price=(SELECT MIN(price) FROM products)",
    "prod_top_001": (
        "WITH t AS (SELECT product_id, SUM(line_total) AS n FROM order_items GROUP BY product_id) "
        "SELECT product_id FROM t WHERE n=(SELECT MAX(n) FROM t)"
    ),
    "prod_top_003": (
        "SELECT MAX(n) FROM (SELECT SUM(quantity) AS n FROM order_items GROUP BY product_id)"
    ),
    "cust_top_001": (
        "WITH t AS (SELECT customer_id, SUM(order_total) AS n FROM orders GROUP BY customer_id) "
        "SELECT customer_id FROM t WHERE n=(SELECT MAX(n) FROM t)"
    ),
    "prod_112_sold_qty": "SELECT SUM(quantity) FROM order_items WHERE product_id=112",
    "prod_112_sold_rev": "SELECT ROUND(SUM(line_total),2) FROM order_items WHERE product_id=112",
}
INTERPRETATIONS = {
    "agg_013": "The generated plan fetches every ID/total pair. It expresses no rank. All 1000 rows reach the native provider result; its first-ten-row synthesis preview omits the winning ID.",
    "agg_014": "The plan requests an ID and a scalar minimum. Aggregation returns the minimum value alone, and no winning row is identified. SQLite finds two minimum-price orders. The singular question supplies no tie break; the frozen regex admits only one legitimate ID.",
    "agg_035": "The plan compares the complete date to a month label by equality. Pandas exact equality fails to express the half-open month interval. SQLite's default soft-text substring comparison happens to count this month on the frozen data.",
    "prod_ext_003": "The scalar minimum and product ID are distinct requested data. The aggregate omits the ID. The initial plan provides no argmin operation; a reliable answer requires the associated row.",
    "prod_top_001": "Grouped sums are limited to one group without a descending order on total revenue. A limit on unordered groups does not select the leader.",
    "prod_top_003": "The provider returns all group totals. The synthesis context exposes ten of 333 groups and misses the winning total. The generated plan provides no ranked selection or outer maximum.",
    "cust_top_001": "The plan limits the unranked group aggregate to one customer. Joining customer metadata does not establish descending spend order.",
    "prod_112_sold_qty": "The saved plan, independently executed aggregate and final answer agree with the requested metric on the frozen data. The legacy expected literal disagrees.",
    "prod_112_sold_rev": "The saved plan, independently executed aggregate and final answer agree with the requested two-decimal revenue on the frozen data. The legacy expected literal disagrees.",
}
REVISED = {
    "prod_112_sold_qty": r"(?<!\d)17(?!\d)",
    "prod_112_sold_rev": r"(?<!\d)5757\.73(?!\d)",
}


def correct_number(value, reference):
    try:
        return any(abs(Decimal(str(value).strip()) - Decimal(str(exp))) < Decimal("1e-8") for exp in reference)
    except (InvalidOperation, ValueError):
        return False


def grade_recorded(rows):
    revised = {r["id"]: r["status"] == "ok" for r in rows}
    changed = []
    for row in rows:
        case_id = row["id"]
        if case_id in REVISED and row["status"] in {"ok", "mismatch"}:
            passed = bool(re.search(REVISED[case_id], row["answer"] or ""))
            if passed != revised[case_id]:
                changed.append(case_id)
            revised[case_id] = passed
    return {"v1_passes": sum(r["status"] == "ok" for r in rows), "A1_passes": sum(revised.values()),
            "denominator_asserted": 175, "included_total": len(rows), "changed_by_A1": changed}


def assess(args):
    panda, schema = build_provider(args.data, args.data / "schema.yaml")
    db = sqlite3.connect(":memory:")
    for f in args.data.glob("*.csv"):
        pd.read_csv(f).to_sql(f.stem, db, index=False)
    db.execute("PRAGMA query_only=ON")
    sql = build_sql_provider_from_schema(db, schema)
    def read_arm(arm):
        records = list(map(json.loads, (args.archive / "loop" / arm / "results.jsonl").open()))
        assert len(records) == len({r["id"] for r in records}) == 200
        return records
    final = read_arm("final")
    cohort = [r for r in final if r["status"] == "mismatch"]
    assert set(REFERENCES) == {r["id"] for r in cohort}
    evidence = []
    for row in cohort:
        cid = row["id"]
        ref = [x[0] for x in db.execute(REFERENCES[cid])]
        leaf = Path(row["artifacts_dir"])
        d = args.archive.joinpath("runs", *leaf.parts[-3:])
        selector = json.loads((d / "plan.json").read_text())["context_plan"][0]["selectors"]
        ctx = json.loads((d / "context.json").read_text())["demo_qa"]
        backends = {}
        for name, provider in (("pandas", panda), ("sqlite", sql)):
            result = provider.fetch(cid, selector)
            if cid == "agg_013":
                winning_ids = set(ref)
                projected = [r.data["order_id"] for r in result.rows]
                all_available = set(projected) >= winning_ids
                preview_available = bool(winning_ids & set(projected[:10]))
            elif cid == "prod_top_003":
                totals = [r.data["total_quantity"] for r in result.rows]
                all_available = max(totals) == ref[0]
                preview_available = max(totals[:10]) == ref[0]
            elif cid in {"prod_top_001", "cust_top_001"}:
                key = "product_id" if cid == "prod_top_001" else "customer_id"
                all_available = len(result.rows) == 1 and result.rows[0].data[key] in ref
                preview_available = all_available
            elif cid in {"agg_014", "prod_ext_003"}:
                all_available = preview_available = False  # scalar minimum does not identify its row
            else:
                values = list(result.aggregations.values())
                all_available = len(values) == 1 and correct_number(values[0].value, ref)
                preview_available = all_available
            backends[name] = {"rows": len(result.rows), "aggregate_outputs": len(result.aggregations),
                              "requested_value_present_or_derivable_from_full_result": bool(all_available),
                              "required_inputs_present_in_first_ten_or_aggregate": bool(preview_available)}
            if name == "pandas":
                assert provider.serialize(result) == ctx
        evidence.append({"id": cid, "reference_sql": REFERENCES[cid], "reference_values": ref,
                         "backends": backends, "archived_pandas_context_matched": True,
                         "synthesis_empty": not bool(row["answer"]),
                         "synthesis_matches_independent_numeric_answer": correct_number(row["answer"], ref),
                         "interpretation": INTERPRETATIONS[cid]})
    report = {"protocol": "retail-adjudication-A1", "source": "frozen demo CSV + independent SQLite SELECT",
              "eligibility": "All nine 71cf9afa checked mismatches. The original 175-assertion denominator stays fixed.",
              "scope": "Two unambiguous mismatched gold literals replaced only in a separate scored view. The open minimum tie RFC receives no automatic correction.",
              "comparator": "For two corrected literals retain legacy regex digit-boundary semantics. All other statuses and case IDs are reused; errors remain failures.",
              "input_case_sha256": hashlib.sha256(args.cases.read_bytes()).hexdigest(),
              "revision": "2925ad0c16af79b03c7ba254bdf927fb48242297",
              "revised_regex": REVISED, "cases": evidence,
              "recorded_arm_scores": {name: grade_recorded(read_arm(name)) for name in ["baseline","final"]}}
    db.close()
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--data", type=Path, default=Path("_demo_data/shop"))
    parser.add_argument("--cases", type=Path, default=Path("examples/demo_qa/cases/retail_cases.json"))
    print(json.dumps(assess(parser.parse_args()), indent=2, ensure_ascii=False))
