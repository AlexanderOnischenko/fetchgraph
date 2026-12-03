"""Assess an open ranking pilot observation and replay its plan on a contrasting dataset."""
import argparse
from contextlib import closing
import json
import logging
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

import pandas as pd

from examples.demo_qa.provider_factory import build_provider
from examples.demo_qa.runner import build_agent
from fetchgraph.core.models import Plan
from fetchgraph.relational.schema import build_sql_provider_from_schema
from register import DATA, sha

REFERENCES = {
    "agg_013": ("order_id", "SELECT order_id FROM orders WHERE order_total=(SELECT MAX(order_total) FROM orders)"),
    "prod_top_001": ("product_id", """WITH totals AS (
        SELECT product_id, SUM(line_total) AS revenue FROM order_items GROUP BY product_id
    ) SELECT product_id FROM totals WHERE revenue=(SELECT MAX(revenue) FROM totals)"""),
}


def contrast(directory):
    frames = {f.stem: pd.read_csv(f) for f in DATA.glob("*.csv")}
    lines = frames["order_items"]
    # One product wins overall despite another product having the largest single sale.
    candidates = lines.groupby("product_id").order_id.nunique()
    p, q = candidates[candidates >= 2].index[:2]
    p_rows = lines[lines.product_id == p].drop_duplicates("order_id").index[:2]
    q_row = lines[(lines.product_id == q) & ~lines.order_id.isin(lines.loc[p_rows, "order_id"])].index[0]
    lines["quantity"] = 1
    lines["unit_price"] = 0.01
    lines.loc[p_rows, "unit_price"] = 4000
    lines.loc[q_row, "unit_price"] = 7000
    lines["line_total"] = lines.quantity * lines.unit_price
    orders = frames["orders"]
    orders["order_total"] = orders.order_id.map(lines.groupby("order_id").line_total.sum()).fillna(0).round(2)
    for table, frame in frames.items():
        frame.to_csv(directory / f"{table}.csv", index=False)


def forbid(*args, **kwargs):
    raise AssertionError("Frozen-plan assessment cannot call the model")


def check(directory, case, plan):
    name, query = REFERENCES[case["id"]]
    pandas, schema = build_provider(directory, DATA / "schema.yaml")
    out = {}
    with closing(sqlite3.connect(":memory:")) as db:
        for f in directory.glob("*.csv"):
            pd.read_csv(f).to_sql(f.stem, db, index=False)
        db.execute("PRAGMA query_only=ON")
        expected = {x for x, in db.execute(query)}
        assert len(expected) == 1
        for backend, provider in [("pandas", pandas), ("sqlite", build_sql_provider_from_schema(db, schema))]:
            if plan is None:
                out[backend] = {"grade": "no_plan"}
                continue
            try:
                context = build_agent(forbid, provider).agent._fetch(case["question"], plan)
            except AssertionError:
                raise
            except Exception as ex:
                out[backend] = {"grade": "fetch_error", "class": type(ex).__name__}
                continue
            result = context[provider.name].raw
            first = result.rows[0].data if result.rows else {}
            out[backend] = {"rows": len(result.rows), "grade": "winning_id_first" if first.get(name) in expected
                            else "wrong_first_id" if name in first else "inspect_projection"}
    return expected, out


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--executor-only", action="store_true", help="Score only the supplied plan on another executor")
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    [case] = map(json.loads, args.results.read_text().splitlines())
    path = Path(case["artifacts_dir"]) / "plan.json"
    plan = Plan.model_validate_json(path.read_bytes()) if path.exists() else None
    expected, original = check(DATA, case, plan)
    with TemporaryDirectory() as tmp:
        contrast(Path(tmp))
        alternative, rerun = check(Path(tmp), case, plan)
    assert expected != alternative, "Counterfactual did not change the winning ID"
    result = {"id": case["id"], "plan_sha256": sha(path) if plan else None, "retail": original, "contrast": rerun}
    if not args.executor_only:
        result.update(native=case["status"], final_exact=(case["answer"] or "").strip() in {str(v) for v in expected})
    print(json.dumps(result, indent=2))
