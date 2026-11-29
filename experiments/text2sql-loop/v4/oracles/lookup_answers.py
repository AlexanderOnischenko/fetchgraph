"""Audit the eleven open retail lookup templates against independent SQL."""
import argparse
import json
import logging
import math
from numbers import Real
from pathlib import Path
import re

from examples.demo_qa.provider_factory import build_provider
from examples.demo_qa.runner import build_agent
from fetchgraph.core.models import Plan
from fetchgraph.relational.schema import build_sql_provider_from_schema
from register import CASES, DATA, database, sha

# The requested scalar and its source follow the question, including the unit of counting.
QUERIES = {
    "В каком городе зарегистрирован": ("customer_id", "SELECT city FROM customers WHERE customer_id=?", "text"),
    "Какой сегмент у": ("customer_id", "SELECT segment FROM customers WHERE customer_id=?", "text"),
    "Какая дата регистрации": ("customer_id", "SELECT signup_date FROM customers WHERE customer_id=?", "text"),
    "Сколько заказов сделал": ("customer_id", "SELECT COUNT(*) FROM orders WHERE customer_id=?", "integer"),
    "Сколько всего потратил": ("customer_id", "SELECT SUM(order_total) FROM orders WHERE customer_id=?", "money"),
    "Какая дата последнего заказа у": ("customer_id", "SELECT MAX(order_date) FROM orders WHERE customer_id=?", "text"),
    "Какая категория (products.category)": ("product_id", "SELECT category FROM products WHERE product_id=?", "text"),
    "Какая цена (products.price)": ("product_id", "SELECT price FROM products WHERE product_id=?", "money"),
    "Сколько единиц на складе": ("product_id", "SELECT in_stock FROM products WHERE product_id=?", "integer"),
    "Сколько всего единиц было продано для": ("product_id", "SELECT SUM(quantity) FROM order_items WHERE product_id=?", "integer"),
    "Сколько выручки принес": ("product_id", "SELECT SUM(line_total) FROM order_items WHERE product_id=?", "money"),
}


def forbid(*args, **kwargs):
    raise AssertionError("offline audit")


def assess(results, runs_root=None):
    cases = list(map(json.loads, CASES.read_text().splitlines()))
    saved = {r["id"]: r for r in map(json.loads, results.read_text().splitlines())}
    pandas, schema = build_provider(DATA, DATA / "schema.yaml")
    rows = {}
    with database() as db:
        sqlite = build_sql_provider_from_schema(db, schema)
        for case in cases:
            if not re.match(r"^(cust|prod)_\d+_", case["id"]):
                continue
            question = case["question"]
            candidates = [spec for prefix, spec in QUERIES.items() if question.startswith(prefix)]
            [(identifier, query, kind)] = candidates
            [key] = re.findall(r"\b" + identifier + r"\s+(\d+)\b", question)
            [(expected,)] = db.execute(query, (int(key),)).fetchall()
            record = saved[case["id"]]
            answer = record.get("answer")
            ref = (format(expected, ".2f") if kind == "money" else str(expected)) if expected is not None else None
            row = {"historical": record["status"], "final": "oracle_null" if ref is None else
                   "unavailable" if answer is None else "exact" if answer.strip() == ref else "different"}
            rows[case["id"]] = row
            leaf = Path(record["artifacts_dir"])
            if runs_root is not None:
                leaf = runs_root.joinpath(*leaf.parts[-3:])
            p = leaf / "plan.json"
            if not p.is_file():
                continue
            plan = Plan.model_validate_json(p.read_bytes())
            for name, provider in [("pandas", pandas), ("sqlite", sqlite)]:
                try:
                    items = build_agent(forbid, provider).agent._fetch(question, plan)
                except AssertionError:
                    raise
                except Exception as exc:
                    row[name] = type(exc).__name__
                    continue
                result = items[provider.name].raw
                if result.aggregations and not result.rows:
                    cells = [entry.value for entry in result.aggregations.values()]
                elif len(result.rows) == 1 and not result.aggregations and not result.rows[0].related:
                    cells = list(result.rows[0].data.values())
                else:
                    cells = []
                if len(cells) != 1:
                    row[name] = "other_shape"
                elif expected is None:
                    row[name] = "oracle_null"
                elif kind == "text":
                    row[name] = "exact_cell" if cells[0] == expected else "different_cell"
                else:
                    row[name] = ("exact_cell" if isinstance(cells[0], Real) and not isinstance(cells[0], bool) and
                                 math.isclose(cells[0], expected, rel_tol=0, abs_tol=1e-8) else "different_cell")
    if len(rows) != 120:
        raise ValueError(f"Unexpected registered cohort size {len(rows)}")
    return {"cases_sha256": sha(CASES), "results_sha256": sha(results), "outcomes": rows}


if __name__ == "__main__":
    opts = argparse.ArgumentParser(description=__doc__)
    opts.add_argument("results", type=Path)
    opts.add_argument("--runs-root", type=Path)
    args = opts.parse_args()
    logging.disable(logging.CRITICAL)
    print(json.dumps(assess(args.results, args.runs_root), indent=2))
