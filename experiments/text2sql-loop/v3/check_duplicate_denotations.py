"""Replay eight registered planner failures against independent scalar SQL oracles.

Run at the repository root with PYTHONPATH pointing to the selected repair
installation, src and the repository root. The only model adapter is a local
lookup by the native planner prompt digest. No response text is emitted.
"""
import argparse
import hashlib
import json
import logging
import math
from numbers import Real
from pathlib import Path
import sqlite3

import llm_output_repair
import pandas as pd

from examples.demo_qa.provider_factory import build_provider
from examples.demo_qa.runner import build_agent
from fetchgraph.parsing.exceptions import OutputParserException
from fetchgraph.relational.schema import build_sql_provider_from_schema


ORACLES = {
    "agg_007": "SELECT MAX(order_date) FROM orders",
    "agg_010": """
        WITH ordered AS (
            SELECT order_total, ROW_NUMBER() OVER (ORDER BY order_total) AS pos,
                   COUNT(*) OVER () AS n FROM orders WHERE order_total IS NOT NULL
        )
        SELECT AVG(order_total) FROM ordered WHERE pos IN ((n+1)/2, (n+2)/2)
    """,
    "agg_016": "SELECT COUNT(*) FROM orders WHERE status='delivered'",
    "agg_018": "SELECT COUNT(*) FROM orders WHERE status='processing'",
    "cust_323_city": "SELECT city FROM customers WHERE customer_id=323",
    "cust_722_city": "SELECT city FROM customers WHERE customer_id=722",
    "cust_722_orders": "SELECT COUNT(*) FROM orders WHERE customer_id=722",
    "cust_top_002": "SELECT SUM(order_total) FROM orders WHERE customer_id=656",
}


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def correct_cell(result, expected):
    if result.aggregations and not result.rows:
        cells = [a.value for a in result.aggregations.values()]
    elif len(result.rows) == 1 and not result.aggregations and not result.rows[0].related:
        cells = list(result.rows[0].data.values())
    else:
        return False
    if len(cells) != 1 or isinstance(cells[0], bool):
        return False
    if isinstance(expected, Real) and isinstance(cells[0], Real):
        return math.isclose(cells[0], expected, rel_tol=0, abs_tol=1e-8)
    return cells[0] == expected


def assess_case(case, record, response, db, pandas_provider, sqlite_provider):
    case_id, question = case["id"], case["question"]
    assert digest(response) == record["raw_sha256"]
    calls = []

    def replay(prompt, /, sender):
        calls.append(sender)
        assert calls == ["generic_plan"] and digest(prompt) == record["prompt_sha256"]
        return response

    [(expected,)] = db.execute(ORACLES[case_id]).fetchall()
    row = {"id": case_id, "oracle_value": expected}
    agent = build_agent(replay, pandas_provider).agent
    try:
        plan = agent._plan(question)
    except OutputParserException:
        assert calls == ["generic_plan"]
        return {**row, "plan": "rejected"}
    assert calls == ["generic_plan"]
    row["plan"] = "accepted"
    for name, provider in (("pandas", pandas_provider), ("sqlite", sqlite_provider)):
        consumer = agent if name == "pandas" else build_agent(replay, provider).agent
        try:
            context = consumer._fetch(question, plan)
        except sqlite3.OperationalError as exc:
            if name != "sqlite" or str(exc).casefold() != "no such function: median":
                raise
            row[name] = "missing_median_function"
            continue
        assert set(context) == {provider.name}
        result = context[provider.name].raw
        row[name] = "correct_cell" if correct_cell(result, expected) else "wrong"
        if case_id == "cust_top_002":
            # Distinguish the requested spend from one catalog price per order line.
            unit_sum, extended_sum = db.execute("""
                SELECT SUM(p.price), SUM(oi.line_total) FROM orders o
                JOIN order_items oi USING(order_id) JOIN products p USING(product_id)
                WHERE o.customer_id=656
            """).fetchone()
            assert math.isclose(extended_sum, expected, rel_tol=0, abs_tol=1e-8)
            row[name + "_matches_unweighted_unit_price_sum"] = correct_cell(result, unit_sum)
            row["unweighted_unit_price_sum_rounded"] = round(unit_sum, 2)
    assert calls == ["generic_plan"]
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tape", type=Path)
    parser.add_argument("--data", type=Path, default=Path("_demo_data/shop"))
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    queue_path = Path(__file__).resolve().parents[1] / "v2/failure-queue.json"
    registered = {r["id"]: r for r in json.loads(queue_path.read_text())
                  if r["family"] == "duplicate_documents"}
    assert set(registered) == set(ORACLES)
    with args.tape.open() as stream:
        planners = [r for r in map(json.loads, stream) if r["sender"] == "generic_plan"]
    responses = {r["prompt_sha256"]: r["response"] for r in planners}
    assert len(planners) == 200
    assert all(responses[r["prompt_sha256"]] == r["response"] for r in planners)
    with Path("examples/demo_qa/cases/retail_cases.json").open() as stream:
        cases = {r["id"]: r for r in map(json.loads, stream)}
    pandas_provider, schema = build_provider(args.data, args.data / "schema.yaml")
    rows = []
    with sqlite3.connect(":memory:") as db:
        for csv in args.data.glob("*.csv"):
            pd.read_csv(csv).to_sql(csv.stem, db, index=False)
        db.execute("PRAGMA query_only=ON")
        sqlite_provider = build_sql_provider_from_schema(db, schema)
        for case_id, record in registered.items():
            rows.append(assess_case(cases[case_id], record, responses[record["prompt_sha256"]],
                                    db, pandas_provider, sqlite_provider))
    print(json.dumps({"repair_version": llm_output_repair.__version__,
                      "sqlite_version": sqlite3.sqlite_version, "cases": rows}, indent=2))


if __name__ == "__main__":
    main()
