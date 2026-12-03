"""Freeze development oracles using only retail cases and source tables."""
import csv
import hashlib
import json
from pathlib import Path
import sqlite3

ROOT = Path(__file__).resolve().parents[4]
DATA = ROOT / "_demo_data/shop"
CASES = ROOT / "examples/demo_qa/cases/retail_cases.json"
DEST = Path(__file__).with_name("registered.json")
MONTH = "substr(order_date,1,7)"
COUNTS = f"SELECT {MONTH} AS month, COUNT(*) AS orders FROM orders GROUP BY month"
CAT_REV = """SELECT category, ROUND(SUM(line_total),2) AS revenue
FROM order_items JOIN products USING(product_id) GROUP BY category"""
CITY_REV = """SELECT city, ROUND(SUM(order_total),2) AS revenue
FROM orders JOIN customers USING(customer_id) GROUP BY city"""

# Parts specify the complete requested output on the frozen dataset.
ORACLES = {
    "agg_032": {"count": "SELECT COUNT(*) AS orders FROM orders WHERE order_date >= '2024-01-01' AND order_date < '2025-01-01'"},
    "agg_033": {"month": f"WITH c AS ({COUNTS}) SELECT month FROM c WHERE orders=(SELECT MAX(orders) FROM c)"},
    "agg_034": {"month": f"WITH c AS ({COUNTS}) SELECT month FROM c WHERE orders=(SELECT MIN(orders) FROM c)"},
    "agg_037": {"category": f"WITH c AS ({CAT_REV}) SELECT category FROM c WHERE revenue=(SELECT MAX(revenue) FROM c)"},
    "cust_top_004": {"city": "SELECT city FROM customers WHERE customer_id=656"},
    "items_003": {"count": "SELECT COUNT(*) AS orders FROM (SELECT order_id FROM order_items GROUP BY order_id HAVING COUNT(*)=1)"},
    "prod_17_cat": {"category": "SELECT category FROM products WHERE product_id=17"},
    "prod_ext_001": {"product_id": "SELECT product_id FROM products WHERE price=(SELECT MAX(price) FROM products)"},
    "prod_top_002": {"revenue": "SELECT ROUND(MAX(amount),2) AS revenue FROM (SELECT SUM(line_total) AS amount FROM order_items GROUP BY product_id)"},
    "qa_006": {"top_orders": """SELECT order_id, o.customer_id, c.city, order_date, status, channel, order_total
FROM orders o JOIN customers c USING(customer_id) ORDER BY order_total DESC, order_id LIMIT 10"""},
    "qa_008": {"by_status": "SELECT status, COUNT(*) AS orders, ROUND(SUM(order_total),2) AS revenue FROM orders GROUP BY status ORDER BY status"},
    "qa_009": {"monthly_revenue": f"SELECT {MONTH} AS month, ROUND(SUM(order_total),2) AS revenue FROM orders GROUP BY month ORDER BY month"},
    "qa_010": {"monthly_counts": f"""SELECT {MONTH} AS month, COUNT(*) AS orders,
SUM(status='delivered') AS delivered, SUM(status='cancelled') AS cancelled
FROM orders GROUP BY month ORDER BY month"""},
    "qa_011": {"shipped_by_city": """SELECT city, COUNT(*) AS orders FROM orders JOIN customers USING(customer_id)
WHERE order_date >= '2023-01-01' AND order_date < '2024-01-01' AND status='shipped'
GROUP BY city ORDER BY orders DESC, city"""},
    "qa_015": {"discrepancies": """WITH lines AS (SELECT order_id, SUM(CAST(ROUND(100*line_total) AS INTEGER)) AS cents
FROM order_items GROUP BY order_id) SELECT o.order_id, o.order_total, COALESCE(lines.cents,0)/100.0 AS sum_line_total
FROM orders o LEFT JOIN lines USING(order_id) WHERE CAST(ROUND(100*o.order_total) AS INTEGER) <> COALESCE(lines.cents,0)
ORDER BY o.order_id"""},
    "qa_016": {"breakdown": """SELECT category, ROUND(SUM(line_total),2) AS revenue FROM orders JOIN order_items USING(order_id)
JOIN products USING(product_id) WHERE customer_id=882 GROUP BY category ORDER BY revenue DESC, category"""},
    "qa_025": {"turnover": "SELECT ROUND(SUM(order_total),2) AS revenue FROM orders",
               "categories": CAT_REV + " ORDER BY revenue DESC, category LIMIT 3",
               "cities": CITY_REV + " ORDER BY revenue DESC, city LIMIT 3",
               "cancelled_fraction": "SELECT AVG(status='cancelled') AS fraction FROM orders"},
}

RULES = {
    "qa_006": "Exactly the ten highest-total orders with all seven requested fields; descending totals, arbitrary order inside a tie.",
    "qa_008": "One correctly labeled row per status with its count and order revenue, in a table.",
    "qa_009": "All observed year-months and order revenue per month, in chronological order.",
    "qa_010": "Complete monthly total order counts and separate delivered and cancelled counts, including zeros. Aligned series or a combined table.",
    "qa_011": "All shipped 2023 city counts, descending count; city tie order is immaterial.",
    "qa_015": "At integer-cent precision compare each order to the sum of its lines. Report none if empty, otherwise list every discrepant ID and both amounts. Empty output from an unrelated query is insufficient.",
    "qa_016": "Provide every category and its revenue for customer 882, plus identify the top three by revenue (a labeled ranking suffices).",
    "qa_025": "Include turnover, ranked top three categories and cities by revenue, cancelled order share (a fraction or equivalent percent), and three distinct, accurate data-backed insights. Human review must verify insights and any human-readable rounding.",
}


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def database():
    db = sqlite3.connect(":memory:")
    for name in ("customers", "orders", "products", "order_items"):
        with (DATA / f"{name}.csv").open() as stream:
            rows = csv.reader(stream)
            columns = next(rows)
            types = ["INTEGER" if c.endswith("_id") or c in {"quantity", "in_stock"} else
                     "REAL" if c in {"price", "line_total", "unit_price", "order_total"} else "TEXT" for c in columns]
            db.execute(f"CREATE TABLE {name} (" + ",".join(f"{c} {t}" for c,t in zip(columns,types)) + ")")
            db.executemany(f"INSERT INTO {name} VALUES (" + ",".join("?" for _ in columns) + ")", rows)
    db.execute("PRAGMA query_only=ON")
    return db


def registration():
    with CASES.open() as f:
        cases = {r["id"]: r for r in map(json.loads, f)}
    cohort = json.loads((DEST.parents[2] / "v3/manifest.json").read_text())["legacy_empty_acquisition"]
    assert set(cohort["cases"]) == ORACLES.keys()
    rows = []
    with database() as db:
        for case_id in cohort["cases"]:
            case = cases[case_id]
            checked = any(case.get(key) for key in ("expected_regex", "expected_contains"))
            row = {"id": case_id, "question": case["question"], "asserted": checked,
                   "final_requirement": RULES.get(case_id, "Return the requested scalar in the exact format stated in the question."),
                   "parts": {}}
            for part, query in ORACLES[case_id].items():
                cursor = db.execute(query)
                row["parts"][part] = {"sql": query, "columns": [c[0] for c in cursor.description], "rows": cursor.fetchall()}
            rows.append(row)
    assert sum(r["asserted"] for r in rows) == cohort["checked"] == 9
    return {"protocol": "v4-retail-empty-1", "cases_sha256": sha(CASES),
            "sources_sha256": {p.name: sha(p) for p in sorted(DATA.glob("*.csv"))},
            "eligibility": "All 17 v3 empty plans. Only the nine asserted IDs can change the original or A1 asserted score. Eight narrative cases earn separately reported semantic outcomes only.",
            "judgment": "Judge native pandas and SQLite independently. A scalar provider result must identify the requested metric; unranked samples, incidental matching cells or unrelated empty sets never qualify. For narrative answers verify all specified parts; send ambiguous representation or free text to independent review; do not infer passes. Final original assertions are graded separately from denotations.",
            "cases": rows}


if __name__ == "__main__":
    print(json.dumps(registration(), indent=2, ensure_ascii=False))
