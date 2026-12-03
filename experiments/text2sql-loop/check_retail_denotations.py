"""Compare executed frozen development plans with independent single-cell SQLite queries."""
import argparse
import json
import math
import sqlite3
from numbers import Real
from pathlib import Path

import pandas as pd

from examples.demo_qa.provider_factory import build_provider
from fetchgraph.relational.schema import build_sql_provider_from_schema


QUERIES = {
    "cust_323_segment": "SELECT segment FROM customers WHERE customer_id=323",
    "cust_536_city": "SELECT city FROM customers WHERE customer_id=536",
    "cust_804_signup": "SELECT signup_date FROM customers WHERE customer_id=804",
    "cust_875_last": "SELECT MAX(order_date) FROM orders WHERE customer_id=875",
    "cust_920_city": "SELECT city FROM customers WHERE customer_id=920",
    "prod_303_price": "SELECT price FROM products WHERE product_id=303",
    "prod_14_sold_rev": "SELECT SUM(line_total) FROM order_items WHERE product_id=14",
    "prod_112_sold_qty": "SELECT SUM(quantity) FROM order_items WHERE product_id=112",
    "prod_112_sold_rev": "SELECT SUM(line_total) FROM order_items WHERE product_id=112",
    "geo_003": """SELECT COUNT(o.order_id) FROM orders o JOIN customers c USING(customer_id)
                  WHERE c.city='Los Angeles' AND o.order_date BETWEEN '2023-08-01' AND '2023-08-31'""",
}


def grade(actual, expected):
    if actual.aggregations:
        cells = [entry.value for entry in actual.aggregations.values()]
        if actual.rows:
            return False
    else:
        if len(actual.rows) != 1 or actual.rows[0].related:
            return False
        cells = list(actual.rows[0].data.values())
    if len(cells) != 1:
        return False
    value = cells[0]
    if isinstance(value, Real) and isinstance(expected, Real):
        return math.isclose(value, expected, rel_tol=0, abs_tol=1e-8)
    return value == expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--data", type=Path, default=Path("_demo_data/shop"))
    parser.add_argument("--runs-root", type=Path, help="Location of archived native run directories")
    args = parser.parse_args()
    pandas, schema = build_provider(args.data, args.data / "schema.yaml")
    cases = {row["id"]: row for row in map(json.loads, args.results.open())}
    with sqlite3.connect(":memory:") as db:
        for source in args.data.glob("*.csv"):
            pd.read_csv(source).to_sql(source.stem, db, index=False)
        db.execute("PRAGMA query_only=ON")
        sql = build_sql_provider_from_schema(db, schema)
        verdicts = {}
        for case, query in QUERIES.items():
            result = db.execute(query).fetchall()
            assert len(result) == len(result[0]) == 1
            case_dir = Path(cases[case]["artifacts_dir"])
            if args.runs_root is not None:
                case_dir = args.runs_root.joinpath(*case_dir.parts[-3:])
            path = case_dir / "plan.json"
            specs = json.loads(path.read_text())["context_plan"]
            assert len(specs) == 1
            verdicts[case] = {}
            for name, provider in (("pandas", pandas), ("sqlite", sql)):
                try:
                    actual = provider.fetch(case, specs[0]["selectors"])
                    verdicts[case][name] = "pass" if grade(actual, result[0][0]) else "wrong"
                except (ValueError, KeyError, sqlite3.Error) as exc:
                    verdicts[case][name] = type(exc).__name__
        print(json.dumps(verdicts, indent=2))


if __name__ == "__main__":
    main()
