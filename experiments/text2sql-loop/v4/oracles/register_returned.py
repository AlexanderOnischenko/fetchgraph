"""Freeze six returned narrative questions' reference parts, reading only cases and CSV."""
from datetime import datetime, timezone
import json
from register import CASES, DATA, database, sha

REFS = {
    "qa_001": {
        "profile": "SELECT city, segment, signup_date FROM customers WHERE customer_id=42",
        "order_summary": "SELECT COUNT(*) AS orders, ROUND(SUM(order_total),2) AS spend FROM orders WHERE customer_id=42",
        "last_order": """SELECT order_date,status,channel FROM orders WHERE customer_id=42 AND order_date=(
            SELECT MAX(order_date) FROM orders WHERE customer_id=42)""",
        "purchases": """SELECT i.order_item_id,i.product_id,p.name,i.line_total FROM orders o
            JOIN order_items i USING(order_id) JOIN products p USING(product_id) WHERE o.customer_id=42
            ORDER BY i.line_total DESC, i.order_item_id LIMIT 5"""},
    "qa_005": {"ranked_products": """WITH sold AS (SELECT product_id,SUM(quantity) AS units_sold
            FROM order_items GROUP BY product_id), ranked AS (SELECT *,RANK() OVER (ORDER BY units_sold DESC) AS pos FROM sold)
            SELECT r.product_id,p.name,p.category,r.units_sold,r.pos FROM ranked r JOIN products p USING(product_id)
            WHERE r.pos <= 10 ORDER BY units_sold DESC,r.product_id"""},
    "qa_017": {
        "winning_order": """SELECT order_id,order_total FROM orders WHERE customer_id=914 AND order_total=(
            SELECT MAX(order_total) FROM orders WHERE customer_id=914)""",
        "line_items": """WITH winner AS (SELECT order_id FROM orders WHERE customer_id=914 AND order_total=(
            SELECT MAX(order_total) FROM orders WHERE customer_id=914))
            SELECT i.product_id,p.name,p.category,i.quantity,i.unit_price,i.line_total
            FROM winner JOIN order_items i USING(order_id) JOIN products p USING(product_id) ORDER BY i.order_item_id"""},
    "qa_019": {
        "order_count": """SELECT COUNT(*) AS orders FROM orders o JOIN customers c USING(customer_id)
            WHERE c.city='San Diego' AND o.order_date>='2022-01-01' AND o.order_date<'2023-01-01'""",
        "channels": """SELECT channel,COUNT(*) AS orders FROM orders o JOIN customers c USING(customer_id)
            WHERE c.city='San Diego' AND o.order_date>='2022-01-01' AND o.order_date<'2023-01-01' GROUP BY channel ORDER BY channel"""},
    "qa_020": {"avg_by_segment": """SELECT c.segment, AVG(o.order_total) AS average FROM orders o
            JOIN customers c USING(customer_id) GROUP BY c.segment ORDER BY c.segment"""},
    "qa_021": {"by_city": """WITH ordered AS (SELECT c.city,o.order_total, ROW_NUMBER() OVER (
            PARTITION BY c.city ORDER BY o.order_total) AS pos, COUNT(*) OVER (PARTITION BY c.city) AS n
            FROM orders o JOIN customers c USING(customer_id)) SELECT city, COUNT(*) AS orders,
            AVG(order_total) AS average, AVG(CASE WHEN pos IN ((n+1)/2,(n+2)/2) THEN order_total END) AS median
            FROM ordered GROUP BY city ORDER BY city"""}
}
RULES = {
    "qa_001":"All three profile fields, count and spend, latest order date/status/channel, and the most expensive five purchased lines (or all if fewer), identifiable by product or item and amount in decreasing order.",
    "qa_005":"Exactly ten products ranked by total quantity sold (descending). Include ID, name, category and units for each. Allow permutations within ties and any selection of the last cutoff tie.",
    "qa_017":"Identify the winning order of customer 914. List every actual product line with ID, name, category, quantity, unit price and extended amount.",
    "qa_019":"State the 2022 San Diego order count and present every observed channel and its count. A complete breakdown alone supplies a derivable total, recorded separately from explicitly answering it.",
    "qa_020":"Associate each of the three specified customer segments with its arithmetic mean order_total over orders in that segment.",
    "qa_021":"For every customer city, give the number of orders plus arithmetic mean and median of the per-order totals. Any city order is acceptable."
}


def freeze():
    cases = {c["id"]:c for c in map(json.loads,CASES.open())}
    result={"cases_sha256":sha(CASES),"csv_sha256":{p.name:sha(p) for p in sorted(DATA.glob("*.csv"))},
            "eligibility":"Six previously returned unchecked development answers. All are ineligible for original or A1 asserted score. Complete requires every requested field; partial = at least one substantively correct part; wrong = returned, no correct substantive part; unavailable = no evaluable final answer or failed backend.",
            "numeric":"Exact counts, cents for extended amounts. Means and medians accept correct conventional cent rounding (including a half-cent tie) or greater precision. Evaluate supplementary unsupported claims separately.",
            "cases":[]}
    with database() as db:
        for cid,parts in REFS.items():
            r={"id":cid,"question":cases[cid]["question"],"rule":RULES[cid],"parts":{}}
            for name,query in parts.items():
                cursor=db.execute(query)
                r["parts"][name]={"sql":" ".join(query.split()),"columns":[c[0] for c in cursor.description],"rows":cursor.fetchall()}
            result["cases"].append(r)
    return result

if __name__=="__main__":
    print(json.dumps(freeze(),indent=2,ensure_ascii=False))
