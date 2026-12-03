"""Check the two open frozen median plans against independent window-query cells."""
import argparse
import hashlib
import json
from math import isclose
from pathlib import Path
import sqlite3

import pandas as pd
from examples.demo_qa.provider_factory import build_provider
from fetchgraph.relational.schema import build_sql_provider_from_schema

opts = argparse.ArgumentParser(description=__doc__)
opts.add_argument("results", type=Path)
opts.add_argument("--data", type=Path, default=Path("_demo_data/shop"))
opts.add_argument("--runs-root", type=Path)
args = opts.parse_args()
data = args.data
pandas, schema = build_provider(data, data/'schema.yaml')
with sqlite3.connect(':memory:') as db:
    for f in data.glob('*.csv'):
        pd.read_csv(f).to_sql(f.stem, db, index=False)
    db.execute("PRAGMA query_only=ON")
    sql = build_sql_provider_from_schema(db, schema)
    for rec in map(json.loads, args.results.open()):
        cid = rec["id"]
        if cid not in ("agg_010", "qa_021"):
            continue
        leaf = Path(rec["artifacts_dir"])
        if args.runs_root is not None:
            leaf = args.runs_root.joinpath(*leaf.parts[-3:])
        plan = (leaf / "plan.json").read_bytes()
        q, = json.loads(plan)['context_plan']
        results = [p.fetch(cid, q['selectors']) for p in (pandas, sql)]
        out={"case":cid,"plan_sha256":hashlib.sha256(plan).hexdigest(),"sqlite":sqlite3.sqlite_version}
        if cid == 'agg_010':
            ref, = db.execute("""
                WITH r AS (SELECT order_total x, ROW_NUMBER() OVER (ORDER BY order_total) i,
                           COUNT(*) OVER () n FROM orders WHERE order_total IS NOT NULL)
                SELECT AVG(x) FROM r WHERE i IN ((n+1)/2,(n+2)/2)
            """).fetchone()
            assert all(isclose(r.aggregations['median_order_total'].value,ref,rel_tol=0,abs_tol=1e-10) for r in results)
            out.update(median=ref,backend_matches=2)
        else:
            ref = {city:(mean,med,n) for city,mean,med,n in db.execute("""
                WITH r AS (SELECT c.city, o.order_total x, o.order_id,
                           ROW_NUMBER() OVER (PARTITION BY c.city ORDER BY o.order_total IS NULL,o.order_total) i,
                           COUNT(o.order_total) OVER (PARTITION BY c.city) n
                           FROM orders o LEFT JOIN customers c USING (customer_id))
                SELECT city, AVG(x), AVG(CASE WHEN i IN ((n+1)/2,(n+2)/2) THEN x END), COUNT(order_id)
                FROM r GROUP BY city
            """)}
            for r in results:
                rows={row.data['customers__city']:row.data for row in r.rows}
                assert len(r.rows) == len(ref) and ref.keys() == rows.keys()
                for city,(mean,med,n) in ref.items():
                    assert rows[city]['order_count']==n
                    assert isclose(rows[city]['avg_order_total'],mean,abs_tol=1e-10,rel_tol=0)
                    assert isclose(rows[city]['median_order_total'],med,abs_tol=1e-10,rel_tol=0)
            out.update(groups=len(ref),numeric_cells=3*len(ref),backend_matches=2)
        print(json.dumps(out))
