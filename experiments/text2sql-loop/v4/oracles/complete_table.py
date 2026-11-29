"""Check the registered product quantity question against independent SQL."""
import argparse
import json
from pathlib import Path

from register import CASES, database, sha


def read_results(path):
    items = list(map(json.loads, path.read_text().splitlines()))
    cases = {r["id"]: r for r in items}
    if len(cases) != len(items):
        raise ValueError("Case IDs are repeated")
    return cases


def assess(before, after):
    key = "prod_top_003"
    control, treatment = map(read_results, (before, after))
    if key not in treatment or not set(treatment) <= set(control):
        raise ValueError("The registered case and its control are required")
    a, b = (Path(x[key]["artifacts_dir"]) for x in (control, treatment))
    prior_plan, plan = a / "plan.json", b / "plan.json"
    assert sha(plan) == sha(prior_plan)
    [compact] = json.loads((b / "context.json").read_text()).values()
    table = json.loads(compact)
    assert table["columns"] == ["product_id", "total_quantity"]
    with database() as db:
        expected = db.execute("SELECT product_id, SUM(quantity) FROM order_items GROUP BY product_id").fetchall()
    actual = table["rows"]
    exact = (all(len(row) == 2 and all(type(v) is int for v in row) for row in actual)
             and sorted(map(tuple, actual)) == sorted(expected))
    if not exact:
        raise ValueError("The complete table differs from the independent grouped sums")
    maximum = max(total for _, total in expected)
    remaining = set(treatment) - {key}
    changed = sorted(cid for cid in remaining if any(
        control[cid].get(k) != treatment[cid].get(k) for k in ("status", "answer", "error", "checked", "expected_check")))
    return {"id": key, "cases_sha256": sha(CASES), "plan_sha256": sha(plan),
            "cases_compared": len(treatment), "other_changed_ids": changed,
            "complete_rows_match_sql": len(expected), "all_rows_exact": exact,
            "context_sha256": sha(b / "context.json"), "expected_maximum": maximum,
            "before": control[key]["status"], "after": treatment[key]["status"],
            "final_exact": (treatment[key]["answer"] or "").strip() == str(maximum)}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("control", type=Path)
    p.add_argument("treatment", type=Path)
    opts = p.parse_args()
    print(json.dumps(assess(opts.control, opts.treatment), indent=2))
