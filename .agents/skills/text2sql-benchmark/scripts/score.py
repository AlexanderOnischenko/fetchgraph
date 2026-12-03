"""Score immutable, full demo_qa batch folders. Uses only the standard library."""
import argparse
import hashlib
import json
import sys
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_rows(text):
    if text.lstrip().startswith("["):
        return json.loads(text)
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def by_id(rows):
    items = {}
    for row in rows:
        key = str(row["id"])
        require(key not in items, f"Duplicate case {key}")
        items[key] = row
    return items


def score(folder, cases, cases_hash):
    meta = json.loads((folder / "run_meta.json").read_text())
    require(meta["results_complete"] is True and meta["interrupted"] is False
            and meta["run_status"] in {"SUCCESS", "FAILED"}, "Incomplete run")
    filters = meta["selected_filters"]
    require(not any(filters[k] for k in ("only_failed", "only_missed", "plan_only")),
            "Diagnostic run")
    require(meta["inputs"]["cases_hash"] == cases_hash, "Cases content changed")
    rows = by_id(read_rows((folder / "results.jsonl").read_text()))
    require(rows.keys() == cases.keys(), "Results do not cover the frozen suite")
    for key in ("suite_case_ids", "selected_case_ids"):
        require(sorted(meta[key]) == sorted(cases), f"Incomplete {key}")
    require(meta["planned_total"] == meta["executed_total"] == len(rows), "Count mismatch")
    passed = set()
    scored = 0
    for key, case in cases.items():
        row = rows[key]
        status = row["status"]
        if case.get("skip"):
            require(status == "skipped", f"Skip mismatch for {key}")
            continue
        scored += 1
        checked = any(case.get(k) for k in ("expected", "expected_regex", "expected_contains"))
        require(row["checked"] is checked, f"Assertion coverage changed for {key}")
        allowed = {"ok", "mismatch", "error", "failed"} if checked else {"unchecked", "error", "failed"}
        require(status in allowed, f"Unexpected status {status} for {key}")
        if status in {"ok", "mismatch"}:
            require(row["expected_check"]["passed"] is (status == "ok"),
                    f"Assertion disagrees with status for {key}")
        if status == "ok":
            passed.add(key)
    require(scored > 0, "Empty denominator")
    signature = {k: meta["inputs"][k] for k in ("cases_hash", "schema_hash", "config_hash")}
    signature.update(data=meta["data_fingerprint"]["hash"], llm=meta["llm"],
                     semantic=meta["enable_semantic"], scope=filters["scope_hash"])
    report = dict(run_id=meta["run_id"], run=str(folder.resolve()), ok=len(passed),
                  denominator=scored, percent=round(100 * len(passed) / scored, 4))
    return report, passed, signature


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", type=Path, required=True)
    parser.add_argument("--base", type=Path, required=True)
    parser.add_argument("--new", type=Path)
    parser.add_argument("--confirm-base", type=Path)
    parser.add_argument("--confirm-new", type=Path)
    parser.add_argument("--target-id", action="append", default=[],
                        help="Preidentified failing case (repeatable)")
    args = parser.parse_args()
    require(bool(args.confirm_base) == bool(args.confirm_new), "Supply both confirmation runs")
    require(args.new or not (args.confirm_base or args.target_id), "Supply a candidate run")
    data = args.cases.read_bytes()
    cases = by_id(read_rows(data.decode("utf-8")))
    digest = hashlib.sha256(data).hexdigest()
    base, old_pass, signature = score(args.base, cases, digest)
    report = {"base": base}
    if args.new:
        new, new_pass, new_signature = score(args.new, cases, digest)
        require(signature == new_signature, "Different dataset, schema, scope or model settings")
        delta = len(new_pass) - len(old_pass)
        report.update(candidate=new, delta_ok=delta, improved=delta > 0,
                      fixed=sorted(new_pass - old_pass), regressed=sorted(old_pass - new_pass))
        common_fixes = new_pass - old_pass
        conservative = new
        gains_positive = delta > 0
        if args.confirm_base:
            parent, parent_pass, parent_sig = score(args.confirm_base, cases, digest)
            repeat, repeat_pass, repeat_sig = score(args.confirm_new, cases, digest)
            require(signature == parent_sig == repeat_sig, "Confirmation profile changed")
            ids = {run["run_id"] for run in (base, new, parent, repeat)}
            require(len(ids) == 4, "Confirmation requires independent runs")
            common_fixes &= repeat_pass - parent_pass
            conservative = min((new, repeat), key=lambda run: run["ok"])
            gains_positive = (gains_positive and repeat["ok"] > parent["ok"]
                              and conservative["ok"] > base["ok"])
            report.update(confirmation_base=parent, confirmation_candidate=repeat,
                          confirmation_fixed=sorted(repeat_pass - parent_pass),
                          confirmation_regressed=sorted(parent_pass - repeat_pass))
        report["candidate_reference"] = conservative
        if args.target_id:
            reproduced = common_fixes.intersection(args.target_id)
            report.update(reproduced_target_ids=sorted(reproduced),
                          score_gate_passed=gains_positive and bool(reproduced))
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, TypeError) as error:
        sys.exit(f"Unscorable run: {error}")
