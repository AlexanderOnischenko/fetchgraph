"""Summarize two complete native runs without disclosing questions or model output."""
import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
from pathlib import Path

from examples.demo_qa.runner import load_cases


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_run(directory, case_ids, runs_root=None):
    path = directory / "results.jsonl"
    rows = list(map(json.loads, path.open()))
    ids = [row["id"] for row in rows]
    if ids != case_ids:
        raise ValueError("Incomplete cohort or changed ordering")
    roots = {Path(r["artifacts_dir"]).parents[1] for r in rows}
    if len(roots) != 1:
        raise ValueError("Results point to multiple native runs")
    root = roots.pop()
    if runs_root is not None:
        root = runs_root / root.name
    meta = json.loads((root / "run_meta.json").read_text())
    if not meta["results_complete"] or meta["interrupted"] or meta["executed_total"] != len(ids):
        raise ValueError("Native run did not complete")
    times = [json.loads(line)["timestamp"] for line in (root / "events.jsonl").open()]
    stages = Counter()
    families = Counter()
    prompts = {}
    parse_errors = Counter()
    tape = directory / "responses.jsonl"
    if tape.exists():
        recordings = list(map(json.loads, tape.open()))
        requests = Counter(x["sender"] for x in recordings)
        plans = [x for x in recordings if x["sender"] == "generic_plan"]
        if len(plans) != len(ids):
            raise ValueError("Missing planner recording")
    for i, row in enumerate(rows):
        events = list(map(json.loads, (root / "cases" / Path(row["artifacts_dir"]).name / "events.jsonl").open()))
        event_types = {e["type"] for e in events}
        for event in ["plan_built", "fetch_finished", "synth_finished"]:
            stages[event] += int(event in event_types)
        diagnostics = [e["diag"] for e in events if e.get("id") == "plan_normalize.spec_v1"]
        if diagnostics:
            result = all(d["selectors_valid_after"] for d in diagnostics)
            stages["all_traced_selectors_valid" if result else "invalid_traced_selector"] += 1
        error = row["error"] or ""
        if "Invalid JSON output" in error:
            families["json"] += 1
            if tape.exists():
                raw = plans[i]["response"]
                parse_errors[hashlib.sha256(raw.encode()).hexdigest()] += 1
        elif "Column not found" in error:
            families["unknown_column"] += 1
        elif row["status"] in ("error", "mismatch"):
            families["other_error" if error else "answer_mismatch"] += 1
    evidence = dict(run_id=meta["run_id"], native_metadata_sha=meta["git_sha"], tag=meta["tag"],
                    results_sha256=digest(path), statuses=Counter(row["status"] for row in rows),
                    stages=stages, failure_families=families, start=times[0], end=times[-1],
                    elapsed_s=(datetime.fromisoformat(times[-1]) - datetime.fromisoformat(times[0])).total_seconds())
    if tape.exists():
        evidence.update(successful_requests=requests, tape_sha256=digest(tape), json_error_input_counts=parse_errors)
        for role in requests:
            prompts[role] = {r["prompt_sha256"]: hashlib.sha256(r["response"].encode()).hexdigest()
                             for r in recordings if r["sender"] == role}
    return rows, evidence, prompts


def compare(baseline, candidate, cases, runs_root=None):
    ids = [case.id for case in cases]
    old, a, prompts_a = read_run(baseline, ids, runs_root)
    new, b, prompts_b = read_run(candidate, ids, runs_root)
    transitions = Counter()
    changed = {}
    for case, left, right in zip(cases, old, new, strict=True):
        if case.has_asserts:
            states = tuple(r["status"] == "ok" and r["expected_check"]["passed"] for r in (left, right))
            transitions[" -> ".join("pass" if ok else "fail" for ok in states)] += 1
        if left["status"] != right["status"]:
            changed[case.id] = [left["status"], right["status"]]
    prompt_comparison = {}
    for role in prompts_a.keys() & prompts_b.keys():
        aa, bb = prompts_a[role], prompts_b[role]
        common = aa.keys() & bb.keys()
        prompt_comparison[role] = dict(common=len(common), candidate_only=len(bb.keys() - aa.keys()),
                                       baseline_only=len(aa.keys() - bb.keys()),
                                       different_responses_to_identical_prompts=sum(aa[k] != bb[k] for k in common))
    return dict(baseline=a, candidate=b, total=len(cases), asserted=sum(c.has_asserts for c in cases),
                asserted_transitions=transitions, changed_statuses=changed, unique_prompts=prompt_comparison)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--cases", type=Path, default=Path("examples/demo_qa/cases/retail_cases.json"))
    parser.add_argument("--runs-root", type=Path, help="Location of archived native run directories")
    args = parser.parse_args()
    print(json.dumps(compare(args.baseline, args.candidate, load_cases(args.cases), args.runs_root), indent=2))
