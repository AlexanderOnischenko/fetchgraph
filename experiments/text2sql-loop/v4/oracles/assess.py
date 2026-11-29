"""Assess one native case directory offline. Emits grades and hashes only."""
from __future__ import annotations

import argparse
import json
import logging
import math
from pathlib import Path
from numbers import Real

from examples.demo_qa.provider_factory import build_provider
from examples.demo_qa.runner import _match_expected, build_agent, load_cases
from fetchgraph.core.models import Plan
from fetchgraph.relational.models import QueryResult
from fetchgraph.relational.schema import build_sql_provider_from_schema
from register import CASES, CAT_REV, COUNTS, DATA, DEST, database, registration, sha

REGISTERED_SHA = "6d7b0ed35c6d6edf4e929bc4f113a430fb355c83b33d467d02b78fbce796a397"
LOOKUPS = {"prod_17_cat": ("products", "product_id", 17, "category"),
           "cust_top_004": ("customers", "customer_id", 656, "city")}


def same(left, right):
    if isinstance(left, bool) or isinstance(right, bool):
        return False
    if isinstance(left, Real) and isinstance(right, Real):
        return math.isclose(left, right, abs_tol=1e-8, rel_tol=0)
    return left == right


def base_name(key):
    return key.rsplit(".", 1)[-1]


def records(result):
    """Preserve cardinality, suppress ambiguous duplicate names across joined entities."""
    rows = []
    if result.aggregations and result.rows:
        return None
    for row in result.rows:
        pairs = list(row.data.items())
        for relation in row.related.values():
            pairs.extend(relation.items())
        mapped = {}
        for key, value in pairs:
            name = base_name(key)
            if name in mapped and not same(mapped[name], value):
                return None
            mapped[name] = value
        rows.append(mapped)
    if result.aggregations:
        return [{key: agg.value for key, agg in result.aggregations.items()}]
    return rows


def lookup_is_bound(case_id, selector):
    root, field, value, projected = LOOKUPS[case_id]
    cond = selector.get("filters") or {}
    columns = {base_name(s["expr"]) for s in selector.get("select", [])}
    return (selector.get("root_entity") == root and cond.get("type", "comparison") == "comparison"
            and cond.get("entity", root) in (root, None) and base_name(cond.get("field", "")) == field
            and cond.get("op") in ("=", "==", "eq") and str(cond.get("value")) == str(value)
            and projected in columns and not selector.get("aggregations") and not selector.get("group_by")
            and not selector.get("semantic_clauses"))


def matches_rows(rows, expected, columns, ordered=False):
    """Compare full cardinality and all requested columns; order only where required."""
    if len(rows) != len(expected) or not rows or any(any(c not in r for c in columns) for r in rows):
        return False
    actual = [[r[c] for c in columns] for r in rows]
    if not ordered:
        # These reference relations have unique first columns.
        actual.sort(key=lambda row: row[0])
        expected.sort(key=lambda row: row[0])
    return all(all(same(a,b) for a,b in zip(row, ref)) for row,ref in zip(actual, expected))


SUPPORT = {
    "agg_033": ((COUNTS, ("month", "orders")), ("SELECT order_id,order_date FROM orders", ("order_id","order_date"))),
    "agg_034": ((COUNTS, ("month", "orders")), ("SELECT order_id,order_date FROM orders", ("order_id","order_date"))),
    "agg_037": ((CAT_REV, ("category","revenue")),),
    "items_003": (("SELECT order_id,COUNT(*) FROM order_items GROUP BY order_id", ("order_id","items")),),
    "prod_ext_001": (("SELECT product_id, price FROM products", ("product_id","price")),),
    "prod_top_002": (("SELECT product_id,ROUND(SUM(line_total),2) FROM order_items GROUP BY product_id", ("product_id","revenue")),),
}


def year_count_matches(selector, provider, db, rows, expected):
    aggs = selector.get("aggregations", [])
    if (selector.get("root_entity") != "orders" or selector.get("group_by")
            or selector.get("relations") or selector.get("semantic_clauses")
            or len(aggs) != 1 or len(rows) != 1 or len(rows[0]) != 1):
        return False
    func, field = aggs[0]["agg"].casefold(), base_name(aggs[0]["field"])
    if not (func in ("count", "count_distinct") and field == "order_id" or func == "count" and field == "*"):
        return False
    if not same(next(iter(rows[0].values())), expected):
        return False
    # Reproject just the order IDs under the same filter to guard against an
    # unrelated predicate coincidentally counting 186 orders on either engine.
    witness = {**selector, "select": [{"expr":"orders.order_id"}], "aggregations": [], "limit": None, "offset": 0}
    projected = records(provider.fetch("date-filter membership witness", witness))
    ids = db.execute("SELECT order_id FROM orders WHERE order_date >= '2024-01-01' AND order_date < '2025-01-01'").fetchall()
    return projected is not None and matches_rows(projected, ids, ["order_id"])


def support_rows(rows, selector):
    # Recover only names whose provider aggregation explicitly carries the
    # corresponding source field and function. The original result stays intact.
    canonical = {"line_total": "revenue", "order_id": "orders", "order_item_id": "items"}
    aliases = {}
    for agg in selector.get("aggregations", []):
        field, fn = base_name(agg["field"]), agg["agg"].lower()
        if (fn,field) in {("sum","line_total"), ("count","order_id"), ("count_distinct","order_id"), ("count","order_item_id")}:
            if agg.get("alias"):
                aliases[agg["alias"]] = canonical[field]
    return [{**r, **{target:r[key] for key,target in aliases.items() if key in r}} for r in rows]


def assess_result(oracle, selector, result, provider, db):
    if not isinstance(result, QueryResult):
        return {"denotation": "wrong_result_type"}
    rows = records(result)
    pair = {"row_count": len(result.rows), "aggregates": len(result.aggregations)}
    if rows is None:
        return {**pair, "denotation": "requires_independent_review"}
    case_id = oracle["id"]
    if oracle["asserted"]:
        part = next(iter(oracle["parts"].values()))
        expected = part["rows"][0][0]
        if case_id in LOOKUPS and lookup_is_bound(case_id, selector) and len(rows) == 1:
            projected = LOOKUPS[case_id][-1]
            fields = {s.get("alias") or base_name(s["expr"]) for s in selector["select"] if base_name(s["expr"]) == projected}
            if any(same(rows[0].get(f), expected) for f in fields):
                return {**pair, "denotation": "correct"}
        if case_id == "agg_032" and year_count_matches(selector, provider, db, rows, expected):
            return {**pair, "denotation": "correct", "year_membership_verified": True}
        candidates = support_rows(rows, selector)
        for query, columns in SUPPORT.get(case_id, ()):
            if matches_rows(candidates, db.execute(query).fetchall(), columns):
                return {**pair, "denotation": "complete_inputs_for_derivation",
                        "serialized_first_ten_cover_relation": len(rows) <= 10}
        direct = len(rows) == 1 and any(same(v, expected) for v in rows[0].values())
        # Scalar equality alone does not prove the requested meaning. An analyst
        # can certify grouping/ranking, an alternative date restriction, or
        # derivation from complete inputs against the registered SQL.
        if not rows or (len(result.aggregations) == 1 and not direct):
            return {**pair, "denotation": "wrong"}
        return {**pair, "denotation": "requires_independent_review", "direct_value_on_single_row": direct}

    parts = {}
    for label, part in oracle["parts"].items():
        match = matches_rows(rows, part["rows"], part["columns"], case_id in ("qa_006","qa_009","qa_010"))
        if case_id == "qa_011" and match:
            counts = [r["orders"] for r in rows]
            match = counts == sorted(counts, reverse=True)
        parts[label] = "complete_relation" if match else "requires_independent_review"
    # Empty sets, multipart answers, aliases and unstructured insights may
    # require tracing the plan or checking further source-backed claims.
    verified = len(parts) == 1 and set(parts.values()) == {"complete_relation"}
    return {**pair, "denotation": "correct" if verified else "requires_independent_review", "parts": parts}


def forbid_llm(*args, **kwargs):
    raise AssertionError("Model calls are outside the assessor contract")


def assess(case_id, directory):
    if sha(DEST) != REGISTERED_SHA:
        raise ValueError("Frozen registration digest differs")
    oracle = json.loads(DEST.read_text())
    if oracle != json.loads(json.dumps(registration())):
        raise ValueError("Source tables, cases or independent SQL differ from registration")
    registered = {r["id"]: r for r in oracle["cases"]}[case_id]
    case = next(c for c in load_cases(CASES) if c.id == case_id)
    status_path = directory / "status.json"
    if status_path.exists():
        status = json.loads(status_path.read_text())
        if status["id"] != case_id or status["question"] != case.question:
            raise ValueError("Artifacts belong to another case")
    else:
        status = {}
    plan_path, ctx_path, answer_path = (directory / s for s in ("plan.json", "context.json", "answer.txt"))
    if not directory.is_dir() or not any(p.is_file() for p in (status_path, plan_path, directory/"error.txt")):
        raise ValueError("Native artifact directory missing")
    answer = answer_path.read_text().strip() if answer_path.exists() else None
    if status and (status.get("answer") or "").strip() != (answer or ""):
        raise ValueError("Native status and answer artifact disagree")
    check = _match_expected(case, answer)
    is_error = (directory/"error.txt").is_file() or bool(status.get("error"))
    out = {"id": case_id, "native_status": status.get("status"),
           "hashes": {p.name: sha(p) for p in (plan_path,ctx_path,answer_path,status_path) if p.exists()},
           "original_assertion": bool(check.passed and not is_error) if check else None,
           "a1_assertion": bool(check.passed and not is_error) if check else None,
           "answer_denotation": "missing" if not answer else "requires_independent_review"}
    if registered["asserted"] and answer:
        part = next(iter(registered["parts"].values()))
        expected = part["rows"][0][0]
        expected_text = f"{expected:.2f}" if case_id == "prod_top_002" else str(expected)
        out["answer_denotation"] = "correct" if answer == expected_text else "wrong_scalar_or_format"
    if not plan_path.exists():
        return {**out, "plan_available": False, "pandas": {"denotation":"unreached"}, "sqlite": {"denotation":"unreached"}}
    plan = Plan.model_validate_json(plan_path.read_bytes())
    pandas_provider, schema = build_provider(DATA, DATA / "schema.yaml")
    archived = json.loads(ctx_path.read_text()) if ctx_path.exists() else None
    out["plan_available"] = True
    with database() as db:
        providers = {"pandas": pandas_provider, "sqlite": build_sql_provider_from_schema(db, schema)}
        for name, provider in providers.items():
            agent = build_agent(forbid_llm, provider).agent
            try:
                items = agent._fetch(case.question, plan)
            except (KeyboardInterrupt, AssertionError):
                raise
            except Exception as exc:
                out[name] = {"denotation": "fetch_error", "exception_type": type(exc).__name__}
                continue
            native = {key: item.text for key, item in items.items()}
            if name == "pandas":
                out["native_context_match"] = native == archived if archived is not None else None
            if set(items) == {provider.name} and len(plan.context_plan) == 1:
                out[name] = assess_result(registered, plan.context_plan[0].selectors, items[provider.name].raw, provider, db)
            else:
                out[name] = {"denotation": "requires_independent_review", "native_providers": len(items),
                             "context_specs": len(plan.context_plan)}
    return out


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case_id")
    parser.add_argument("native_directory", type=Path)
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    print(json.dumps(assess(args.case_id, args.native_directory), indent=2))
