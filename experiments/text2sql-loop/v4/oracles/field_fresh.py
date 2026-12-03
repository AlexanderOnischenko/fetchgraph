"""Offline assessment of qa_004/qa_007. Run with the measured product's src and root on PYTHONPATH."""

import argparse
from contextlib import closing
from decimal import Decimal, InvalidOperation
import hashlib
import json
import logging
from pathlib import Path
import re
import subprocess

import fetchgraph
from examples.demo_qa.provider_factory import build_provider
from examples.demo_qa.runner import Case, build_agent
from fetchgraph.core.models import Plan
from fetchgraph.relational.models import QueryResult
from fetchgraph.relational.schema import build_sql_provider_from_schema
from rank_fresh import forbid
from register import CASES, DATA, database, sha

REVISIONS = {
    "4969ac5103ba0db12efaa5c197ab68acd7d64d76",
    "2ec065bc827fa4de820e8e0544cc2d1529580509",
}
SQL = {
    "qa_004": """SELECT p.product_id,p.name,p.category,SUM(CAST(ROUND(i.line_total*100) AS INTEGER)) AS cents
        FROM order_items i JOIN products p ON p.product_id=i.product_id
        GROUP BY p.product_id,p.name,p.category ORDER BY cents DESC,p.product_id""",
    "qa_007": """SELECT channel,COUNT(*) AS orders,SUM(CAST(ROUND(order_total*100) AS INTEGER)) AS cents
        FROM orders GROUP BY channel ORDER BY channel""",
}
COLUMNS = {
    "qa_004": ("id", "name", "category", "revenue"),
    "qa_007": ("channel", "orders", "revenue"),
}
HEADERS = {
    "id": {"id", "product_id", "id товара", "код товара", "идентификатор товара"},
    "name": {
        "name",
        "product_name",
        "название",
        "название товара",
        "наименование",
        "наименование товара",
    },
    "category": {"category", "категория", "категория товара"},
    "revenue": {
        "revenue",
        "total_revenue",
        "sum_line_total",
        "sum_order_total",
        "total_amount",
        "выручка",
        "общая выручка",
        "суммарная выручка",
    },
    "channel": {"channel", "канал", "канал продаж", "канал заказа"},
    "orders": {
        "orders",
        "order_count",
        "orders_count",
        "total_orders",
        "count_order_id",
        "count_distinct_order_id",
        "количество заказов",
        "число заказов",
        "заказов",
    },
}
CLEAN_NUMBER = re.compile(r"[0-9]+(?:[.,][0-9]+)?\Z")


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def canonical(label):
    label = label.strip().casefold()
    for col, names in HEADERS.items():
        if label in names:
            return col
    return None


def number(value):
    if isinstance(value, bool):
        raise ValueError
    token = str(value).strip()
    if not CLEAN_NUMBER.fullmatch(token) or re.fullmatch(r"[0-9]{1,3},[0-9]{3}", token):
        raise ValueError
    return Decimal(token.replace(",", "."))


def grade(cid, rows, reference, *, native=False, aliases=None):
    """Require a complete labeled relation. A rank tie never fixes a particular product-ID order."""
    cols = COLUMNS[cid]
    target = len(reference) if cid == "qa_007" else 10
    if len(rows) != target:
        return {"grade": "wrong_cardinality", "rows": len(rows), "required": target}
    mapped = []
    for row in rows:
        normalized = {}
        for key, v in row.items():
            field = (aliases or {}).get(key) or canonical(key)
            if field in cols:
                if field in normalized:
                    return {"grade": "review_ambiguous_headers"}
                normalized[field] = v
            elif not native:
                return {"grade": "review_unrecognized_headers"}
        if normalized.keys() != set(cols):
            return {
                "grade": "review_projection",
                "required_headers_present": len(normalized),
            }
        mapped.append(normalized)
    tol = (
        Decimal("0.000001") if native else Decimal(0)
    )  # in cents, for native binary sums
    ref = {r[0]: r for r in reference}
    seen = set()
    previous = None
    try:
        for row in mapped:
            if cid == "qa_004":
                k = number(row["id"])
                if k != k.to_integral_value() or k not in ref or k in seen:
                    return {"grade": "wrong_product_identity"}
                _, name, category, cents = ref[k]
                if row["name"] != name or row["category"] != category:
                    return {"grade": "wrong_product_attributes"}
                if cents < reference[target - 1][-1] or (
                    previous is not None and cents > previous
                ):
                    return {"grade": "wrong_membership_or_rank"}
                previous = cents
            else:
                k = row["channel"]
                if k not in ref or k in seen:
                    return {"grade": "wrong_channel_identity"}
                _, count, cents = ref[k]
                if number(row["orders"]) != count:
                    return {"grade": "wrong_order_count"}
            if abs(number(row["revenue"]) * 100 - cents) > tol:
                return {"grade": "wrong_revenue"}
            seen.add(k)
    except (InvalidOperation, ValueError, TypeError):
        return {"grade": "review_numeric_format"}
    if cid == "qa_004" and any(
        r[0] not in seen for r in reference if r[-1] > reference[target - 1][-1]
    ):
        return {"grade": "missing_higher_ranked_product"}
    return {"grade": "complete", "rows": target, "columns": len(cols)}


def final_table(cid, text, reference):
    if not text or not text.strip():
        return {"grade": "unavailable"}
    text = text.strip()
    # Unrecognized prose, markdown commentary and complex number formats require a reader.
    if text.startswith("["):
        try:

            def unique(pairs):
                if len(dict(pairs)) != len(pairs):
                    raise ValueError
                return dict(pairs)

            rows = json.loads(text, parse_float=Decimal, object_pairs_hook=unique)
            if isinstance(rows, list) and all(isinstance(r, dict) for r in rows):
                return grade(cid, rows, reference)
        except (ValueError, TypeError):
            pass
        return {"grade": "review_unrecognized_format"}
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    sep = (
        "|"
        if all("|" in line for line in lines)
        else "\t"
        if all("\t" in line for line in lines)
        else None
    )
    if not sep or len(lines) < 2:
        return {"grade": "review_unrecognized_format"}
    cells = [
        [c.strip() for c in (line.strip("|") if sep == "|" else line).split(sep)]
        for line in lines
    ]
    headers = cells.pop(0)
    if all(re.fullmatch(r":?-{2,}:?", c) for c in cells[0]):
        cells.pop(0)
    if len(set(headers)) != len(headers) or any(len(r) != len(headers) for r in cells):
        return {"grade": "review_table_shape"}
    return grade(cid, [dict(zip(headers, r)) for r in cells], reference)


def backend_grade(cid, result, plan, reference):
    if not isinstance(result, QueryResult) or result.aggregations:
        return {"grade": "wrong_result_shape"}
    aliases = {}
    if len(plan.context_plan) == 1:
        s = plan.context_plan[0].selectors
        for item in s.get("select", []) + s.get("group_by", []):
            field = item.get("expr", item.get("field", "")).split(".")[-1]
            if item.get("alias") and canonical(field):
                aliases[item["alias"]] = canonical(field)
        for a in s.get("aggregations", []):
            f = a["field"].split(".")[-1]
            fn = a["agg"]
            if fn == "sum" and (
                (cid == "qa_004" and f == "line_total")
                or (cid == "qa_007" and f == "order_total")
            ):
                aliases[a.get("alias") or f"{fn}_{a['field']}"] = "revenue"
            if fn in {"count", "count_distinct"} and f in {"order_id", "*", "1"}:
                aliases[a.get("alias") or f"{fn}_{a['field']}"] = "orders"
    rows = []
    for row in result.rows:
        normalized = {}
        for key, val in list(row.data.items()) + [
            (f"{rel}__{k}", v)
            for rel, fields in row.related.items()
            for k, v in fields.items()
        ]:
            k = (
                key.rsplit("__", 1)[-1].rsplit(".", 1)[-1]
                if key not in aliases
                else key
            )
            if k in normalized:
                return {"grade": "review_ambiguous_projection"}
            normalized[k] = val
        rows.append(normalized)
    return grade(cid, rows, reference, native=True, aliases=aliases)


def fresh_source(path, row, panda, leaf):
    events = list(map(json.loads, path.open()))
    starts = [e for e in events if "started" in e]
    if not starts or any("exception" in e for e in events):
        return "unavailable_transport"
    if len(starts) not in (1, 2) or len(events) != 2 * len(starts):
        return "unavailable_envelope"
    for s, e in zip(events[::2], events[1::2]):
        payload = s["payload"]
        if (
            s["request"]
            != digest(
                json.dumps(
                    payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")
                )
            )
            or e.get("request") != s["request"]
            or not e.get("response_id")
            or e.get("model") != "qwen3.5:9b-q4_K_M"
            or e.get("finish") is None
            or "response" not in e
            or "response_format" in payload
        ):
            return "unverified_envelope"
    position = 0

    def replay(prompt, /, sender):
        nonlocal position
        if (
            position >= len(starts)
            or sender != ("generic_plan", "generic_synth")[position]
            or starts[position]["payload"]["messages"]
            != [{"role": "user", "content": prompt}]
        ):
            raise ValueError("Native request differs from captured request")
        value = events[2 * position + 1]["response"] or ""
        position += 1
        return value

    a = build_agent(replay, panda).run_question(
        Case(id=row["id"], question=row["question"]), "private_assessment", leaf
    )
    original_plan = (
        json.loads((leaf / "plan.json").read_text())
        if (leaf / "plan.json").exists()
        else None
    )
    original_ctx = (
        json.loads((leaf / "context.json").read_text())
        if (leaf / "context.json").exists()
        else None
    )
    if position != len(starts) or (a.plan, a.context, a.error, a.answer) != (
        original_plan,
        original_ctx,
        row["error"],
        row["answer"],
    ):
        return "unverified_native_replay"
    return "matching_native_requests_envelopes_plan_context_answer"


def assess(results, saved_id=None):
    runtime = Path(fetchgraph.__file__).resolve().parents[2]
    rev = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=runtime, text=True
    ).strip()
    if (
        rev not in REVISIONS
        or subprocess.run(
            ["git", "diff", "--quiet", "HEAD", "--", "src", "examples/demo_qa"],
            cwd=runtime,
        ).returncode
    ):
        raise ValueError(
            "Run with the measured clean product checkout's src and root on PYTHONPATH"
        )
    records = list(map(json.loads, results.open()))
    [row] = [r for r in records if r["id"] == saved_id] if saved_id else records
    cid = row["id"]
    oracle_case = next(c for c in map(json.loads, CASES.open()) if c["id"] == cid)
    assert (
        cid in SQL and row["question"] == oracle_case["question"] and not row["checked"]
    )
    p, schema = build_provider(DATA, DATA / "schema.yaml")
    out = {
        "id": cid,
        "executor_sha": rev,
        "legacy_assertion": None,
        "A1_assertion": None,
        "native_status": row["status"],
    }
    path = results.parent / "requests.jsonl"
    out["native_results_sha256"] = sha(results)
    if not saved_id and path.exists():
        out["request_log_sha256"] = sha(path)
    leaf = Path(row["artifacts_dir"])
    leaf = leaf if leaf.is_absolute() else runtime / leaf
    if not leaf.exists() and saved_id:
        leaf = Path(row["artifacts_dir"]).resolve()
    if not leaf.is_dir():
        return {
            **out,
            "source": "unavailable_native_case",
            "pandas": {"grade": "unavailable"},
            "sqlite": {"grade": "unavailable"},
            "final": {"grade": "unavailable"},
        }
    out["source"] = (
        "saved_plan_replay_only"
        if saved_id
        else fresh_source(path, row, p, leaf)
        if path.exists()
        else "unavailable_request_log"
    )
    out["hashes"] = {
        n: sha(leaf / n)
        for n in ("plan.json", "context.json", "answer.txt", "status.json")
        if (leaf / n).exists()
    }
    if (leaf / "status.json").exists():
        status = json.loads((leaf / "status.json").read_text())
        assert (status["id"], status["status"], status["answer"]) == (
            cid,
            row["status"],
            row["answer"],
        )
    plan = (
        Plan.model_validate_json((leaf / "plan.json").read_bytes())
        if (leaf / "plan.json").exists()
        else None
    )
    ctx = (
        json.loads((leaf / "context.json").read_text())
        if (leaf / "context.json").exists()
        else None
    )
    ans = (
        (leaf / "answer.txt").read_text().strip()
        if (leaf / "answer.txt").exists()
        else None
    )
    assert (ans or "") == (row.get("answer") or "").strip()
    frozen = json.loads(Path(__file__).with_name("registered.json").read_text())
    assert sha(CASES) == frozen["cases_sha256"] and all(
        sha(DATA / k) == v for k, v in frozen["sources_sha256"].items()
    )
    with closing(database()) as db:
        reference = db.execute(SQL[cid]).fetchall()
        assert len(reference) == 4 if cid == "qa_007" else len(reference) >= 10
        out["reference_sha256"] = digest(json.dumps(reference, separators=(",", ":")))
        for backend, provider in (
            ("pandas", p),
            ("sqlite", build_sql_provider_from_schema(db, schema)),
        ):
            if plan is None:
                out[backend] = {"grade": "unavailable_no_plan"}
                continue
            try:
                items = build_agent(forbid, provider).agent._fetch(
                    row["question"], plan
                )
            except AssertionError:
                raise
            except Exception as e:
                out[backend] = {
                    "grade": "fetch_error",
                    "exception_type": type(e).__name__,
                }
                if backend == "pandas" and ctx is not None:
                    raise ValueError("Native saved context did not reproduce") from None
                continue
            if (
                backend == "pandas"
                and ctx is not None
                and {k: v.text for k, v in items.items()} != ctx
            ):
                raise ValueError("Saved Pandas context differs from native replay")
            if backend == "pandas":
                out["native_context_match"] = True if ctx is not None else None
            out[backend] = (
                backend_grade(cid, items[provider.name].raw, plan, reference)
                if set(items) == {provider.name}
                else {"grade": "review_context_shape"}
            )
        out["final"] = final_table(cid, ans, reference)
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("results", type=Path)
    ap.add_argument(
        "--saved-id",
        choices=list(SQL),
        help="Explicit offline diagnostic; excludes fresh provenance claims",
    )
    args = ap.parse_args()
    logging.disable(logging.CRITICAL)
    print(json.dumps(assess(args.results, args.saved_id), indent=2))
