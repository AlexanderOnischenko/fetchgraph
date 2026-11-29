"""Verify complete monthly results independently on the frozen retail CSVs."""
import argparse
from decimal import Decimal
import json
from pathlib import Path
import re

from register import database, sha


DATE = r"[0-9]{4}-(?:0[1-9]|1[0-2])"
AMOUNT = r"[0-9]+(?:[.,][0-9]{1,2})?"
PAIR = re.compile(
    rf"\s*[|*\x60]*\s*({DATE})\s*[*\x60]*\s*(?:\||→|->|:|—)\s*[*\x60]*\s*({AMOUNT})\s*[*\x60|]*\s*"
)
MONTHLY = """SELECT substr(order_date,1,7),COUNT(*),SUM(CAST(ROUND(order_total*100) AS INTEGER))
              FROM orders GROUP BY substr(order_date,1,7) ORDER BY 1"""
HEADERS = {"month", "месяц", "yyyy-mm", "год-месяц"}
REVENUE = {"выручка", "сумма выручки", "revenue", "sum order_total", "sum(order_total)", "сумма order_total"}


def cents(value):
    return Decimal(str(value).replace(",", ".")) * 100


def final_months(answer, expected):
    found = []
    for line in answer.splitlines():
        line = line.strip()
        if not line:
            continue
        match = PAIR.fullmatch(line)
        if match:
            month, amount = match.groups()
            found.append((month, cents(amount)))
            continue
        columns = [c.strip().casefold() for c in line.strip("|").split("|")]
        if not found and len(columns) == 2:
            if columns[0] in HEADERS and columns[1] in REVENUE:
                continue
            if all(re.fullmatch(r":?-{2,}:?", c) for c in columns):
                continue
        return "requires_review"
    return "correct" if found == expected else "wrong_or_incomplete"


def assess(result_file):
    [case] = map(json.loads, result_file.read_text().splitlines())
    cid = case["id"]
    assert cid in {"qa_009", "agg_034"}
    with database() as db:
        rows = db.execute(MONTHLY).fetchall()
    expected = [(m, Decimal(v)) for m, _, v in rows]
    minima = {m for m, count, _ in rows if count == min(n for _, n, _ in rows)}
    out = {"id": cid, "observed_months_in_sql": len(rows), "native": case["status"]}
    directory = Path(case["artifacts_dir"])
    context = directory / "context.json"
    if context.is_file():
        [text] = json.loads(context.read_text()).values()
        out["context_sha256"] = sha(context)
        if text.startswith('{"columns":'):
            table = json.loads(text)
            if len(table["columns"]) == 2 and all(len(row) == 2 for row in table["rows"]):
                if cid == "qa_009":
                    # Float aggregation can produce subcent binary noise in provider rows.
                    actual = [(m, cents(v)) for m, v in table["rows"]]
                    out["context_complete"] = (len(actual) == len(expected)
                        and all(m == n and abs(v-w) < Decimal("0.00001")
                                for (m, v), (n, w) in zip(actual, expected)))
                else:
                    out["context_complete"] = table["rows"] == [[m,n] for m,n,_ in rows]
    answer = (case.get("answer") or "").strip()
    if not answer:
        out["final"] = "unavailable"
    elif cid == "qa_009":
        out["final"] = final_months(answer, expected)
    else:
        out["final"] = "correct" if answer in minima else "wrong_or_incomplete"
    return out


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    print(json.dumps(assess(parser.parse_args().results), indent=2))
