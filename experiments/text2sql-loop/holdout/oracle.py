"""Frozen, synthetic denotation cohort. Run with the evaluated checkout's src on PYTHONPATH."""
from __future__ import annotations

import json
import re
import sqlite3
from collections import Counter

import pandas as pd

from fetchgraph.core.models import RawLLMOutput
from fetchgraph.parsing.plan_parser import PlanParser
from fetchgraph.planning.normalize.plan_normalizer import PlanNormalizer
from fetchgraph.relational import (
    ColumnDescriptor, EntityDescriptor, PandasRelationalDataProvider,
    RelationDescriptor, RelationJoin, SqlRelationalDataProvider,
)

# Synthetic data, written independently of retail schema, historical runs and candidates.
FIXTURE = """
CREATE TABLE district (id INTEGER PRIMARY KEY, region TEXT);
CREATE TABLE depot (id INTEGER PRIMARY KEY, district_id INTEGER, label TEXT);
CREATE TABLE parcel (id INTEGER PRIMARY KEY, depot_id INTEGER, backup_id INTEGER,
                     weight INTEGER, kind TEXT);
INSERT INTO district VALUES (8, 'east'), (9, 'west');
INSERT INTO depot VALUES (12,8,'ash'), (13,8,'elm'), (14,9,'yew');
INSERT INTO parcel VALUES (81,12,14,5,'air'), (82,12,13,5,'air'),
                          (83,13,12,9,'sea'), (84,14,12,12,'rail'),
                          (85,14,13,NULL,'sea');
"""


def where(field, op, value, entity=None):
    return dict(type="comparison", field=field, op=op, value=value, entity=entity)


def select(*fields):
    return [{"expr": f} for f in fields]


# Every positive SQL reference is run directly by SQLite, independently of Fetchgraph lowering.
# The column labels describe public QueryResult output. Compare unordered row bags.
CASES = [
    ("inclusive-boundary", "Which parcel weights are at least five and at most nine?",
     dict(select=select("weight"), filters=dict(type="logical", op="and", clauses=[
         where("weight", ">=", 5), where("weight", "<=", 9)])),
     "SELECT weight FROM parcel WHERE weight BETWEEN 5 AND 9", None),
    ("empty", "Which parcels weigh less than zero?",
     dict(select=select("id"), filters=where("weight", "<", 0)),
     "SELECT id FROM parcel WHERE weight < 0", None),
    ("disjunction", "Which parcels are air parcels or weigh more than ten?",
     dict(select=select("id"), filters=dict(type="logical", op="or", clauses=[
         where("kind", "=", "air"), where("weight", ">", 10)])),
     "SELECT id FROM parcel WHERE kind='air' OR weight>10", None),
    ("row-count-non-null", "How many parcels have a recorded weight?",
     dict(aggregations=[dict(field="weight", agg="count", alias="measured")]),
     "SELECT COUNT(weight) AS measured FROM parcel", None),
    ("group", "How many different non-null weights occur in each parcel class?",
     dict(group_by=[dict(field="kind")],
          aggregations=[dict(field="weight", agg="count_distinct", alias="variety")]),
     "SELECT kind, COUNT(DISTINCT weight) AS variety FROM parcel GROUP BY kind", None),
    ("one-hop", "Which parcel IDs use the primary depot called ash?",
     dict(select=select("id"), relations=["primary_depot"], filters=where("label","=","ash","depot")),
     "SELECT p.id FROM parcel p JOIN depot d ON p.depot_id=d.id WHERE d.label='ash'", None),
    ("two-hop", "List the parcel weights sent through districts in the east, preserving repeats.",
     dict(select=select("weight"), relations=["primary_depot", "district_of"],
          filters=where("region","=","east","district")),
     "SELECT p.weight FROM parcel p JOIN depot d ON d.id=p.depot_id "
     "JOIN district g ON g.id=d.district_id WHERE g.region='east'", None),
    ("unknown", "Return the undeclared parcel field girth.",
     dict(select=select("girth")), None, r"\bgirth\b"),
    ("ambiguous", "Filter by depot label elm when primary and reserve depots are both joined and unspecified.",
     dict(select=select("id"), relations=["primary_depot", "reserve_depot"],
          filters=where("label","=","elm","depot")), None, r"ambig"),
]


def providers(db):
    tables = ("district", "depot", "parcel")
    frames = {t: pd.read_sql_query(f"SELECT * FROM {t}", db) for t in tables}
    entities = []
    for t in tables:
        columns = [ColumnDescriptor(name=c[1], type=c[2].lower(), role="primary_key" if c[5] else None)
                   for c in db.execute(f"PRAGMA table_info({t})")]
        entities.append(EntityDescriptor(name=t, columns=columns))
    relations = []
    for name, start, field, end in (("primary_depot","parcel","depot_id","depot"),
                                    ("reserve_depot","parcel","backup_id","depot"),
                                    ("district_of","depot","district_id","district")):
        join = RelationJoin(from_entity=start, from_column=field, to_entity=end, to_column="id")
        relations.append(RelationDescriptor(name=name, from_entity=start, to_entity=end,
                                            cardinality="many_to_1", join=join))
    common = dict(name="logistics", entities=entities, relations=relations)
    return {"sql": SqlRelationalDataProvider(connection=db, **common),
            "pandas": PandasRelationalDataProvider(frames=frames, **common)}


def execute(provider, selectors):
    payload = {"context_plan": [{"provider": provider.name, "selectors": {
        "op": "query", "root_entity": "parcel", "case_sensitivity": True, **selectors}}]}
    plan = PlanParser().parse(RawLLMOutput(text=json.dumps(payload)))
    normalized = PlanNormalizer.from_providers({provider.name: provider}).normalize(plan)
    spec, = normalized.context_plan
    return provider.fetch("logistics", selectors=spec.selectors)


def grade(db, provider, selectors, sql, error_pattern):
    if sql:
        reference = db.execute(sql)
        labels = tuple(col[0] for col in reference.description)
        expected = Counter(reference.fetchall())
    try:
        result = execute(provider, selectors)
    except Exception as exc:
        if error_pattern and isinstance(exc, (ValueError, KeyError, sqlite3.OperationalError)):
            if re.search(error_pattern, str(exc), re.I):
                return "PASS"
        return f"ERROR_{type(exc).__name__}"
    if error_pattern:
        return "ACCEPTED_INVALID"
    rows = [row.data for row in result.rows]
    if any(row.related for row in result.rows):
        return "EXTRA_FIELDS"
    if result.aggregations:
        if rows:
            return "UNEXPECTED_ROWS"
        rows = [{key: agg.value for key, agg in result.aggregations.items()}]
    if any(set(row) != set(labels) for row in rows):
        return "WRONG_COLUMNS"
    actual = Counter(tuple(row[col] for col in labels) for row in rows)
    return "PASS" if actual == expected else "WRONG_DENOTATION"


if __name__ == "__main__":
    with sqlite3.connect(":memory:") as db:
        db.executescript(FIXTURE)
        db.execute("PRAGMA query_only=ON")
        systems = providers(db)
        results = {case_id: {name: grade(db, provider, selectors, sql, error_pattern)
                             for name, provider in systems.items()}
                   for case_id, _, selectors, sql, error_pattern in CASES}
        print(json.dumps(results, sort_keys=True, indent=2))
