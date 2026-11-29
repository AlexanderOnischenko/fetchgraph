"""Replay saved development fetches without invoking planning or synthesis."""
import argparse
from datetime import date, datetime
import hashlib
import json
import logging
from pathlib import Path

import numpy as np
import pandas as pd

from examples.demo_qa.provider_factory import build_provider
from examples.demo_qa.runner import build_agent
from fetchgraph.core.models import Plan
from fetchgraph.relational.schema import build_sql_provider_from_schema
from register import DATA, database


def digest(s):
    return hashlib.sha256(s.encode()).hexdigest()


def forbid_call(*args, **kwargs):
    raise AssertionError("Model access prohibited")


def json_value(value):
    if value is pd.NA:
        return {"missing":"pandas.NA"}
    if isinstance(value,np.generic):
        return value.item()
    if isinstance(value,(date,datetime)):
        return value.isoformat()
    raise TypeError(type(value).__name__)


def replay(archive, results):
    pandas,schema = build_provider(DATA, DATA/"schema.yaml")
    out={}
    with database() as db:
        providers={"pandas":pandas,"sqlite":build_sql_provider_from_schema(db,schema)}
        agents={name:build_agent(forbid_call,p).agent for name,p in providers.items()}
        for row in map(json.loads,results.open()):
            leaf=archive.joinpath(*Path(row["artifacts_dir"]).parts[-3:])
            if not (leaf/"plan.json").exists():
                assert row["status"] == "error" and row["reason"]=="Invalid JSON output (ValueError)"
                out[row["id"]]=None
                continue
            plan=Plan.model_validate_json((leaf/"plan.json").read_bytes())
            outcomes={}
            for backend,agent in agents.items():
                try:
                    items=agent._fetch(row["question"],plan)
                except AssertionError:
                    raise
                except Exception as exc:
                    outcomes[backend]={"error":digest(type(exc).__name__+":"+str(exc))}
                    continue
                # Full rows/aggregate values, not just first-ten synthesis preview.
                material={k:{"text":v.text,"data":v.raw.model_dump()} for k,v in items.items()}
                outcomes[backend]={"ok":digest(json.dumps(material,sort_keys=True,default=json_value))}
            out[row["id"]]=outcomes
    assert len(out)==200
    return out


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("archive",type=Path)
    p.add_argument("results",type=Path)
    ns=p.parse_args()
    logging.disable(logging.CRITICAL)
    print(json.dumps(replay(ns.archive,ns.results),sort_keys=True))
