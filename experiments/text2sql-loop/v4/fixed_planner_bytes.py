"""Isolate downstream changes by supplying the same recorded planner bytes for each case.

This arm intervenes at planner output. New planner prompts are counted explicitly.
A synthesis response is available only for the exact prompt the application renders.
"""
from contextvars import ContextVar
import hashlib
import json
import os
from pathlib import Path
from unittest.mock import patch

from examples.demo_qa import batch, cli
from examples.demo_qa.llm.openai_adapter import OpenAILLM


def sha(text):
    return hashlib.sha256(text.encode()).hexdigest()


def main():
    os.umask(0o077)
    cases = Path("examples/demo_qa/cases/retail_cases.json")
    if hashlib.sha256(cases.read_bytes()).hexdigest() != "b7db76b26d507eaf05a774c2d43494a063d6a5991374e1319814e233f6b459fa":
        raise ValueError("Case cohort differs")
    tape = list(map(json.loads, Path(os.environ["LOOP_TAPE"]).read_text().splitlines()))
    plans = [r for r in tape if r["sender"] == "generic_plan"]
    registered = dict(zip((r["id"] for r in map(json.loads, cases.read_text().splitlines())), plans, strict=True))
    synth = {}
    for row in tape:
        if row["sender"] == "generic_synth":
            if synth.setdefault(row["prompt_sha256"], row["response"]) != row["response"]:
                raise ValueError("Conflicting synthesis observations")
    current = ContextVar("case_id")
    run_one = batch.run_one

    def observed_run(case, *args, **kwargs):
        token = current.set(case.id)
        try:
            return run_one(case, *args, **kwargs)
        finally:
            current.reset(token)

    with Path(os.environ["LOOP_CALLS"]).open("x") as log:
        def replay(adapter, prompt, /, sender):
            cid, digest = current.get(), sha(prompt)
            event = {"id": cid, "sender": sender, "prompt_sha256": digest}
            if sender == "generic_plan":
                row = registered[cid]
                value = row["response"]
                event.update(original_prompt=digest == row["prompt_sha256"], response_sha256=sha(value))
            elif sender == "generic_synth":
                value = synth.get(digest)
                event["available"] = value is not None
            else:
                raise ValueError("Unexpected sender")
            print(json.dumps(event), file=log, flush=True)
            if value is None:
                raise ValueError("No frozen response for changed generic_synth prompt")
            return value

        with patch.object(batch, "run_one", observed_run), patch.object(OpenAILLM, "__call__", replay):
            cli.main()


if __name__ == "__main__":
    main()
