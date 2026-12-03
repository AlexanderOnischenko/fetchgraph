"""Probe one bounded replan on two frozen initial failures, independently of product policy."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import time

from examples.demo_qa.llm.factory import build_llm
from examples.demo_qa.provider_factory import build_provider
from examples.demo_qa.runner import build_agent, load_cases, run_one
from examples.demo_qa.settings import load_settings
from fetchgraph.core.models import RawLLMOutput
from fetchgraph.parsing.exceptions import OutputParserException
from fetchgraph.parsing.plan_parser import PlanParser

PILOTS = {
    "prod_17_cat": ("products", "product_id", 17, "category", "The response reached its length limit before emitting any answer."),
    "cust_323_city": ("customers", "customer_id", 323, "city", "The preceding response repeated the plan in two JSON documents."),
}


def sha(text):
    return hashlib.sha256(text.encode()).hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("tape", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--deadline", required=True, help="UTC ISO timestamp")
    args = parser.parse_args()
    os.umask(0o077)
    args.output.mkdir(parents=True, exist_ok=False)
    deadline = datetime.fromisoformat(args.deadline).timestamp()
    data = Path("_demo_data/shop")
    provider, _ = build_provider(data, data / "schema.yaml")
    adapter = build_llm(load_settings(data_dir=data)[0])
    client = adapter.client.with_options(max_retries=0)
    cases = load_cases(Path("examples/demo_qa/cases/retail_cases.json"))
    records = [json.loads(s) for s in args.tape.read_text().splitlines()]
    plans = {case.id: rec for case, rec in zip(cases, (x for x in records if x["sender"] == "generic_plan"), strict=True)}
    schema = "; ".join(f"{e.name}({', '.join(c.name for c in e.columns)})" for e in provider.entities)
    with (args.output / "calls.jsonl").open("x") as log:
        for case_id, (table, key, number, column, diagnosis) in PILOTS.items():
            seen = set()
            case = next(c for c in cases if c.id == case_id)
            def invoke(prompt, /, sender):
                extra = {}
                if sender == "generic_plan":
                    first = plans[case_id]
                    assert sha(prompt) == first["prompt_sha256"]
                    try:
                        PlanParser().parse(RawLLMOutput(text=first["response"]))
                    except OutputParserException:
                        pass
                    else:
                        raise ValueError("Frozen first response unexpectedly accepted")
                    prompt += f"\nPlanning recovery. {diagnosis} Return one concise JSON plan object only, once. Physical columns: {schema}."
                    extra["response_format"] = {"type": "json_object"}
                digest = sha(prompt)
                if sender in seen or deadline - time.time() < 5:
                    raise RuntimeError("Pilot attempt or time limit")
                seen.add(sender)
                call = dict(case=case_id, sender=sender, prompt_sha256=digest,
                            started=datetime.now(timezone.utc).isoformat())
                print(json.dumps(call), file=log, flush=True)
                model, temp = adapter._select_model(sender)
                resp = client.chat.completions.create(model=model, temperature=temp,
                    messages=[{"role":"user","content":prompt}], timeout=min(900, deadline-time.time()), **extra)
                response = resp.choices[0].message.content or ""
                (args.output / f"{case_id}-{sender}.txt").write_text(response)
                print(json.dumps({**call, "response_sha256":sha(response),"proxy_id":getattr(resp,"request_id",None),
                                  "finish":resp.choices[0].finish_reason,"usage":resp.usage.model_dump() if resp.usage else None}),
                      file=log, flush=True)
                return response

            if time.time() >= deadline:
                break
            result = run_one(case, build_agent(invoke, provider), args.output, schema_path=data / "schema.yaml")
            expected, = provider.frames[table].loc[provider.frames[table][key] == number, column].tolist()
            correct_cell = False
            if result.plan_path:
                specs = json.loads(Path(result.plan_path).read_text())["context_plan"]
                if len(specs) == 1:
                    try:
                        qr = provider.fetch(case.question, specs[0]["selectors"])
                        correct_cell = len(qr.rows) == 1 and list(qr.rows[0].data.values()) == [expected] and not qr.rows[0].related
                    except (KeyError, ValueError, AttributeError):
                        pass
            print(json.dumps(dict(case=case_id,graded=result.status,correct_cell=correct_cell,
                                  answer_exact=str(result.answer).strip().casefold()==str(expected).strip().casefold())), file=log, flush=True)


if __name__ == "__main__":
    main()
