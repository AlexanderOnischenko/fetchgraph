"""One paired-input planning observation through llm-proxy, followed by native grading."""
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
from fetchgraph.parsing import OutputParserException, PlanParser


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tape", type=Path)
    parser.add_argument("envelopes", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--deadline", required=True)
    args = parser.parse_args()
    deadline = datetime.fromisoformat(args.deadline).timestamp()
    os.umask(0o077)
    args.output.mkdir(exist_ok=False, parents=True)
    data = Path("_demo_data/shop")
    provider, _ = build_provider(data, data / "schema.yaml")
    adapter = build_llm(load_settings(data_dir=data)[0])
    if str(adapter.client.base_url).rstrip("/") != "http://localhost:8002/v1":
        raise RuntimeError("Unexpected proxy endpoint")
    client = adapter.client.with_options(max_retries=0)
    cases = load_cases(Path("examples/demo_qa/cases/retail_cases.json"))
    case = next(c for c in cases if c.id == "prod_17_cat")
    rows = list(map(json.loads, args.tape.read_text().splitlines()))
    planners = [r for r in rows if r["sender"] == "generic_plan"]
    first = dict(zip((c.id for c in cases), planners, strict=True))[case.id]
    assert first["response"] == ""
    envelope, = [r for r in json.loads(args.envelopes.read_text())
                 if r["prompt_sha256"] == first["prompt_sha256"]]
    assert envelope["finish"] == "length" and envelope["content_length"] == 0
    try:
        PlanParser().parse(RawLLMOutput(text=first["response"]))
    except OutputParserException:
        pass
    else:
        raise ValueError("Unexpected control acceptance")
    recorded = {r["prompt_sha256"]:r["response"] for r in rows if r["sender"] == "generic_synth"}
    asked = set()
    with (args.output / "observations.jsonl").open("x") as log:
        def emit(**values):
            print(json.dumps(values), file=log, flush=True)

        def invoke(prompt, /, sender):
            h = digest(prompt)
            if sender in asked or sender not in {"generic_plan", "generic_synth"}:
                raise RuntimeError("Unexpected extra request")
            asked.add(sender)
            if sender == "generic_synth" and h in recorded:
                emit(sender=sender, prompt_sha256=h, source="frozen_synthesis")
                return recorded[h]
            extra = {}
            if sender == "generic_plan":
                assert h == first["prompt_sha256"]
                extra["max_tokens"] = 16384
            remaining = deadline - time.time()
            if remaining <= 2:
                raise TimeoutError("Session horizon")
            model, temp = adapter._select_model(sender)
            emit(sender=sender, started=datetime.now(timezone.utc).isoformat(), prompt_sha256=h, **extra)
            response = client.chat.completions.create(
                model=model, temperature=temp, messages=[{"role":"user","content":prompt}],
                timeout=min(1200,remaining), **extra)
            choice = response.choices[0]
            text = choice.message.content or ""
            (args.output / f"{sender}.txt").write_text(text)
            emit(sender=sender, finish=choice.finish_reason, model=response.model,
                 content_length=len(text), response_sha256=digest(text),
                 usage=response.usage.model_dump() if response.usage else None)
            return text

        result = run_one(case, build_agent(invoke, provider), args.output, schema_path=data / "schema.yaml")
        products = provider.frames["products"]
        expected, = products.loc[products.product_id == 17, "category"].tolist()
        correct_cell = False
        if result.plan_path:
            specs = json.loads(Path(result.plan_path).read_text())["context_plan"]
            if len(specs) == 1:
                context = provider.fetch(case.question, specs[0]["selectors"])
                correct_cell = (len(context.rows) == 1 and list(context.rows[0].data.values()) == [expected]
                                and not context.rows[0].related and not context.aggregations)
        emit(case=case.id, grade=result.status, correct_cell=correct_cell,
             correct_answer=str(result.answer).strip().casefold() == str(expected).strip().casefold())


if __name__ == "__main__":
    main()
