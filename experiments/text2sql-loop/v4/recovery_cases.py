"""Evaluate one planning recovery after the exact recorded empty length-limited response."""
import argparse
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from examples.demo_qa.llm.factory import build_llm
from examples.demo_qa.provider_factory import build_provider
from examples.demo_qa.runner import build_agent, load_cases, run_one
from examples.demo_qa.settings import load_settings
from fetchgraph.core.models import RawLLMOutput
from fetchgraph.parsing import OutputParserException, PlanParser


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def read_tape(path):
    rows = list(map(json.loads, path.read_text().splitlines()))
    synth = {}
    for row in rows:
        if row["sender"] == "generic_synth":
            if synth.setdefault(row["prompt_sha256"], row["response"]) != row["response"]:
                raise ValueError("Conflicting synthesis observations")
    return [r for r in rows if r["sender"] == "generic_plan"], synth


def evaluate(case, plan, envelope, synth, provider, adapter, output):
    output.mkdir()
    if plan["response"] != "" or envelope["content_length"] != 0 or envelope["finish"] != "length":
        raise ValueError("Case is outside the registered recovery population")
    try:
        PlanParser().parse(RawLLMOutput(text=plan["response"]))
    except OutputParserException:
        pass
    else:
        raise ValueError("Unexpected incumbent acceptance")
    schema = "; ".join(f"{e.name}({', '.join(c.name for c in e.columns)})" for e in provider.entities)
    client = adapter.client.with_options(max_retries=0)
    seen = set()
    transport_error = None
    with (output / "calls.jsonl").open("x") as log:
        def emit(**row):
            print(json.dumps(row), file=log, flush=True)

        def invoke(prompt, /, sender):
            nonlocal transport_error
            if sender not in {"generic_plan", "generic_synth"} or sender in seen:
                raise ValueError("Attempt limit exceeded")
            seen.add(sender)
            extra = {}
            if sender == "generic_plan":
                if digest(prompt) != plan["prompt_sha256"]:
                    raise ValueError("Frozen first prompt changed")
                prompt += ("\nPlanning recovery. The response reached its length limit before emitting any answer."
                           f" Return one concise JSON plan object only, once. Physical columns: {schema}.")
                extra["response_format"] = {"type": "json_object"}
            h = digest(prompt)
            if sender == "generic_synth" and h in synth:
                emit(sender=sender, source="frozen", prompt_sha256=h, response_sha256=digest(synth[h]))
                return synth[h]
            model, temp = adapter._select_model(sender)
            emit(sender=sender, source="llm-proxy", started=datetime.now(timezone.utc).isoformat(),
                 prompt_sha256=h, model=model, temperature=temp, **extra)
            try:
                response = client.chat.completions.create(model=model, temperature=temp,
                    messages=[{"role":"user","content":prompt}], timeout=2400, **extra)
            except Exception as exc:
                transport_error = type(exc).__name__
                emit(sender=sender, ended=datetime.now(timezone.utc).isoformat(), prompt_sha256=h,
                     exception=transport_error, status_code=getattr(exc, "status_code", None))
                raise
            choice = response.choices[0]
            text = choice.message.content or ""
            (output / f"{sender}.txt").write_text(text)
            emit(sender=sender, ended=datetime.now(timezone.utc).isoformat(), prompt_sha256=h,
                 response_sha256=digest(text), finish=choice.finish_reason, model=response.model,
                 usage=response.usage.model_dump() if response.usage else None)
            return text

        result = run_one(case, build_agent(invoke, provider), output, schema_path=Path("_demo_data/shop/schema.yaml"))
        (output / "result.json").write_text(json.dumps(result.to_json(), ensure_ascii=False))
        print(case.id, result.status, flush=True)
        if transport_error:
            raise ConnectionError(f"Proxy request failed ({transport_error}); reconcile before resuming")


def main():
    opts = argparse.ArgumentParser(description=__doc__)
    opts.add_argument("ids", nargs="+")
    opts.add_argument("--output", type=Path, required=True)
    args = opts.parse_args()
    os.umask(0o077)
    args.output.mkdir(parents=True, exist_ok=True)
    data = Path("_demo_data/shop")
    runs = data / ".runs"
    plans, synth = read_tape(runs / "v3/combined.jsonl")
    envelopes = {r["prompt_sha256"]: r for r in json.loads((runs / "v2/envelopes.json").read_text())
                 if r["sender"] == "generic_plan"}
    cases = load_cases(Path("examples/demo_qa/cases/retail_cases.json"))
    cohort = {c.id: (c, plan) for c, plan in zip(cases, plans, strict=True)}
    adapter = build_llm(load_settings(data_dir=data)[0])
    if str(adapter.client.base_url).rstrip("/") != "http://localhost:8002/v1":
        raise ValueError("Unexpected endpoint")
    provider, _ = build_provider(data, data / "schema.yaml")
    for cid in args.ids:
        out = args.output / cid
        if (out / "result.json").exists():
            continue
        case, plan = cohort[cid]
        evaluate(case, plan, envelopes[plan["prompt_sha256"]], synth, provider, adapter, out)


if __name__ == "__main__":
    main()
