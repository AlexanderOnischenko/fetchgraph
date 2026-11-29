"""Offline demo_qa execution at the OpenAI transport boundary, including real finish reasons."""
import hashlib
import json
import os
import sqlite3
from pathlib import Path
from types import SimpleNamespace

from openai.resources.chat.completions import Completions
from examples.demo_qa import cli
from importlib.util import module_from_spec, spec_from_file_location


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def main():
    import io
    os.umask(0o077)
    ref = Path(__file__).resolve().parents[1] / "v3/replay_proxy_cache.py"
    spec = spec_from_file_location("cache_reference", ref)
    reader = module_from_spec(spec)
    spec.loader.exec_module(reader)
    profile = {}
    for line in Path(os.environ["LOOP_PROXY_PROFILE"]).read_text().splitlines():
        name, sep, value = line.partition("=")
        if sep and name in {"LLM_API_BASE", "LLM_DEFAULT_MODEL_NAME", "LLM_TOP_P"}:
            profile[name] = value.strip()
    db = sqlite3.connect(Path(os.environ["LOOP_PROXY_CACHE"]).resolve().as_uri() + "?mode=ro", uri=True)
    tape = {}
    for rec in map(json.loads, Path(os.environ["LOOP_TAPE"]).read_text().splitlines()):
        h = rec["prompt_sha256"]
        if tape.setdefault(h, rec["response"]) != rec["response"]:
            raise ValueError("Ambiguous tape response")
    original = Completions.create
    try:
        with Path(os.environ["LOOP_CALLS"]).open("x") as log:
            def replay(self, **payload):
                if payload["model"] != "default" or len(payload["messages"]) != 1:
                    raise ValueError("Unexpected transport configuration")
                h = digest(payload["messages"][0]["content"])
                payload = dict(payload, model=profile["LLM_DEFAULT_MODEL_NAME"], top_p=float(profile["LLM_TOP_P"]))
                identity = dict(ns="openai.chat.completions.create", data=dict(base_url=profile["LLM_API_BASE"], payload=payload))
                key = "chat:" + digest(json.dumps(identity, sort_keys=True, separators=(",", ":"), ensure_ascii=False))
                row = db.execute("SELECT value FROM cache WHERE key = ?", (key,)).fetchone()
                receipt = dict(request_key=key, prompt_sha256=h, json_mode="response_format" in payload)
                if row is None:
                    print(json.dumps(dict(**receipt, available=False)), file=log, flush=True)
                    raise ValueError("Saved response unavailable for this request")
                envelope = reader.PrimitiveResponse(io.BytesIO(row[0])).load()
                choice = envelope["choices"][0]
                msg = choice["message"]
                answer = msg.get("content") or ""
                if envelope["model"] != payload["model"] or (h in tape and answer != tape[h]):
                    raise ValueError("Envelope differs from frozen identity")
                print(json.dumps(dict(**receipt, available=True, finish=choice["finish_reason"],
                                      response_sha256=digest(answer))), file=log, flush=True)
                return SimpleNamespace(choices=[SimpleNamespace(finish_reason=choice["finish_reason"],
                                                                 message=SimpleNamespace(**msg))])
            Completions.create = replay
            cli.main()
    finally:
        Completions.create = original
        db.close()


if __name__ == "__main__":
    main()
