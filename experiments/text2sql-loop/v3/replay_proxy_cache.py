"""Complete missing synthesis observations from an existing llm-proxy cache, offline.

Requires the proxy profile used by the frozen run and its recorded cache keys.
Read only primitive cached responses. The delta is private and created once.
"""
import hashlib
import io
import json
import os
import pickle
import sqlite3
from pathlib import Path

from examples.demo_qa import cli
from examples.demo_qa.llm.openai_adapter import OpenAILLM


class PrimitiveResponse(pickle.Unpickler):
    def find_class(self, module, name):
        raise ValueError("Unexpected object in cached response")


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def main():
    os.umask(0o077)
    profile = {}
    for line in Path(os.environ["LOOP_PROXY_PROFILE"]).read_text().splitlines():
        key, sep, value = line.partition("=")
        if sep and key in {"LLM_API_BASE", "LLM_DEFAULT_MODEL_NAME", "LLM_TOP_P"}:
            profile[key] = value.strip()
    frozen = {}
    for row in map(json.loads, Path(os.environ["LOOP_TAPE"]).read_text().splitlines()):
        key = row["sender"], row["prompt_sha256"]
        if frozen.setdefault(key, row["response"]) != row["response"]:
            raise ValueError("Conflicting tape entries")
    envelopes = json.loads(Path(os.environ["LOOP_ENVELOPES"]).read_text())
    expected_keys = {(r["sender"], r["prompt_sha256"]): r["cache_key"] for r in envelopes}
    db = sqlite3.connect(Path(os.environ["LOOP_PROXY_CACHE"]).resolve().as_uri() + "?mode=ro", uri=True)
    original = OpenAILLM.__call__
    try:
        with Path(os.environ["LOOP_DELTA"]).open("x") as delta:
            def lookup(adapter, prompt, /, sender):
                key = sender, digest(prompt)
                model = profile["LLM_DEFAULT_MODEL_NAME"]
                configured, temp = adapter._select_model(sender)
                if configured != "default":
                    raise ValueError("Unexpected application model alias")
                payload = dict(model=model, messages=[{"role": "user", "content": prompt}],
                               temperature=temp, top_p=float(profile["LLM_TOP_P"]))
                identity = dict(ns="openai.chat.completions.create",
                                data=dict(base_url=profile["LLM_API_BASE"], payload=payload))
                cache_key = "chat:" + digest(json.dumps(identity, sort_keys=True, ensure_ascii=False,
                                                        separators=(",", ":")))
                if key in expected_keys and expected_keys[key] != cache_key:
                    raise ValueError("Proxy profile differs from frozen run")
                if key in frozen:
                    return frozen[key]
                if sender != "generic_synth":
                    raise ValueError("Missing frozen planner input")
                row = db.execute("SELECT value FROM cache WHERE key = ?", (cache_key,)).fetchone()
                if row is None:
                    raise ValueError("No recorded answer for this synthesis prompt")
                response = PrimitiveResponse(io.BytesIO(row[0])).load()
                if response["model"] != model:
                    raise ValueError("Cached model mismatch")
                value = response["choices"][0]["message"]["content"] or ""
                print(json.dumps(dict(sender=sender, prompt_sha256=key[1], cache_key=cache_key,
                                      response=value)), file=delta, flush=True)
                frozen[key] = value
                return value

            OpenAILLM.__call__ = lookup
            cli.main()
    finally:
        OpenAILLM.__call__ = original
        db.close()


if __name__ == "__main__":
    main()
