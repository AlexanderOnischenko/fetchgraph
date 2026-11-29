"""Record a native demo_qa batch on the private, cache-disabled study proxy."""
import hashlib
import json
import os
import time
from pathlib import Path
from urllib.parse import urlparse

from openai.resources.chat.completions import Completions
from examples.demo_qa import cli


def main():
    os.umask(0o077)
    expected = os.environ["STUDY_BASE_URL"].rstrip("/")
    url = urlparse(expected)
    if url.hostname != "127.0.0.1" or url.port in {None, 8002} or url.path != "/v1":
        raise ValueError("Study proxy must have a separate local port")
    original = Completions.create
    with Path(os.environ["STUDY_REQUESTS"]).open("x") as log:
        def record(**event):
            print(json.dumps(event), file=log, flush=True)

        def invoke(resource, **payload):
            if str(resource._client.base_url).rstrip("/") != expected:
                raise ValueError("Unexpected endpoint for a fresh observation")
            if resource._client.max_retries != 0:
                raise ValueError("Transport retries must be disabled for paired measurements")
            body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
            key = hashlib.sha256(body.encode()).hexdigest()
            started = time.time()
            record(request=key, started=started, payload=payload)
            try:
                r = original(resource, **payload)
            except Exception as exc:
                record(request=key, ended=time.time(), exception=type(exc).__name__)
                raise
            choice = r.choices[0]
            record(request=key, ended=time.time(), response_id=r.id, model=r.model,
                   response=choice.message.content, finish=choice.finish_reason,
                   usage=r.usage.model_dump() if r.usage else None)
            return r

        Completions.create = invoke
        try:
            cli.main()
        finally:
            Completions.create = original


if __name__ == "__main__":
    main()
