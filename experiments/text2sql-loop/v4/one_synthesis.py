"""Use the existing hybrid batch observer, admitting exactly one registered synthesis request."""
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

from openai.resources.chat.completions import Completions

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from v2.changed_synthesis import main


if __name__ == "__main__":
    os.umask(0o077)
    send = Completions.create
    with Path(os.environ["LOOP_OBSERVATIONS"]).open("x") as log:
        def checked(client, **payload):
            [message] = payload["messages"]
            digest = hashlib.sha256(message["content"].encode()).hexdigest()
            if (digest != os.environ["LOOP_EXPECTED_SYNTH_SHA"] or message["role"] != "user"
                    or payload["model"] != "default" or payload["temperature"] != 0.2
                    or str(client._client.base_url).rstrip("/") != "http://localhost:8002/v1"
                    or client._client.max_retries != 0):
                raise ValueError("Request differs from registered synthesis")
            print(json.dumps({"start": datetime.now(timezone.utc).isoformat(), "prompt_sha256": digest}), file=log, flush=True)
            try:
                response = send(client, **payload)
            except Exception as exc:
                print(json.dumps({"end": datetime.now(timezone.utc).isoformat(), "exception": type(exc).__name__}), file=log, flush=True)
                raise
            choice = response.choices[0]
            print(json.dumps({"end": datetime.now(timezone.utc).isoformat(), "model": response.model,
                              "finish": choice.finish_reason, "id": response.id,
                              "response_sha256": hashlib.sha256((choice.message.content or "").encode()).hexdigest(),
                              "usage": response.usage.model_dump() if response.usage else None}), file=log, flush=True)
            return response

        with patch.object(Completions, "create", checked):
            main()
