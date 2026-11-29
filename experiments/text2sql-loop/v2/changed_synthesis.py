"""Execute the native batch on frozen planning bytes and acquire only a missing synthesis."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path

from examples.demo_qa import cli
from examples.demo_qa.llm.openai_adapter import OpenAILLM


def main():
    import sys
    parser = argparse.ArgumentParser()
    parser.add_argument("--tape", type=Path, required=True)
    parser.add_argument("--delta", type=Path, required=True)
    parser.add_argument("--deadline", required=True)
    opts, argv = parser.parse_known_args()
    records = {}
    for row in map(json.loads, opts.tape.open()):
        key = (row["sender"], row["prompt_sha256"])
        if key in records and records[key] != row["response"]:
            raise ValueError("Conflicting frozen responses")
        records[key] = row["response"]
    used = False
    os.umask(0o077)
    upstream = OpenAILLM.__call__
    with opts.delta.open("x") as output:
        def invoke(self, prompt, /, sender):
            nonlocal used
            digest = hashlib.sha256(prompt.encode()).hexdigest()
            if (sender, digest) in records:
                return records[sender, digest]
            remaining = (datetime.fromisoformat(opts.deadline) - datetime.now(timezone.utc)).total_seconds()
            if sender != "generic_synth" or used or remaining <= 2:
                raise RuntimeError("Changed response unavailable within observation budget")
            used = True
            self.retries = 0
            self.timeout_s = min(remaining, self.timeout_s or remaining)
            print(json.dumps(dict(started=datetime.now(timezone.utc).isoformat(), sender=sender,
                                  prompt_sha256=digest)), file=output, flush=True)
            response = upstream(self, prompt, sender)
            print(json.dumps(dict(sender=sender, prompt_sha256=digest, response=response)), file=output, flush=True)
            return response
        OpenAILLM.__call__ = invoke
        sys.argv = [sys.argv[0], *argv]
        try:
            cli.main()
        finally:
            OpenAILLM.__call__ = upstream


if __name__ == "__main__":
    main()
