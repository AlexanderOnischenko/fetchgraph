"""Run the native demo batch with a private response tape, or replay an existing tape."""
import hashlib
import json
import os
from pathlib import Path

from examples.demo_qa import cli
from examples.demo_qa.llm.openai_adapter import OpenAILLM


def main():
    os.umask(0o077)
    mode = os.environ["LOOP_MODE"]
    tape = Path(os.environ["LOOP_TAPE"])
    upstream = OpenAILLM.__call__
    if mode == "record":
        stream = tape.open("x", encoding="utf-8")
    elif mode == "replay":
        recordings = {}
        for line in tape.read_text().splitlines():
            entry = json.loads(line)
            key = (entry["sender"], entry["prompt_sha256"])
            if key in recordings and recordings[key] != entry["response"]:
                raise ValueError("Multiple recorded responses for this prompt")
            recordings[key] = entry["response"]
    else:
        raise ValueError("Expected record or replay")

    def invoke(self, prompt, /, sender):
        digest = hashlib.sha256(prompt.encode()).hexdigest()
        if mode == "replay":
            if (sender, digest) not in recordings:
                raise ValueError(f"No frozen response for changed {sender} prompt")
            return recordings[sender, digest]
        response = upstream(self, prompt, sender)
        stream.write(json.dumps(dict(sender=sender, prompt_sha256=digest, response=response)) + "\n")
        stream.flush()
        return response

    OpenAILLM.__call__ = invoke
    try:
        cli.main()
    finally:
        OpenAILLM.__call__ = upstream
        if mode == "record":
            stream.close()


if __name__ == "__main__":
    main()
