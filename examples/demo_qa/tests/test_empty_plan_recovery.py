from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from examples.demo_qa.llm.openai_adapter import OpenAILLM


def result(content, finish, **fields):
    return SimpleNamespace(choices=[SimpleNamespace(
        message=SimpleNamespace(content=content, **fields), finish_reason=finish)])


def adapter(monkeypatch, responses):
    client = Mock()
    client.with_options.return_value = client
    client.chat.completions.create.side_effect = responses
    monkeypatch.setattr("openai.OpenAI", lambda **kwargs: client)
    return OpenAILLM(api_key="unused", base_url=None, plan_model="planner", synth_model="synth",
                     retries=2, recover_empty_plan=True), client


def test_one_recovery_preserves_sampling_and_bounds_attempts(monkeypatch):
    llm, client = adapter(monkeypatch, [result("", "length"), result("", "length")])
    assert llm("initial", sender="generic_plan", recovery_columns="shelf(id)") == ""
    first, second = [call.kwargs for call in client.chat.completions.create.call_args_list]
    assert first == dict(model="planner", temperature=0.0, messages=[dict(role="user", content="initial")])
    assert second["model"] == first["model"] and second["temperature"] == first["temperature"]
    assert second["response_format"] == {"type": "json_object"}
    assert second["messages"][0]["content"].startswith("initial\nPlanning recovery.")
    assert second["messages"][0]["content"].endswith("Physical columns: shelf(id).")
    client.with_options.assert_called_once_with(max_retries=0)


@pytest.mark.parametrize(("sender", "first"), [
    ("generic_plan", result("{}", "length")),
    ("generic_plan", result("partial", "length")),
    ("generic_plan", result("", "stop")),
    ("generic_plan", result("", "length", tool_calls=["call"])),
    ("generic_plan", result("", "length", refusal="declined")),
    ("generic_plan", result("", "length", parsed={})),
    ("generic_synth", result("", "length")),
])
def test_other_responses_keep_the_original_single_call(monkeypatch, sender, first):
    llm, client = adapter(monkeypatch, [first])
    assert llm("initial", sender=sender, recovery_columns="shelf(id)") == first.choices[0].message.content
    assert client.chat.completions.create.call_count == 1
