"""Historical structural acceptance must not certify unsupported query intent."""
import json
from pathlib import Path

import pytest
from pydantic import TypeAdapter, ValidationError

import fetchgraph.tracer.handlers  # noqa: F401
from fetchgraph.relational.models import RelationalRequest
from fetchgraph.tracer.runtime import load_case_bundle, run_case


CASES = sorted((Path(__file__).parent / "fixtures/replay_cases/rejected").glob("*.case.json"))


@pytest.mark.parametrize("case_path", CASES, ids=lambda path: path.stem)
def test_unsupported_replays_preserve_the_request_and_fail_closed(case_path):
    root, context = load_case_bundle(case_path)
    result = run_case(root, context)
    expected = json.loads(case_path.with_name(case_path.name.replace(".case.json", ".expected.json")).read_text())
    assert result == expected
    note = json.loads(result["notes_last"])
    assert note["selectors_validate_before"] == note["selectors_validate_after"] == "error"
    assert note["selectors_normalization_decision"] == "keep_original_still_invalid"
    selectors = result["out_spec"]["selectors"]
    assert selectors == root["input"]["spec"]["selectors"]
    with pytest.raises(ValidationError):
        TypeAdapter(RelationalRequest).validate_python(selectors)
