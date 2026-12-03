from __future__ import annotations

import itertools
import json
import os
import time
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest

from fetchgraph.utils.path_layout import LayoutConfig, RunLayout, ensure_dirs, make_case_dir

import examples.demo_qa.batch as batch
from examples.demo_qa.batch import (
    _consecutive_passes,
    _fingerprint_dir,
    _format_healed_explain,
    _only_failed_selection,
    _only_missed_selection,
    _planned_pool_from_meta,
    bad_statuses,
    is_failure,
    render_markdown,
    write_results,
)
from examples.demo_qa.cli import build_parser
from examples.demo_qa.runner import DiffReport, RunResult, RunTimings, diff_runs
from examples.demo_qa.runs.coverage import _missed_case_ids
from examples.demo_qa.runs.layout import _latest_markers, _update_latest_markers


@pytest.mark.parametrize(
    "fail_on,require_assert",
    itertools.product(["bad", "error", "unchecked", "any", "skipped"], [False, True]),
)
def test_is_failure_matches_bad_statuses(fail_on: str, require_assert: bool) -> None:
    statuses = ["ok", "mismatch", "failed", "error", "unchecked", "plan_only", "skipped"]
    bad = bad_statuses(fail_on, require_assert)
    assert bad  # sanity check
    for status in statuses:
        assert is_failure(status, fail_on, require_assert) == (status in bad)


def test_render_markdown_uses_fail_policy() -> None:
    compare = cast(
        DiffReport,
        {
        "base_counts": {"ok": 0, "mismatch": 2, "error": 1, "failed": 0},
        "new_counts": {"ok": 1, "mismatch": 0, "error": 0, "failed": 0},
        "base_bad_total": 1,
        "new_bad_total": 0,
        "fail_on": "error",
        "require_assert": False,
        "new_fail": [],
        "fixed": [],
        "still_fail": [],
        "all_ids": [],
        },
    )
    report = render_markdown(compare, None)
    assert "- Base OK: 0, Bad: 1" in report
    assert "- New  OK: 1, Bad: 0" in report


def test_fingerprint_sensitive_to_file_changes(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    target = data / "file.txt"
    target.write_text("aaa", encoding="utf-8")
    first = _fingerprint_dir(data)

    target.write_text("bbb", encoding="utf-8")
    now = time.time() + 1
    os.utime(target, (now, now))
    second = _fingerprint_dir(data)

    assert first["hash"] != second["hash"]
    assert first["files_count"] == second["files_count"] == 1
    assert "files" not in first


def test_fingerprint_prunes_root_artifacts_without_changing_included_paths(tmp_path, monkeypatch):
    data = tmp_path / "data"
    for name in [".runs", ".cache", "nested/.runs", "nested/.cache"]:
        folder = data / name
        folder.mkdir(parents=True)
        (folder / "record").write_text(name)
    (data / "source.csv").write_text("id\n1\n")
    (data / "alias.csv").symlink_to(data / ".runs/record")
    (data / "directory_alias").symlink_to(data / "nested", target_is_directory=True)
    (data / "cycle").symlink_to(data, target_is_directory=True)
    forbidden = {data / name for name in [".runs", ".cache", "directory_alias", "cycle"]}
    scandir = os.scandir

    def guarded_scandir(path):
        assert Path(path) not in forbidden, f"Traversed excluded directory {path}"
        return scandir(path)

    monkeypatch.setattr(os, "scandir", guarded_scandir)
    result = _fingerprint_dir(data, verbose=True)
    expected = ["alias.csv", "nested/.cache/record", "nested/.runs/record", "source.csv"]
    assert [item["path"] for item in result["files"]] == expected
    assert result["files_count"] == len(expected)
    assert result["bytes_total"] == sum((data / name).stat().st_size for name in expected)
    (data / ".runs/ignored").write_text("does not change the input")
    assert _fingerprint_dir(data, verbose=True) == result


def test_fingerprint_missing_root_remains_empty(tmp_path):
    assert _fingerprint_dir(tmp_path / "missing", verbose=True) == _fingerprint_dir(tmp_path, verbose=True)


def _mk_result(case_id: str, status: str) -> RunResult:
    return RunResult(
        id=case_id,
        question="q",
        status=status,
        checked=True,
        reason=None,
        details=None,
        artifacts_dir=f"/tmp/{case_id}",
        duration_ms=1000,
        tags=[],
    )


def test_compare_is_deterministic() -> None:
    base_results = [_mk_result("b", "ok"), _mk_result("a", "ok")]
    new_results = [_mk_result("a", "failed"), _mk_result("b", "ok")]

    first = diff_runs(base_results, new_results, fail_on="bad", require_assert=False)
    second = diff_runs(list(reversed(base_results)), list(reversed(new_results)), fail_on="bad", require_assert=False)

    assert json.dumps(first, sort_keys=True) == json.dumps(second, sort_keys=True)


def test_write_results_is_deterministic(tmp_path: Path) -> None:
    out = tmp_path / "results.jsonl"
    res = _mk_result("a", "ok")

    write_results(out, [res])

    line = out.read_text(encoding="utf-8").strip()
    expected = json.dumps(res.to_json(), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    assert line == expected


def test_missed_case_ids_diff_planned_and_executed() -> None:
    planned = ["a", "b", "c", "a"]
    executed = {_mk_result("b", "ok").id: _mk_result("b", "ok")}
    assert _missed_case_ids(planned, executed) == {"a", "c"}


def test_only_failed_selection_uses_overlay_and_baseline() -> None:
    baseline = {"a": _mk_result("a", "failed"), "b": _mk_result("b", "failed")}
    overlay = {"a": _mk_result("a", "ok"), "c": _mk_result("c", "failed")}

    selection, breakdown = _only_failed_selection(
        baseline,
        overlay,
        fail_on="bad",
        require_assert=False,
        artifacts_dir=None,
        anti_flake_passes=1,
    )

    assert selection == {"b", "c"}
    assert breakdown["healed"] == {"a"}
    assert breakdown["baseline_failures"] == {"a", "b"}
    assert breakdown["new_failures"] == {"c"}


def test_only_missed_selection_uses_overlay_executed() -> None:
    baseline = {"a": _mk_result("a", "ok")}
    overlay = {"c": _mk_result("c", "ok")}

    missed, breakdown = _only_missed_selection(["a", "b", "c"], baseline, overlay)

    assert missed == {"b"}
    assert breakdown["missed_base"] == {"b", "c"}
    assert breakdown["overlay_executed"] == {"c"}


def test_only_missed_ignores_overlay_when_scope_mismatches() -> None:
    baseline = {"A": _mk_result("A", "ok")}
    overlay = {"B": _mk_result("B", "ok")}

    missed, breakdown = _only_missed_selection(
        ["A", "B", "C"],
        baseline,
        overlay,
        overlay_scope_hash="overlay_scope",
        selection_scope_hash="current_scope",
    )

    assert missed == {"B", "C"}
    assert breakdown["missed_base"] == {"B", "C"}
    assert breakdown["overlay_executed"] == set()
    assert breakdown["overlay_scope_hash"] == "overlay_scope"
    assert breakdown["overlay_scope_matches_current"] is False
    assert breakdown["overlay_ignored_reason"] == "scope_mismatch"


def test_only_missed_applies_overlay_when_scope_matches() -> None:
    baseline = {"A": _mk_result("A", "ok")}
    overlay = {"B": _mk_result("B", "ok")}

    missed, breakdown = _only_missed_selection(
        ["A", "B", "C"],
        baseline,
        overlay,
        overlay_scope_hash="scope_current",
        selection_scope_hash="scope_current",
    )

    assert missed == {"C"}
    assert breakdown["missed_base"] == {"B", "C"}
    assert breakdown["overlay_executed"] == {"B"}
    assert breakdown["overlay_scope_hash"] == "scope_current"
    assert breakdown["overlay_scope_matches_current"] is True
    assert "overlay_ignored_reason" not in breakdown


def test_only_missed_exposes_tag_match_flag_even_when_overlay_tag_missing() -> None:
    baseline = {"A": _mk_result("A", "ok")}
    overlay = {"B": _mk_result("B", "ok")}

    _, breakdown = _only_missed_selection(
        ["A", "B"],
        baseline,
        overlay,
        selection_tag="current-tag",
    )

    assert breakdown["overlay_executed"] == {"B"}
    assert "overlay_tag_matches_current" in breakdown
    assert breakdown["overlay_tag_matches_current"] is None


def test_only_failed_strict_scope_ignores_overlay_pass(tmp_path: Path) -> None:
    baseline = {"A": _mk_result("A", "failed")}
    overlay = {"A": _mk_result("A", "ok")}
    overlay_meta = {"run_id": "overlay", "scope_hash": "scope_overlay", "ended_at": "2024-01-01T00:00:00Z"}

    selection, breakdown = _only_failed_selection(
        baseline,
        overlay,
        fail_on="bad",
        require_assert=False,
        artifacts_dir=tmp_path,
        tag="t1",
        scope_hash="scope_current",
        anti_flake_passes=1,
        strict_scope_history=True,
        overlay_run_meta=overlay_meta,
        overlay_run_path=tmp_path,
        explain_selection=True,
    )

    assert selection == {"A"}
    assert breakdown["healed"] == set()
    explain_lines = cast(list[str], breakdown.get("explain", []) or [])
    assert any("overlay_scope_matches_current=False" in line for line in explain_lines)


def test_only_failed_strict_scope_allows_overlay_pass_when_scope_matches(tmp_path: Path) -> None:
    baseline = {"A": _mk_result("A", "failed")}
    overlay = {"A": _mk_result("A", "ok")}
    overlay_meta = {"run_id": "overlay", "scope_hash": "scope_current", "ended_at": "2024-01-01T00:00:00Z"}

    selection, breakdown = _only_failed_selection(
        baseline,
        overlay,
        fail_on="bad",
        require_assert=False,
        artifacts_dir=tmp_path,
        tag="t1",
        scope_hash="scope_current",
        anti_flake_passes=1,
        strict_scope_history=True,
        overlay_run_meta=overlay_meta,
        overlay_run_path=tmp_path,
        explain_selection=True,
    )

    assert selection == set()
    assert breakdown["healed"] == {"A"}


def test_only_failed_explain_notes_scope_mismatch(tmp_path: Path) -> None:
    baseline = {"A": _mk_result("A", "failed")}
    overlay = {"A": _mk_result("A", "ok")}
    overlay_meta = {"run_id": "overlay", "scope_hash": "scope_other", "ended_at": "2024-01-01T00:00:00Z"}

    _, breakdown = _only_failed_selection(
        baseline,
        overlay,
        fail_on="bad",
        require_assert=False,
        artifacts_dir=tmp_path,
        tag="t1",
        scope_hash="scope_current",
        anti_flake_passes=1,
        strict_scope_history=True,
        overlay_run_meta=overlay_meta,
        overlay_run_path=tmp_path,
        explain_selection=True,
    )

    explain_lines = cast(list[str], breakdown.get("explain", []) or [])
    assert any("ignored due to strict scope mismatch" in line for line in explain_lines)


def test_anti_flake_requires_two_passes_without_double_count(tmp_path: Path) -> None:
    artifacts_dir = tmp_path
    case_id = "x1"
    history_dir = artifacts_dir / "runs" / "cases"
    history_dir.mkdir(parents=True)
    history_file = history_dir / f"{case_id}.jsonl"
    now = "2024-01-02T00:00:00Z"
    history_entries = [
        {"status": "ok", "scope_hash": "s", "run_id": "r1", "ts": now, "timestamp": now},
    ]
    history_file.write_text("\n".join(json.dumps(e, ensure_ascii=False) for e in history_entries), encoding="utf-8")
    overlay_entry = {"status": "ok", "scope_hash": "s", "run_id": "r1", "ts": now, "timestamp": now}
    healed, _ = _consecutive_passes(
        case_id,
        overlay_entry,
        artifacts_dir / "runs" / "cases" / f"{case_id}.jsonl",
        scope_hash="s",
        passes_required=2,
        fail_on="bad",
        require_assert=False,
        strict_scope_history=True,
    )
    assert healed is False


def test_anti_flake_order_independent(tmp_path: Path) -> None:
    artifacts_dir = tmp_path
    case_id = "case-1"
    history_dir = artifacts_dir / "runs" / "cases"
    history_dir.mkdir(parents=True)
    history_file = history_dir / f"{case_id}.jsonl"
    entries = [
        {"status": "ok", "scope_hash": "s", "run_id": "r2", "ts": "2024-01-03T00:00:00Z"},
        {"status": "failed", "scope_hash": "s", "run_id": "r1", "ts": "2024-01-01T00:00:00Z"},
        {"status": "ok", "scope_hash": "s", "run_id": "r3", "ts": "2024-01-02T00:00:00Z"},
    ]
    history_file.write_text("\n".join(json.dumps(e, ensure_ascii=False) for e in entries), encoding="utf-8")
    overlay_entry = {"status": "ok", "scope_hash": "s", "run_id": "r4", "ts": "2024-01-04T00:00:00Z"}

    healed, used_entries = _consecutive_passes(
        case_id,
        overlay_entry,
        history_file,
        scope_hash="s",
        passes_required=2,
        fail_on="bad",
        require_assert=False,
        strict_scope_history=True,
    )
    assert healed is True
    assert used_entries[0]["run_id"] == "r4"


def test_anti_flake_respects_legacy_scope_when_not_strict(tmp_path: Path) -> None:
    artifacts_dir = tmp_path
    case_id = "case-legacy"
    history_dir = artifacts_dir / "runs" / "cases"
    history_dir.mkdir(parents=True)
    history_file = history_dir / f"{case_id}.jsonl"
    history_file.write_text(
        "\n".join(
            json.dumps(e, ensure_ascii=False)
            for e in [
                {"status": "ok", "scope_hash": None, "run_id": "r1", "ts": "2024-01-01T00:00:00Z"},
            ]
        ),
        encoding="utf-8",
    )
    overlay_entry = {"status": "ok", "scope_hash": "s", "run_id": "r2", "ts": "2024-01-02T00:00:00Z"}

    healed_strict, _ = _consecutive_passes(
        case_id,
        overlay_entry,
        history_file,
        scope_hash="s",
        passes_required=2,
        fail_on="bad",
        require_assert=False,
        strict_scope_history=True,
    )
    healed_migrating, _ = _consecutive_passes(
        case_id,
        overlay_entry,
        history_file,
        scope_hash="s",
        passes_required=2,
        fail_on="bad",
        require_assert=False,
        strict_scope_history=False,
    )
    assert healed_strict is False
    assert healed_migrating is True


def test_only_missed_uses_planned_pool_from_baseline_meta(tmp_path: Path) -> None:
    artifacts_dir = tmp_path
    run_dir = artifacts_dir / "runs" / "r1"
    run_dir.mkdir(parents=True)
    results_path = run_dir / "results.jsonl"
    results_path.write_text("", encoding="utf-8")
    meta = {"planned_case_ids": ["a", "b"], "selected_case_ids": ["a", "b"], "scope_hash": "s"}
    (run_dir / "run_meta.json").write_text(json.dumps(meta), encoding="utf-8")

    planned_pool = _planned_pool_from_meta(None, results_path, ["x", "y"])
    assert planned_pool == {"a", "b"}


def test_update_latest_markers_handles_tag(tmp_path: Path) -> None:
    artifacts_dir = tmp_path / "data" / ".runs"
    run_dir = artifacts_dir / "runs" / "20240101_cases"
    results_path = run_dir / "results.jsonl"
    run_dir.mkdir(parents=True)
    results_path.write_text("{}", encoding="utf-8")

    _update_latest_markers(run_dir, results_path, artifacts_dir, "feature/beta", results_complete=True)

    latest_default = _latest_markers(artifacts_dir, None)
    assert latest_default.complete.read_text(encoding="utf-8").strip() == str(run_dir)
    assert latest_default.results.read_text(encoding="utf-8").strip() == str(results_path)
    assert latest_default.any_run.read_text(encoding="utf-8").strip() == str(run_dir)
    assert latest_default.legacy_run.read_text(encoding="utf-8").strip() == str(run_dir)

    latest_tag = _latest_markers(artifacts_dir, "feature/beta")
    assert latest_tag.complete.read_text(encoding="utf-8").strip() == str(run_dir)
    assert latest_tag.results.read_text(encoding="utf-8").strip() == str(results_path)
    assert latest_tag.any_run.read_text(encoding="utf-8").strip() == str(run_dir)
    assert latest_tag.legacy_run.read_text(encoding="utf-8").strip() == str(run_dir)

    partial_dir = artifacts_dir / "runs" / "20240102_cases"
    partial_results = partial_dir / "results.jsonl"
    partial_dir.mkdir(parents=True)
    partial_results.write_text("{}", encoding="utf-8")

    _update_latest_markers(partial_dir, partial_results, artifacts_dir, "feature/beta", results_complete=False)

    refreshed_default = _latest_markers(artifacts_dir, None)
    assert refreshed_default.complete.read_text(encoding="utf-8").strip() == str(run_dir)
    assert refreshed_default.results.read_text(encoding="utf-8").strip() == str(results_path)
    assert refreshed_default.any_run.read_text(encoding="utf-8").strip() == str(partial_dir)
    assert refreshed_default.legacy_run.read_text(encoding="utf-8").strip() == str(run_dir)

    refreshed_tag = _latest_markers(artifacts_dir, "feature/beta")
    assert refreshed_tag.complete.read_text(encoding="utf-8").strip() == str(run_dir)
    assert refreshed_tag.results.read_text(encoding="utf-8").strip() == str(results_path)
    assert refreshed_tag.any_run.read_text(encoding="utf-8").strip() == str(partial_dir)
    assert refreshed_tag.legacy_run.read_text(encoding="utf-8").strip() == str(run_dir)


def test_format_healed_explain_includes_key_lines() -> None:
    healed = {"a", "b"}
    healed_details = {
        "a": [
            {"run_id": "r2", "ts": "2024-01-02T00:00:00Z", "status": "ok"},
            {"run_id": "r1", "ts": "2024-01-01T00:00:00Z", "status": "ok"},
        ]
    }
    lines = _format_healed_explain(healed, healed_details, anti_flake_passes=2, limit=2)
    assert any("Healed because last 2 results are PASS for case a" in line for line in lines)
    assert any("run_id=r2" in line and "status=ok" in line for line in lines)


def _stubbed_run_one(
    case,
    runner,
    runs_root: Path,
    *,
    plan_only=False,
    event_logger=None,
    run_dir: Path | None = None,
    run_dir_name: str | None = None,
    schema_path=None,
):
    cfg = LayoutConfig()
    run_root = run_dir or (runs_root / (run_dir_name or f"{case.id}_stub"))
    run_layout = RunLayout(data_dir=runs_root.parent.parent, run_root=run_root, run_dir_name=run_root.name, run_id="stub")
    case_layout = make_case_dir(run=run_layout, case_id=case.id, suffix=None, cfg=cfg)
    ensure_dirs(run_layout, case_layout, cfg=cfg)
    run_dir = case_layout.case_dir
    return RunResult(
        id=case.id,
        question=case.question,
        status="ok",
        checked=case.has_asserts,
        reason=None,
        details=None,
        artifacts_dir=str(run_dir),
        duration_ms=1,
        tags=list(case.tags),
        answer="ok",
        error=None,
        plan_path=str(run_dir / "plan.json"),
        timings=RunTimings(),
        expected_check=None,
    )


def _prepare_batch_inputs(tmp_path: Path) -> tuple[Path, Path, Path, Path]:
    data_dir = tmp_path / "data"
    data_dir.mkdir(exist_ok=True)
    schema_path = tmp_path / "schema.json"
    schema_path.write_text("{}", encoding="utf-8")
    cases_path = tmp_path / "cases.jsonl"
    cases_path.write_text('{"id":"c1","question":"Q?"}\n', encoding="utf-8")
    artifacts_dir = tmp_path / "artifacts"
    return data_dir, schema_path, cases_path, artifacts_dir


def _run_batch_and_meta(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    cli_config: Path | None = None,
    env_api_key: str | None = None,
) -> dict:
    data_dir, schema_path, cases_path, artifacts_dir = _prepare_batch_inputs(tmp_path)

    monkeypatch.setattr(
        batch,
        "build_provider",
        lambda data_dir, schema_path, enable_semantic=False, embedding_model=None: (SimpleNamespace(name="dummy"), None),
    )
    monkeypatch.setattr(batch, "build_llm", lambda settings: SimpleNamespace())
    monkeypatch.setattr(batch, "build_agent", lambda llm, provider: SimpleNamespace())
    monkeypatch.setattr(batch, "run_one", _stubbed_run_one)
    monkeypatch.setattr(batch, "configure_logging", lambda **kwargs: None)

    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    if env_api_key is not None:
        monkeypatch.setenv("OPENAI_API_KEY", env_api_key)

    args_list = [
        "batch",
        "--data",
        str(data_dir),
        "--schema",
        str(schema_path),
        "--cases",
        str(cases_path),
        "--artifacts-dir",
        str(artifacts_dir),
        "--events",
        "off",
        "--quiet",
    ]
    if cli_config is not None:
        args_list.extend(["--config", str(cli_config)])
    args = build_parser().parse_args(args_list)
    exit_code = batch.handle_batch(args)
    assert exit_code == 0

    run_meta_path = next((artifacts_dir / "runs").rglob("run_meta.json"))
    return json.loads(run_meta_path.read_text(encoding="utf-8"))


def test_default_config_is_discovered_and_hashed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data_dir, _, _, _ = _prepare_batch_inputs(tmp_path)
    default_config = data_dir / "demo_qa.toml"
    default_config.write_text('[llm]\napi_key="sk-default"\n', encoding="utf-8")

    run_meta = _run_batch_and_meta(tmp_path, monkeypatch, env_api_key=None)

    assert run_meta["inputs"]["config_path"] == str(default_config)
    assert run_meta["inputs"]["config_hash"] == batch._hash_file(default_config)


def test_explicit_config_path_wins(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data_dir, _, _, _ = _prepare_batch_inputs(tmp_path)
    # Default config exists but should be ignored when CLI is provided.
    default_config = data_dir / "demo_qa.toml"
    default_config.write_text('[llm]\napi_key="sk-default"\n', encoding="utf-8")
    explicit_config = tmp_path / "custom.toml"
    explicit_config.write_text('[llm]\napi_key="sk-explicit"\n', encoding="utf-8")

    run_meta = _run_batch_and_meta(tmp_path, monkeypatch, cli_config=explicit_config, env_api_key=None)

    assert run_meta["inputs"]["config_path"] == str(explicit_config)
    assert run_meta["inputs"]["config_hash"] == batch._hash_file(explicit_config)


def test_packaged_default_config_used_when_no_cli_or_data_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    run_meta = _run_batch_and_meta(tmp_path, monkeypatch, env_api_key=None)

    config_path = run_meta["inputs"]["config_path"]
    assert config_path is not None

    expected_default = Path(batch.__file__).resolve().parent / "demo_qa.toml"
    assert Path(config_path) == expected_default
    assert run_meta["inputs"]["config_hash"] == batch._hash_file(expected_default)


def test_chat_parser_supports_verbose_flag(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    schema = tmp_path / "schema.yaml"
    schema.write_text("tables: []\n", encoding="utf-8")

    args_default = build_parser().parse_args(["chat", "--data", str(data_dir), "--schema", str(schema)])
    assert args_default.verbose is False

    args_verbose = build_parser().parse_args(["chat", "--data", str(data_dir), "--schema", str(schema), "--verbose"])
    assert args_verbose.verbose is True


def test_handle_chat_keeps_endpoint_non_verbose_and_expands_diagnostics_in_verbose(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import examples.demo_qa.chat_repl as chat_repl

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    schema = tmp_path / "schema.yaml"
    schema.write_text("tables: []\n", encoding="utf-8")

    llm_settings = SimpleNamespace(
        base_url="http://localhost:8002/v1",
        plan_model="default",
        plan_temperature=0.0,
        synth_model="default",
        synth_temperature=0.2,
        timeout_s=900.0,
        retries=2,
    )
    monkeypatch.setattr(batch, "load_settings", lambda config_path, data_dir: (SimpleNamespace(llm=llm_settings), None))
    monkeypatch.setattr(batch, "configure_logging", lambda **kwargs: data_dir / ".runs" / "logs" / "chat.log")
    monkeypatch.setattr(batch, "build_llm", lambda settings: SimpleNamespace())

    captured_calls: list[dict] = []

    def _capture_start_repl(*args, **kwargs):
        captured_calls.append(kwargs)

    monkeypatch.setattr(chat_repl, "start_repl", _capture_start_repl)

    args_default = build_parser().parse_args(["chat", "--data", str(data_dir), "--schema", str(schema)])
    assert batch.handle_chat(args_default) == 0
    assert captured_calls[-1]["verbose"] is False
    assert captured_calls[-1]["diagnostics"] is None
    assert captured_calls[-1]["llm_endpoint"] == "http://localhost:8002/v1"

    args_verbose = build_parser().parse_args(["chat", "--data", str(data_dir), "--schema", str(schema), "--verbose"])
    assert batch.handle_chat(args_verbose) == 0
    assert captured_calls[-1]["verbose"] is True
    diagnostics = captured_calls[-1]["diagnostics"]
    assert diagnostics is not None
    assert any(line.startswith("Plan model:") for line in diagnostics)
    assert captured_calls[-1]["llm_endpoint"] == "http://localhost:8002/v1"
