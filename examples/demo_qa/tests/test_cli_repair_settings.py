import os
import sys

import pytest

from examples.demo_qa import cli


@pytest.mark.parametrize("command,handler", [
    (["chat", "--data", ".", "--schema", "schema.yaml"], "handle_chat"),
    (["batch", "--data", ".", "--cases", "cases.json", "--schema", "schema.yaml"], "handle_batch"),
    (["case", "run", "sample", "--data", ".", "--cases", "cases.json", "--schema", "schema.yaml"],
     "handle_case_run"),
])
@pytest.mark.parametrize("override", [None, "off"])
def test_local_capture_settings_reach_execution_without_overriding_environment(
    tmp_path, monkeypatch, command, handler, override
):
    dump_dir = str(tmp_path / "private-dumps")
    (tmp_path / ".env.demo_qa").write_text(
        f"{cli.ENV_CAPTURE}=failed\n{cli.ENV_DUMP_DIR}={dump_dir}\n"
    )
    monkeypatch.setattr(cli, "ROOT", tmp_path)
    for name in (cli.ENV_CAPTURE, cli.ENV_DUMP_DIR):
        monkeypatch.delenv(name, raising=False)
    if override is not None:
        monkeypatch.setenv(cli.ENV_CAPTURE, override)
    observed = {}

    def run(args):
        observed.update({name: os.environ.get(name) for name in (cli.ENV_CAPTURE, cli.ENV_DUMP_DIR)})
        return 0

    monkeypatch.setattr(cli, handler, run)
    monkeypatch.setattr(sys, "argv", ["demo_qa", *command])
    with pytest.raises(SystemExit) as result:
        cli.main()
    assert result.value.code == 0
    assert observed == {cli.ENV_CAPTURE: override or "failed", cli.ENV_DUMP_DIR: dump_dir}
