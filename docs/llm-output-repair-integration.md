# Structured output repair integration

FetchGraph pins the published PyPI distribution `structured-output-repair==0.4.0`.
It provides the existing `llm_output_repair` Python import and `llm-repair` CLI.
The dependency uses a version pin in `pyproject.toml`, with no Git or wheel URL.

## Setup

```bash
git checkout dev
# When upgrading an environment containing the old distribution:
python -m pip uninstall -y llm-output-repair
python -m pip install -e '.[dev,mcp,demo]'
```

## Private crash recording

Recording is **off** by default. A path on its own never enables
capture. To opt in, set the mode before starting Fetchgraph or the demo QA
benchmark:

```bash
export FETCHGRAPH_REPAIR_CRASH_CAPTURE=failed
```

The default is the shared per-user directory provided by the repair library.
On macOS it is `~/Library/Application Support/LLM-output-repair/dumps`.
Set `FETCHGRAPH_REPAIR_DUMP_DIR` to an absolute private directory to override it.

To opt in for all local demo QA invocations, put
`FETCHGRAPH_REPAIR_CRASH_CAPTURE=failed` in the repository root's ignored
`.env.demo_qa`. The demo CLI reads it for `chat`, `case run`, and `batch`,
including the corresponding Make targets. An explicit environment setting,
such as `FETCHGRAPH_REPAIR_CRASH_CAPTURE=off`, takes precedence.

Allowed modes are `off` (default, no capture, even if a stale directory
variable remains) and `failed` (capture final parser failures). To disable
capture again, restart the application with:

```bash
export FETCHGRAPH_REPAIR_CRASH_CAPTURE=off
```

An invalid mode, or `failed` with an invalid or inaccessible directory,
raises a configuration error **at parser/engine construction, before LLM
inference**. The application logs `LLM repair crash capture: OFF` or
`LLM repair crash capture: FAILED storage=<path>` at INFO level.
Capture mode and destination are resolved when a parser/engine is built,
not per LLM output: changing environment variables cannot flip an existing
instance. Directly injecting `CrashRecorder` into a parser is also an
explicit opt-in. As before, write failures during capture do not mask the
parser's exception.

`JsonParser` uses the library's tolerant repair by default, retaining
JSON arrays and prose extraction. `PlanParser` defaults to conservative
`safe` policy. The Retrieval API's planning and answer parsing also use
`parse_json(policy="safe")`. Fetchgraph keeps its own domain validation:
an invalid selector, plan structure or citation remains invalid even if the
syntax was repairable.

Only final library parsing errors are captured. Raw inputs are *unredacted*.
No upload or automatic inference is performed. The library provides offline
`llm-repair replay`, explicit `promote` and `verify` commands, and
deduplication of exact repeated failures.

## Release gate

1. Install the pinned PyPI distribution and run the offline repair integration,
   Retrieval API, and full regression tests.
2. Compare the demo QA baseline with fixed inputs and model settings. Keep
   frozen-plan replay and fresh inference measurements distinct.
3. Build wheel and sdist, checking their metadata uses the released dependency.
4. Include the verified integration in `dev` before preparing a FetchGraph release.

The verified 0.4.0 wheel SHA256 is
`fd774a67fd60de3b2849cb2b9782073e0f89d835dd116085b465e9e9ac0b7cc3`.
