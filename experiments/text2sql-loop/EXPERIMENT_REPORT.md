# Seven recovered answers from exact integer equality

Fetchgraph's NL question → structured relational plan → SQL / Pandas execution pipeline passed **147 of 175** frozen retail assertions, up from **140 of 175**. All seven improvements were prior mismatches. All prior checked passes stayed green. The grade for each new pass also has a matching single-cell result from an independently written SQLite query. The native retail harness exercised Pandas. A separate execution check exercised the SQL provider.

## Setup and outcome

Protocol v1 started from dev `4ce87e13ade05f8ee06da17ac3fa2568743eed56`. The measured control was `add2871a78d85eadd35da835a588bd847911adcd` and the selected product commit was `2925ad0c16af79b03c7ba254bdf927fb48242297`. The cases JSONL SHA-256 was `b7db76b26d507eaf05a774c2d43494a063d6a5991374e1319814e233f6b459fa`. The model configuration hash was `65860884b6203faa78c4df1740dbda065afdaeec295d684c367e9f7a9e7d5ccb`. Both arms used the same proxy endpoint, `default` alias backed by `qwen3.5:9b-q4_K_M`, temperatures 0.0/0.2, cached responses and SAFE parser 0.2.2. Model weight digest and random seed were unavailable. The manifest includes data, prompts, scorer, actual dependency and wheel hashes.

The testable prediction was that a canonical decimal string in an equality predicate on an integer field would retrieve the intended rows. The existing Pandas path compared an integer series to a string and could produce an empty context. The previous soft SQL comparison could also match additional numeric keys. For example, a search for 12 could include 112. The operator inspected previous run `78f55016` for development and froze a new full baseline. The assessor registered the separate logistics holdout before any product change.

| Full retail run | Control db8caa1b | Final 71cf9afa |
|---|---:|---:|
| Completed questions / scheduled | 200/200 | 200/200 |
| Passed / eligible original assertions | 140/175 (80%) | 147/175 (84%) |
| Built and normalized plan, all traced selectors shape-valid | 175 | 175 |
| Final JSON rejection | 25 | 25 |
| Column-resolution failures during fetch | 13 | 13 |
| Fetch and synthesis completed | 162 | 162 |
| Checked answer mismatches | 16 | 9 |
| Unasserted questions / unasserted completions | 25 / 6 | 25 / 6 |
| Skipped / uncompleted | 0 / 0 | 0 / 0 |

The paired checked transitions were 7 fail → pass, 0 pass → fail, 140 pass → pass and 28 fail → fail. The 28 remaining checked failures comprise 17 JSON errors, 2 column errors and 9 mismatches. Of the 25 questions without assertions, 8 failed parsing and 11 failed column resolution. There were three observed terminal failure families on the whole cohort. There were no separately classified relation-path or transport failures in the final run. The 25 parser errors map to the same nine input digests as the previous private crash archive. Seventeen responses were empty and the eight other rejected inputs occurred once each.

This is a census of the fixed cohort. For scale, descriptive 95% Wilson intervals are 73.5–85.3% and 77.8–88.7% under an independent-question sampling assumption. The questions include related templates and were used in development. These intervals cannot quantify production uplift.

## Evidence for the mechanism

The native path was demo_qa batch → AgentRunner → BaseGraphAgent → PlanParser / JsonParser → PlanNormalizer and relational selector normalization → provider fetch → synthesis → the original answer grader. The change binds a canonical, signed 64-bit decimal spelling on an already identified integer root column. Pandas verifies numeric physical storage before conversion. SQL binds the value as a parameter in the existing comparison. Other spellings retain their backend's established handling. Text identifiers, NULL filtering and integer precision have direct regression coverage.

All 200 planner prompts and responses matched in order. The seven newly correct contexts changed seven of 162 synthesis prompts. On baseline-tape replay the final code preserved every original green and reached synthesis with seven prompts absent from the tape. The harness marked those answers unavailable. The full endpoint trial supplied those answers. Replaying the resulting final tape offline reproduced all 200 answers, errors and assertion results.

The changed cases were `cust_323_segment`, `cust_536_city`, `cust_804_signup`, `cust_875_last`, `cust_920_city`, `prod_303_price` and `prod_14_sold_rev`. On ten deliberately selected development plans, the independent single-cell queries scored Pandas 2/10 → 9/10 and SQL 8/10 → 9/10. The seven fixes account for the Pandas delta. Two other retail assertions appear inconsistent with the frozen data. For product 112, SQLite gives 17 units and revenue 5757.73, whereas the assertions expect 9 and 1741.18. Both remain scored as failures. No oracle edits were made.

The independent assessor, gpt-6.2-astra at high reasoning, sealed nine synthetic intents at `d4008bfd0d75462c6d04154d9829b6fd4f8ce609`. On both control and candidate, SQLite passed 9/9 and Pandas 8/9. Eight of nine intents passed on both. The persistent Pandas failure accepts an ambiguous repeated-entity alias. This holdout checks relational denotations across two backends and has no string-on-integer case. Its 17/18 supplies a regression check. The seven recovered retail cases supply the direct evidence for the mechanism.

## Rejected alternatives and stopping decision

Two earlier revisions of the integer rule failed adversarial checks. The first rejected previously accepted strict SQLite numeric spellings. An early float guard also missed float16 and float32 rounding boundaries. The second revision still lost a valid string lookup when physical Pandas data disagreed with the descriptor. Binding after loading the physical series fixed the last case.

A separate fallback for an unqualified scalar COUNT found the correct joined column in `geo_003`. It silently broke a valid SQLite query on a complete schema. With root `shelf(id, Qty)`, two root rows and left-joined `box(shelf_id, qty)` containing (1,7) and (1,NULL), bare `qty` in the old provider selected root `Qty` and counted three rows. The proposed resolver redirected it to the joined `qty` and counted one. The prototype was withdrawn. Further join inference requires a binding contract that covers existing physical identifier resolution and multiplicity.

QUALITY_FRONTIER_VERIFIED applies to the narrower selected patch. Four candidate interventions produced one accepted implementation, two superseded integer revisions and one withdrawn join prototype. The separate holdout was consulted once on the final candidate. The parser was an unchanged control, and no independent parser-only improvement was measured. Unresolved SQL/Pandas parity, empty planner outputs and inaccurate golds limit generalization.

## Resource use and reproducibility

Three complete batches went through llm-proxy, each with 200 planner and 162 synthesis responses. The baseline took 9.7 seconds, the first integer run took 18 minutes 50 seconds including the service interruption, and the final run took 23.8 seconds. Proxy logs in the final time window recorded 362 hits and zero misses. The intermediate window recorded 355 hits, eight misses and 362 successful HTTP responses. Seven distinct new synthesis prompts were necessary. Shared-proxy logs do not attribute the extra miss to a specific case. Exact generated-token counts, per-request retries and monetary cost were unavailable. Human intervention consisted of restoring the model and authorizing host execution. The final warm-cache timings measure application replay through the proxy.

Use Python 3.12 with the versions in manifest.json, the verified 0.2.2 wheel and separate worktrees for the control and final SHAs. The observer and protocol v1 grader are shared. From each checkout, set OUT to a fresh private directory and run the following commands against the configured llm-proxy. Keep the response tape private.

```bash
umask 077
mkdir -p "$OUT"
PYTHONPATH=src:. LOOP_MODE=record LOOP_TAPE="$OUT/responses.jsonl" \
  .venv/bin/python experiments/text2sql-loop/batch_evidence.py batch \
  --data _demo_data/shop --schema _demo_data/shop/schema.yaml \
  --cases examples/demo_qa/cases/retail_cases.json --out "$OUT/results.jsonl" --tag "$TAG"
```

For offline execution use `LOOP_MODE=replay`, point `LOOP_TAPE` to the saved baseline or final tape, and write to a new output directory. If the local HTTP client cannot initialize because an unrelated SOCKS proxy is configured, unset its proxy environment variables for the offline command. Verify the active import before invoking the CLI from a different checkout. The native CLI inserts its own src directory. An initial offline attempt failed during client construction, and another attempt imported the candidate instead of the intended control. Both were superseded by a control with its own extracted examples and src tree, which reproduced the baseline exactly. Native summary metadata reads HEAD at finalization. The manifest identifies the source used by each qualifying run separately.

With ARCHIVE pointing to the private campaign directory identified in manifest.json, run the following from the final experiment branch.

```bash
export PYTHONPATH=src:.
.venv/bin/python experiments/text2sql-loop/compare_runs.py \
  "$ARCHIVE/loop/baseline" "$ARCHIVE/loop/final" --runs-root "$ARCHIVE/runs"
.venv/bin/python experiments/text2sql-loop/check_retail_denotations.py \
  "$ARCHIVE/loop/baseline/results.jsonl" --runs-root "$ARCHIVE/runs"
.venv/bin/python experiments/text2sql-loop/holdout/oracle.py
.venv/bin/python -m pytest -q
```

Full Fetchgraph verification passed 643 tests with one empty-backlog skip. One sandboxed attempt was denied a local MCP transport operation; the host rerun passed. Measurements contain the stage counts, raw-input digests, per-case transitions and native run identities. Raw answers and event files reside in the private archive.

## Technical note for publication

Seven retail answers changed when we fixed how Fetchgraph compares an integer column with a quoted ID. We replayed the same 200 planner outputs, checked the retrieved values against independent SQLite queries, and ran the full NL-to-answer benchmark through our normal proxy. Checked accuracy went from 140/175 to 147/175. A separate join fix looked promising on one real failure until review found a valid SQLite count changing from three to one. We dropped it. The separate holdout stayed at 17/18 and exposed a remaining Pandas ambiguity. Those boundaries define what we can claim from this experiment.
