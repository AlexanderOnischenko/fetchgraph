# Fetchgraph on structured-output-repair 0.4.0

The dependency update recovered seven correct retail answers on the same 200 planner responses, with all 148 previously correct checked answers retained. Product commit `aca777dabf59c4e1784098f712f417877a0e9149` changes the dependency and adds one Fetchgraph integration test. Prompts, SAFE mode, provider, data and retail grader are the same in both arms.

| Outcome | Fixed v2 entry, 0.2.2 | Previous selected, 0.2.2 | Release candidate, 0.4.0 |
|---|---:|---:|---:|
| Correct final answers under original assertions | 147/175 | 148/175 | 155/175 |
| Correct under separately versioned A1 | 149/175 | 150/175 | 157/175 |
| JSON failures across 200 | 25 | 25 | 17 |
| Binding errors across 200 | 13 | 12 | 12 |
| Checked answer mismatches | 9 | 9 | 10 |
| Unasserted questions completed | 6/25 | 6/25 | 6/25 |

The historical v1 control scored 140/175. Relative to the previous selected product, there were seven fail-to-pass, zero pass-to-fail, 20 fail-to-fail and 148 pass-to-pass. Eight checked plans newly reached execution. The native Pandas results and final answers for agg_007, agg_010, agg_016, agg_018, cust_323_city, cust_722_city and cust_722_orders match the original assertions and independent SQL references. For cust_top_002 both providers executed the requested sum of unit prices, about 3913.82. Independent order totals and extended line totals both give 13773.57. Moving this case from parser error to answer mismatch earns zero additional correct answers.

SQLite 3.37.0 returned the correct cell for six of the eight newly admissible plans. Its stock connection lacks MEDIAN for agg_010. Pandas produced the independently verified median of 1723.77. Registering a host-provided SQLite aggregate is a separate backend capability. For items_002 the supplied plan refers to an aggregate alias before grouping and omits the outer count. Automatically relocating matching predicates could change a valid WHERE condition. These observations provide no basis for a provider-side reinterpretation of either question.

## Compatibility and measurement

The v0.4.0 release is published in PyPI as structured-output-repair and keeps the llm_output_repair import. All 14 installed Python sources match Git tag 03719fd0601e58cabe379ccbd919ac082d85a125. The wheel digest and input identities are in manifest.json. A clean installation from the Fetchgraph and published dependency wheels passed pip check and parsed a real Plan instance, with both the old distribution and json-repair absent.

The compatibility owner adopted the release rule for one strict object followed by its verbatim labeled fenced copy. Bare, differing and partial copies retain their refusals. The issued private v8 oracle passed 201/201, compared with 185/201 on 0.2.2. The unmodified legacy v2 scored 18/19 on the candidate and 19/19 on 0.2.2. The one differing input, a86b40b7bc5c0d80, carries the same bytes and options in both corpora. The decoded value equals both the strict first object and the previously issued v8 expectation. All eight changed v7 verdicts have the same verified explanation. The original 50-route score remains 32/50 on each arm with all twelve prior gains preserved. See route-policy-matrix.json for value and oracle hashes.

The original 200-question incumbent replay matched the archived status, error and answer by ID. Eight missing synthesis responses could not be found in the response tapes. A sandboxed observer made eight unsuccessful client attempts with zero responses. Read-only lookup in the existing proxy cache recovered all eight using exact full request keys including temperature, model, base URL and top_p. The independent final replay consumed the union tape only. It reproduced all 200 answers, errors and grades from the native cache-backed run. No new inference contributed to the 155/175 result. The fresh end-to-end pair and the registered hidden set remain unevaluated.

Fetchgraph's full suite passed 666 tests with three skips. The tagged upstream suite passed 242 tests and 113 subtests. The original logistics regression retained 18/18 outcomes for nine intents on two providers. The operator used one independent gpt-6.2-astra assessor at high reasoning. The assessor verified SQL denotations and the older 50-input matrix without product-model calls.

## Offline reproduction

Use the Python 3.12 environment and frozen retail data from the v2 experiment. Check out the selected product with its experiment observers and install structured-output-repair==0.4.0 from the verified PyPI wheel. The local archive under the original Fetchgraph checkout is `_demo_data/shop/.runs/campaigns/text2sql-loop-20261129/continuation-v3-040`. It contains the union tape, native results and run directories. Set ARCHIVE to that directory and OUT to an unused private output directory. From the experiment checkout run:

```bash
umask 077
mkdir -p "$OUT"
PYTHONPATH=src:. FETCHGRAPH_REPAIR_CRASH_CAPTURE=off LOOP_MODE=replay \
  LOOP_TAPE="$ARCHIVE/combined.jsonl" python experiments/text2sql-loop/batch_evidence.py batch \
  --data _demo_data/shop --schema _demo_data/shop/schema.yaml \
  --cases examples/demo_qa/cases/retail_cases.json --out "$OUT/results.jsonl" --tag release040_replay
PYTHONPATH=src:. python experiments/text2sql-loop/v3/check_duplicate_denotations.py "$ARCHIVE/combined.jsonl"
```

The batch returns 1 for remaining case failures. Check results_complete, 200 executed, zero missed and the case-level outcomes. To compare the prior product, use its isolated checkout and the 0.2.2 wheel. The archive includes the read-only proxy-cache reconstruction inputs by reference. replay_proxy_cache.py also accepts the original frozen tape in LOOP_TAPE, v2 envelopes in LOOP_ENVELOPES, an unused private LOOP_DELTA, and paths to the matching local LOOP_PROXY_PROFILE and LOOP_PROXY_CACHE. The model configuration on the host may contain credentials. Only the three fields needed for key reconstruction are used.

## Empty output and token limits

All seventeen remaining JSON failures have the SHA-256 of the empty byte string. Nine belong to the asserted cohort and eight to unasserted questions. Each original proxy envelope ended with finish_reason=length, an empty final message, populated reasoning and zero tool calls. Each used exactly 16,384 total tokens, of which 4,779–4,808 were prompt tokens. The envelopes establish a common observed token boundary. The remote model's configured context window was unavailable through this observation.

For prod_17_cat the original completion consumed 11,601 tokens after a 4,783-token prompt. The original chat path omitted an explicit max_tokens. The separate paired-input probe kept the native planning prompt, temperature and alias, adding only max_tokens=16384. The proxy logged a cache miss on the reconstructed request key. The call timed out at 1,200.847 seconds before a client envelope arrived. No plan, denotation or synthesis was credited. The proxy subsequently cached the response to that exact request. At 17:31:30 UTC read-only verification found the same empty content digest, populated reasoning, zero tool calls, finish_reason=length and exactly 4,783 prompt plus 11,601 completion tokens. Native SAFE parsing rejected the empty late result. For this observation the larger request limit did not increase the usable output budget. The remote model configuration was left in place. New-model sampling and the original frozen results are scored separately.

A read-only search of the same cache for all 17 exact prompts found 17 original envelopes and no prior envelope at explicit max_tokens of 16384, 24576, 32768 or 65536 at the time of the check. The upstream effective context limit, model weight digest, seed, internal retry count and money spent remain unavailable. No hidden answers were consulted. The prior v2 diagnostic replan for prod_17_cat was also replayed on 0.4.0 using the exact stored planning and synthesis prompts and responses. It returned the independently correct provider cell and final answer. Only this one of the 17 remaining cases had an archived observation under that precise recovery policy. Its success is outside the retail score.

The most useful next experiment is a matched comparison through llm-proxy of the current planner and the one-replan JSON-object policy on a preregistered subset of the other empty plans. For any context-window arm, record the effective remote context size before changing it and test it separately from output length and recovery policy.


## Campaign checkpoint

CHECKPOINT_VERIFIED for the dependency. The provisional retail milestone of 167/175 has 12 questions outstanding. The scoped session consumed one dependency intervention and one length-policy probe, with no complete fresh endpoint batches. Across the campaign, ten candidate interventions and three complete endpoint batches have been charged. The eight failed synthesis attempts and one verified planning miss bring the observed v2-plus-release application attempt ledger to fourteen including the five previous v2 attempts. The only new provider response recorded 16,384 total tokens. Internal retries, engineering tokens and monetary cost are unavailable.

The campaign stop is BUDGET_EXHAUSTED for the allocated acquisition probe. Its single planning attempt was used. Synthesis was conditional on a usable plan and the remaining sixteen cases have no archived observation under the tested recovery policy. A fresh matched policy comparison needs its own request and elapsed-time allocation. The family remains open.
