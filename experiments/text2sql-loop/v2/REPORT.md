# V2 continuation

The selected product revision is `e6ad0d279d520c1209b78c2ed3594730298fc049`. Complete deterministic replay with actual changed synthesis recovered one additional checked answer. The provisional milestone remains 19 answers away.

| Cohort or observation | Historical control | Fixed v2 entry | Selected |
|---|---:|---:|---:|
| Original checked assertions | 140/175 | 147/175 | 148/175 |
| Separately adjudicated A1 | 142/175 | 149/175 | 150/175 |
| Open logistics answerable denotations, two providers × seven intents | — | 14/14 | 14/14 |
| Open logistics expected binding rejections, two providers × two intents | — | 3/4 | 4/4 |
| Development SQL references, Pandas | 2/10 | 9/10 | 10/10 |
| Development SQL references, SQLite | 8/10 | 9/10 | 10/10 |

All 200 questions ran. Of 25 unasserted questions, 6 completed and 19 errored. All 147 incumbent greens remained green; the only checked transition was geo_003 from binding error to correct final answer. Across 200, 25 JSON failures, 12 binding failures and nine answer mismatches remain. Checked failures comprise 17 JSON rejections, one binding error and nine mismatches. The two A1 corrections do not change the v1 result. The six rank plans, one month-filter interpretation and two disputed assertions are examined individually in retail-adjudication.json. The tied minimum RFC remains open.

The archived run and stored wheel, model configuration, frozen inputs and exact tape hashes were checked in the isolated experiment checkout. The new entry replay reproduced all 200 grades, errors and answers. Run identities and digest references are in manifest.json. The v1 report SHA was ca2251fc9b652afd3633a2026add9d843e6e19aa. Its diff from the product entry contains observer and report files only.

## Architecture and checkpoints

The native demo runner obtains planner content, calls BaseGraphAgent._plan, SAFE PlanParser and PlanNormalizer, executes the provider through _fetch, then synthesizes and grades. V2 exercises those active boundaries. Raw planning bytes, model settings, repair 0.2.2, relational data and historical assertions are fixed for code isolation.

* **7fc3e56, CHECKPOINT_VERIFIED.** Pandas equality joins no longer match missing keys across sides. A second merge key discriminates missing keys when both inputs contain them. The four join kinds preserved 1, 3, 3 and 5 rows on the development fixture. Frozen retail was unchanged. SQLite 3.37 supports the direct inner/left comparison; the right/full cases used independent row multiplicities. Independent Astra review on 80 backend cases found 36 wrong-to-correct, 40 preserved correct, and four persistent categorical conversion errors.
* **6c253eb, CHECKPOINT_VERIFIED.** A bare scalar count may bind to the one already requested adjacent role after physical root resolution. SQLite prepares a qualified zero-row root probe, retaining case-folded, hidden and undescribed root columns. Pandas checks physical columns and joins; the existing alias and default result key survive. The shelf fixture preserved the root count of three and the explicit joined count of one. Negative cases protect namespace collisions, unsupported/grouped shapes and dotted root columns. The two providers independently returned 11 orders for geo_003; one new synthesis passed the original assertion. There is no implicit join search. Other DB-API adapters retain their prior behavior.
* **e6ad0d2, CHECKPOINT_VERIFIED.** Pandas tracks materialized relation roles. An ambiguous repeated-entity reference raises a binding error. Explicit keys and the root retain priority. An independent counterexample caught a later alias shadowing an earlier two-hop source. Both providers now return 77 for the explicit path. The disclosed logistics regression is 18/18 on nine intents and the final frozen run retained the count gain. The new hidden cohort is independent of these decisions.

## Acquisition experiment

The proxy's original cached envelopes map to the exact planner bytes. Seventeen initial plans (nine checked) ended at the response length limit with empty final content and populated reasoning. Eight additional checked plans contained two byte-identical JSON documents; SAFE-04 requires rejection even when the documents agree. Neither family can be recovered soundly by loosening syntax parsing.

The preregistered pilot used one saved failure of each kind, one planning recovery with failure-specific feedback, physical schema and JSON-object response format, and normal fetch and synthesis. Both prod_17_cat and cust_323_city passed all three checks: independent source cell, actual single-cell provider result and exact final answer. Both planning requests and both synthesis requests were verified cache misses by time, cache key and response digest. These two successful assisted observations do not establish fresh-policy improvement on 175 cases. The pilot remains outside the selected product. The fifth v2 request was the changed geo_003 synthesis. Per-response proxy usage is retained in the manifest; monetary cost, hidden provider retries and engineering tokens are unavailable.

## Measurement and limits

Comparison A used the 200 original v2-entry planner responses. Existing responses were used only on exact matching synthesis prompts. `changed_synthesis.py` obtained the missing response through the proxy. Merging the single response into the original tape permitted final offline reproduction. The fixed-entry to selected data are 147→148 under retail v1 and 149→150 under A1. For direct replay use the v1 batch_evidence.py command documented in the v1 report with LOOP_MODE=replay and the private combined tape. From the selected checkout run the open holdout with `PYTHONPATH=src:. .venv/bin/python experiments/text2sql-loop/holdout/oracle.py`. Reproduce A1 using adjudicate_retail.py with the v1 archive. The case queue records all 47 original terminal failures and their planner digests.

**BUDGET_EXHAUSTED** applies to the prospectively declared 14:05 UTC wall-clock horizon. Request and intervention balances remain. The shared ledger charges 4 v1 and 4 v2 interventions, 3 prior full endpoint batches and 0 additional 200-question endpoint batches; the hybrid arm made one endpoint call. V2 consumed five observed application requests, with zero client retries. The full fresh pair and eight hidden intents were not executed. No fresh repeatability, independent NL improvement or production accuracy estimate is claimed. The final comparison is a deterministic code-isolation result. V1 environment recovery was operator-assisted; no external model service was changed in v2.

Resume with a separately scheduled, time-budgeted fresh comparison of fixed 2925ad0 and a frozen bounded-recovery arm through isolated cache-disabled llm-proxy instances. Preserve the 1,600-request final-pair reserve, 64-request hidden reserve and the same registered eligibility and scoreboard.

The final complete pytest suite passed 665 tests with three skips (two backend-specific cases and one empty backlog). The proxy reported 15,440 total tokens across the five v2 misses. All three accepted checkpoints are local commits on experiment/text2sql-loop-engineer-20261129. The private continuation archive includes the run directories, exact response tapes, per-request observations and test logs.
