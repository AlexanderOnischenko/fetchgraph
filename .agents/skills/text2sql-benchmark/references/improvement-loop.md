# Text-to-SQL improvement loop v2

Use this contract with the existing text2sql-benchmark Operator. This is a loop design and adoption checklist. Production repairs and live benchmark execution follow the user's separate execution scope.

## Outcome and acceptance frontier

The consumer receives a general improvement to a named query stage, demonstrated through its actual entry point with the fixed weak-model benchmark. Preserve one linear pass per query. The outer engineering loop may run many independent experiments. Safe deterministic transformations belong to their owning forward stage.

The Operator uses existing campaign.json, attempts/NNN/attempt.json and progress.jsonl. Add the contract version, role versions, stage frontier and evidence links there when a campaign adopts this design. The current resumed baseline retains its recorded profile. A new comparison freezes code, suite, assertions, data/schema bytes, backend, model digest, Ollama version, sampling, transport retry/timeout profile and stage wiring. Material changes establish a new comparison cohort.

Progress means an observable boundary improved through the live query path. A passing local reproducer establishes a candidate. An accepted benchmark gain establishes promotion. A refactor needed to expose a boundary is a separately recorded enabling change with an explicit acceptance decision. Use existing execution authorization where it covers the work. Route a material normative or scope change to its owner.

## Evidence recovered from this repository

Pinned source references can be read with git show REV:PATH.

| Source | Observed contract and status |
|---|---|
| feature/text2sql at 4304b5211270bfec5e1656a631d6dc7993bf5ac1 | Existing campaign source. examples/demo_qa/runner.py calls _plan, _fetch, _synthesize and domain_parser. provider_factory.py builds pandas. AgentRunner leaves use_pipeline_normalizer at the False factory default. |
| Same revision, planning/adapter.py | The enabled adapter directly runs provider normalization and selector validation. Binding and semantic validation need a verified connection before benchmark attribution to those nodes. |
| Same revision, planning/nodes/pipeline.py | Full orchestrator includes backward self-heal/refetch transitions. AggregationNormalize runs before CompileBind. The campaign sets heal/refetch attempts to zero. Verify effective execution and call counts for every actual entry point. |
| Same revision, compile_bind_node.py | transformed_selectors is populated, but bound_select, bound_filters, bound_group_by and bound_aggregations are empty. SemanticValidate, ValidateAggregation, Lowering, Execute and Postprocess include stubs. |
| Same revision, PLANNING_PIPELINE_INTEGRATION.md | Historical integration design. Its default-enabled and full-path claims disagree with implementation. Use the observable wiring for attribution. |
| stash 8aa681e23c34992a403e127306f73552f73a4941, untracked tree 8d9a45a2ea69b99f7a589bb6bcb9f2f10116d531 | src/fetchgraph/planning/refactoring.md, nodes/new_requirements.md and nodes/schema_binding.md describe target contracts. These are design inputs with partially implemented and historical clauses. Record the adopted clauses for each slice. |
| dev 9420351c39711389bd522b7ff7d3658849221cb0 | retrieval/engine.py provides the public retrieval path with validation, normalization, provider execution and selector provenance. Branch integration must eventually verify this consumer. |

The binding target restricts automatic resolution to explicit relations, the root and unique one-hop candidates. It excludes inferred semantic synonyms and unrestricted multihop search. COUNT(*) is special, while SUM(*) and ambiguous or conflicting qualified references must fail. Earlier proposals for broad JOIN discovery need an explicit contract decision before changing this rule.

The target normalizer stops before provider execution, preserves Plan fields and independent context_plan fetch units. The provider executes once and reports the selectors actually used. The query's first invalid boundary stops it with an actionable error. Historical retry-oriented clauses are superseded for this campaign by the user's single-pass constraint.

## Target forward path and ownership

The following order is the campaign target, assembled from the existing stages. Keep it distinct from each revision's observed wiring.

question + schema/catalog
→ one planning call
→ parse Plan
→ Plan normalization and explicit per-spec extraction
→ provider/operator/aggregation canonicalization
→ structural validation
→ schema binding
→ semantic and aggregation validation
→ policy finalization
→ backend lowering
→ provider execution
→ result shaping
→ optional answer synthesis and answer parsing.

Several handlers may remain one implementation unit when they own one transformation. Extracting a class per arrow requires a concrete need. Each context_plan spec remains independent as it travels forward.

| Stage owner | Required boundary witness |
|---|---|
| Planner and parser | Raw reply, exact parser input and parsed Plan or located parse failure. Prompt or parser changes have separate hypotheses. |
| Normalizers | Before/after canonical selectors. Preserve valid meaning and input bytes, deterministic result and idempotence. Aggregation extraction and operator aliases have one owner. |
| Structural validator | Canonical input, typed shape errors or valid output. Canonicalizable legacy input reaches normalization before strict rejection. |
| Binder | Data schema identity, resolved fields and relations, preserved valid references, deterministic safe repairs, explicit ambiguity and unknown failures. |
| Semantic and aggregation validators | Bound references, compatible types, grouping, aliases and WHERE/HAVING at their accepted scope. A stub PASS discharges no validation clause. |
| Policy | Limits and explicit decisions with evidence. Any truncation of relations, metrics or group keys must be checked for preserved requested meaning. |
| Backend and result handlers | Executed selectors, parameterized SQL or pandas operation, returned columns/rows and errors. Verify SQL and pandas where the affected shared contract promises both. |
| Synthesis and answer parser | Exact returned data and draft. Attribute a wrong answer here when earlier boundaries are correct. |

The changed stage returns the representation consumed downstream. A bound object used only for tracing cannot establish that execution used its bindings. A missing trace calls for a bounded observation or replay before assigning an implementation fix. Save raw replies when available. Existing plan.json records a parsed Plan and alone cannot reconstruct a parser failure.

## Roles and handoffs

| Role | Existing binding | Input, result and authority |
|---|---|---|
| Operator | text2sql-benchmark SKILL.md | Select one attributable failure family, issue the attempt, serialize model runs and campaign writes, ask for assessment, commit or restore the measured candidate. |
| Executor | demo_qa batch, compare, case utilities and tracer/replay CLI | Pinned code/profile and case selection yield physical run IDs, artifacts, terminal status and actual invocation. Replays preserve their narrower component scope. |
| Assessor | Canonical expected checks, score.py, stage witnesses and independent reviewer | Return ACCEPT, REJECT or INDETERMINATE with the first bad boundary, causal evidence, affected contract and exact parent/candidate identities. Fixed benchmark assertions remain authoritative for the score. |
| Fixer | One owning semantic transition in an isolated worktree | Recover the actual path and its guarantees, repair the existing owner or design the smallest required missing boundary, and return before/after contracts, preserved invariants, consumer evidence, patch and native rejoin point. The Assessor checks the result before Operator adoption. |
| Environment owner | Existing Ollama host/operator and authorized recovery actions | Restore inference and return version/model/health evidence. Environment repair preserves the unresolved case and all transport failures in history. |

Start an independent review worker when adoption needs judgment about semantic preservation or a handler boundary. The normal execution is serial on this Ollama host. Read-only triage can proceed during a healthy run. A nested Loop Engineer is appropriate only for a separately accepted recurring blocker with a finite share of the parent's budget. Two different interventions without advancing the frontier trigger contract/ownership reassessment.

## Fixer task contract

The Operator supplies this contract for a delegated or serial Fixer, including reused repair skills. Bind this version to loop-engineer revision 6c509183837bbb9bd4f950c0b123a7c9be7beca0 and record the actual role file hashes at adoption.

- Attempt and parent run, source tree, accepted architecture clauses and frozen end-to-end oracle.
- Consumer outcome and actual native entry point, failing and nearby accepted inputs with artifacts.
- Relevant handoffs with representation, preconditions, established postcondition, preserved guarantees and output owner/consumer. Label observations, inferred architecture and unresolved authority.
- First violated postcondition or required guarantee lacking a producer, predicted repair, allowed writes and budget.
- Checks for the original failure, an independent input with the same invariant, accepted behavior and a rejected input, plus affected downstream and native checks.
- Return evidence, patch/tree identity, preserved guarantees, cost, residual gaps and exact rejoin point for the original query path.

When architecture is implicit, reconstruct the affected functions, types and validations before implementing. Design only the missing semantic transitions needed by the consumer. Each successful transition adds a guarantee while preserving those already established, even when its representation changes. On failure return the owning error at that boundary. The campaign's linear single-pass requirement also applies to a newly designed boundary.

Choose the earliest owner whose postcondition is violated. A missing producer can justify a small forward stage or connection within the same semantic obligation. When another stage already has the information and owns the rule, move or consolidate the transformation there. Conditional repairs belong where their semantic preconditions can be checked. Record producer and consumer changes as one interface candidate when both are necessary. Independent obligations become separate attempts.

For example, malformed plan JSON requires tracing raw reply, candidate extraction, structural analysis, strict decoding and Plan validation. Successful decoding alone establishes syntax. Verify preserved quoted strings, escapes and intended nesting before treating a structural repair as correct. A fixture shape or a downstream error string provides diagnosis. The adopted parser contract determines whether repair, rejection or deferral is permitted. Ambiguous or truncated meaning stays rejected when that contract cannot justify a unique result.

The Assessor compares the returned transition and its preserved guarantees against the frozen contract, then checks the original consumer path. Enabling a previously bypassed binder requires evidence that its canonical output reaches the executing provider. A higher answer score or a successful strict parse alone cannot discharge that interface. Changes to query meaning, safe binding scope or acceptance authority require the designated contract owner.

## One improvement iteration

1. Reconcile active processes and completed artifacts. Continue a healthy run. Pin one accepted reference, target profile and unchanged oracle. Assign the attempt ID before edits.
2. Inventory failure clusters with exact case IDs, expected check, stage observations and missing evidence. Distinguish transport/runtime faults, bad model plans, valid-plan handler defects, synthesis errors and oracle problems.
3. Select the highest-value attributable cluster within one stage. Write the predicted behavior, accepted architecture clause, allowed paths, negative cases, budget and rejoin point. Issue the Fixer task contract, including a failing case, an independent witness of the same invariant, a previously passing case and an adversarial negative.
4. Replay the captured stage input on the parent. Check the consumer's failure and downstream expectations. If the stage was bypassed, assign a bounded wiring contract or move the diagnosis to the invoked handler.
5. Repair the owning transition or connect its smallest missing producer and consumer. Verify accumulated guarantees through both sides of the handoff, the reproducer, independent witness, positive/negative checks and affected consumer path. For a common provider contract check its supported SQL/pandas consumers. Route an unjustified mechanism to architecture review. Keep live runs for candidates that pass these cheaper checks.
6. Execute the selected diagnostic cases with the same weak model. Then run the complete parent/candidate comparisons required by SKILL.md. Diagnostic-only progress remains provisional. Verify exact candidate code, preidentified fixed IDs, all regressions, causal stage behavior and zero added per-query repair calls.
7. Ask for assessment. ACCEPT requires the existing score gate, the correct owning boundary, preserved handler guarantees and native consumer verification under unchanged end-to-end acceptance. REJECT saves the patch/evidence and restores only attempt-owned changes. INDETERMINATE preserves the unverified candidate and named missing evidence, with no accepted gain.
8. Persist the decision and cost. Accepted code is committed locally to feature/text2sql. After the verified capability is ready, integration follows the requested feature → dev → main order under its authorization. Verify the actual public retrieval consumer on the composed tree. A dev/main merge has a separate acceptance boundary from the benchmark gain.

## Baseline resumption and transport faults

Use --only-missed --only-missed-from <completed snapshot> --no-overlay. The snapshot covers the entire frozen suite and selects the first valid terminal outcome per case. A terminal model/parser/query failure remains scored. A transport timeout or connection failure remains an infrastructure attempt with its run ID, elapsed time and reason, and the case stays pending for a bounded retry. Keep all attempts in availability and cost accounting. Never repeatedly sample a mismatch until it passes.

A complete stitched observation needs per-case source run/path and fingerprints, suite coverage, duplicate policy, exclusion/retry history and unresolved counts. Treat the current multi-day baseline as exploratory because Ollama changed from 0.40.15 to 0.40.17, transport controls changed, and restarts were manual. Its coverage and failures are valuable triage evidence.

score.py currently accepts complete physical batch folders and rejects only-missed subsets. It cannot validate a stitched baseline. Use full comparable physical runs for promotion under the current implementation. A future aggregation adapter needs separately reviewed reconciliation against original rows and fixed false-pass cases, and its own versioned measurement contract. Until that adapter is accepted, a combined JSONL or tag overlay provides progress and exploratory quality only.

## Stage exits, budget and skill evolution

- FIRST_SUCCESS for this improvement loop requires one general stage fix accepted by the unchanged benchmark and contract checks, then a local commit. Current baseline collection is still before this exit.
- REPEATABILITY requires the existing independent live confirmation pair on the same profile and repeated recovery preserving completed case identity. Report numerator, fixed denominator, all failures and exclusions. The present profile has 200 total and 175 asserted cases, so also report assertion coverage and the separate 175-case diagnostic rate.
- EFFICIENCY measures wall time, actual planning/synthesis calls, transport failures, repair attempts and operator interventions per accepted fix, including rejected candidates. First optimize deterministic replay and resume. Change one cost mechanism after repeatable acceptance.

Retain the Operator's current ceiling of 12 hypotheses per invocation and the user's 3600-second request timeout. Retain the campaign continuation allowance of three infrastructure continuation processes per invocation. Queue one model workload at a time. Record provisional additional bounds before starting new work and stop at the authorized budget, persistent environment failure or exhausted attributable hypotheses. The 70% goal remains a target pending a comparable complete measurement.

When the first bad boundary is the Operator's instructions, revise one skill handoff as a candidate, pin its hash, and test against fixed expected decisions and frozen parent artifacts. A candidate Assessor cannot approve itself. Require an independent decision replay for false gains, missing stage invocation, transport exclusions, changed environments and repaired-input replay. Adopt only after the handoff and parent decision pass. Otherwise retain the previous composition. Record role versions and adoption in the existing campaign journal.

## First application on the current project

Adopt this design by recording a contract version and role hashes for the next campaign. First finish and reconcile the exploratory baseline without changing active code or model. Before funding another full comparison, choose one failure family with available source artifacts and prove its first bad boundary. The earliest current design blockers are the baseline's mixed environment and the gap between planned node stages and exercised code. Both need explicit evidence before a handler fix can be credited.

Design validation uses saved evidence and read-only code inspection. It authorizes no new live inference run or production repair by itself.
