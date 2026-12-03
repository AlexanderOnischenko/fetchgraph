# Fetchgraph Text2SQL — autonomous Loop Engineer experiment

**Protocol v1 (2026-11-29).** Preparation only: this document does **not** claim that the benchmark has been run or improved.

**Repository:** AlexanderOnischenko/fetchgraph  
**Experiment branch:** experiment/text2sql-loop-engineer-20261129  
**Pinned starting revision:** 4ce87e13ade05f8ee06da17ac3fa2568743eed56 (dev, 2026-11-29)  
**Loop skill:** https://github.com/AlexanderOnischenko/loop-engineer (pin and report exact commit at execution).  
**Ownership:** the domain Loop Operator owns experiment progression; native Fetchgraph code owns domain behavior; the pre-registered evaluator owns verdicts.

## 1. Invocation

Launch Codex in a **separate, clean worktree** of the experiment branch. If the loop-engineer skill is not installed, install the whole repository at ~/.agents/skills/loop-engineer (or use an already-installed version). Do not overwrite an existing installation without checking its version.

Paste this into the Codex session:

~~~text
Use $loop-engineer. Read experiments/text2sql-loop/LOOP_PROMPT.md in full,
then execute its AUTONOMOUS OPERATOR CONTRACT, not merely summarize it.

Goal: improve Fetchgraph's text-to-relational-plan-to-SQL quality as far as
the frozen evidence and budget allow, without semantic regressions, while
producing a publishable, reproducible engineering experiment.

Start from this experiment branch and use the actual local baseline,
recorded errors and replay dumps. Do not ask for step-by-step approval.
Keep the native benchmark, evaluator and project conventions authoritative.
Use the strongest available reasoning model (Astra/Astra Pro if genuinely
available) for difficult design, root-cause analysis and independent review.
Do not pretend a model has been selected if the runtime cannot select it.

Carry out the full Observe -> Localize -> Challenge necessity ->
Intervene -> Verify -> Resume loop, with checkpoints and atomic commits.
Stop only on a declared budget/plateau/blocker or after the accepted
quality frontier has been established. Report exact evidence.
~~~

## 2. AUTONOMOUS OPERATOR CONTRACT

### Outcome and hypothesis

Deliver the **best defensible candidate implementation**, not merely a greener test suite. The consumer is Fetchgraph's text-to-relational-query workflow, including the SQL-backed provider and the Pandas path wherever both implement the same semantic contract.

Pre-registered technical hypothesis:

> An evidence-guided, architecture-aware Loop Engineer can increase verified end-to-end query correctness by repairing the earliest violated semantic contract (parsing, normalization, binding, semantic validation, execution), while preserving already-correct behavior and reporting cost, regressions and interventions.

Distinguish a measured finding from this hypothesis. The project emits **structured relational selectors**, not arbitrary raw SQL, so the write-up must call the system **NL question -> structured relational plan -> SQL / Pandas execution** (a Text2SQL pipeline with a typed intermediate representation). Do not claim general-purpose direct SQL generation.

### Starting point: inspect before changing anything

1. Confirm git SHA, worktree cleanliness, project environment, model configuration, dataset revision, actual executing source and relevant tests. Use this document's SHA as the *branch creation reference*, but record the exact HEAD in every run. Do not reset, overwrite, delete or silently merge uncommitted user work.
2. Inspect the live entry path from examples/demo_qa/runner.py and batch.py through BaseGraphAgent, src/fetchgraph/parsing/plan_parser.py, json_parser.py, planning/normalize/plan_normalizer.py, relational/normalize.py, provider dispatch, relational/providers/sql_provider.py and pandas_provider.py. Inspect any alternate active implementations; **do not implement fixes in unused legacy pipeline modules just because they have convenient names**.
3. Confirm the installed llm-output-repair version, exact wheel SHA and policy. Initial branch pins 0.2.2 in pyproject.toml; preserve it as a control variable unless a separately labeled dependency ablation is approved. Crash recording is explicitly opt-in; keep raw dumps private and local.
4. Locate the **user's existing baseline runs and recorded failures**. Look at .demo_qa.mk, _demo_data, the runs layout, results.jsonl, summary.json, case artifacts, replay fixtures and prior tags. Some are local/ignored and cannot be inferred from GitHub. Record any missing input as a blocker; do not fabricate prior metrics.
5. Verify that examples/demo_qa/cases/retail_cases.json is JSONL despite its extension. At preparation time it contains **200 questions; 175 have at least one expected-answer assertion, 25 have none**. Reconfirm these counts and SHA at runtime; report skipped cases separately. An unchecked case is NEVER an accuracy success.
6. Locate the applicable native commands (examples include make batch-tag, make case-run, make compare, make report-tag, make known-bad). Verify exact flags and current behavior before using them. The experiment is not authorized to edit external provider data or production systems.

### Acceptance frontier and success definition

**Primary benchmark metric:** full-cohort, checked, end-to-end answer pass rate for the frozen original question set, numerator = cases with a valid authoritative assertion **passing**, denominator = eligible cases with a pre-existing assertion (record exclusions/skip/timeouts separately). A runtime error, plan failure, invalid SQL or incorrect answer is a failure, not an exclusion. The initial likely denominator is 175, not 200; verify.

**More meaningful secondary metric:** execution/denotation correctness against independently specified relational-query or SQL oracles on a separate subset, including correct joins, filters, aggregation semantics and row multiplicities. Answer regex alone can miss wrong plans that accidentally produce the expected string; do not equate it with semantic correctness.

Additional mandatory metrics: JSON parse success/failure, validated plan rate, selector shape validity, binding ambiguity/unknown-field failures, relation-path errors, query execution failures, semantic mismatch, unchecked count, run completion, previously-green -> red regressions, retries, inference requests/tokens and elapsed time/cost when observable, manual interventions and human review. Report unique failure families **and** affected case counts; do not present repeated dumps as independent defects.

A candidate is accepted only if it (a) fixes at least one objective failure or establishes a necessary invariant, (b) passes focused same-family, prior-green and negative tests, (c) satisfies the fixed benchmark's regression guardrails, and (d) is observed on the actual active path. Unit-test success alone is not an end-to-end improvement. A higher aggregate score never licenses a new severe wrong result, unsound silent query alteration or unsafe SQL path.

### Experimental validity: freeze before iteration

Create an experiment manifest with immutable, hashed inputs: git SHA, case file/hash, schema/data hashes or snapshot references, prompt/config hashes, model identifier and exact endpoint, model parameters (temperature, top_p, seed if supported, context/output budgets), repair library version/wheel hash, Python/OS/dependency versions, comparator version, and baseline run ID/path. For every candidate preserve its parent SHA and per-run artifact references. Never overwrite original artifacts.

Use **two distinct experiment modes**:

**A. Deterministic raw-response replay** holds each recorded model output fixed. It isolates improvements due to repair, parsing, normalization, binding and execution logic, without additional LLM sampling. This is not evidence that the planner model has improved.

**B. Fresh complete NL-to-answer batches** use the same frozen LLM configuration, cases, data, evaluation rules and operational limits for baseline/candidate. Use completed full runs with explicit run IDs; paired/alternating repetitions when nondeterminism matters. An incremental effective-tag snapshot or only-failed rerun is for diagnosis, **never a substitute for a full comparable run**. Keep PLAN-only scores distinct from complete execution scores.

Split evidence honestly:

- Previously seen failed cases and prior baseline recordings are the **development/replay** set.
- Before fixes, register a **new holdout** with independent executable expected answers, preferably a separate schema/data seed and a representative mix of 0-, 1- and necessary 2-hop joins, non-joins, aggregates, filter operators, edge cases and impossible/ambiguous queries. Fix content/versions/hashes before exposing it to the Fixer. The held-out verdict is consulted at the final evaluation, not used to steer successive fixes.
- If a holdout is created or reviewed by the same agent that will tune the code, document that limitation; stronger independence requires a separate oracle/protocol reviewer and an unexposed grading set. Never label a previously optimized-on cohort “blind.”
- A result on the original 200 questions alone is a **within-corpus** result, not a generalization claim. Keep training/selection/validation/test terminology precise.

Freeze the original assertions, scoring criteria, accepted interpretations, skip rules and inclusion rules. If the evaluator is wrong, record the issue and obtain an independent authoritative oracle; fix the evaluator under a **new protocol version** and re-baseline, never simply reinterpret a red case as green. Never mutate gold data or expected answers to win. Treat semantic ambiguity as explicit uncertainty/failure, not permissive success.

### Intended architecture and domain contracts

Trace the **actual production path** and implement only necessary changes at the owning layer. The following is the desired guarantee order, not a demand to manufacture a giant new pipeline:

1. **Raw model output -> syntax repair -> JSON object.** The independently versioned llm-output-repair library fixes syntax only, with safe/strict policy where ambiguity matters. It must not invent or silently modify fields or query intent. Fetchgraph's PlanParser owns domain validation. Do not feed user schema semantics into a generic syntax parser.
2. **Plan model -> plan/provider normalization.** Resolve provider aliases, field shapes, op synonyms, list-vs-scalar representations and canonical filter/aggregation syntax; preserve query meaning. Unsupported or lossy transforms must fail or explicitly defer. This layer does not guess which physical column a name denotes.
3. **Relational selectors -> schema-aware binding (the missing contract if the active path lacks one).** Verify root entity, every field in select/filter/group_by/aggregation, relation names, reachable join path and uniqueness. Resolve unqualified names **only when unique in the eligible scope**; ambiguous/unresolved references become typed errors and useful feedback, not log notes, skipped fields or “valid” queries. Use authoritative descriptors and respect aliases and repeated self-joins. A small dedicated binder/IR may be justified when this contract has no owner; prefer integrating existing code over cloning a second implementation.
4. **Bound query -> semantic validation/canonicalization.** Check aggregate/group_by closure, DISTINCT and COUNT(*), HAVING/WHERE semantics, null treatment, type/operator compatibility, aliases, limits and join cardinality. Never move a predicate across an OR or WHERE/HAVING boundary without proving equivalence. If a requested query feature is unsupported, reject with a meaningful diagnostic rather than fabricate a simpler answer.
5. **Canonical query -> backend lowering/execution.** Both SQL and Pandas must preserve shared semantics; test both when a shared rule changes. For SQL use read-only operations, bound literal parameters, schema-allowlisted identifiers, bounded execution and no string-concatenated LLM SQL. Multi-join results must not silently duplicate, omit or truncate records. Keep known provider-specific limitations explicit.
6. **Executed result -> synthesized answer -> authoritative grading.** Distinguish an incorrect plan, incorrect execution and incorrect natural-language answer; fix the earliest causal boundary, not the downstream wording merely to satisfy a regex.

**Relation search policy:** prefer the semantically sufficient zero-hop path; consider one-hop when zero-hop cannot answer; consider **two-hop only when no 0-hop or 1-hop valid resolution exists**. If more than one candidate shortest path remains, report ambiguity or request replanning. Never add arbitrary joins merely to satisfy a failing example; cardinality and multiplicity must be tested. Extensions beyond two hops require a justified contract and explicit test coverage.

**Semantics must survive normalization**: no silently discarded invalid aggregations, changed filter operators, removed unknown fields, guessed root entities, unsafe implicit fuzzy column mapping, or fixture-specific rewrite branches. Distinguish an unparseable request from an unsupported operator and from a genuinely ambiguous domain question.

**LLM replan / self-heal** is a *separately measured* fallback after deterministic semantics. Supply precise structured error feedback and relevant schema; cap retries, hash attempts to detect loops, record extra model calls, and reject outcomes that still violate invariants. Do not make retry count infinite or relabel a model retry as deterministic repair.

### Roles and reasoning-model policy

Use the actual $loop-engineer skill and its domain-loop and measurement references. Build or reuse the **smallest project-local Loop Operator**, native Executor, independent Assessor and architecture-aware Fixer. Do not make four redundant LLM agents if native tools fulfil a role.

- **Operator:** controls baseline, work queue, revision pins, budget, frontier, evidence records, stopping, atomic integration and resumption. Does not authoritatively grade its own code.
- **Executor:** runs targeted reproduction, both-backend tests, canonical batch/replay commands and captures raw results. No arbitrary edits to the oracle.
- **Assessor:** compares candidate and baseline under the frozen contract, isolates the first failed transition and detects pass->fail. Its objective verdict comes from deterministic evaluation/independent executable oracles, not an LLM opinion. It challenges apparent improvements due to an unchecked case, a changed model, an altered dataset or a new error hidden by a permissive checker.
- **Fixer:** starts at consumer failure, reconstructs actual target and evidence paths, finds first missing/broken guarantee, chooses its existing owner or smallest missing boundary, makes one cohesive change, tests failing + previously passing + negative input and returns a native rejoin point. Read and follow loop-engineer's Fixer contract.

**Astra / strongest-model routing:**

- Reserve **Astra (or Astra Pro, if the invoking environment really exposes it)** and maximum/high reasoning for uncertain causal localization, semantic interpretation of ambiguous SQL behaviors, architecture/binder design, model-vs-oracle disagreement, higher-order join/cardinality issues, disputed necessity of new components and final independent critical review.
- Use an independently initialized strongest-capable reviewer for changes in the evaluator, acceptance contracts, security and SQL semantics. It is a *review*, not the success oracle.
- Ordinary deterministic test execution, hash/diff generation, benchmark collection and mechanical file changes should not incur top-model reasoning calls. A weaker model is only allowed for a bounded task it can complete safely, independently, with a strict machine-checkable criterion. Never hand it a half-finished strong-model reasoning task.
- **Do not change the benchmark's runtime planning/synthesis model** while measuring a code improvement. A model-upgrade arm needs separate runs/configurations/claims.
- At startup check which model names and per-task routing controls the actual Codex/harness exposes. If Astra is unavailable, select the strongest genuinely available option and record the limitation. Never fake model identity or silently let a routing wish become evidence of use.

### Autonomous loop, checkpoints and promotion rules

**Initialize.** Record protocol v1 and baseline manifest before any fix. Inventory all failures by stage/unique input/case count. Identify the earliest blocking domain guarantee. Reuse existing valid fixtures/traces, create no unnecessary framework. State an initial quantitative frontier and acceptance contract in RESULTS.md.

**Iterate:**
1. OBSERVE: get authoritative status, immutable run output and version.
2. LOCALIZE: first bad boundary; compare a red case with a near-green and negative case. If attribution is uncertain, make the smallest discriminating observation.
3. CHALLENGE NECESSITY: identify the consumer, the wrong decision prevented and why this owner/contract needs a fix. Reject workslop and broad speculative refactors.
4. INTERVENE: implement **one meaningful cohesive hypothesis** in the owning production layer, preferably TDD. Mark exact source and model involvement. Commit the candidate atomically.
5. VERIFY: run a fast focused suite, shared invariant/SQL/Pandas tests as applicable and frozen replay; inspect red->green and green->red, unsound output, latency and calls. Periodically run the **complete** live batch to confirm actual frontier movement. Reject/regress/rollback the candidate through normal git history if it weakens the contract.
6. RESUME: append the experiment ledger and re-enter the native task at its earliest valid checkpoint. Re-rank the next defect family based on the new frontier. Do not keep optimizing a solved or irrelevant defect.

No uncontrolled parallel edits to the same files. A bounded child loop is permitted only for one independently verifiable blocker with an explicit return contract. Keep at most two independent workstreams and one nested loop depth. Every accepted candidate gets a SHA, rationale, tests, measured effect and any runtime model used; changes to the loop composition must be versioned and validated against the fixed assessor.

**Provisional bounded budget (may be reduced if runtime quota requires):** at most **24 cohesive candidate interventions**, **10 complete live 200-question batches** including baseline/final, and **one nested-loop level**. Targeted deterministic replays/tests do not consume a full-batch slot. When resources can be metered, record actual tokens, time and cost. Reserve at least one full batch for final verification. On two materially different interventions with no frontier movement, revisit the diagnosis/necessity/contract before trying a third. Stop at a **three-intervention no-gain plateau** unless the assessor documents a new independent hypothesis and budget remains. Never retry an identical failure with unchanged inputs merely to consume the budget.

**Stop outcomes:** QUALITY_FRONTIER_VERIFIED / BUDGET_EXHAUSTED / STAGNANT_WITH_EVIDENCE / BLOCKED_ON_MISSING_ASSETS / BLOCKED_ON_AUTHORITY / ENVIRONMENT_UNAVAILABLE. Report the best verified SHA and cohort-level success even when some cases remain red. Do not promise 100%, hide unverified changes or call an interrupted run complete.

### Deliverables for a publishable experiment

Create only the files needed for reproducibility, preferentially under experiments/text2sql-loop/ (private raw dumps and secrets must remain outside public git):

- **manifest.json** (or explicit JSONL run ledger): protocol version, exact baseline/current SHAs, dataset and data hashes, LLM and repair versions, command/env hashes, run IDs, timing/cost when available.
- **RESULTS.md**: chronological observations, frozen metrics and denominators, hypothesis -> predicted delta -> candidate SHA -> actual delta -> regression check -> verdict -> next action; intervention/role/model attribution.
- **Architecture notes and targeted tests**, only where the work materially changes boundaries; record which production path and provider backends were exercised.
- **EXPERIMENT_REPORT.md**: question and falsifiable hypothesis, setup and reproducible commands, data splits and oracle design, baseline -> candidate results with denominators and confidence limits, stage/failure-family transitions, ablation/control comparisons (including parser-only vs binder changes if available), cost/performance and autonomy/interventions, failed hypotheses, threats to validity (prompt/seed/model drift, evaluator weakness, holdout exposure), and **a candid draft LinkedIn-style technical note**. Show exact before/after case counts; do not fabricate missing measurements.

Keep raw model output private by default: inspect for customer data, secrets and PII before considering a shareable dump. Commit redacted/minimal test fixtures, hash references and sanitized evidence only. Do not automatically upload crashes or turn on capture without confirming consent and a private destination.

## 3. Completion response

Lead with the **verified frontier**, not the amount of engineering activity. Include:

1. Baseline and best candidate exact SHAs, protocol, dataset and model hashes.
2. Full-cohort pass / total asserted, unchecked and uncompleted, unique failure families, regressed cases, any separately blinded holdout results.
3. Which architectural guarantees were added/changed, and proof each changed layer is on the active path.
4. Number of accepted/rejected interventions and whether required workflow steps were autonomous vs manually performed.
5. Tokens/time/cost when measured; lack of measurement when not.
6. Direct links/paths to the reproducibility manifest, experiment report and candidate branch/commits; exactly one next action if blocked.

Do not edit main/dev, rewrite history, publish to PyPI, change authoritative golden answers, or claim production readiness from demo QA alone.
