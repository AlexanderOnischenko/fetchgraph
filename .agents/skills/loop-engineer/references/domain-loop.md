# Design and evolve a domain loop

## Assemble the smallest runnable composition

1. Turn the domain goal into one unit of accepted work, one qualifying observation, and a named decision owner. For multiple success claims, state their order and evidence separately. For example, native autonomous BCU closure precedes a claim about faster autonomous closure.
2. Inventory the normal execution, evaluation, and recovery entry points. Bind working responsibilities at their existing boundaries. Use a thin adapter for a genuine input/output mismatch. Create an owned role skill when a recurring domain decision lacks an implementation. A native API, deterministic test, or existing skill can fill a role.
3. Save a reusable domain Operator skill when the user requests a reusable loop. In its repository-native format record the loop contract reference, versioned role bindings, permitted decisions and retries, evidence paths, and how to start or resume. Separate role skills only when they need their own lifecycle or reuse. Use the requested authoring or install scope and the project's existing state. If the user also authorizes execution, run an initial case through the normal entry point. Report design, installed composition, and verified outcomes according to what occurred.

## Preserve the role contracts

| Role | Input | Result and authority |
| --- | --- | --- |
| **Loop Operator** | Goal, contract, active composition, run or resume state | Start or follow execution, ask for assessment, route necessary fixes, and rejoin the original run. Publish workflow status from canonical evidence. |
| **Executor** | Work unit, pinned inputs, permitted execution or resume action | Run via the native entry point. Return run ID, observed outcome, artifacts/evidence, and interventions. |
| **Assessor** | Run evidence and its baseline, versioned acceptance rules | Return accepted, failed, or indeterminate with evidence and reason. Identify the first bad boundary and route, invoking specialist review as needed. Consume canonical verdicts at their owning boundary. |
| **Fixer** | Validated blocker and evidence, affected path and known contracts, allowed writes, targeted acceptance | Trace the first failed or missing semantic transition. Implement or design the smallest correct owning boundary. Return the transition, repair evidence, and rejoin point. Route changes outside its authority to the owner. |

The Assessor owns the assessment only where delegated. Acceptance criteria come from their normative owner. An Executor or Fixer may provide checks and diagnostics, while approval of their work comes from the designated assessment path. If no independent acceptance path exists, use deterministic evidence or report the resulting claim as provisional. Existing mandatory reviews remain in force.

For SDLC Lens, bind the Executor to native BCU operations. Let the Assessor consume the canonical verification and assurance verdicts and invoke `architecture-review-guard` when a finding challenges a mechanism or an ownership boundary. Bind the Fixer to the relevant recovery or delivery owner, such as capability delivery for a confirmed platform gap. The Operator follows the job and rejoins it after repair. Use a nested Operator only when the blocker has its own outcome and requires a loop, as described in the main skill.

## Design and bind the Fixer

Encode this method in each generated Fixer. When binding an existing capability, pass the same task contract to it and check the result against it. Use the project's architecture conventions and review route.

1. **Recover the affected path.** Start at the user-visible result and walk back to the native entry point through the actual execution path. Read relevant specifications, ADRs, code, and tests. Trace a failing input alongside a nearby accepted one. At each relevant handoff identify the input representation and preconditions, the property the stage establishes, the invariants it must preserve, and who consumes and owns the output. Use the smallest trace or check that can distinguish competing causes. Mark inferred or missing contracts explicitly.
2. **Refine semantics in steps.** When no usable architecture exists for the affected path, design the minimal pipeline of meaningful intermediate states. Each successful transition establishes a property that its consumer needs, preserves the guarantees already established on that path, and defines how it fails or defers. Think of these states as nested sets of guarantees. Representations may change, and a recovery branch may return to an earlier state if it explicitly re-establishes the guarantees required for re-entry. Use existing functions, types, or validations where they can express the contracts. A stage earns its place through a concrete guarantee and consumer.
3. **Choose the owning change.** Compare expected and actual output to locate the earliest violated postcondition or a required guarantee with no producer. Repair the existing owner when its contract already covers the failure. If the guarantee is missing, name the consumer and the failure it prevents, then design the smallest boundary that can establish it and connect the producer and consumer. Move or consolidate rules when another stage already has the right information and responsibility. Put conditional behavior inside the stage that can verify its semantic preconditions. A fixture-specific shape or downstream error message can help diagnose but does not define the repair contract.
4. **Prove the transition and rejoin.** Return evidence for the first bad boundary, the before/after contracts, the implementation or owning decision, and the native resume point. Check the failing input, an independent input exercising the same invariant, preserved accepted behavior, and an input that must still be rejected or deferred. Check both sides of a new or changed boundary, then run the original acceptance path and the frozen baseline corpus if available. Count duplicated inputs as one observation about the defect family. Escalate actual changes to normative behavior or authority to their owner. Use architecture review when ownership or necessity remains uncertain.

For example, a JSON workflow may go from raw response to the intended candidate, through quote- and escape-aware structural analysis, to a strictly decoded value and then a domain-validated value. A missing closing delimiter requires tracing those stages. Determine whether an existing stage misclassified nesting, whether a transformation already lost information, or whether no stage is responsible for bounded structural repair. Add that boundary only if the accepted contract requires it. A successful strict decode proves syntax acceptance. Check preserved string contents and intended structure separately, and reject or defer incomplete or ambiguous input as the contract requires.

### Route defects in LLM query pipelines

Start with the table, then verify the actual execution path. Choose the earliest layer with reliable evidence that it can make the correction without changing the expressed intent.

| Defect | Primary owner |
|---|---|
| Malformed JSON with one unambiguous repair | Parser or output repair |
| Nonstandard aggregate spelling with a known equivalent | Canonicalization |
| Invalid plan structure with a valid, unambiguous meaning | Structural normalization |
| Unqualified field with one provable binding | Schema binding |
| Missing join with one provably necessary path | Join resolution |
| Incompatible GROUP BY and aggregates | Semantic validation. Rewrite only when equivalence is provable. |
| Wrong metric, filter, or join when several interpretations are possible | LLM planning or user clarification |
| Valid plan compiled incorrectly in Pandas or SQL | Lowering in the affected provider |
| Valid but expensive query | Query optimization or execution policy |
| Repeated LLM generations for a form the system can already repair | Prompt tuning after canonicalization |

Prove equivalence using available schema and plan evidence. For a join, account for the roles and row multiplicity it introduces. When the evidence is insufficient, preserve the unresolved choice for semantic validation, planning, or clarification. Evaluate prompt tuning by its effect on the cost of producing a correct end-to-end result.

## Change a composition between runs

1. **Diagnose before rewriting.** Use the observed handoff and the first bad boundary to distinguish faulty skill instructions, a broken interface, a domain/runtime defect, and missing authority. Prefer using or simplifying an existing responsibility. Tie any skill edit to a failure or measurable opportunity and state the predicted change.
2. **Pin the active version.** Keep one active composition for an in-flight run and reconcile its operations before replacement. Pin the contract, role versions, and evidence protocol. Edit one owning role or handoff at a time where possible. If a shared interface requires coordinated edits, version and test them as one candidate with an explicit compatibility or migration path. Keep sibling and parent compositions pinned until their owners adopt the new binding. Keep shared skills owned by their maintainers and route proposed changes there.
3. **Verify the candidate.** Retain the failing case, a previously accepted case, and a relevant negative case. For changed handoffs, check both sides and the parent path. Assess baseline and candidate under the same externally anchored oracle. When changing the Assessor, test against fixed expected verdicts, including a plausible false pass, and use the authoritative checker or independent review for promotion. New verdicts from the candidate Assessor alone cannot validate that Assessor.
4. **Promote or retain.** Adopt the whole candidate version only after affected checks and the required parent stage pass. Apply the smallest evidence requirement that supports the claim. Reassess earlier stages affected by the change. If the candidate fails, retain or restore the prior composition and record the reason. Reconcile any external side effects separately. Keep an exact version and resume point. The next iteration may revise another skill if its evidence justifies it.

Routine instructions, routing, and mechanics may evolve within delegated authority. Changes to the goal, acceptance threshold, oracle semantics, mandatory gates, autonomy boundary, or permissions require the corresponding contract owner and a new experimental baseline. Work within the return and budget rules for children. The Loop Engineer edits skills it owns for the domain loop. Changes to the Loop Engineer itself are a separate skill revision.
