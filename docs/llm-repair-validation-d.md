# Fetchgraph acceptance of llm-output-repair candidate D

**Decision — BLOCKED.** D preserves the gains on the original offline cohort and removes the external `json-repair` dependency. The previously recorded SAFE compatibility matrix exposes acceptance changes in the replacement comma repair, so this branch leaves the Fetchgraph pin at A.

The comparison used Fetchgraph `dev` at `2c053f4578ad32997c624c73ffa17bc9c2295c5d`. Each library was installed from its Git revision and the distribution's Python files were verified against that revision.

| Variant | llm-output-repair revision |
|---|---|
| A | `717d4ee101799e4d0cc0be49038d83300abfa849` |
| B | `bbb7ade390d1696651a35816cebfe6b3ee838e5f` |
| C | `2a7311633b161d2dfb1807c43b7b1abdbe0e3ed4` |
| D | `69708683a56dc0de9690d497b43767392757cfdb` |

## Offline cohort

| Metric | A | B | C | D |
|---|---:|---:|---:|---:|
| Identical inputs | 50 | 50 | 50 | 50 |
| Decoded without repair | 7 | 7 | 7 | 7 |
| Repaired and decoded | 4 | 4 | 16 | 16 |
| Rejected by the JSON parser | 39 | 39 | 27 | 27 |
| Failed domain validation | 3 | 3 | 3 | 3 |
| Accepted by the exercised Fetchgraph entry point | 8 | 8 | 20 | 20 |
| Accepted contrary to the frozen oracle | 0 | 0 | 0 | 0 |
| Unexpected exceptions | 0 | 0 | 0 | 0 |

D retains all 12 improvements from C. C → D yields 20 PASS → PASS and 30 FAIL → FAIL with identical per-case results. The known SAFE rejection controls include duplicate keys, ambiguous input, damaged fences and repairs that would discard values. Neither the corpus nor its expected results changed. The experiment replayed saved responses with zero LLM inference calls.

## Clean installation and test coverage

D drops `json-repair==0.62.0`. A clean venv built and installed D with dependency resolution enabled and no access to the package index. Package metadata, import discovery and `pip check` confirmed that Fetchgraph and D import without `json_repair`. The complete suites ran in that environment.

| Check | Result |
|---|---|
| D library pytest | 137 passed, 31 subtests |
| Fetchgraph pytest | 616 passed, 1 skipped for an empty replay backlog |
| Original A library tests on D | 110 passed, 19 subtests |
| Frozen private v2 | 19/19, installed D parser with the cycle2 verifier |

## Comma repair release blocker

The existing compatibility probe exercises 2,821 policy/API combinations. A fresh execution on C exactly reproduced the stored expected matrix. D changes 137 SAFE observations relative to that matrix, including 133 C acceptances that D now rejects and four C rejections that D now accepts. The existing pytest cases for ordinary missing/trailing commas pass. The wider compatibility matrix captures additional behavior.

For example:

```python
from llm_output_repair import parse_json

parse_json('{"a":[1,,2]}', policy="safe")
# C: JsonResult(value={"a": [1, 2]}, repaired=True, strategy="safe")
# D: ValueError: JSON repair rejected: not a conservative comma repair
```

D's token loop copies both adjacent commas into its proposal. The strict decoder then rejects the resulting array. C removes the redundant separator and its postcondition verifies that both numeric values survive. D also rejects a previously supported comma before a colon in `{"a",:1}`, while accepting some previously rejected adjacent strings.

Start with a targeted change in the library's SAFE comma proposal that collapses separator runs between complete array elements. Retain strict decoding, duplicate-key rejection and the token-equivalence check. Add the exact old/new counterexamples as compatibility tests before addressing the remaining differences. The prior rejection of `{"a":1,,}` demonstrates why a global comma collapse is insufficient. Require an explicit decision for any intentional compatibility change before repeating acceptance or repinning Fetchgraph.
