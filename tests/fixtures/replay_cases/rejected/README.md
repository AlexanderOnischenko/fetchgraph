These historical replay inputs contain unsupported ordering, operators or
subquery values. They must remain rejected under the closed relational contract.
Their case payloads are unchanged; expected notes record invalid admission.

`tests/test_replay_rejected_relational.py` checks replay stability, preservation
of the original request, and rejection by the current request model. They are
negative contract examples, not unresolved repairs to promote into `fixed`.
