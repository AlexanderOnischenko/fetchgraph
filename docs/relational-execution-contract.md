# Relational execution boundary

Decision: **SIMPLIFY_AND_MOVE**. The request contract owns permission to name
entities, columns and operations. Provider lowering owns SQL construction or
Pandas execution. Physical discovery never grants access.

## Protected behavior

An untrusted selector, including one returned by normalization, must not read an
undeclared entity or column, execute a supplied SQL fragment, or silently lose a
nonempty constraint and become a broader executable request. Invalid requests
are rejected before backend query work. Default row projections contain only declared
columns. These obligations apply to direct, composite, and public Retrieval API
entry points.

The normative basis is the provider catalog's declared entities and relations,
the read-only retrieval requirements in the [MCP specification](features/fetchgraph-mcp/spec.md),
and the explicit requirement that only `EntityDescriptor` columns are accepted.

## Contract chain

1. The application supplies trusted descriptors, relation definitions, source
   mappings and a connection or backend. It exposes only the data the agent is
   authorized to use.
2. The model supplies JSON selectors. Syntax repair does not choose columns,
   filters, metrics, or joins.
3. Normalization repairs known, unambiguous forms. It preserves nonempty
   unsupported fragments. If the complete candidate is still invalid, it keeps
   the original request; normalization is not an admission certificate.
   An unsupported `min`/`max` filter is not reinterpreted as a scalar aggregate:
   that would choose between an extremal value and the row carrying it.
4. Pydantic validates a closed request shape, supported operation names, literal
   comparison values, and operator/value compatibility. Unknown keys, function
   fragments, expression objects used as values, and unsupported operations fail.
5. `RelationalQueryContract` checks the declared scope without source I/O. Root
   entities, selected/filter/group/aggregate inputs, product factors, semantic
   fields, and both sides of JOIN keys must be declared. References to another
   entity require an explicit, connected, unambiguous relation role.
6. The Retrieval API uses that contract before opening its source. Every native
   provider `fetch` also applies it, including composite routing. These are two
   callable entry points sharing one admission policy, not independent allowlists.
7. SQL lowering uses fixed operation mappings, quoted identifiers, and bound
   literal values. Pandas operates on frames projected to declared columns.
   A declared column missing from storage causes an error; it does not redirect
   the request to an undeclared physical column or a different operand.

## Binding rules

- Names use the declared spelling. SQLite may resolve that spelling against a
  view or a physical column with different letter case. It must not admit an
  undeclared spelling merely because SQLite accepts it.
- A declared literal column wins over shorthand or arithmetic interpretation.
  Undeclared physical columns cannot shadow joined operands or aggregate outputs.
  Literal column names containing dots use an explicit entity qualifier; a dot
  otherwise separates an entity or relation role from a column.
- Bare `COUNT(*)` and `COUNT(1)` denote row counts when the corresponding literal
  column is not declared. Qualified references and distinct counts still require
  a declared column. These tokens do not grant access to hidden physical fields.
- Aggregate output aliases are derived output names, not permissions to read
  same-named physical columns. A supported aggregate-output predicate is applied
  after grouping; declared input-column names retain input semantics.
- Existing one-role aggregate binding is allowed only when its declared source
  is unique. Admission never invents a JOIN path or chooses between roles.
- Empty semantic-field lists resolve only to declared semantic columns; without
  such a declaration, callers must specify the declared fields explicitly.
- Pandas rejects ambiguous materialized column labels instead of silently
  returning another role's value. SQL aliases remain separately quoted.

## Scope and operator responsibilities

The configured SQLite Retrieval API opens the database with `mode=ro` and
`query_only`, and applies bounded pagination and deadlines. Native DB-API
connections and custom/semantic backends remain application-owned: use read-only
credentials, appropriate database views or row policies, and execution limits.
Trusted backends must honor the declared fields they receive. This contract is
not a sandbox for arbitrary Python plugins or a substitute for per-user or
per-tenant authorization. It also cannot prove that a model chose the right
business metric.

## Review and migration

The old native boundary validated mostly request shape. The public Retrieval API
already applied additional admission checks, but those did not protect direct
provider calls. Reproductions used a synthetic hidden table and an aggregate
fragment, plus an explicit projection from an undeclared root entity.

Deleting admission would preserve those failures. Adding SQL text scanning or
provider-specific policy flags would put the decision in the wrong layer. The
shared declaration contract replaces duplicate Retrieval API field validation;
the physical-column discovery helper has been removed. Backend operation maps
remain legitimate local guards against turning operation names into executable
text, even if a caller bypasses normal Pydantic construction.

Sparse descriptors must now declare every required column, including JOIN keys
and literal columns named `*` or `1`. Unsupported ordering, operators and
subqueries are rejected rather than ignored. Historical replay inputs are kept;
three historical replay inputs now live in the deliberately rejected corpus,
with validation notes that correctly mark them invalid. Positive
view/case-folding, declared literal-column, alias and native execution tests
remain covered alongside rejection-before-backend tests.
