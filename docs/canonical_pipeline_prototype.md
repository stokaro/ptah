# The canonical-pipeline prototype

**Status: a report on removed code.**
[ADR 0012](adr/0012-the-canonical-core-is-removed-and-the-shipping-pipeline-migrates-in-place.md)
removed the prototype from the tree. The tag `prototype/canonical-core` keeps
its two packages, `internal/schemastate` and `internal/schemachange`, and the
present tense below describes the code at that tag. The package that is named
`internal/schemastate` in the tree reads schema states from open databases and
shares only the name.

This page records what the [ADR 0001](adr/0001-canonical-schema-state-and-pipeline-boundaries.md)
prototype did, what it measured, what it changed about the ADR, and what it
deliberately did not do. It is the evidence half of
[#1350](https://github.com/stokaro/ptah/issues/1350).

The prototype ran beside the existing path. Nothing in the shipped product
called it.

## The slice

Foreign-key constraints, chosen in ADR 0001 section 9 against four rejected
candidates. The prototype models tables, their columns, and foreign keys — the
columns because a foreign key depends on their type, nullability and
uniqueness, and nothing else because a prototype whose scope is implicit is one
whose gaps read as answers.

Three more families joined afterwards, for [#1664](https://github.com/stokaro/ptah/issues/1664):
row-level-security policies, privilege grants, and the roles that hold them.
They are here for a reason the first slice could not exercise. A foreign key's
absence from a description is never ambiguous — the description is asking for it
to go. These three are the families where absence and silence are different
facts, and the rules that tell them apart are in
[what the prototype found](#5-silence-and-absence-are-different-answers-for-three-families)
below. Roles are read rather than planned: a grant removal has to ask whether
the schema manages the role that holds it.

The scope is a value on the state rather than a comment. A reader declares the
families it looked at, and a comparison against a state that never looked at
constraints is refused instead of reading its silence as "drop every foreign key
the database has".

## The pipeline

```mermaid
flowchart LR
  GO["Go annotations<br/>schemamodel.Database"] --> ADAPT
  CAT["Live catalog<br/>types.DBSchema"] --> ADAPT
  ADAPT["schemastate adapters<br/>peers, not converters"] --> STATE["Canonical state<br/>identity-keyed"]
  PROFILE["Profile<br/>dialect + semantics + capabilities"] --> NORM
  STATE --> NORM["Normalize<br/>once, explicitly"]
  NORM --> CMP["schemachange.Compare"]
  CMP --> CH["Typed changes<br/>identity, before/after, evidence,<br/>required facts, risk, reversibility"]
  CH --> GRAPH["BuildGraph<br/>typed edges"]
  GRAPH --> ORD["Forward / Rollback<br/>one traversal, one reverse"]
  ORD --> PLAN["Plan<br/>no schema parameter"]
  PLAN --> SQL["Rendered operations<br/>each carrying its change"]
```

The stage that matters most is the last arrow into `Plan`. Its signature is

```go
func Plan(changes []Change, profile schemastate.Profile) ([]PlannedOperation, error)
```

against the signature that the shipping path had when the comparison was made.
[`GenerateSchemaDiffAST`](../migration/planner/planner.go) also takes a context
and the selected services now:

```go
func GenerateSchemaDiffAST(diff *difftypes.SchemaDiff, dialect string) ([]ast.Node, error)
```

Both take the change set alone, so the compiler enforces the boundary rather
than a convention. The measurement this prototype was written to make is what
the shipping signature now records: when it was taken, the second parameter was
where the planner recovered what a diff of name lists dropped, and stokaro/ptah#2315
is the work that gave each change its own operands instead.

## What the prototype found

Six findings. Three of the first four were found by a test rather than by
reading; the last two came from the families added afterwards.

### 1. Invariant 2 is not about identifiers

ADR 0001 states that the source spelling and the comparison value are distinct,
and states it for the components of a name. The prototype normalized an
unspecified `ON DELETE` to `NO ACTION` so a document that wrote nothing and a
catalog that reports `NO ACTION` compare as one foreign key — and then rendered
the normalized value, writing `ON DELETE NO ACTION` into DDL the author wrote
without it.

The differential test against the existing path is what caught it. The rule
generalizes: **any** value where a comparison folds and a renderer emits needs
both, not only an identifier component. `schemastate.Action` now carries the
pair, exactly as `objectidentity.Part` does.

This is a revision to the ADR, recorded here rather than by editing it.

### 2. Scope and coverage are two concepts, not one

ADR 0001 decision 10 says an adapter returns state and coverage together. The
prototype found that "coverage" means two different things:

- which objects a description **declines to describe**, for the families where
  absence is ambiguous — that is `core/coverage.Set`, whose kind list is closed
  and contains no tables, columns or constraints, because their absence is never
  ambiguous;
- which families a reader **looked at at all** — which is what a prototype
  covering one family needs, and what a partial reader needs.

Forcing the second into the first would widen a closed list built for the first.
The state carries both.

### 3. A rejoin loses what two components said

`schemastate` first built a constraint identity by rendering its owning table
and handing the string to a constructor that splits it. The rendered form
carries a kind prefix, so the ALTER statement came out naming a table called
`"table public"."child"`.

The fix was `objectidentity.ConstraintParts`, the folding sibling of the
verbatim constructor the planners use. The lesson is the one
[object identity and references](object_identity.md) invariant 5 already
states, met a second time in a new place.

### 4. This slice's dependency graph cannot cycle

Every edge the graph derives runs between a table and a constraint, and a table
that is not itself changing contributes no node, so the derived graph is a
forest. The cycle diagnostic is kept — table creations order against each other,
and that is where a cycle is reachable — and it is tested directly, because an
unreachable guard with no test is a guard nobody has ever seen work.

### 5. Silence and absence are different answers for three families

The first slice's removal rule is one line: an object in the database that the
description does not carry is one the description is asking to drop. For
policies and grants that rule takes things away nobody asked to take away, and
the prototype needed two more questions before a removal is planned.

A description records what it **declines to describe**, and that is not the same
as describing nothing. A description carrying `not-described policy` did not
look at policies; reading its silence as absence drops every policy the database
has. The prototype reports that removal as **undecidable, with a diagnostic**,
rather than planning it or omitting it — omitting it is the dangerous answer,
because an operator reading a plan with no policy in it cannot tell "the
description keeps it" from "the description never looked".

A grant adds a second question, about whose privilege it is. A grant held by a
role Ptah does not manage is not Ptah's to revoke: the description was never
describing that role's privileges. So a grant removal asks whether the desired
schema carries the role as an object it owns, and then whether the role family
was described at all — the same silence one level up.

Each rule has an inverse control in the test set, because a model that withheld
every removal satisfies all three withholding tests and never drops anything.

### 6. A family that is compared and not rendered has to be refused

`Plan` renders foreign keys. It now receives changes in families it has no
statement for, and returning nothing for them would hand the caller a
successful plan whose statements change no policy at all. It returns
`ErrNotRendered` instead. The prototype settles these families' identity and
coverage; rendering them is the shipping path's job until their own migration
lands.

## Measurements

### Differential against the existing path

Both paths render the same input; the constraint statements are compared. The
comparison is scoped to lines naming the family, because the existing path emits
a block per table where the prototype emits one statement per change; the test
asserts that no dropped line names a foreign key, so a constraint statement
cannot leave through the filter.

**No differences.** The three rows are an addition, an addition carrying a
referential action, and an unchanged schema.

The test is not vacuous: reverting the invariant-2 fix — rendering the folded
action instead of the source spelling — turns it red.

### Live, against PostgreSQL 18

The plan is applied to a real database in its own schema, and the catalog is
asked what it produced.

| Step | Statement applied | `information_schema.referential_constraints` |
| --- | --- | --- |
| Add with `ON DELETE CASCADE` | `ALTER TABLE "child" ADD CONSTRAINT ...` | `delete_rule` = `CASCADE` |
| Modify to `SET NULL` | drop, then add | `delete_rule` = `SET NULL` |
| Remove | `ALTER TABLE "child" DROP CONSTRAINT ...` | no rows |

The blocked case is measured against the engine rather than asserted: a foreign
key whose referenced column carries no unique constraint is blocked offline, and
PostgreSQL refuses the same statement with `there is no unique constraint
matching given keys`. The block is the engine's rule, not one this repository
invented.

A key covers a reference exactly rather than by containment: a `UNIQUE`
constraint on `(tenant, code)` makes that pair referenceable and says nothing
about either column alone, so a foreign key to `code` by itself is still
blocked. That is what every target answers, and it is why the guarantee is
carried as a column list rather than as a flag on a column.

The live test is not vacuous either: emitting the modification's add before its
drop makes PostgreSQL answer `constraint "fk_child_parent" for relation "child"
already exists`.

### Mutation

Fifteen mutants, one per property #1350 names plus the fail-closed and
normalization rules. **All fifteen applied, compiled and were killed; none
survived.** A deliberate non-mutant, whose anchor does not exist, is reported
`PATCH-FAILED` so a sweep that measures nothing cannot read as a clean one.

| Property | Mutant |
| --- | --- |
| Identity is not lost | Drop the owning table from the key; use the verbatim constructor where folding is needed |
| Coverage is not flattened | Make the scope check always pass |
| Target facts are required | Check no required facts; render a blocked change; skip the unique-reference precondition |
| Graph edges are kept | Drop the referenced-table edge |
| Order is deterministic | Iterate the object map instead of insertion order; sort edges instead of following change order |
| Rollback is derived | Return the forward traversal unreversed |
| Unknown never plans destruction | Tolerate a dangling reference; pass an unknown referential action through |
| Normalization runs once | Allow a second normalization; accept an unnormalized side |
| Source spelling is rendered | Render the folded referential action |

A second sweep covers the three families added for #1664. **Sixteen mutants, all
applied, compiled and killed; none survived**, with the same deliberate
non-mutant reported `PATCH-FAILED`.

| Property | Mutant |
| --- | --- |
| A declined family's silence is not a removal | Drop the coverage guard on a policy removal; ignore the role family's coverage on a grant removal |
| Withholding is not the answer to everything | Make coverage report every object undescribed; make no role look managed **(the inverse controls)** |
| A policy belongs to its table | Build the identity schema-scoped, in each adapter separately |
| A modification says what differs | Find no changed property |
| A compared family is not silently unrendered | Remove the planner's refusal |
| A grant is not Ptah's to revoke | Drop the managed-role gate |
| A grant is a triple | Drop the privilege; drop the object; keep one privilege of a declaration naming two |
| Both sides resolve one grant to one identity | Put a declared table in the schema slot; read a catalog schema grant as an object in a schema |
| A partial revoke is not a grant | Read it as one |
| The grant option is a property, not an identity | Never notice it changed |

Two of those mutants survived their first pairing, and both for the same
reason: the test they were measured against separated its two objects on a
component the mutant did not touch. A schema grant and a table grant differ in
the schema slot as well as the object slot, so dropping the object slot left
them distinct; and the catalog's own target rule is invisible to a test built
only from a description. Both got a fixture that separates the axis under test
and nothing else.

### Determinism

The whole pipeline runs twenty-four times over one input; the statements do not
move. The graph's edges are asserted by content and order, not only by
stability, so an edge class cannot disappear and stay green.

### Benchmark

Five hundred foreign keys, one addition each, on an Apple M3 Pro:

| Path | ns/op | B/op | allocs/op |
| --- | --- | --- | --- |
| Prototype | 73,897,583 | 272,874,211 | 307,510 |
| Existing | 178,715,548 | 788,798,425 | 630,047 |

Read this as "the canonical state does not cost an order of magnitude", which is
the ADR's acceptance bar, and not as a speedup. The two paths do different
amounts of work: the existing one compares every object family and plans whole
tables, the prototype compares one family. A like-for-like number needs the
whole model, which is what the per-family migration produces.

## Follow-up migration

The per-family issues #1350 asks for, each with its own adapter deletion
criteria:

| Issue | Families | Retires |
| --- | --- | --- |
| [#1662](https://github.com/stokaro/ptah/issues/1662) | Tables and columns | Both `internal/convert` direction packages, and the planner's second parameter |
| [#1663](https://github.com/stokaro/ptah/issues/1663) | Indexes and the remaining constraint kinds | Retired: `objectidentity.ConstraintPartsVerbatim` is gone, and both planners' constraint host keys are aliases of `types.ConstraintIdentity` |
| [#1664](https://github.com/stokaro/ptah/issues/1664) | The schema-scoped families | `core/goschema` parse-time keys, the third and fourth `tableMemberKey` copies, and routine overload identity |

## What this does not do

- Roles, policies and grants are read and compared, and `Plan` refuses them with
  `ErrNotRendered` rather than rendering them. Tables, columns, indexes and the
  constraint kinds are planned: `nodesFor` dispatches on the change's kind and
  each has a renderer.
- No source adapter other than Go annotations and the catalog. HCL and YAML
  reach `schemamodel.Database` first, so they are covered transitively rather
  than directly, and a native adapter for each is per-family migration work.
- No integration with the CLI, the migration generator, or versioned execution.
  ADR 0001 decision 9 puts that boundary deliberately outside the prototype.
- No public API. The model stays internal until the ADR is accepted, because a
  public model is one the prototype cannot revise.
