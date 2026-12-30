# Architecture boundaries and executable invariants

This page is the human half of the boundary inventory
[#1344](https://github.com/stokaro/ptah/issues/1344) asks for. The machine half
is [`architecture_boundaries.json`](architecture_boundaries.json), and the gate
that reads it is `scripts/check-architecture-boundaries.sh`.

It records what the architecture program in
[ADR 0001](adr/0001-canonical-schema-state-and-pipeline-boundaries.md) is
measured against, so the debt it plans to remove cannot quietly grow while it is
being removed.

## The rule the measurement obeys

Every number here comes from the type checker or the import graph, never from
searching the source text. #1344 states the rule and the reason: a check that
greps for a spelling is bypassable and produces false positives.

That is not hypothetical. Counting one of these rules by searching for a type
name answered wrongly twice — first five files, then eight sites — because a doc
comment showing a caller how to build a schema looks exactly like a caller
building one. The true figure is four. The gate's own self-test carries that
case as a control: a doc comment naming the type must **not** be a finding.

## Dependency boundaries

ADR 0001 section 3.2 defines the pipeline boundaries. Provider contracts add
a transitive isolation rule: their dependency graph contains no concrete
features, database implementations, or external modules.

| Rule | Property | Recorded |
| --- | --- | --- |
| `model-imports-pipeline` | The canonical model (`core/`) must not import comparison, planning or conversion. | 0 |
| `pipeline-builds-source-description` | A planner or comparator must not construct a source schema description. | 0 |
| `pipeline-imports-execution` | Planning must not import versioned execution. | 0 |
| `renderer-imports-comparator` | A renderer must not link a comparator. | 0 |
| `provider-contracts-import-implementation` | Public provider contracts must not link concrete implementations or a module outside Ptah, apart from the repository's neutral modules released for providers, such as `sqlsyntax`. | 0 |
| `renderer-consumers-import-builtins` | Selected rendering consumers must not link built-in rendering factories. | 0 |
| `neutral-packages-link-owners` | Models, contracts, the runtime, orchestration and Go export must not link a concrete dialect, feature or built-in owner. | 0 |
| `sql-reader-links-owners` | The shared SQL reader must not link a concrete dialect, feature or built-in owner. | 0 |
| `shared-imports-atlas-cli` | Only the compatibility command and the command reference generator may import the Atlas CLI from outside its tree. | 0 |
| `native-programs-link-atlas-table` | The native programs must not link the Atlas check table, `internal/atlascodes`. | 0 |
| `connectors-link-devclean` | A database connector must not link the disposable-database cleanup and replay guards, `internal/devclean` and the packages under it. | 0 |
| `shared-packages-name-dialects` | Shared packages must not name a dialect, so that a new engine needs no edit to shared code. | per package, in the JSON |

A count may fall and may never rise. A rule at zero is therefore enforced
outright: the first violation fails the build. A rule above zero refuses any new
finding.

The rules read two build contours, as the lint contours do: the default build,
and the build with every opt-in tag `scripts/list-build-tags.sh` discovers. A
file behind a tag, such as the `observability` exporter of `internal/cli/cliobs`,
is in the tagged contour only, and a file behind the negated tag is in the
default one only. A finding both contours report counts once.

Both contours read the Go files git tracks and no other. The gate hands the go
command an overlay that deletes every untracked Go file, so a scratch file with
a forbidden import changes nothing, and a new file counts once it is staged. A
tracked file that needs an untracked one fails to load, and the error says to
stage it. The selftest plants a forbidden import in an untracked file, requires
the gate to accept it, and requires the gate to refuse the same file staged.

A fall fails too, until it is recorded with
`go run ./internal/cmd/boundaries -update`. That reads odd until the alternative
is written down: a ceiling nobody lowers is not a ratchet, and leaving the old
number would let the debt return to it with the gate green the whole way.

### What the owner rule holds

`neutral-packages-link-owners` holds the neutral layer of the
[#4140](https://github.com/stokaro/ptah/issues/4140) design to its import rule.
The layer is every package at or under `catalog`, `core`, `engine` (except
`engine/builtin`), `internal/convert/goschematogo`, `internal/goannotationcleanup`,
`migration/planner` and
`migration/schemadiff`. A finding is
one neutral package and one owner it links through any chain of imports:
`dialect/<name>`, `feature/<name>` or `engine/builtin`. Moving a type between two
packages of one owner does not change the count; a neutral package that starts
linking another owner does. The count is zero, so the first such link fails the
build. Run `go run ./internal/cmd/boundaries -json` for the current list.

Go annotation export receives encoders through `core/annotation.Set`.
The owner rule follows the writer's full import graph, including internal
helpers. Its mutation tests plant a direct and an indirect owner import, then
verify that the gate refuses both with a finding in the writer. The writer must
load for the gate to pass;
renaming or omitting that package cannot silently reduce the measured scope.

Planning enters through an explicit service. `migration/planner` links no
concrete planner. Each `engine.Target` supplies its planner factory, and
`engine.Runtime.MigrationPlanner` resolves that factory from the selected
runtime. `engine/builtin.New` supplies the bundled factories. Constructing it
cannot change another runtime's selection.
`engine/builtin/internal/plannerorder` tests that isolation.

The HCL reader under `internal/` takes owner blocks through `hclext.Set` and
links no owner, and neither does the SQL reader; see
[What the SQL reader rule holds](#what-the-sql-reader-rule-holds). Both sit
outside the layer, so `core/schemasource` takes them from its caller rather than
importing them.

### What the SQL reader rule holds

`sql-reader-links-owners` applies the owner rule to `internal/parser` and
`internal/sqlschema`, the shared SQL reader. An owner's SQL syntax reaches the
owner through `core/sqlext` claims, so the reader does not need to link it. A
finding is one of the two packages and one owner family it links through any
chain of imports. The count is zero.

Every built-in dialect is read by the shared lexer and parser. The seams an
owner's own lexer, syntax tree or reach scan would enter through
(`internal/lexerext`, `internal/syntaxext` and `internal/reachext`) serve no
built-in dialect. An engine whose SQL is not written in the shared grammar,
such as YDB, is served by its provider, which reads its own SQL documents. A
provider that lists `sql.scan` also scans the engine's text: the host
registers its scanner with `lexerext.Provide` while the provider is selected
(`internal/providerscan`), and every reader of the engine's text through
`internal/dialectlexer` reads its tokens.

A DO block that declares roles is read by the reader of the procedural
language the dialect's descriptor names (`Statements.DoBlocks`), which
`internal/doblockext/builtin` looks up. PostgreSQL's PL/pgSQL reader is
`internal/doblockext/postgres`. The SQL reader keeps what every language
shares: which dialect a block is read as, the roles the file declared before
it, and how a CREATE ROLE is recorded. The reader runs in process.

Routine headers are parsed and converted by `internal/routineext` services, selected by
the source dialect's `Grammar.Routines.Body`. The PostgreSQL, MySQL, and SQL
Server owners read their statement boundaries, headers, and options and retain
their refusal messages. The shared parser supplies its cursor and time budget
and validates the owner claims after parsing.
The shared SQL reader normalizes the destination name and adds its refusal
sentinel to an owner's error. The service boundary is in-process; the public
provider protocol remains part of #4204.

The reader also imports dialect helpers under `internal/`. They are allowed,
because each interprets an object of the common model that every reader of the
dialect needs, whatever owners a load selects:

| Helper | What the reader asks it |
| --- | --- |
| `internal/chtype` | Whether a ClickHouse column type admits NULL. |
| `internal/mysqlcheck` | Whether a column CHECK names another column, which MySQL refuses. |
| `internal/mysqlindex` | The access method a `USING` clause asks for. |
| `internal/mysqlname` | The names MySQL and MariaDB give an unnamed foreign key, CHECK or key index. |
| `internal/pgname` | The names PostgreSQL gives an unnamed constraint. |
| `internal/pgprivilege` | The privileges `ALL` names in a GRANT or REVOKE. |

The owner rule does not check this list, since these helpers are not owner
families. The dialect-name rule reads them as per-engine helpers by their names
and leaves them out of the shared set; see
[What the dialect-name rule holds](#what-the-dialect-name-rule-holds). A helper
that interprets syntax an owner models moves to the owner instead.

### What the connector rule holds

`ptah.run/dbschema`, a package of the stable embedder API, links the database
connectors under `internal/connector/`. A connector that links
`internal/devclean` or a package under it puts the replay guards into every
embedder's build, and the first guard that reuses a connector closes an import
cycle.

`connectors-link-devclean` follows the whole import graph of each package
under `internal/connector/` and reports every package in it that imports
`internal/devclean` or a package under it. A package whose path only begins
with that spelling, such as `internal/devcleanup`, is not under it. The finding
names the importer and the connector that links it. What both sides need
goes into a leaf package that imports nothing from either: the ClickHouse
limits that the replay guard decides a dev session with and that the connector
names in a first-read hint live in `internal/clickhouselimits`, and the hint
both give for a failed read of the session lives in
`internal/clickhousereadfailure`. The count is zero.

`renderer-imports-comparator` follows the graph the same way from each
renderer to a `schemadiff` package. For both rules, the selftest plants a
direct import and an import through a helper package, and requires the gate to
refuse each. It plants a third in a connector file only the tagged contour
compiles.

### What the native Atlas table rule holds

A lint rule is named `category/name` everywhere native Ptah reads one, and
native code refuses a word spelled as an Atlas check code
([#6393](https://github.com/stokaro/ptah/issues/6393)). The table from rule
names to Atlas codes, `internal/atlascodes`, serves the compatibility surface
and the documentation generator only.

`shared-imports-atlas-cli` checks direct imports of `internal/cli/atlas`
and its subpackages in every production package. It reports the importer
even when neither native program links it. Outside the adapter tree only
`cmd/ptah-compat` and `internal/cmdrefviews` can construct the command tree.

`native-programs-link-atlas-table` follows the whole import graph of each
native program, `cmd/ptah` and `cmd/ptah-ls`, and reports every package in it
that imports the table. The finding names the importer, because that is the
package to change, and the program that links it. A package outside every
native closure may import the table: `internal/cli/atlas`, the packages only
it imports, such as `internal/cli/atlas/internal/atlaslint` and
`internal/planlint`, and `internal/lintcatalog`. The count is zero.

Shared packages that both binaries link name rules by name. The compatibility
surface reads and prints Atlas codes around them: `atlaslint` translates the
Atlas spellings of an `atlas.hcl` lint policy before
`internal/atlasschema` runs the apply lint pass, and it builds the
`migrate lint` report, which prints Atlas codes, before
`internal/atlasreport` renders the template.

### What the dialect-name rule holds

`shared-packages-name-dialects` measures the distance to the goal of
[#4204](https://github.com/stokaro/ptah/issues/4204): a new database engine
can be added without editing shared code. Shared code that branches on a
dialect name has to be edited for every new engine, so the rule counts those
names in each shared package.

A finding is one of these places in a production file, resolved by the type
checker:

- a use of a `core/platform` dialect constant, such as `platform.Postgres`, in
  any position;
- a call to a `core/platform` family predicate, such as
  `platform.IsPostgresFamily`, so that replacing a comparison with the predicate
  does not count as progress;
- an expression whose constant value is a spelling `NormalizeDialect` accepts,
  such as `"postgres"` or `"libsql"`, in a place a dialect branch reads it: an
  operand of `==` or `!=`, a case of an expression switch, a key of a map
  literal, an element of a slice or array literal, the key of a map lookup, and
  the value `slices.Contains` or `slices.Index` searches for. A collection of
  names is counted where it is written, wherever it is searched.

The constants, the spellings and the predicates are read out of
`core/platform`, not written into the rule. A spelling anywhere else, such as a
log message or a struct field, is not a finding: nothing tells a name from a
word there.

Some false positives are known and counted: a string that equals a dialect
spelling and names something else. The type checker cannot tell a role,
database or tool name from a dialect name, since all are strings.
`internal/liquibaserun` lists Liquibase's database short names, several of
which are dialect spellings. It is engine knowledge in shared code all the
same.

The shared set starts at the neutral layer, the shared SQL reader, and `core`,
`migration`, `dbschema` and `catalog`. It adds every package those link through
shared packages only, so a helper that a shared package starts to link is
measured without an edit to the rule. Packages come from `go list`, kept to
directories that hold a git-tracked Go file. The set leaves out:

- the owner families: `dialect/<name>`, `feature/<name>` and `engine/builtin`;
- the built-in bundle: a package with a path segment that begins with
  `builtin`, such as `internal/builtinlowering`;
- `core/platform` itself, which declares dialect identity;
- a package with a path segment that names an engine. The segment begins with a
  spelling `NormalizeDialect` accepts, the name of a `dialect/` owner, or one of
  the abbreviations `pg` and `ora`. That covers the per-engine readers
  in `internal/dbschema/<engine>`, the planners in
  `internal/planner/dialects/<engine>`, and helpers such as `internal/pgname`
  and `internal/mysqlname`.

The last two exclusions read package names. They choose the set; they do not
count anything, and every finding is still the type checker's.

The rule refuses to run when the set falls below its floor of shared packages,
or when a package it names as required is missing from the set. Without that, a
root that stopped matching would report zero and pass.

Counts are recorded per package in `architecture_boundaries.json`, and the
JSON is the table. The check is two-way: a package whose count grows fails,
and a package whose count falls fails until
`go run ./internal/cmd/boundaries -update` records the fall. Debt that moves
from one package to another with the total unchanged fails too. Run
`go run ./internal/cmd/boundaries -json` for every finding with its position.

Renderer assembly lives in `engine/builtin`, above the neutral contracts in
`core/renderer`. It consumes `internal/modelast` for AST lowering.
`core/annotation`, `core/featureplan`, `core/objectidentity`, `core/plangraph`, `core/renderer`, `core/schemacapture`,
`core/schemaext`, `core/schemamodel`, `core/schemaprojection`,
`core/schemavalidation`, `core/yamlext`, and `engine` are the roots of the
provider-contract isolation check. The check follows their complete import
graph and refuses a missing root. Its mutation test verifies that an indirect
import through a helper is still refused. Managed-data YAML parsing lives in
`core/manageddata`; `core/schemamodel` carries its declared rows without importing
the parser.

Parent-operation assessment uses the same selected `Provider.Planning` services
as feature changes. Registration declares the attached model kinds whose state
must be assessed during table removal or rebuild. Dispatch does not depend on a
child delta: empty or unknown namespaces still reach their owner. The runtime
checks parent receipts and accounts for their contributed steps in the complete
plan graph.

The external provider host lets lifecycle operations span its common sequence
when both sides negotiate `planning.lifecycle`.
Object effects and explicit dependencies order a native replacement around the
table it replaces, and order a reader's stop and restart around both operations.
Rewriting a common step preserves its incoming and outgoing dependencies.
The PostgreSQL host's span is the point ahead of its column changes, where an
exclusion constraint leaves, since the server rebuilds it under ALTER COLUMN TYPE.
The dependent phase retains its insertion point after common creations and
before removals. The lifecycle span does not override a dependency or permit a
conflicting replacement, and a replacement may drop in the span and create in the
default window when the span comes first. A host without that span refuses the
lifecycle phase.

`internal/embedpg`, `internal/genexprprobe`,
`migration/generator`, `migration/importer`, `migration/planner`,
`migration/safety`, `migration/schemadiff`, and `migration/shadow` receive
rendering from their caller. Their complete import
graphs must exclude `engine/builtin` and its children. The gate requires every
root to load; its self-test injects a forbidden import through a helper and
accepts a similarly named package outside that subtree.

`migration/generator` and `migration/shadow` must also stay free of cloud
and OCI clients. The generator writes through `internal/migrationwrite`.
Rollback reads both open connections through `internal/schemastate` and
uses the same comparison and planning policy as `schema diff` in
`internal/schemacompare`. The command layer resolves project files and
registry references before it hands the states to the comparison.

`config/projectconfig` deliberately keeps the clients. Its public loader
evaluates data sources and remote directories as part of loading a project.
Requiring callers to supply clients would change that contract. A local
planner can use the resolved settings without importing the loader.

The SQL schema-source path still parses into AST before `internal/sqlschema`
constructs the model, and that edge is still recorded.
[#2725](https://github.com/stokaro/ptah/issues/2725) retired the general-purpose
conversion package it used to be -- one purpose, one entry point, and nothing
outside it reaching past `Read` -- but it did not remove the dependency, and the
rule names `internal/sqlschema` so that the rename could not report otherwise.

Removing the edge is a separate decision about where a SQL reader belongs.
`core/goschema` and `core/yamlschema` are already readers that produce a
`core/schemamodel.Database`, so a SQL reader beside them would end this edge by
being core rather than by being hidden from the rule -- at the cost of a new
entry in the public API ledger, which is a commitment this refactor did not make
on its own. The `pipeline-builds-source-description` rule is enforced at zero: the
four dialect planners no longer construct `schemamodel.Database` values.

## Fields that stay in the common model

An owner holds a dialect feature when one dialect reads it. A field that more
than one dialect reads stays in `core/schemamodel`, because moving it into one
owner would make the other readers import that owner. Each field below has a
reason.

| Field | Why it is common |
| --- | --- |
| `IndexPart.Operator`, `Index.Operator` | The operator class is read by the PostgreSQL family, and the YDB provider checks it against a vector index's distance. |
| `Index.StorageParams` | PostgreSQL index storage parameters and the YDB provider's full-text analyzer options share the one map. |
| `Index.Concurrently` | A plan-time request, not catalog state. `internal/concurrentindex` decides it for the PostgreSQL family, and migration lint, SQL lint and transaction routing read it for every target. |
| `Index.NullsDistinct`, `Constraint.NullsDistinct` | PostgreSQL states it, and `internal/uniquelowering`, which writes a UNIQUE constraint as a global unique index for a provider without UNIQUE constraints, carries it. |
| `Index.IncludeColumns`, `Constraint.IncludeColumns` | Covering columns on PostgreSQL and YugabyteDB indexes and constraints, the `INCLUDE` list of an index the Spanner provider creates, and the `COVER` list of an index the YDB provider creates. |
| `Deferrable`, `Initially` (constraints and foreign-key fields) | PostgreSQL and Oracle render them, and `internal/uniquelowering` leaves a constraint that carries either for its provider to refuse. |
| `Constraint.Match`, `Field.ForeignKeyMatch` | The shared SQL parser reads `MATCH` for the PostgreSQL family, MySQL, MariaDB and SQLite, and refuses the values a server records as `NONE`. |
| `Constraint.NotValid` | The PostgreSQL family plans and renders it. `internal/uniquelowering` reads it to leave the constraint for its provider to refuse. An export with no way to say it reports it. |

A field joins this list only when a second dialect reads it. A field that one
dialect reads moves to that dialect's owner.

## Information-loss boundaries

The conversions where a fact can be dropped with nothing to notice, and the
issue that owns each.

| Boundary | What is lost | Owner |
| --- | --- | --- |
| `schemamodel.Database` ↔ `types.DBSchema` | Two families are spelled differently and several exist on only one side; four packages under `internal/convert` move between them. [#1662](https://github.com/stokaro/ptah/issues/1662) closed with the boundary still here: it put the COLUMN family on the canonical model, not the conversion. | [#2315](https://github.com/stokaro/ptah/issues/2315) |
| `difftypes.SchemaDiff` per-family name lists | Closed: a change carries its own operands. `GenerateSchemaDiffAST(ctx, runtime, diff, dialect)` receives context and service selection separately. `TablesRemoved` carries captured table observations and their owned feature state. The whole-target validation is `schemadiff.ValidateDesiredSchema`, made where the whole target is supplied. | closed |
| Converted foreign migration layouts | The rebuilt directory carries no integrity file, so source checksums are dropped. Carried out of band ([#1209](https://github.com/stokaro/ptah/issues/1209)). | closed |
| Routine overload identity | Closed: comparison pairs overloads on a signature normalized to agree with the catalog, consulted only where a name is overloaded. | closed |
| Single-column uniqueness | Closed: `builtin.tableHasUniqueKey` accepts a primary key, a unique field, a unique constraint or a unique index, each compared as a whole column list, so a composite key is a key. The credit previously went to `schemastate.UniqueKey`, which never shipped. | closed |

## The invariant set

#1344 names seven properties. Each was held by a named test with an inverse
control or a recorded mutation run — an invariant nobody has seen fail is not
evidence.

**Three of the seven lost their holder** when [ADR 0012](adr/0012-the-canonical-core-is-removed-and-the-shipping-pipeline-migrates-in-place.md)
removed the core that held them. They are recorded here as unheld rather than
quietly dropped: the mutation sweeps that killed 27 mutants between them
measured a prototype, and a property measured only where the product does not
run was never a property of the product. Establishing them on the shipping path
is work #2315 carries, and all three are held there: the row for each names the
test and the control that make it evidence.

| Property | Held by | Evidence |
| --- | --- | --- |
| Identity: distinct objects never collapse under adversarial names | `core/objectidentity` defect fixtures | 12 mutants killed, 0 survived ([#1345](https://github.com/stokaro/ptah/issues/1345)) |
| Identifier provenance: quoted and unquoted components round-trip; insufficient provenance fails closed | `objectidentity.Part`, `Builder` equivalence tests | same sweep; folding is asserted equal to `identifier.Semantics` |
| References: dangling, ambiguous and normalized-collision references are rejected | `objectidentity.Resolve` refusal classes | same sweep |
| Coverage: not-inspected never becomes absent | `TestCompare_NotInspectedNeverBecomesAbsent`, on `schemadiff.Compare` | 9 kinds, each row carrying its own inverse: the same fixture with no limit recorded must plan the removal ([#2315](https://github.com/stokaro/ptah/issues/2315)) |
| Target facts: uncertainty reaches every target-dependent consumer | the two entry points, plus `TestDefaultWriterCapabilitiesAnswerEveryKeyThisPackageConsults` | see [How target facts are held](#how-target-facts-are-held) ([#2315](https://github.com/stokaro/ptah/issues/2315)) |
| Determinism: equivalent inputs produce identical output across runs and map orders | `TestCompare_EquivalentInputsProduceIdenticalOutput`, on `schemadiff.Compare` | 20 runs plus a reversed-input control; deleting one `sort.Strings` in `compare/sequences.go` kills both halves ([#2315](https://github.com/stokaro/ptah/issues/2315)) |
| Package boundaries: compatibility-only packages are not dependencies of the semantic core | `scripts/check-architecture-boundaries.sh` | `…-selftest.sh`: 4 refusals and 1 false-positive control |
| Rendering selection: consumers cannot select built-in factories through their dependency graph | `renderer-consumers-import-builtins` in `scripts/check-architecture-boundaries.sh` | `…-selftest.sh`: an indirect built-in import is refused; a similarly named package is accepted |
| Owner isolation: neutral packages link no concrete owner | `neutral-packages-link-owners` in `scripts/check-architecture-boundaries.sh` | `…-selftest.sh`: an indirect owner import is refused in two neutral packages with separate import graphs |
| SQL reader isolation: the shared SQL reader links no owner | `sql-reader-links-owners` in `scripts/check-architecture-boundaries.sh` | `…-selftest.sh`: a direct owner import into the parser and an indirect one into `internal/sqlschema` are refused, a dialect helper import is accepted, and a baseline above the tree is refused |
| Atlas table isolation: the native programs link no Atlas check code | `native-programs-link-atlas-table` in `scripts/check-architecture-boundaries.sh` | `…-selftest.sh`: a direct import into a package `cmd/ptah` links, an indirect one through a compatibility package and a direct one into `cmd/ptah-ls` are refused; the same import into `cmd/ptah-compat` is accepted |
| Dialect names: shared packages name no more dialects than recorded | `shared-packages-name-dialects` in `scripts/check-architecture-boundaries.sh` | `…-selftest.sh`: each counted shape in a shared package is refused; the same name in an owner, a helper or the bundle, and words that are not dialect names, are accepted; a stale package baseline is refused |

## How target facts are held

`Capabilities.Has` reports false both for a key a preset decided against and for
one nobody answered, so this property is about whether silence can reach a
consumer at all. Measured rather than assumed:

- All ten dialects Ptah knows answer all 52 registered keys. `ForDialect`
  answers nothing only for an unrecognized dialect string.
- Both entry points refuse such a string before planning. `ptah schema render
  --dialect nonsense` and `planner.GenerateSchemaDiffSQLStatements` each answer
  `unsupported database dialect`, exit 2, zero statements.
- The PostgreSQL reader's default constructor takes a whole preset.

What was left was one production set built by hand: the PostgreSQL writer's
default constructor listed the keys its own code consulted, which is a claim
that was true when it was written. It drifted once already —
[#1811](https://github.com/stokaro/ptah/issues/1811), where the query's gating
grew a key the set did not, and the cleanup silently dropped its
extension-owned-routine filter for every caller of that constructor.

The gate reads the keys out of the package's own source and requires the set to
have an **answer** for each, so a deliberate no is written `false` rather than
left out. Attribution is by receiver: a function reading `r.caps` is the
reader's, not the writer's.

Two mutants, both killed: dropping a consulted key from the set reddens the
gate, and a scan that reads no files reddens its own control rather than passing
while measuring nothing.

## Extending the set

Add a rule when a boundary becomes worth defending, not when it becomes easy to
check.

1. Express it over resolved packages or types in `internal/cmd/boundaries`, so
   it cannot be satisfied by renaming and cannot fire on a name that merely
   resembles a layer.
2. Run `go run ./internal/cmd/boundaries -update` to record what the tree owes
   today. A rule that lands at zero is enforced outright; one that does not
   becomes a ratchet.
3. Add both cases to `scripts/check-architecture-boundaries-selftest.sh`: a
   defect the gate must refuse, with the lines it must print, and — where the
   rule could plausibly misfire — the shape it must **not** refuse. The lines
   name the rule and the finding in the package the defect was planted in. A
   defect that does not compile is refused too, before any rule reads the
   tree, and another package of the same rule can reach a defect through an
   import, so a refusal alone does not show which rule saw it, or where. The
   existing false-positive control is a doc comment naming the type, which is
   what a spelling-based check gets wrong.
4. Name the property and its evidence in the invariant table above.

A gate without step 3 is not accepted. That is the rule #1344 sets and the
reason this file can state its own numbers.
