# Atlas Conformance

Ptah's Atlas conformance scoreboard is maintained in the dedicated
[`stokaro/ptah-atlas-conformance`](https://github.com/stokaro/ptah-atlas-conformance)
repository.

That repository is the authoritative, CI-regenerated answer to "are we there
yet?" for Atlas OSS compatibility. It keeps Atlas's Apache-2.0 fixture corpus
outside Ptah's MIT source tree while importing Ptah as the system under test.
The dependency direction is intentionally one-way:

```text
ptah-atlas-conformance -> ptah
ptah                  !-> ptah-atlas-conformance
```

## What Conformance Means Here

A green scoreboard means Ptah does not diverge from the community binary in the
direction that costs a user something. It does not mean Ptah reproduces every
behavior the community binary has.

Two rules, and the second one is the reason this section exists:

1. **Never looser.** Anything the community binary refuses must not succeed on
   Ptah. A construct Ptah cannot yet implement is refused loudly rather than
   accepted and ignored.
2. **Never a copied defect.** Where the measured behavior is a defect -- it
   silently drops a directive the author wrote, corrupts state, or fails for a
   reason unrelated to the request -- Ptah does not reproduce it. Matching is
   the floor, not the ceiling.

A fixture that fails because Ptah is *better* is not a conformance failure. It
is recorded as a deliberate divergence, with the measurement that establishes
which behavior is the defective one, and the report says which of the two rules
it falls under.

An unknown name that the community binary itself accepts without acting on is
not a refused construct under rule 1. Ptah can accept the same no-op for
compatibility, but reports its source location so the behavior is not silent.

The distinction is not academic. `-- atlas:txmode none` written directly above
its statement, with no blank line between them, is silently dropped by the
community binary; the statement then runs inside the transaction it asked to
stay out of and the migration fails partway through. Ptah honors it. A change
that once removed that capability in the name of parity was reverted -- see
`AGENTS.md`, "Compatibility Policy".

## CE Reference Policy

The default `ptah-compat` process is the complete migration surface. It retains
implemented Atlas Pro-like and best-effort capabilities.

A CE differential or CLI-surface probe must set
`PTAH_ATLAS_STRICT_COMPAT=1` on each `ptah-compat` subprocess. A required
companion change in the separate conformance harness
([`stokaro/ptah-atlas-conformance#277`](https://github.com/stokaro/ptah-atlas-conformance/pull/277))
must inject that value only for CE comparisons; Pro-retention and native
capability probes must run with it absent. Until that companion change lands,
run CE probes with the variable injected per subprocess and do not enable it
for the whole harness.

Strict mode constructs the CE command and flag tree before help or dispatch.
It rejects extension environment values and validates authored schema,
project-config, migration, and inspected live-schema content before work.
Local source-format and current-migration checks run before database or lock
artifacts can be created.
After the target connection opens, strict `schema apply` inventories an
explicit `--schema` scope before acquiring the apply lock or replaying a
desired migration directory on the dev database. Without an explicit scope, a
PostgreSQL-family target inventories the user realm because desired replay may
name a schema beyond the URL's `search_path`. Planning repeats the validation
while the lock is held so a catalog change cannot bypass the policy.

A strict inspect, apply, diff, or clean run refuses a live Pro-only object
before it can be omitted from output, mistaken for absence, or destroyed.
Inspection, apply planning, and live or replayed schema- and migration-diff
sources supplement the ordinary schema reader with a read-only catalog
inventory in the selected schema scope; cleanup validates the writer's full
destruction inventory. Both inventories include PostgreSQL catalog objects
absent from the ordinary reader. The policy narrows the capability inventory
without copying a data-loss or state-corruption defect.

Strict inspection removes PostgreSQL's server-installed `plpgsql` extension
and baseline `PUBLIC USAGE` grant from the snapshot it renders. Full mode keeps
the original reader snapshot. Strict cleanup executes the validated and
confirmed plan itself. On PostgreSQL it locks every planned table, repeats the
strict inventory through the transaction session, compares the rebuilt cleanup
plan with the confirmed plan, and refuses catalog drift before the first drop.
A trigger, policy, view, or foreign key created while the prompt is open cannot
disappear with its table.

Strict schema workflows refuse YAML sources and an authored `schema apply`
lint policy that the CE path cannot enforce. Commands that execute, convert,
or replay migration bodies refuse Atlas txtar, every Ptah directive, and SQL
templates; checksum-only reads preserve those bytes. Default mode retains the
extensions. Such cases remain in the retained-divergence evidence.

## Current Scoreboard

As of Ptah `18ae5f9d4d63136248986263732524e2314f9d7c`:

| Tier | Purpose | Current result |
| --- | --- | --- |
| Offline Atlas corpus | Can Ptah ingest Atlas OSS fixture artifacts through public APIs? | 636 ok, 0 gap, 0 fail, 0 panic |
| Live round-trip | Can Ptah generate, apply, introspect, and diff first-party schemas on real databases? | 8 ok, 2 known gaps |
| Atlas CE differential | Do Atlas CE and Ptah agree on live end-state facts for shared fixtures? | 1 ok, 4 known gaps |
| CLI surface | Do Atlas CE and Ptah expose compatible command paths, help boundaries, flags, and runtime classifications? | Tracked in `cli-surface.md` |

The offline full-conformance gate is green. The live and differential full gates
remain intentionally red until the known gaps are closed, while their regression
budgets stay green when the reports are current and no new gaps appear.

## Workflow Parity

Each workflow below states the native Ptah command, the Atlas-compatible
surface, what Atlas CE does, and the evidence.

These rows record product workflow parity, not full Atlas Pro compatibility.

Three claims about `.test.hcl` are separate, and this document keeps them
apart, because the first was read as the third for two releases. Ptah parses
the file; Ptah executes the constructs the file holds; Ptah is complete against
the pinned testing-language contract. A reader that accepts a file establishes
only the first, and a subset that runs establishes only the second for the
constructs it covers.

All three hold today. The test verbs read Ptah-native YAML/Go cases and Atlas
`.test.hcl` files alike, and the surface they execute is the documented one:
case attributes and iteration, a restricted evaluation context behind `var`,
`each`, `self` and `file()`, `exec` assertions in each documented result
format, expected failures, boolean assertions, logging, finally-style cleanup,
authorized external steps, and parallel cases that hold a database each.
This paragraph said `.test.hcl` files were not ingested until that
sentence was measured against the code: #1036 added the reader on 2026-08-02
and #1816 added `schema plan test` on 2026-08-20, two editorial sweeps
reformatted the claim afterwards without rereading it, and #2866 completed the
language surface the first two claims had been standing in for.

### Declarative migration and schema tests

**Native Ptah.** `ptah migrations test` and `ptah schema test` run YAML/Go-authored cases locally.

**Atlas-compatible Ptah surface.** `ptah-compat migrate test` and `ptah-compat schema test` forward to the native runners with Atlas-shaped flags (`--dir`/`-u --url`, `--dev-url`, `--run`, project flags) and the native exit-code contract. `schema test -u` accepts a directory of Go schema annotations, a `.sql` or `.hcl` schema file, or a database URL whose live schema is introspected. The selected project can also supply a composite schema or an authorized external program through `env://src`. HCL files take explicit `--var` values, while project-selected `data.hcl_schema` files keep their block-scoped `vars`. A database source must share the dialect of the throwaway database. Roles and grants from introspection are dropped before application, with the omission reported on stderr so stdout carries only the report.

**Atlas CE.** Cannot run either testing command; the framework is outside the open-source core.

**Evidence.** Unit tests cover parsing, assertions, reporting, and CLI behavior, including the Atlas-compatible forwards; integration-tagged PostgreSQL tests exercise both live runners. This workflow is not counted as a schema-object round-trip fixture.


### Migration directory maintenance

**Native Ptah.** `ptah migrations edit`, `rebase`, and `rm` mutate the directory and atomically rewrite the integrity file.

**Atlas-compatible Ptah surface.** `ptah-compat migrate edit`, `rebase`, and `rm` forward to the native commands with Atlas-shaped `--dir`/`--dir-format` flags, `{name | version}` positionals, and project flags; `migrate new --edit`, `migrate diff --edit`, and `schema apply --edit` open the operator's `$VISUAL`/`$EDITOR`.

**Atlas CE.** Cannot run any of the three verbs; they abort with the community-version boundary.

**Evidence.** Unit tests cover the forwards with hermetic editor scripts and assert `ptah migrations validate` passes on the mutated directory. One `migrate rebase` run moves several versions in the order given. Version ranges are refused.


### Verified and reported rollback

**Native Ptah.** `ptah migrations down --shadow-db` replays the rollback plan on a disposable shadow database before the target is touched.

**Atlas-compatible Ptah surface.** `ptah-compat migrate down --dev-url` maps to the shadow verification, and `--format` renders an Atlas Go-template down report (`.Env`, `.Planned`, `.Reverted`, `.Current`, `.Target`, `.Total`, `.Error`); real rollbacks never read stdin, matching Atlas, while native `ptah migrations down` keeps its prompt; the forward defaults to the Atlas revision-table layout (`--revision-format atlas`, like `migrate set`) but deliberately retains Ptah's recoverable failed-down bookkeeping, with the native `--revision-format ptah` pass-through as the layout escape hatch; `--to-tag` resolves against the tags `ptah migrations tag` records in the database, `--skip-checks` bypasses the pre-migration checks the down bodies carry, and `--plan` derives the rollback from the schema difference instead of running those bodies.

**Atlas-compatible Ptah surface, where the rollback stops.** With no amount, version or tag, `ptah-compat migrate down` reverts the last applied migration, and the `[amount]` argument reverts up to that many, as the [Atlas documentation](https://atlasgo.io/versioned/down) describes. Native `ptah migrations down --limit` counts the same way.

**Atlas CE.** `migrate down` does not exist in the community binary; the CE notice lists down migrations among excluded features.

**Evidence.** Unit tests over live SQLite cover verification success and pre-target abort on both paths, report rendering (including partial-failure reports), waiver rejections, non-interactive execution with EOF stdin, rejection of the non-Atlas `--confirm` flag, byte-identical execution output against a pre-approved native run, and revision-format regressions proving a bare `ptah-compat migrate down` reverts revisions written by `ptah-compat migrate apply` while an explicit ptah override leaves them untouched. A subprocess test runs the built `ptah-compat` binary with EOF stdin and checks the SQLite end state.


### Pre-approved direct schema plans

**Native Ptah.** Ptah plans and applies direct schema changes through the same `internal/atlasschema` engine that powers `schema apply`.

**Atlas-compatible Ptah surface.** `ptah-compat schema plan` atomically saves the computed plan in the Atlas `.plan.hcl` shape by default; an `--output` path ending in `.json` writes the native JSON plan instead, with ordered statements, per-statement safety severity, and SHA-256 source/desired schema fingerprints. `ptah-compat schema apply --plan file://<path>` reads both shapes: native JSON plans require a matching source fingerprint, while Atlas-format plans require dev-database replay against `--to` and an end-state check.

`--edit` rebuilds the plan from valid UTF-8 operator-edited SQL, preserves statement text and comments, and reclassifies safety metadata with the plan dialect, including MySQL/MariaDB executable comments. `--name-format` templates the plan name over `.FromHash` and `.ToHash` in Atlas's measured untagged standard-Base64 representation. `--skip-lint` is accepted as a no-op because this command runs no lint step; linting a saved plan file is the separate `schema plan lint` sub-verb. `--auto-approve` is accepted for CLI compatibility — a locally saved plan file is approved by operator review, so there is no prompt to skip. The JSON report follows `atlasexec.SchemaPlan`. `--directive` attaches `atlas:txmode` and `atlas:nolint` to the first SQL statement. Registry planning flags (`--push`, `--pending`, `--repo`) are recorded waivers. Registry sub-verbs (`approve`, `list`, `pull`, `push`, `rm`) are unsupported.

`ptah-compat schema plan new` creates a plan file for the transition. `ptah-compat schema plan validate` runs the same two verifications without touching the target, and its dev-database replay is unconditional because verification is the verb's only effect. A sanitized standard Atlas v1.3.0 help bundle with exact binary and artifact hashes confirms both command and flag surfaces, while their runtime behavior remains documentation-derived. Successful Ptah runs keep stderr free of development provenance. `test` runs `test "plan"` cases from `.test.hcl` files: a case establishes a starting state with `schema { url = … }`, applies a saved plan with `apply { url = … }`, and asserts with `exec`. Rehearsal and verification use the plan's schema selection and the selected project's skip policy.

`ptah-compat schema plan lint` runs those same verifications and then reports what Ptah's migration lint rules find in the plan's SQL. Findings do not change the exit code; `PTAH_ATLAS_PLAN_LINT_FAIL_ON_ERROR=1` makes an error-severity finding exit 1. Every run states on stderr that a report without findings describes the rules rather than the plan.

**Atlas CE.** `schema plan` aborts with the community-version boundary; the plan/approval flow is bound to the Atlas Pro registry.

**Evidence.** Unit tests over live SQLite cover plan computation and save, the saved-file contract, plan execution with schema assertions, stale-plan refusal after target drift, dry-run, declined confirmation, dialect mismatch, malformed documents, waiver rejections, and both entry points. Validation also consumes a versioned Atlas-authored plan bundle independently of Ptah's writer and rejects changed source, desired schema, migration SQL, extra statements, malformed HCL, and malformed foreign hashes without changing schema or rows.

The bundle records artifact hashes and the capture metadata that was not preserved. Destructive dev-database guards cover percent-encoded/equivalent paths, query options, symlinks, hard links, driver endpoint/database overrides, and comparison failures instead of comparing raw URLs. This workflow is not counted as a schema-object round-trip fixture.

## Atlas Analyzer Coverage

Every analyzer check code the Atlas analyzers documentation
(<https://atlasgo.io/lint/analyzers>) carries is enumerated with Ptah's status
on it — covered, partial, not implemented, or waived — in
[Lint rules](./site/src/content/docs/reference/lint-rules.md), together with
every rule identifier either binary can report. That page is generated from the
rule registries and gated by `scripts/check-docsync.sh`, so the counts are
derived rather than restated here.

## Verbs Beyond the CE Pin

`atlas migrate ls`, `atlas migrate show`, `atlas schema stats`,
`atlas schema validate`, `atlas script`, `atlas tool docker` and `atlas cloud`
appear in current Atlas documentation but are not registered in the pinned
conformance Atlas CE binary. `script`, `tool` and `cloud` answer `unknown command`
at exit 1; the four subcommands print the help of their command group at exit 0, as that binary
does for any subcommand it does not register. None is a community-version abort
stub, so they are outside the CLI-surface parity target today.

Outside the parity target is not the same as unbuilt. All four are
implemented, as native verbs with a compatibility spelling each; the pin decides
what the `cli-surface` tier measures, and `PTAH_ATLAS_STRICT_COMPAT=1` is where
that measurement happens, so none of them is registered under the strict
profile. Triage outcome, to revisit when a pinned build registers one of
them:

| Atlas verb | Current Atlas docs behavior | Triage |
| --- | --- | --- |
| `migrate ls` | List migration files in the directory (`--latest`, `--short`). | Implemented: `ptah migrations ls` lists a migration directory with no database, and `ptah-compat migrate ls` forwards to it. Not `ptah migrations status`, which an earlier triage claimed covered it: status needs `--db-url` and answers a different question. |
| `migrate show` | Print the contents of one or more migration files. | Implemented: `ptah migrations show` prints a stored migration's SQL with no database, and `ptah-compat migrate show {name \| version}...` forwards to it. |
| `schema stats` | Inspect database schema statistics in OpenMetrics format. | `ptah-compat schema stats inspect` resolves `--env`, `--url`, `--schema`, `--include` and `--exclude`. It counts objects as `ptah schema stats` does. Only OpenMetrics is supported. It refuses `--format`. |
| `schema lint` | Check conventions on the desired schema. | Outside strict mode, `ptah-compat schema lint` uses the native schema lint runner with project inputs, naming and declared rules. Atlas `.rule.hcl` imports remain unsupported. |
| `schema validate` | Check a schema definition for structural problems. | `ptah-compat schema validate` accepts `--env` or `--url` with `--dev-url` and native source and dialect flags. It uses the dev dialect without opening a database and exits 1 on structural errors. |
| `script loop\|query\|exec\|test\|push` | Declare data operations as code: transactional mutations, masked queries, batched loops. | Outside strict mode, one regex match runs with project inputs, assertions, bound queries, masks and scheduled batches. Tests run on a dev database, and `script push` publishes the files to an OCI registry or a bucket. [Script support](site/src/content/docs/reference/atlas-commands.md) lists the limits. |
| `tool docker` | Start a named database container from a `docker://` URL and print its URL, with the baseline of a `docker` block. `kill` removes it. | Outside strict mode, `ptah-compat tool docker` and `tool docker kill` run `ptah db start` and `ptah db stop`. The Atlas documentation says that the command cleans a database that is not empty. Ptah refuses it, so that no data is lost to a wrong name. |
| `cloud` | Manage registry repositories, databases and deployment history from the terminal. | A pointer, not a command group: `ptah-compat cloud` answers `unknown command` at exit 1 and names what Ptah has locally ([`stokaro/ptah#1018`](https://github.com/stokaro/ptah/issues/1018)). |

### Names in the Atlas documentation

The table has every command, data source and directive that the Atlas
documentation names and the community binary lacks. It comes from
`scripts/data/atlas-documented-names.json`. Change the list and run
`node scripts/check-atlas-documented-names.mjs --table --write`.

A weekly workflow reads the names from the Markdown in the Atlas repository. A
name without an entry in the list fails the run and opens an issue. A test
compares the status of each command with the commands that `ptah-compat` has.

<!-- BEGIN atlas-documented-names -->

| Name | Kind | Status in `ptah-compat` | Note |
| --- | --- | --- | --- |
| `cloud database describe` | Command | Not planned | No hosted service. `ptah-compat cloud` names the local commands that answer the same questions. |
| `cloud database list` | Command | Not planned | No hosted service. `ptah-compat cloud` names the local commands that answer the same questions. |
| `cloud migration describe` | Command | Not planned | No hosted service. `ptah-compat cloud` names the local commands that answer the same questions. |
| `cloud migration list` | Command | Not planned | No hosted service. `ptah-compat cloud` names the local commands that answer the same questions. |
| `cloud repo create` | Command | Not planned | A registry repository comes into being with the first push. |
| `cloud repo describe` | Command | Not planned | No hosted service. `ptah-compat cloud` names the local commands that answer the same questions. |
| `cloud repo lingraph` | Command | Not planned | `ptah schema lineage` writes the graph of a schema, also as OpenLineage. |
| `cloud repo list` | Command | Not planned | No hosted service. `ptah-compat cloud` names the local commands that answer the same questions. |
| `cloud repo secgraph` | Command | Not planned | No hosted service. `ptah-compat cloud` names the local commands that answer the same questions. |
| `config validate` | Command | Not planned | Every command that reads `atlas.hcl` refuses a construct it cannot evaluate, and names it. |
| `copilot` | Command | Not planned | Ptah works with the agent a team already has: `ptah mcp`, `ptah assist` and the skills of `ptah skill install`. |
| `login` | Command | Not planned | No account and no license check. |
| `logout` | Command | Not planned | No account and no license check. |
| `migrate checkpoint` | Command | Supported | Also `ptah migrations checkpoint`. |
| `migrate down` | Command | Supported | Also `ptah migrations down`. |
| `migrate drift` | Command | Supported | Set `PTAH_ATLAS_MIGRATE_DRIFT=1`. Native: `ptah migrations drift`. |
| `migrate edit` | Command | Supported | Also `ptah migrations edit`. |
| `migrate ls` | Command | Supported | Also `ptah migrations ls`, without a database. |
| `migrate push` | Command | Supported | Pushes to an OCI registry or a bucket. |
| `migrate rebase` | Command | Supported | Also `ptah migrations rebase`. |
| `migrate rm` | Command | Supported | Also `ptah migrations rm`. |
| `migrate show` | Command | Supported | Also `ptah migrations show`, without a database. |
| `migrate test` | Command | Supported | Also `ptah migrations test`. |
| `schema lint` | Command | Supported in part | Naming and declared rules run. Atlas `.rule.hcl` imports do not. |
| `schema plan` | Command | Supported | Saves and applies plan files. Also `ptah schema plan`. |
| `schema plan approve` | Command | Not planned | Plans live in files. Review `ptah schema plan --output` in a pull request instead. |
| `schema plan lint` | Command | Supported | Lints a plan file. |
| `schema plan list` | Command | Not planned | Plans live in files. Review `ptah schema plan --output` in a pull request instead. |
| `schema plan new` | Command | Supported | Writes a plan file with SQL of your own. |
| `schema plan pull` | Command | Not planned | Plans live in files. Review `ptah schema plan --output` in a pull request instead. |
| `schema plan push` | Command | Not planned | Plans live in files. Review `ptah schema plan --output` in a pull request instead. |
| `schema plan rm` | Command | Not planned | Plans live in files. Review `ptah schema plan --output` in a pull request instead. |
| `schema plan test` | Command | Supported | Runs the tests of a plan file. |
| `schema plan validate` | Command | Supported | Checks a plan file against its two states. |
| `schema push` | Command | Supported | Pushes to an OCI registry or a bucket. |
| `schema stats inspect` | Command | Supported in part | Writes OpenMetrics only. Also `ptah schema stats`. |
| `schema test` | Command | Supported | Also `ptah schema test`. |
| `schema validate` | Command | Supported | Also `ptah schema validate`. |
| `script` | Command | Supported | Lists the four commands below. |
| `script exec` | Command | Supported | Declared in HCL, as in Atlas. |
| `script loop` | Command | Supported | Declared in HCL, as in Atlas. |
| `script push` | Command | Supported | Writes an OCI registry or a bucket. The `repo` block of `script` names it. |
| `script query` | Command | Supported | Declared in HCL, as in Atlas. |
| `script test` | Command | Supported | Runs on a dev database. |
| `security scan` | Command | Supported | Set `PTAH_ATLAS_SECURITY_SCAN=1`. Native: `ptah db vulnerabilities`. |
| `tool docker` | Command | Supported | With `kill`. Refuses a database that is not empty. Native: `ptah db start` and `ptah db stop`. |
| `whoami` | Command | Not planned | No account and no license check. |
| `azure_db_token` | Data source | Supported | Uses the default Azure credential. |
| `blob_dir` | Data source | Supported | Reads the plain files below an S3, Google Cloud Storage or Azure prefix. |
| `cloud_databases` | Data source | Not planned | Reads Atlas Cloud. Query the tenants with `data.sql`. |
| `composite_schema` | Data source | Supported | Joins several schema sources. |
| `databricks_lakebase_token` | Data source | Supported | Uses the Databricks credentials of the environment. |
| `atlas:assert` | Directive | Supported in part | `oneof` in a check file. An assertion on a lint code is not read. |
| `atlas:executor` | Directive | Not planned | A migration that names one is refused before the first statement. Ptah starts online tools with `+ptah online_ddl_tool`. |
| `atlas:import` | Directive | Supported | In SQL schema files. |
| `atlas:renamed_from` | Directive | Supported | In SQL schema files. HCL has `renamed_from`. |
| `atlas:sensitive` | Directive | Supported | Hides the values of the statement in every report. |
| `atlas:txtar` | Directive | Supported | Check, migration and down files of one archive. |

<!-- END atlas-documented-names -->

### `script` and `cloud` are absent from the pinned binary, and that is not a verdict

`atlas script` and `atlas cloud` each answer `unknown command` on the pinned
binary, the same way a nonsense root verb does. So there is no CE behavior for
`ptah-compat` to match, and no drop-in gap.

That says what the parity target does not cover. It does not decide whether Ptah
should have the capability. Absence from the pin is a scheduling fact about the
compatibility surface, not a reason to leave a capability unbuilt.

Each exists in the shape its issue settled on:

- **`script`**: `ptah-compat script` runs a data operation declared in HCL
  through `loop`, `query` and `exec`. Use `script test` for dev cases. It is reproduced from published information, since the pinned
  binary offers nothing to measure against, and it is registered outside the
  strict profile only
  ([`stokaro/ptah#1017`](https://github.com/stokaro/ptah/issues/1017)).
- **`cloud`**: not a command group. Registering one would end the
  byte-identical `unknown command` answer for the sake of a message, so
  `ptah-compat cloud` keeps that answer, exits 1 and points at what Ptah has
  locally ([`stokaro/ptah#1018`](https://github.com/stokaro/ptah/issues/1018)).

### `cloud` points at what Ptah has, without becoming a command

Declining the group is not the same as answering nothing. `ptah-compat cloud`
answers `unknown command "cloud" for "atlas"` at exit 1, byte for byte with the
pinned binary. Registering a `cloud` group would end that for the sake of a
message, so the pointer is appended to the unknown-command diagnostic instead,
for that verb only:

```console
$ ptah-compat cloud database list
Error: unknown command "cloud" for "atlas"
Run 'atlas --help' for usage.

Ptah has no hosted registry, so most of this group has no local equivalent.
What it does have, locally and with no account:
	ptah schema push         publish a schema to an OCI registry
	ptah schema pull         fetch one back
	ptah schema lineage      the lineage graph
	ptah schema security     the security findings
	ptah migrations status   what is applied where
	ptah migrations ls       the migration history
```

The first two lines and the exit code are unchanged, and an unknown command with
no local answer is unchanged entirely. The existing unknown-command tests pin
that, and they are the control that this pointer is scoped rather than general.

It names what Ptah does **not** have as well. A pointer listing commands without
saying the rest of the group has no counterpart would read as a full mapping,
and send a reader looking for the other half.

## Engines Beyond the CE Pin

### `ydb://` and `ydbs://` are a Ptah extension

No Atlas edition has a YDB driver ([atlasgo.io/features](https://atlasgo.io/features)).
Measured against Atlas CE v1.3.0 (`ptah-atlas-conformance/bin/atlas`) on
local-ydb 26.2.1.14 and 25.1.4.7, every exit status read from an unpiped
invocation:

| Invocation | Atlas CE v1.3.0 | `ptah-compat`, strict |
| --- | --- | --- |
| `schema inspect`, `schema apply`, `schema diff`, `schema clean`, `migrate apply`, `migrate status`, `migrate set` on `ydb://...` | 1, `sql/sqlclient: unknown driver "ydb". See: https://atlasgo.io/url` | 1, byte-identical |
| the same on `ydbs://...` | 1, the same with `"ydbs"` | 1, byte-identical |
| `migrate validate --dev-url ydb://...` on a hashed directory | 1, `unknown driver "ydb"` | 1, byte-identical, after the integrity gate as on CE |
| `migrate validate --dev-url ydb://...` on an unhashed directory | 1, `checksum file not found` | 1, the same |
| an `atlas.hcl` env whose `url`, `dev` or `src` names YDB | 1, `unknown driver "ydb"` | 1, byte-identical |
| a `data "sql"` source on `ydb://...` | 1, `data.sql.tenants: opening connection: sql/sqlclient: unknown driver "ydb"…` | 1, `data.sql.tenants: opening database: sql/sqlclient: unknown driver "ydb"…` |
| `--dev-url docker://ydb/26.2.1.14/local` | 1, `unsupported docker image "ydb"` | 1, byte-identical |

The default profile serves YDB through the
[YDB provider](./site/src/content/docs/extend/providers/ydb.md) with no `PTAH_*`
variable to turn it on, because a YDB URL asks for an engine the binary lacks
rather than making a mistake the binary catches: the installed provider, or the
one the manifest `PTAH_PROVIDER_CONFIG` names. The strict profile refuses a YDB URL from a flag, from
`atlas.hcl`, and from any connection the run would open, a data source
included; a `PTAH_*` variable is refused as a variable before that. The data
source row differs in its middle words on every engine, not only on YDB. What
each verb does on YDB is on the [YDB provider's page](https://docs.ptah.run/edge/extend/providers/ydb/usage/#ptah-compat),
and the divergence is recorded under
[Compatibility differences](./site/src/content/docs/atlas/retained-divergences.md#a-ydb-database-url).

A primary key change, a column type change or `SET NOT NULL` on YDB, and a
change of the engine, `PARTITION BY`, `PRIMARY KEY` or an unmakeable `ORDER BY`
on ClickHouse, is refused on this surface unless `PTAH_ALLOW_TABLE_REBUILD=1`
asks for a table rebuild, the variable twin of the native
`--allow-table-rebuild` flag; the refusal names the variable. A
`diff "clickhouse" { allow_recreate = true }` block in `atlas.hcl`, at the top
level or in an env, asks for it on ClickHouse alone. The community binary plans
no rebuild, so strict mode refuses the variable:
`PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_ALLOW_TABLE_REBUILD`.

A `CHECK` a ClickHouse plan adds comes with two scans of the rows the table
holds, statements only Ptah writes, since the community binary has no
ClickHouse driver. `PTAH_SKIP_CHECK_SCAN=1` leaves them out, the variable twin
of the native `--skip-check-scan` flag, and strict mode refuses it:
`PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_SKIP_CHECK_SCAN`.

The community binary reads a labeled `diff` block as an unlabeled one and applies
no `allow_recreate` in it, and strict mode reads the block as an ignored
construct, which it refuses. A `skip` or `concurrent_index` block in a labeled block applies
to a plan for that dialect, and a plan for another dialect is refused where a
value in it would change the plan; the measured differences from the community
binary are under
[A diff policy block under a dialect label](./site/src/content/docs/atlas/retained-divergences.md#a-diff-policy-block-under-a-dialect-label).

A `docker://ydb` dev URL is checked before its dialect, so strict mode answers
it as the pinned binary answers an image it does not start, not as it answers a
`ydb://` URL. `internal/atlascompatpolicy/policy_test.go` pins that answer. A
YDB dev URL in the default profile gets a dev realm from the YDB provider, as on
the native commands, on the target's server or on another one.

## Never a Copied Defect

Matching the pinned Atlas CE binary is the floor, not the ceiling. Where its
behavior is a defect — it silently discards something the author wrote, corrupts
recorded state, or fails for a reason unrelated to the user's intent — Ptah does
not reproduce it. The entries below are stricter than Atlas CE, with one
exception: a Goose file whose `Up` is written `-- +goose up` or `--+goose Up` runs
as it does in Goose, where Atlas CE refuses it if a `Down` follows.

Measured against Atlas CE v1.3.0 on SQLite targets. Each
reproduces on `migrate apply`, `migrate validate` and `migrate import`, under
both the `?format=` query and the `atlas.hcl` `migration { format = ... }`
spelling.

| Input | Atlas CE v1.3.0 | Ptah | Why not matched |
| --- | --- | --- | --- |
| Goose marker in another letter case or without a blank after the dashes, for example `-- +goose down` or `--+goose Down` | Reads the line as a comment. A `Down` exits 0 and runs the rollback beneath it: the table is created, then dropped, and the migration is recorded as successfully applied. An `Up` with a `Down` below it is refused. | Starts the section, as Goose does. | Losing the migration to the letter case of a marker is a data-loss defect. Goose runs the file, so its author made no mistake that a refusal would report. |
| Goose annotation Goose does not have, below the `Up` or below the first statement, for example `-- +goose Dwon` or `-- +goose Down extra`, and an indented one or one with the prefix `+Goose` | Exits 0 and runs the rollback beneath it. | Refused, naming the line. | The line may be a mistyped `Down`. Goose refuses the file too, except for the prefix, which it reads as a comment. At the top of the file `-- +goose Frobnicate` and prose such as `-- +goose up to date` pass through as comments, exactly as Atlas CE treats them. |
| Goose `Up` after a `Down` | Exits 0, runs the first up section and leaves out the second. | Refused, naming the line. | Authored SQL is left out without a message. Goose refuses the file. |
| Goose variable between `-- +goose ENVSUB ON` and `-- +goose ENVSUB OFF` | Exits 0 and runs `${NAME}` as literal text. | Refused, naming the line and the reference. | Goose fills the value in from the environment, so the file does not hold what ran. |
| dbmate `--migrate:down`, or `-- migrate:down` with a word behind it | Exits 0 and runs the rollback at the end of the up migration. | Starts the down section, as dbmate does. | The rollback of a migration must not run as part of it. |
| dbmate `-- migrate:up transaction:false` | Exits 0 and records the revision with 0 statements. | Runs the up section outside a transaction. | The authored SQL never runs, and the migration is marked done. |
| dbmate `-- MIGRATE:DOWN`, an indented directive, or SQL above the first directive | Exits 0, and runs the rollback as part of the up migration or leaves the SQL out. | Refused, naming the line. | dbmate refuses SQL above the first directive, and reads the other two as comments, which their author did not mean. |
| dbmate file with an up section, no down section, and a line such as `-- migrate:down;`, `-- migrate:dwon` or `-- migrate: rollback` | Exits 0 and runs the rollback at the end of the up migration. | Refused, naming the line. | The line may be the missing directive, and dbmate refuses a file without a down section. An up section with no such line runs: nothing in it is lost. |
| dbmate file with two pairs of up and down sections | Exits 0 and leaves out the second pair. | Runs both up sections, in file order. | Authored SQL is left out without a message. |
| dbmate migration with no `-- migrate:up` directive | Exits 0. `migrate apply` records the revision with 0 of 0 statements and creates nothing, so the migration is permanently marked done and no later apply will run it. `migrate import` writes a **zero-byte** file over the authored SQL and hashes the empty file into `atlas.sum` as if it were the migration. | Refused, stating that the file carries no `-- migrate:up` so none of its SQL would execute. | Discarding authored SQL and corrupting recorded state in one behavior. A file that *has* the directive with an empty section is a different, legitimate input and is converted and recorded normally. |

The rows below concern the names of the files. They reproduce on SQLite with Atlas CE v1.3.0 and with v1.4.0:

| Input | Atlas CE | Ptah | Why not matched |
| --- | --- | --- | --- |
| Goose or dbmate file with a rollback in a directory read in the Atlas layout, the default, for example `-- +goose Up`, `CREATE TABLE IF NOT EXISTS a (id integer);`, `-- +goose Down`, `DROP TABLE a;` | Exits 0, runs both parts and records the version. A table `a` that was there before is dropped with its rows. Measured against v1.4.0. | `migrate apply` and `migrate diff` refuse the directory, naming the file and the layout to declare. | The author wrote the second part to undo the first, not to run with it. |
| `seed.sql` beside `1_init.sql` in a Goose, dbmate or Liquibase directory, or `2.up.sql` in a golang-migrate directory | Exits 0 and records the file under the version `seed` or `2.up`. | `migrate apply`, `status`, `lint` and `import` refuse the directory and name the file. | Goose, dbmate and golang-migrate do not run the file, and Ptah has no number to order it by. A file named by its version alone, such as `20240101120000.sql`, runs on both. |
| `2_b.up.sql` and `10_c.up.sql` in a golang-migrate or Goose directory, applied in place to a new database | Exits 0 and runs 10 before 2. | Refused, naming both files. | golang-migrate and Goose run 2 before 10. Every command exits 0 and the schema differs from the one the source tool builds. |
| `migrate import` of `V1__a.sql` and `V2__b.sql`, then `migrate new` | Writes `1_a.sql` and `2_b.sql`. The later file, `2026..._later.sql`, sorts in front of `2_b.sql`: a database with both refuses it as added out of order, and a new database runs it second. | Writes `01_a.sql` and `02_b.sql`, and names the new versions on stderr. The later file runs last on both databases. | A directory that cannot take its next migration is not an import of the source. Versions that already sort in order, such as `000001` and `000002`, are kept as they are on both. |
| `2_b.up.pgsql` in a golang-migrate directory, or `V2__b.SQL` or `afterMigrate.sql` in a Flyway directory | Exits 0 and leaves the file out: `atlas.sum` does not cover its name. | `migrate apply`, `status`, `lint` and `import` refuse the directory and name the file. `migrate hash` and `migrate validate` behave as in Atlas CE. | The source tool runs the file, so a schema built without it is not the one the directory describes. |
| `V10__b.sql` or `B11__b.sql` beside `B2__a.sql` in a Flyway directory | Exits 0 and leaves the file out: it compares the versions as text. | `migrate apply`, `status`, `lint` and `import` refuse the directory and name both files. | Flyway runs `V10` after the baseline `B2`, and starts from the highest baseline. |
| `migrate new` and `migrate diff` in a directory of another tool whose highest version sorts behind the current time, such as `3_c.sql` | Writes a file named by the time, and the next `migrate apply` refuses it as added out of order. | Writes the highest version plus one, `4_`. After `9_`, where `10_` sorts in front, both commands refuse before they write. | A command must not write a file that the next one refuses. |

The import has the same defect in Atlas CE for `1`, `2` and `10`, for the Flyway
versions `1.9` and `1.10`, and for a Flyway repeatable, which it writes as
`3R_views.sql` and runs before `3_third.sql`.

Not every difference is deliberate. Goose files carrying no directives at all are
matched rather than refused, because there Atlas CE is right: it executes the
file's bytes verbatim, drops nothing, and records the revision honestly. See
[`stokaro/ptah#981`](https://github.com/stokaro/ptah/issues/981).

### A rating beside the approval prompt

Measured against Atlas CE v1.3.0 on SQLite, `schema apply` over a
plan that drops a table prints the plan and its `Are you sure?` prompt, and rates
nothing. `ptah-compat schema apply` writes the plan's rating to standard error ahead of
its prompt, for a plan with a statement rated above safe: `Plan rating: destructive`,
then each such statement with its rating and reason. Standard output holds the same
bytes with the rating and without it, `--auto-approve` prints none, and
`PTAH_ATLAS_STRICT_COMPAT=1` leaves it out. A person about to approve a destructive plan
gains what `ptah schema plan` already says, and a program reading standard output loses
nothing, so the default surface keeps it.

### An event neither binary compares

Measured against Atlas CE v1.3.0 on MySQL 8.4 and MariaDB 12.3,
`schema diff` between two databases that differ by one event answers `Schemas are
synced` at exit 0, and Ptah gives the same output and exit code. Ptah adds a warning
on standard error naming the event, on `schema diff`, `schema inspect` and `schema
apply`, where CE says nothing. An account without `EVENT` sees no event, so it gets
no warning here and no refusal, since no answer here depends on it.

### An account that cannot see what a read covers

`information_schema` lists only what an account holds a privilege on, and a
comparison reads a missing row as a missing object. Measured against the pinned
Atlas CE v1.3.0 on MySQL 8.4 and MariaDB 12.3, with `only_here` a table on
the `--from` side alone, and `t_trg` a trigger there:

| `schema diff` between two databases | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| As `root`, `only_here` | 0, `DROP TABLE` | 0, `DROP TABLE` |
| `SELECT` on `shared` alone, `only_here` | 0, `Schemas are synced` | 1, names `SELECT` on the database |
| `SELECT` on the database, `t_trg` | 0, `Schemas are synced` | 1, names `TRIGGER` and the routine privilege |
| As `root`, `t_trg` | 0, `Schemas are synced`: CE does not read triggers | 0, `DROP TRIGGER` |

The first refusal is the defect: the same comparison answers differently by who
asks, and the answer people act on is the false one. The second follows from what
Ptah reads and CE does not, and `--exclude '*[type=trigger]'` is the way out for a
run that does not depend on them.

`PTAH_ATLAS_STRICT_COMPAT=1` keeps the refusal. Strict mode refuses a trigger it
finds, and an account that cannot see triggers cannot show there is none. See
[What the connecting account needs](site/src/content/docs/databases/mysql.md#what-the-connecting-account-needs).

### The refusal for an `--exclude` pattern too deep for its scope

Same refusal, different words. An exclude pattern is counted against the scope
its URL names: a URL naming a schema has that schema prefixed onto the pattern
before the parts are counted, so a third part has nowhere to go. Both binaries
refuse `--exclude public.users.name` there, and Ptah's arithmetic is the same.

What differs is what the refusal says. Measured on PostgreSQL 17,
`postgres://…/ptah_test?search_path=public`:

```text
Atlas CE  Error: too many parts in pattern: "public.public.users.secret"
Ptah      Error: too many parts in pattern "public.users.secret": this connection
                 is bound to schema "public", so a pattern names object or
                 object.child; write "users.secret"
```

`public.public.users.secret` is a string nobody typed, and it says nothing about
what to write instead. `users.secret` is measured to drop exactly the column the
refused pattern was reaching for.

The suggestion is offered only where it is true. A leading segment that is not
the bound schema is a *table* name in that scope, so `other.notes.body` gets the
scope sentence without a spelling:

```text
Error: too many parts in pattern "other.notes.body": this connection is bound to
       schema "public", so a pattern names object or object.child
```

And the pre-connect pass, which runs before any connection has said which scope
applies, claims no scope at all:

```text
Error: too many parts in pattern "public.a.b.c": a pattern names at most
       schema.object.child
```

This is not covered by rule 1: nothing here accepts input Atlas CE refuses. It
is the floor-not-ceiling clause — a diagnostic that names the pattern the user
wrote and the one that works
([`stokaro/ptah#1703`](https://github.com/stokaro/ptah/issues/1703)).

### A schema directory whose files declare the same object twice

A `file://` directory of schema files is an **ordered script**. Atlas CE reads
one by executing every file in filename order against the dev database, so a
file that declares an object an earlier file already declared is an engine
error rather than a merge, and Ptah refuses it for the same reason.

Measured 2026-08-08 against Atlas CE v1.3.0, SQLite fixtures
on both sides, on `schema diff` and `schema apply` alike.

| Input | Atlas CE v1.3.0 | Ptah | Why |
| --- | --- | --- | --- |
| SQL directory, `1_a.sql` and `2_b.sql` both spelling `CREATE TABLE users` | Exits 1: `read state from "2_b.sql": executing statement: "CREATE TABLE users (...)": table users already exists`, and no target file is created. | Exits 1: `read state from "2_b.sql": table "users" already exists`. | Matched. Merging the two definitions instead produced a `users` carrying the union of both — a table that appears in neither file — and exited 0 on `schema apply` having really written it. |
| The same directory with `IF NOT EXISTS` on both statements | Exits 0, keeping the first definition. | Exits 0, keeping the first definition. | Matched. The second statement is skipped whole, as the server skips it, so nothing of `2_b.sql` reaches `users`. |
| SQL directory whose `2.sql` drops `a`, which `1.sql` created, and then creates it again | Exits 0 on PostgreSQL 18.6 (`schema inspect`), describing `a` with the columns of `2.sql`. | Exits 0, with the same `a`. A later file that creates `a` before it drops it still refuses on the CREATE. | Matched. The files run in order, so the drop comes before the second CREATE ([`stokaro/ptah#3914`](https://github.com/stokaro/ptah/issues/3914)). |
| HCL directory whose two files both declare `table "users"` | `schema diff` exits 0, rendering two `CREATE TABLE users` statements; `schema apply` then exits 1 executing that same plan: ``create "users" table: table `users` already exists``. | Refused at read time on both verbs: `read state from "b.hcl": table "main.users" already exists`. | Stricter, deliberately. The plan Atlas CE prints at exit 0 is the plan it cannot apply, so rendering it copies a defect; refusing can never accept a source it rejects. |
| HCL directory whose files each open with `schema "main" {}` | Exits 0 against a realm-scoped dev database. | Exits 0. | Matched. HCL files are one document rather than a script, so a repeated `schema` block is an ordinary layout and is not read as a redeclaration. `CREATE SCHEMA` twice in a SQL directory is, because that one executes. |

### A trailing positional argument

`migrate status`, `migrate validate`, `migrate hash`, `migrate lint` and
`schema inspect` take no positional argument. Atlas CE accepts one anyway and
discards it; `ptah-compat` exits 1 and names it.

Measured on Atlas CE v1.3.0, 2026-08-08, on SQLite and on
PostgreSQL 17, with `./migrations` and a second hashed directory `mig2` both
present:

```text
atlas migrate status --url "sqlite://app.db" file://mig2
  exit 0
  Migration Status: PENDING
    -- Pending Files:   1      <- the ONE file in ./migrations, not the two in mig2
```

The operator named `mig2` and was answered about `./migrations`. With no
`./migrations` at all the same argv exits 1 with
`sql/migrate: stat migrations: no such file or directory`, which is the same
argument being discarded, reported by accident. `atlas migrate status --help`
prints `Usage: atlas migrate status [flags]` and documents no positional, so
the tolerance is Cobra's default arity rather than a contract.

Silently answering about a directory the caller did not name is the defect this
project does not copy. The refusal names the rejected token and the flag that
takes a value there instead.

### Dirty retry proves the committed prefix

Atlas CE resumes a dirty non-transactional revision at `applied + 1` using only
the recorded statement count. Ptah deliberately requires stronger evidence
before it skips SQL: native dirty rows carry a cumulative `partial:h1:` prefix
checksum, and Atlas-format rows use `partial_hashes`. Changed source, malformed
metadata, or a hash count that disagrees with `applied` fails closed. Legacy
rows without prefix metadata resume only while their full-file hash still
matches.

The stricter gate still permits edits to the unapplied suffix. It also preserves
the earlier applied floor when a retry changes transaction mode and preserves
the unknown-outcome marker when cancellation or a deadline interrupts
`ExecContext`. These are intentional safe-direction divergences: Ptah may exit
non-zero where Atlas CE would resume by integer offset, but it does not report
success after replaying or skipping unverifiable SQL.

### An edited migration that has already been applied

A migration file whose bytes changed after it ran, with `atlas.sum` re-hashed
so the directory itself verifies, is a no-op on Atlas CE and a refusal here.

Measured on SQLite and on PostgreSQL 17, 2026-08-08, applying two migrations,
editing the first, re-hashing, and applying again:

| | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| `migrate validate` after the edit | 0 | 0 |
| `migrate apply` after the edit | 0, `No migration files to execute` | 1, `migration <version> checksum mismatch` |

Both binaries record a hash per revision; only Ptah compares it. The database
was built from SQL that is no longer in the repository, and every later
computation that replays the directory — `migrate lint`, `migrate diff`'s
desired state, a rollback's down file — assumes it was not. Reporting nothing
there is reporting a history that is not the one that ran.

`migrate status` refuses such a directory with the same message, because a report
of `OK` would hide what the next `migrate apply` answers.

The message prints the way out: one `UPDATE` of the `hash` column for every row
that does not match, to run where the present file describes what the database
ran. They work for a directory in every layout.

For an Atlas directory, `ptah migrations repair --revision-format atlas --version
<version> --force` writes the same values. It reads Ptah and Atlas directories
only, so it is not a way out for a directory of another tool. Run it for
the edited version **and for every version applied after it**: an `atlas.sum`
entry is a running hash over the preceding files, so editing one file changes
the recorded hash of every file below it. Measured on the two-migration fixture
above, repairing only the edited version moved the refusal to the next one, and
repairing both returned `migrate apply` to exit 0 with
`No migration files to execute`

The refusal is exit 1 in the direction the rules allow, and it is stricter than
Atlas CE, never looser. See
[`stokaro/ptah#1241`](https://github.com/stokaro/ptah/issues/1241) items 6
and 13.

### An insertion between applied revisions preserves checksum verification

An `atlas.sum` entry is a running hash, not a content hash for one file.
Inserting a migration ahead of applied ones therefore changes every later
entry, even when none of those files changed. Ptah verifies those rows against
the chain projected from the migrations that were applied when the row was
written.

Measured on SQLite and PostgreSQL 17.10, 2026-08-10, by applying `one` and
`three` and then adding `two` between them. This is an interval insertion: an
applied revision exists on each side of the new file.

| | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| `migrate apply` (default `--exec-order linear`) | 1, out-of-order migration | 1, out-of-order migration |
| `migrate apply --exec-order non-linear` | 0, applies `two` | 0, applies `two` |
| repeat non-linear apply | 0, no migrations execute | 0, no migrations execute |

The default refusal happens before any checksum row changes. Non-linear apply
excludes pending insertions from its initial proof, then reconciles clean
applied rows to the new chain only after the insertion succeeds. Dry runs and
failed transactional or non-transactional migrations do not reconcile rows.

A prefix insertion below the oldest applied revision is a different reference
cell. Measured on SQLite on 2026-08-12, Atlas CE exits 0, prints
`No migration files to execute`, and silently leaves the prefix migration
unapplied. Ptah refuses that default outcome, while `linear-skip` reproduces it
on request and `non-linear` applies the insertion. The retained-divergences
page records that deliberate refusal. The lower applied revision in the
interval fixture above is the observable state that distinguishes the two
Atlas CE results.

Ptah computes every checksum change before writing and, on transaction-capable
databases, commits the changes in one transaction. If one row update fails,
every affected row retains the prior hash; a later apply retries the complete
reconciliation.

Recovery tests non-zero application-time groups as candidate prior applied
sets. Rows sharing a timestamp stay in one group, which supports databases that
store several applications at second precision without guessing their order.
Recovery proceeds only when exactly one candidate explains the entire history:
the affected prior cohort must still have its prior hashes, and each later row
must retain the projection from its own application-time group. A zero
timestamp, ambiguous candidate, mix of prior and current hashes, or edited file
fails closed.

ClickHouse exposes no multi-statement transaction through the configured
driver. Ptah permits one synchronous checksum mutation there, but refuses a
reconciliation that needs two or more row updates before changing either row.

This closes
[`stokaro/ptah#1241`](https://github.com/stokaro/ptah/issues/1241) item 5
without weakening the retained edited-file refusal in item 6.

### `migrate lint` requires `--dev-url`

Atlas CE marks `--dev-url` required on `migrate lint`, and so does `ptah-compat`:

| | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| `migrate lint --dir file://migrations --latest 1`, no `--dev-url` | 1, `required flag(s) "dev-url" not set` | 1, the same text |

Ptah's linter can analyze SQL text with no dev database.
`PTAH_ATLAS_LINT_WITHOUT_DEV_URL=1` keeps that capability reachable; see
[the migrate commands](site/src/content/docs/atlas/migrate-commands.md).

### A relative `--to file://../schema.sql` is refused, the same file absolutely is not — closed

Measured 2026-08-09 on SQLite, run from a `work/` subdirectory whose parent
holds `schema.sql`, exit status read on its own line after a redirect:

| argv | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| `schema diff --from file://empty.sql --to file://../schema.sql --dev-url …` | 0, prints the `CREATE TABLE` | 1, `resolve schema file path: "…/schema.sql" is outside allowed root "…/work"` |
| the same file named by absolute path, `--to file:///…/schema.sql` | 0 | **0**, prints the `CREATE TABLE` |

The second row is the finding, not the first. `pathguard.ResolveCLIPath`
confines a **relative** CLI path to the working directory and leaves an
absolute one unbounded, so the refusal filters a spelling rather than an escape:
the operator who rewrites the argument reads exactly the same bytes at exit 0. A
rule any caller can satisfy by respelling the argument is not a boundary, and
recording this cell as deliberate strictness would record something the second
row refutes.

**This cell is closed.** Both spellings reach the same file now, measured
2026-08-17 on the same fixture: `ptah-compat migrate diff --to
file://../outside/schema.sql --dir file://mig` exits `0` and writes the
migration, as Atlas CE v1.3.0 does on the identical arguments. The relative-only
confinement is gone from `pathguard.ResolveCLIPath`, for the reason the second
row above states — it filtered a spelling rather than an escape, so removing it
takes away no containment (stokaro/ptah#1622). The entry points that take an
explicit root are untouched and bind every spelling.

A third row was measured on 2026-08-12 and has since been closed: the native
surface did not apply even the relative half. `ptah schema render --schema-file
../outside/schema.sql` exited `0`, because the native desired-schema resolver
called `filepath.Abs` on the operator's path before handing it to the same
guard, and the absolute branch has no root. So the same helper returned opposite
verdicts for the same destination depending on which command reached it. That is
fixed, and the exemption it left open was resolved the other way: the boundary
dropped rather than widened.

It is **not** the confinement this project does defend. That one is `file()`
inside an `atlas.hcl` — a config-derived path, held by a different mechanism
(`LocalDir.AllowedRoot`), where matching Atlas CE would turn config authorship
into an arbitrary-file read on the machine running the migration. That
mechanism is untouched, and the worked example in `AGENTS.md` still describes
it exactly.

### `migrate import --dir-format liquibase` preserves conventional changesets

Measured 2026-08-10 with Atlas CE v1.3.0 and Ptah, using conventional
Liquibase formatted-SQL changelogs:

| source | Atlas CE v1.3.0 import | Ptah import |
| --- | --- | --- |
| `changelog.sql`, two changesets | writes one unnumbered `changelog.sql` | writes `01_<author>_<id>.sql` and `02_<author>_<id>.sql` |
| `1_numbered.sql` plus `changelog.sql` | writes both source names | converts both files into one globally numbered changeset stream |

The output-shape divergence is deliberate. Atlas CE's unnumbered output applies
under Atlas, but Ptah's Atlas migrator refuses it because Ptah migration versions
are integers. Numeric changeset files are accepted by both Atlas CE and Ptah,
and they retain the source changeset identity that one collapsed file loses.

The compatibility adapter reuses Ptah's public Liquibase formatted-SQL parser.
If any covered top-level SQL file has a conventional, unnumbered name, every
covered SQL file must be valid formatted SQL. Files are ordered lexically,
changesets keep appearance order within each file, and the complete set receives
global versions `1..N`. File-name versions are padded with zeros so that
`atlas.sum` lexical order remains execution order, and so that a migration added
later sorts behind them: `01` through `11` for an 11-changeset stream. Atlas CE
v1.3.0 validated and applied that 11-file shape in order. A malformed or
headerless member fails the whole import before destination creation, so the
mixed layout cannot partially import. A directory containing only numbered SQL
names keeps the established one-file conversion.

Liquibase XML, YAML and JSON changelogs are read as well, as of
stokaro/ptah#1629; re-measured 2026-09-19 on a single-changeset XML changelog,
which imported to `1_alice_1.sql` plus `atlas.sum` at exit 0. A changeset
carrying a typed change or a selector is refused by name rather than
half-converted.

A changeset Liquibase runs on one database only, or runs again after its first
run, is refused wherever the import parses changesets: `dbms` on the changeset
or on a `sql`, `sqlFile`, `insert` or `createProcedure` change, and `runAlways`
or `runOnChange` set to true. This is deliberately stricter than the pinned
community binary.

Measured 2026-09-26 with Atlas CE v1.3.0: a conventional formatted-SQL
`changelog.sql` holding `--changeset s:1 dbms:mysql` and
`CREATE TABLE only_on_mysql (id int);` imports at exit 0 as a copy of the file,
and `migrate apply` of the result on SQLite creates `only_on_mysql`, a table the
Liquibase history created on MySQL alone. `ptah-compat migrate import` exits 1
and names the changeset and the attribute.

A directory of numbered SQL names keeps the one-file conversion, which copies
each file whole so the converted bytes stay the ones Atlas CE writes. The copy
reads the file's run conditions first and refuses the same changesets, since a
copy would run them everywhere, once. Measured 2026-09-26 with Atlas CE v1.3.0
on `1_only_mysql.sql` (`--changeset s:1 dbms:mysql`) beside `2_everywhere.sql`:
`atlas migrate import` exits 0 and writes both files, and `atlas migrate apply`
on SQLite creates `only_on_mysql` and `everywhere`. `ptah-compat migrate import`
and `ptah-compat migrate apply` both exit 1, name the changeset, and write
nothing. The rest of the changeset parser's refusals are about splitting a file
into changesets and do not apply to a copy, so a header-only file, which
`ptah-compat migrate new` writes, still converts.

Two changeset attributes convert on every path rather than refuse, and both
depart from the pinned community binary on purpose. Measured 2026-09-26 with
Atlas CE v1.3.0 on SQLite:

| Source | Atlas CE v1.3.0 | `ptah-compat` |
| --- | --- | --- |
| numbered `2_vacuum.sql`, `--changeset atlas:2-1 runInTransaction:false` and `VACUUM;`, after `migrate hash`, through `migrate apply` | exit 1, `cannot VACUUM from within a transaction` | exit 0; the conversion adds `-- atlas:txmode none` |
| `changelog.sql` whose second changeset sets `ignore:true` over `DROP TABLE t;`, through `migrate import` then `migrate apply` | exit 0; the copy runs the `DROP TABLE` | exit 0; the changeset is left out and named in a warning on stderr |

`runInTransaction:false` is the attribute `ptah-compat migrate diff` writes in
this layout for a statement that cannot run in a transaction, so the first row
is also Ptah reading its own output back. Liquibase never runs or records a
changeset with `ignore` set to true, which is why the second row leaves it out.
Other changeset attributes a migration has no form for, such as
`failOnError:false`, are refused by name on every path.

Two formatted-SQL constructs are read as Liquibase reads them, on the numbered
copy and on the path that splits changesets. Measured 2026-09-26 on SQLite with
a numbered `1_ignore.sql` holding an `--ignoreLines:start` ... `--ignoreLines:end`
block around `CREATE TABLE ignored_block` and an `--ignoreLines:1` before
`CREATE TABLE ignored_count`: Atlas CE `migrate apply` creates both
tables, and Liquibase 5.0.4 creates neither; `ptah-compat migrate apply` creates
neither, since the copy leaves out the directive and the lines it skips. A
property reference such as `${tbl}`, which Liquibase fills in from its
environment and which Atlas CE copies as it is, refuses the conversion.

A `/* liquibase rollback` block is read as Liquibase reads it as well: it ends
at the first line that ends in `*/`, and the numbered copy leaves it out, with
the changeset's `--rollback` lines, and names the changeset and its file in the
warning about dropped rollbacks. Measured 2026-09-26 on SQLite with a numbered `1_init.sql`
that creates `accounts`, then holds a block whose line
`DROP TABLE accounts; /* accounts first */ DROP TABLE ledgers;` carries a
comment of its own, then creates `ledgers`: Liquibase 5.0.4 `update` creates
both tables. Atlas CE `migrate apply` ends the comment at `first */`,
runs `DROP TABLE ledgers;` as up SQL and exits 1 with `no such table: ledgers`.
`ptah-compat migrate apply` creates both tables.

`migrate diff` into the Liquibase layout writes each rollback line as
`--rollback <SQL>`, where Atlas CE writes `--rollback: <SQL>`, and it
does so under `PTAH_ATLAS_STRICT_COMPAT=1` too. Liquibase 5.0.4 reads a rollback
line only with one blank after the keyword, so the colon makes the line a
comment in the changeset's SQL. Measured 2026-09-26 on SQLite, with a diff that
creates `widgets` into an empty directory:

| Changeset written by | Liquibase 5.0.4 `update` | `rollback-count --count=1` |
| --- | --- | --- |
| Atlas CE v1.3.0 (`--rollback: DROP TABLE \`widgets\`;`) | creates `widgets` | exit 1, `Liquibase does not support automatic rollback generation for raw sql changes`; `widgets` stays |
| `ptah-compat` (`--rollback DROP TABLE IF EXISTS "widgets";`) | creates `widgets` | exit 0; `widgets` is dropped |

A second diff that drops `widgets` writes the `CREATE TABLE` over four
`--rollback` lines, and Liquibase rolled it back to the table with both
columns. Ptah's own layout is not Atlas CE's bytes in either profile -- one
changeset per migration, Ptah's renderer's SQL -- so copying the colon would buy
no parity and would lose the rollback the plan wrote.

### A dev database holding an object the reset drops is refused

Atlas CE refuses a dev database that holds a table or, with no `search_path`,
a schema besides an empty `public`. Every other object passes its check. Ptah
refuses anything else its reset would drop as well, on every engine. Each
writer lists what its reset drops through the query the reset runs, and the
check reads that list:

- PostgreSQL, CockroachDB and YugabyteDB: a view, a materialized view,
  a function, a procedure, an aggregate, an operator, an operator class, an
  operator family, a sequence, a type, a collation, on PostgreSQL a large
  object, and a default privilege the reset would take
  away: one set in a schema when the URL pins no `search_path`, and on
  CockroachDB every default privilege, global ones included.
- MySQL and MariaDB: a view, a procedure, a function, an event, a sequence, or
  a system-versioned table.
- SQLite: a view.
- SQL Server: a view, a procedure, a function, a sequence, a synonym, a type,
  an XML schema collection, or a user schema.
- ClickHouse: a view, a materialized view, or a dictionary.
- Oracle: a view, a sequence, a synonym, or a type.

The refusal names the object in the table refusal's shape, `connected database
is not clean: found view "v" in connected schema` on PostgreSQL with a
`search_path`, `in schema "public"` without one, and `in schema "<database>"`
on the other engines. SQLite has one schema, so it prints `found view "v"`.
What an installed extension owns, and every PostgreSQL schema outside a pinned
`search_path`, is kept and does not refuse. So are the PostgreSQL and
YugabyteDB default privileges set in the schema a `search_path` pins, and the
global ones in either scope: each reset returns them to what they were when
the run took the dev database, so an image that grants its roles through them,
such as Supabase's, can be the dev database
([`stokaro/ptah#4034`](https://github.com/stokaro/ptah/issues/4034)).

Measured 2026-09-27 on PostgreSQL 18.6, each object alone in the dev database,
with `migrate validate` and `schema apply`:

| Dev database | Atlas CE v1.3.0 | Ptah without the refusal | Ptah |
| --- | --- | --- | --- |
| `?search_path=public`, a view, function, sequence, enum, domain, composite type or collation | 0, the object kept | 0, the object dropped | **1**, names it, kept |
| no `search_path`, the same objects | 0, every one dropped but the enum | 0, the object dropped | **1**, names it, kept |
| a large object, either scope | 0, kept | `migrate validate` 0, dropped | **1**, names it, kept |
| a default privilege on `public`, `migrate validate` | 0, kept with a `search_path`, revoked without one | 0, revoked | 0, kept with a `search_path`; **1** without one, names it, kept |
| a global default privilege, either scope, `migrate validate` | 0, kept | 0, returned to the built-in default | 0, kept |

Ptah's column of the two default privilege rows was measured on 2026-10-03,
with `migrate diff` too. A default the run set survives the binary's cleanup,
where Ptah's takes it back.

Measured the same day on the other engines, each object alone in a fresh dev
database, with the same verbs:

| Engine and object | Atlas CE v1.3.0 | Ptah without the refusal | Ptah |
| --- | --- | --- | --- |
| MySQL 26.7 and MariaDB 12.3: a view, procedure, function or event; on MariaDB a sequence or a system-versioned table | 0, kept | 0, dropped | **1**, names it, kept |
| SQLite: a view | 0, dropped | 0, dropped | **1**, names it, kept |
| SQL Server 2025: a view, procedure, function, sequence or synonym | `unknown driver` | 0, dropped | **1**, names it, kept |
| SQL Server 2025: a type or an empty user schema | `unknown driver` | `migrate validate` 0, dropped | **1**, names it, kept |
| ClickHouse 26.9: a view or a materialized view with its rows | `unknown driver` | 0, dropped | **1**, names it, kept |
| ClickHouse 26.9: a dictionary | `unknown driver` | `migrate validate` 0, dropped | **1**, names it, kept |

Oracle replay requires a dedicated, empty account. Ptah refuses an account
with an existing object, including a stored routine or a package. It
removes routines and packages created during a trusted replay when the
account still holds the lock for that run.

Stricter, deliberately (stokaro/ptah#3808, stokaro/ptah#3851). Atlas CE keeps
most of those objects because it does not model them, and drops the rest in
silence. Keeping them in Ptah would mean hiding them from every read of the dev
database and letting a migration's `CREATE ... IF NOT EXISTS` pass against
them; refusing loses nothing.

A PostgreSQL text search configuration or dictionary is not in the list,
because the reset never drops it. The realm cleanup drops a schema with
`RESTRICT`, so a schema holding one stays, and the failure names it from the
server's detail: `failed to drop user schema "public" from PostgreSQL database
realm (text search configuration keep_ts depends on schema public): ...`.
Atlas CE keeps it with a `search_path` and drops it without one. See
[Compatibility differences](./site/src/content/docs/atlas/retained-divergences.md#a-dev-database-holding-an-object-the-reset-drops).

### A whole server is not cleaned without an opt-in

A MySQL or MariaDB URL that names no database is the whole server. Atlas CE
`schema clean` drops every user database on it at exit 0. Ptah refuses that
cleanup, dry run included, unless `PTAH_ALLOW_SERVER_CLEAN=1` is set, and the
refusal lists the databases as a dry run prints them. A URL that names a
database, and a server with no user database, are not affected; native
`ptah db drop-all` refuses the same way.

For PostgreSQL, the Atlas community source selects the whole database for
`schema clean` on a URL without a schema. Ptah keeps cleanup within the
connected schema (`public` by default) and names the other user schemas it
keeps. This also applies to `ptah db drop-all`.

Measured 2026-09-27 on MySQL 8.4.11 and MariaDB 11.8.9, a server holding two
user databases:

| Run | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| `--auto-approve` | 0, both dropped | **1**, both listed, both kept |
| `--auto-approve`, `PTAH_ALLOW_SERVER_CLEAN=1` | not read | 0, both dropped |
| `--dry-run` | 1, `--dry-run` is not supported by the community version | **1** and the list; 0 and the plan with the variable |
| a foreign key into a database that sorts first | 1, error 3730 at the referenced database | 0 with the variable, the key dropped first |

Stricter, deliberately (stokaro/ptah#3789). A server is often shared, and the
scope comes from what the URL leaves out, so one confirmation or
`--auto-approve` in a script would drop databases nobody named, with no dry run
on the community binary to look first. The variable is retained in strict mode,
because it restores what Atlas CE does. See
[Compatibility differences](./site/src/content/docs/atlas/retained-divergences.md#a-whole-server-cleaned-without-an-opt-in).

### A dev server is emptied whatever order its databases come in

A `--dev-url` that names no MySQL or MariaDB database is a whole dev server.
Atlas CE `migrate diff`, `migrate lint` and `migrate validate` replay the
directory there and drop every database afterwards, in name order. A database
another one keeps a foreign key into stops that cleanup when it comes first.
Ptah drops the foreign keys between databases first.

Measured 2026-09-27 with a directory whose second file adds a key from `r2.x`
into `r1.t`, `migrate validate` on an empty dev server:

| Engine | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| MySQL 8.4.11 | 1, `drop schema named "r1": Error 3730`, `r1` and `r2` left on the dev server | 0, the dev server empty |
| MariaDB 11.8.9 | 1, `drop schema named "r1": Error 1451`, `r1` and `r2` left | 0, the dev server empty |

Atlas CE's next run on that dev server then refuses it as not clean. The
defect is not copied (stokaro/ptah#3789).

Ptah refuses two pairs Atlas CE runs, on `migrate diff`, before anything is
replayed: a dev server that is the server `--to` reads, compared by server
identity, and a `--to` naming one database beside a dev server. See
[Compatibility differences](./site/src/content/docs/atlas/retained-divergences.md#a-dev-server-that-is-the---to-side-or-beside-one-database).

`schema diff` beside a dev server refuses a URL naming one database compared
with an HCL realm of several databases. Atlas CE diffs that pair, and its plan
creates or drops databases the one-database side never read: measured on
2026-09-28 against MySQL 8.4.11, its `CREATE DATABASE more` fails with
ERROR 1007 when run, and the reverse plans `DROP DATABASE more`. See
[Compatibility differences](./site/src/content/docs/atlas/retained-divergences.md#a-realm-beside-one-database-on-a-dev-server).

`schema apply` beside a dev server plans as Atlas CE does and rehearses the
plan there before the target is touched; Atlas CE does not rehearse. Measured
on 2026-09-28 against MySQL 8.4.11 and MariaDB 11.8.9, with a plan whose CHECK
calls `RAND()`: Ptah exits 1 after the rehearsal with the server's error
(ERROR 3814 on MySQL, 1901 on MariaDB), the target and the dev server
unchanged, and Atlas CE stops on the target with the same error. A dev
database beside a whole server is refused, including a document declaring one
database, which Atlas CE plans. See
[Compatibility differences](./site/src/content/docs/atlas/retained-divergences.md#a-dev-database-beside-a-whole-server).

### `docker://` dev databases are provisioned, with two forms deliberately refused

Measured 2026-08-13 against Atlas CE v1.3.0 (`ptah-atlas-conformance/bin/atlas`)
and `ptah-compat`, in a directory holding a hashed `./migrations`, `schema.sql`
and `schema2.sql`, with every exit status read directly from an unpiped
invocation.

Before this change `ptah-compat` refused every `docker://` value with a sentence
saying Ptah required a directly connectable dev database URL. It now starts the
container itself ([`stokaro/ptah#844`](https://github.com/stokaro/ptah/issues/844)):

| `--dev-url docker://postgres/16/dev` | Atlas CE v1.3.0 | Ptah before | Ptah after |
| --- | --- | --- | --- |
| `migrate diff m2 --dir file://migrations --to file://schema.sql` | 0 | 1, refused | **0** |
| `migrate lint --dir file://migrations --latest 1` | 0 | 1, refused | **0** |
| `migrate validate --dir file://migrations` | 0 | 1, refused | **0** |
| `schema inspect -u file://schema.sql` | 0 | 1, refused | **0** |
| `schema diff --from file://migrations --to file://schema2.sql` | 0 | 1, refused | **0** |
| `schema apply --url postgres://... --to file://schema.sql --dry-run` | 0 | 1, refused | **0** |

The `schema apply` row was measured against a throwaway PostgreSQL target
started for the purpose; the other five need no target database. Every cell in
that column is a run, not a code reading.

Connection parameters written on the dev URL are carried into the provisioned
connection. Atlas CE honors them, so discarding them is both a wrong answer and
a `ptah-compat exits 0 where Atlas CE exits 1` cell:

| `schema inspect -u file://schema.sql --dev-url …` | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| `docker://postgres/16/dev?search_path=app` | 1, `schema "app" was not found` | 1, `database URL selects schema "app", which does not exist in this database or holds no USAGE privilege for the connecting role` |
| `docker://postgres/16/dev?search_path=public` | 0 | 0, byte-identical to the same run with no parameters |

The engine's own parameters are defaults, not overrides: `sslmode=disable` is
added because the container publishes on loopback and speaks no TLS, and an
operator who writes `sslmode` replaces it rather than being silently overruled.
The readiness wait deliberately probes the server with the engine defaults only
— a `search_path` naming a schema a fresh container cannot have would fail every
attempt, and the wait would spend its whole budget before reporting a verdict no
amount of waiting changes. Measured: two minutes before that split, about five
seconds after it.

A database `--to` with a `docker://` dev database is planned rather than
refused. The isolation check that asks whether the dev database aliases the
desired state is not asked of a container that does not exist yet:

| argv | Atlas CE v1.3.0 | Ptah before | Ptah after |
| --- | :-: | :-: | :-: |
| `migrate diff m2 --dir file://migrations --to postgres://… --dev-url docker://postgres/16/dev` | 0 | 1, `unsupported database URL dialect` | **0** |

Four more verbs take the scheme as of
[`stokaro/ptah#844`](https://github.com/stokaro/ptah/issues/844). They are not a
parity gap: Atlas CE has no `--dev-url` on any of them, answering `unknown flag:
--dev-url` where `schema inspect` reaches its provisioner on the same value.
They are Ptah's own surface, and they used to refuse the scheme their own flag
accepted. Measured 2026-08-16 on a Linux host with a reachable daemon, with
`--dev-url docker://postgres/18/dev`:

| argv | Atlas CE v1.3.0 | Ptah before | Ptah after |
| --- | :-: | :-: | :-: |
| `migrate test --dir file://migrations tests` | 1, `unknown flag: --dev-url` | 1, refused the scheme | **0** |
| `schema test -u file://schema.sql tests` | 1, `unknown flag: --dev-url` | 1, refused the scheme | **0** |
| `migrate checkpoint cp1 --dir file://migrations` | 1, `unknown flag: --dev-url` | 1, `unsupported database dialect: docker` | **0** |
| `migrate down --dir file://m --url sqlite://t.db --to-version 0` | 1, `unknown flag: --dev-url` | 1, `unsupported database URL dialect` | reaches the shadow check |

The container is the database the cases run against, not a fallback that happens
to answer: a case asserting `SELECT current_database()` returns `dev`, the name
the URL asked for, where the same case on `sqlite://` answers `no such function:
current_database` and on `docker://mysql/8.4/dev` answers MySQL's
`Error 1305 (42000): FUNCTION dev.current_database does not exist`. The container
census after every row above is zero.

`migrate down` reaches its existing dialect check rather than exiting 0: a
PostgreSQL shadow against a SQLite target is refused with `shadow database
dialect "postgres" does not match target dialect "sqlite"`, which is the rule
that was already there and is unrelated to the scheme. Measuring this verb on a
target with nothing to roll back reports a pass it never earned -- it answers
`Database is already at or below target version 0!` and exits 0 without opening
a shadow database at all.

Two `docker://` forms are refused on purpose, because Atlas CE refuses them and
accepting them would be a `ptah-compat exits 0 where Atlas CE exits 1` cell:

| argv | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| `--dev-url docker://sqlite/dev` | 1, `unsupported docker image "sqlite"` | 1, byte-identical |
| `--dev-url docker://postgres:16/dev` | 1, `unsupported docker image "postgres:16"` | 1, byte-identical |

Both matter because Ptah's own dialect parser answers happily for each:
`docker://sqlite` names a dialect Ptah has, and `docker://postgres:16` is read
by that parser as an engine with a port. The provisioner matches the host
segment whole against an explicit engine table instead of reusing the dialect
parser, which is the only reason those two rows come out right.

A container runtime on another machine is supported, and the dev database is
published where this process can reach it. Measured 2026-08-13 with
`DOCKER_HOST=ssh://remote-dev`, a host reachable over a tailnet:

| | Atlas CE v1.3.0 | Ptah before | Ptah after |
| --- | :-: | :-: | :-: |
| `schema inspect -u file://schema.sql --dev-url docker://postgres/18/dev` | 0 | 1 after 2m0s, `dial tcp 127.0.0.1:32768: connect: connection refused` | **0** |

A container's ports are published on the *daemon's* interfaces, so a loopback
binding on a remote daemon is reachable from that machine and nowhere else,
while `docker port` still answers `127.0.0.1:<port>`. Measured on the same run:
`nc -z 127.0.0.1 32768` exited 0 on the daemon host and 1 here.

Atlas CE binds every interface — its container was caught publishing
`0.0.0.0:59319->5432/tcp` — and it genuinely honors `DOCKER_HOST`, since
pointing it at a socket that does not exist exits 1 with `failed to connect to
the docker API`. Ptah does the same thing only where it is the only thing that
works, and keeps the tighter binding otherwise:

- a **local** daemon publishes on `127.0.0.1`, which is a deliberate divergence:
  Atlas CE exposes the dev database on every interface even locally, and
  matching that would copy a weaker default for nothing (rule 2);
- a **remote** daemon publishes on every interface of the daemon host and is
  connected to by that host's name, with a warning naming the exposure.

Refusing a remote daemon was the alternative. It was rejected on the
measurement: Atlas CE exits 0 there, so refusing would be `ptah-compat` exiting
1 where it exits 0 — the same capability gap this work exists to close.

One retained divergence, recorded rather than chased:

- **Images.** Atlas CE pulls `postgres:<tag>` but the vendor's own
  `arigaio/mysql:<tag>` and `arigaio/mariadb:<tag>` — measured from its
  `Unable to find image` diagnostics. Ptah uses the official `mysql` and
  `mariadb` images. A run that reaches a database is strictly more than one that
  cannot pull the image, so this falls under rule 2.

`schema diff` between two local schema files places both files' unqualified
names in the dev database's current schema when the dev URL pins no
`search_path`, as Atlas CE does: `schema diff --from file://schema.sql
--to file://schema2.sql --dev-url docker://postgres/16/dev` writes
`"public"."users"` on both binaries. A `docker://` dev URL places the names in
`public` without starting a container, and a `postgres://` one is connected to
and asked for its current schema. A dev URL that pins `search_path` leaves the
names bare on both binaries.

`migrate checkpoint`, `migrate down`, `migrate test`, `schema test` and `schema plan
validate` start the container of a `docker://` dev URL too. Atlas CE v1.3.0 answers
`unknown flag: --dev-url` on them, so no parity cell is open and there is no wording
to copy. `schema plan new` saves its plan without starting a container, and says so.

### `docker://postgis` and `docker://pgvector` start their projects' images

The pinned binary starts two more engines from a `docker://` URL, both as
PostgreSQL ([`stokaro/ptah#4066`](https://github.com/stokaro/ptah/issues/4066)).
Measured 2026-10-03 on a Linux host with a local daemon, every exit status read
from an unpiped `schema inspect -u file://<file> --dev-url <value>`, and the
image and environment read with `docker inspect` from the container Atlas CE
v1.3.0 started:

| `--dev-url` | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| `docker://postgis/16-3.4/dev`, a file running `CREATE EXTENSION postgis` | 0; `postgis/postgis:16-3.4` with `POSTGRES_PASSWORD` alone, `dev` created by the binary | 0 |
| `docker://pgvector/pg16/dev`, a file running `CREATE EXTENSION vector` | 0; `pgvector/pgvector:pg16` with `POSTGRES_PASSWORD` and `POSTGRES_DB=dev` | 0 |
| `docker://pgvector/pg16` | 0, database `postgres` | 0, database `dev` |
| `docker://postgis/dev` | 1, `Unable to find image 'postgis/postgis:dev'` | 1, the same `docker run` refusal |
| `docker://POSTGRES/16-alpine/dev` | 1, `unsupported docker image "POSTGRES"` | 1, byte-identical |
| `docker://postgis/16-3.4` | 1, `connected database is not clean: found schema "public"` | **0**, database `dev` |

The PostGIS image installs its extensions, and the `tiger` and `topology`
schemas, in the database `POSTGRES_DB` names. Atlas CE leaves the variable
unset and creates the URL's database itself, so the database is empty and
`CREATE EXTENSION postgis` succeeds there. Ptah does the same.

The engine is matched as written on both binaries, so `POSTGRES`, `Postgres`
and `MYSQL` are refused. The URL is read as written too: a docker URL with a
leading space is a relative path to net/url, and Ptah's dialect check reads it
as the provisioner does. Measured on the same day:

| argv | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| `schema diff --from file://schema.sql --to file://schema.sql --dev-url docker://sqlite/dev` | 1, `unsupported docker image "sqlite"` | 1, byte-identical |
| `migrate diff`, `migrate lint` or `schema diff` with `--dev-url " docker://sqlite/dev"` | 1, `parse open url: first path segment in URL cannot contain colon` | 1, `parse --dev-url: ... first path segment in URL cannot contain colon` |
 `clickhouse` and `sqlserver` exit 1 on both: Atlas CE
answers `unknown driver`, and Ptah `unsupported docker image`, the sentence it
gives every engine it does not start.

The last row differs. Without a database Ptah creates `dev` for every engine,
where Atlas CE connects to `postgres`, the database its own PostGIS image
filled, and refuses it as not clean. That refusal is unrelated to the request,
so this follows rule 2.

### `docker+<driver>://` dev databases start the image the URL names

`docker+<driver>://[<host>/]<image>[:<tag>][/<database>]` names the image to
start, where `docker://` starts an engine's own
([`stokaro/ptah#4040`](https://github.com/stokaro/ptah/issues/4040)). Measured
2026-10-03 on a Linux host with a local daemon, with every exit status read from
an unpiped `schema inspect -u file://schema.sql --dev-url <value>`. Four images
were built for it: `ignores-db` starts from `postgres:17` with an entrypoint
that unsets `POSTGRES_DB`, and `local` is `postgres:17` tagged `local:latest`,
named in the URL with no tag. `own-user` starts from `postgres:16-alpine`, sets
`POSTGRES_USER=image_admin` and creates the `postgres` role in an init script
that runs as `image_admin`, as the Supabase image does with `supabase_admin`.
`init-exits` runs an init script that exits with code 3:

| `--dev-url` | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| `docker+postgres://_/postgres:17/dev` | 0 | 0 |
| `docker+postgres:///postgres:17/dev` | 0 | 0 |
| `docker+postgres://docker.io/library/postgres:17/dev` | 0 | 0 |
| `docker+postgres://_/library/postgres:17/dev` | 0 | 0 |
| `docker+postgres://_/local/dev` | 0 | 0 |
| `DOCKER+POSTGRES://_/postgres:17/dev` | 0 | 0 |
| `docker+postgres://_/postgres:17/dev?search_path=nosuch` | 1, `schema "nosuch" was not found` | 1, `database URL selects schema "nosuch", which does not exist in this database or holds no USAGE privilege for the connecting role` |
| `docker+postgres://_/` | 1, `invalid configuration` and a dump of its configuration | 1, `docker+postgres --dev-url names no image` |
| `docker+postgres://postgres:17/dev` | 1, `Unable to find image 'postgres:17/dev:latest'` | 1, the same `docker run` refusal |
| `docker+sqlite://_/postgres:17/dev` | 1, `sql/sqlclient: unknown driver "docker+sqlite"` | 1, byte-identical |
| `docker+mysql://_/mysql:8.4.11/dev` | 0 | 0 |
| `docker+postgres://_/ignores-db/dev` | 1, `database "dev" does not exist` | **0** |
| `docker+sqlserver://_/mcr.microsoft.com/mssql/server:2022-latest/dev` | provisions SQL Server | provisions SQL Server |
| `docker+postgres://_/postgres:17` | 0, database `postgres` | 0, database `postgres` |
| `docker+postgres://_/own-user/dev` | 0 | 0 |
| `docker+postgres://_/init-exits/dev` | 1 after 60 s, `timeout: postgres: scanning system variables: dial tcp [::1]:37129: connect: connection refused` | 1 after 2 s, `the container stopped before the server answered: it exited with code 3` and the end of its log |

Ptah passes a PostgreSQL image `POSTGRES_PASSWORD` and `POSTGRES_DB` and leaves
`POSTGRES_USER` to the image, as Atlas CE does, so an image whose init scripts
run as its own user starts
([`stokaro/ptah#4053`](https://github.com/stokaro/ptah/issues/4053)). Where the
binaries still differ, the difference is recorded rather than matched:

- **A database the image did not create.** Atlas CE passes the database to a
  PostgreSQL image as `POSTGRES_DB` and stops there, so an image that ignores
  the variable fails for a reason unrelated to the request. On a MySQL image it
  also runs `CREATE DATABASE IF NOT EXISTS`, and an image that ignores
  `MYSQL_DATABASE` exits 0. Ptah creates the database on both families once
  the server answers. This falls under rule 2.
- **An image whose init exits.** Atlas CE waits out its readiness timeout and
  reports the refused connection. Ptah asks the runtime whether the container
  still runs, stops waiting as soon as it does not, and reports the exit code
  and the end of the container's log. Both exit 1.

## PostgreSQL Introspection: Index and Domain Attributes

Reading a live PostgreSQL database once lost nine attributes that the pinned
Atlas CE binary preserves. All nine are now read. Measured on PostgreSQL
17.10 by diffing an empty database against a source database with each binary,
replaying the emitted SQL into a fresh database with
`psql -v ON_ERROR_STOP=1` and reading psql's own exit status, then re-diffing
the replayed database against the source with the pinned binary as a neutral
observer.

Eight of the nine affected the live-database read path only: an HCL source
carrying those eight rendered correctly before any of this work, and the fix for
each of them is a projection in `internal/dbschema/postgres`. The ninth, the
index's own comment, is not one of them, and the row below is the counterexample
to the sentence this paragraph used to carry. `//ptah:schema:index comment=` and
the HCL `index { comment = ... }` both filled the model and had done so for a
long time; the PostgreSQL **renderer** then dropped the value, because
PostgreSQL's `CREATE INDEX` has no `COMMENT` clause to carry it and nothing
emitted the separate statement. Measured on PostgreSQL 17.10 against the same
one-index HCL document, before and after:

```text
index "i" { columns = [column.name]  comment = "keep me" }

before:  CREATE INDEX IF NOT EXISTS "i" ON "public"."t" ("name");
after:   CREATE INDEX IF NOT EXISTS "i" ON "public"."t" ("name");
         COMMENT ON INDEX "public"."i" IS 'keep me';
```

So that row needed a new statement in
`engine/builtin/internal/dialects/postgres` as well as a new projection in the
reader, and the loss was never confined to the read path.

| Attribute | Read from | Before | Tracked in |
| --- | --- | --- | --- |
| Access method (`USING gin` / `gist` / `brin` / `hash`) | `pg_am.amname` | Every index collapsed to the btree default. **Not always silent** -- see below | [#1242](https://github.com/stokaro/ptah/issues/1242) |
| Operator class, for example `text_pattern_ops` | `pg_index.indclass`, non-default classes only | Dropped: psql exited 0 and left an index that no longer served the queries it was built for | [#1242](https://github.com/stokaro/ptah/issues/1242) |
| Sort order (`DESC`, `NULLS FIRST`, `NULLS LAST`) | `pg_index.indoption` | Dropped: psql exited 0 and left an ascending index | [#1242](https://github.com/stokaro/ptah/issues/1242) |
| `INCLUDE` payload columns | `pg_index.indkey` past `indnkeyatts` | Dropped: psql exited 0 and left an index that cannot serve the index-only scans it was built for | [#1242](https://github.com/stokaro/ptah/issues/1242) |
| Expression index, for example `lower(name)` | `pg_index.indkey`, attnum 0 | Emitted as a quoted column identifier, which psql rejected at exit 3 | [#1242](https://github.com/stokaro/ptah/issues/1242) |
| Domain used as a column type | `information_schema.columns.domain_name` and `domain_schema` | The `CREATE DOMAIN` was emitted but the column was flattened to the domain's base type: psql exited 0 and left a column without the domain's `CHECK` | [#1242](https://github.com/stokaro/ptah/issues/1242) |
| Operator class **parameters**, for example `tsvector_ops(siglen=64)` | the index attribute's `pg_attribute.attoptions` | Dropped with the class name: psql exited 0 and left a GiST index with the 124-byte default signature | [#1242](https://github.com/stokaro/ptah/issues/1242) |
| Index storage parameters, `WITH (pages_per_range = 32)` | `pg_class.reloptions` | Dropped: psql exited 0 and left a BRIN index summarizing 128 pages per range instead of 32 | [#1242](https://github.com/stokaro/ptah/issues/1242) |
| The index's own comment | `obj_description` of the index relation | Dropped: psql exited 0, the index existed, and its comment did not — and CE re-diffing the replay against the source still reported the `COMMENT ON INDEX` as missing | [#1242](https://github.com/stokaro/ptah/issues/1242) |

### A default operator class can still carry parameters

`pg_opclass.opcdefault` is the wrong question on its own. An operator class can
be the key type's default *and* take parameters, and the two facts live in
different catalog tables. Measured on PostgreSQL 17.10:

```text
CREATE INDEX i ON t USING gist (tsv tsvector_ops (siglen = 64));

pg_opclass.opcname       tsvector_ops
pg_opclass.opcdefault    t
pg_attribute.attoptions  {siglen=64}     -- on the INDEX relation, not the table
```

A reader that names a class only when it is not the default therefore reports
nothing for this key and rebuilds the index with GiST's 124-byte default
signature. psql accepts that at exit 0. The class name is the only place the
parameters can hang, so a parameterised class is named even when it is the
default. Atlas CE v1.3.0 preserves this attribute — measured, it emits
`CREATE INDEX "i" ON "t" USING gist ("tsv" tsvector_ops(siglen=64))` and
`ops = sql("tsvector_ops(siglen=64)")` — so this was Ptah behind CE, not a
shared gap.

### Index storage parameters, and the ones HCL has no attribute for

`pg_class.reloptions` holds an index's `WITH (...)` clause. The reader records
every parameter in it, a `.sql` file spells every one, and a difference is a
reason to rebuild the index.

Atlas CE has an attribute for `pages_per_range` alone.
Measured on PostgreSQL 17.10, `fillfactor`, `deduplicate_items`, `buffering`,
`fastupdate`, `gin_pending_list_limit` and `autosummarize` have no slot there,
and Atlas CE v1.3.0 drops all of them too:
`CREATE INDEX i ON t (name) WITH (fillfactor = 70)` comes back from its
inspection as `CREATE INDEX "i" ON "t" ("name")`.

So an HCL document says nothing about the others, and its silence is no request
to drop them. An index read from HCL, a Go annotation, YAML or DBML states that
its source has no place for such a parameter, and the comparison leaves a live
one as it is. The writer names what it leaves out:

```text
warning: indexes.documents_hnsw: index storage parameter(s) ef_construction, m have no attribute
in an Atlas-compatible document and are omitted; set PTAH_POSTGRES_INDEX_STORAGE_PARAMS=true to
write them as Ptah attributes
```

An index the document gives a new database has none of them.

#### Carrying the rest: `PTAH_POSTGRES_INDEX_STORAGE_PARAMS`

`m` and `ef_construction` decide an HNSW index's recall and size, and losing
them on a replay produces an index that answers different questions from the one
that was described. Setting `PTAH_POSTGRES_INDEX_STORAGE_PARAMS=true` lets an
HCL document hold every parameter: the writer emits a `storage_params` object,
and the reader reads it back.

```hcl
index "documents_hnsw" {
  type = "hnsw"
  storage_params = { ef_construction = "128", m = "32" }
  on {
    column = column.embedding
    ops    = "vector_l2_ops"
  }
}
```

Atlas documents a PostgreSQL `storage_params` block. Ptah reads
`storage_params { fillfactor = 50 }` under the same variable and writes
the object form above. Atlas CE does not preserve the block.
The Atlas foreign key values `INITIALLY_DEFERRED` and `INITIALLY_IMMEDIATE`
are also accepted for `deferrable`. Ptah writes the equivalent boolean
and `initially` pair.

Reading either storage parameter form needs the same variable, and a document that carries it is **refused**
without one:

```text
error: index sets storage_params, which needs PTAH_POSTGRES_INDEX_STORAGE_PARAMS=true;
without it a document states no storage parameter but page_per_range, and one taken out of
storage_params would stay on the index
```

With the variable set, a document states every parameter of its indexes, so one
it leaves out is a difference, as it is in a `.sql` file. A malformed value fails
the export whatever the schema holds, rather than reading as `false` for a schema
that happens to carry no such parameter. A command that reads and writes no HCL
does not read the variable.

Measured on PostgreSQL 17 with pgvector 0.8.6: with the variable set, a database
holding `documents_hnsw WITH (m=32, ef_construction=128)`,
`documents_ivf WITH (lists=250)` and `documents_body_ff WITH (fillfactor=70)`
inspects to a document that re-applies as `Schema is synced`, and replaying it
into an empty database reproduces every parameter (`reloptions` differ only in
the order PostgreSQL stored them, which the comparator reads as a map).

The HCL attribute is spelled `page_per_range`, singular. CE **accepts both
spellings at exit 0** and honors only that one. Measured against two documents
differing in that single token and nothing else:

```text
page_per_range  = 32  ->  CREATE INDEX "i" ON "t" USING brin ("ts") WITH (pages_per_range = 32)
pages_per_range = 32  ->  CREATE INDEX "i" ON "t" USING brin ("ts")
```

So an exit status proves nothing here, and Ptah writes the spelling CE honors.
Ptah's own parser continues to accept both.

### The per-key parameters are correlated per key, not per index

`pg_attribute.attoptions` is reached from the key's *ordinality* into the
**index** relation, and both halves of that reach are load-bearing. Measured on
PostgreSQL 17.10:

```text
CREATE TABLE t (id integer PRIMARY KEY, a tsvector, b tsvector);
CREATE INDEX i ON t USING gist (a, b tsvector_ops (siglen = 64));

server:  CREATE INDEX i ON public.t USING gist (a, b tsvector_ops (siglen='64'))
```

A reader that correlates the join with a constant instead of the key's
ordinality still names `attoptions` and still joins to the index relation, and
it reports every single-key fixture correctly. On this one it emits
`CREATE INDEX ... USING gist ("a", "b")` — psql accepts that at exit 0 and the
second key silently gets the 124-byte default signature. A reader that joins to
`ix.indrelid` instead of `ix.indexrelid` reads the table column's options and
drops the parameters everywhere.

Two live fixtures pin the correlation, because one cannot: `(a, b
tsvector_ops (siglen = 64))` separates it from "no parameters at all", and
`(a tsvector_ops (siglen = 32), b tsvector_ops (siglen = 64))` separates it from
every constant and from a reordering, since the two keys carry different values.

The unit-level fake server evaluates that join rather than matching its
spelling, and both halves of "evaluates" matter. `keyatt.attrelid = i.oid` is
the same join as `keyatt.attrelid = ix.indexrelid`, because the query itself
says `JOIN pg_class i ON i.oid = ix.indexrelid`; comparing the operand to one
fixed string failed a correct rewrite over a difference no server can observe.
Equality is resolved through the outer `FROM` clause instead, which keeps
`ix.indrelid` and `t.oid` refused — they are each other's component and not
connected to `ix.indexrelid` by any join in that query.

The same fake reads **both** arguments of `obj_description`. A relation's
comment is filed in `pg_description` under classoid `pg_class`, and an index is
a relation, so `obj_description(i.oid, 'pg_index')` returns NULL on every real
server — measured, it drops the `COMMENT ON INDEX` statement from the emitted
SQL — while a fake that read only the object answered it with the index's
comment and let the whole unit suite pass at exit 0.

### Every key suffix has to survive the `.sql` surface too

The criterion above — a value the model records has to survive every surface the
model passes through — is not only about storage parameters. Ptah's own `.sql`
schema-file surface is one of those surfaces, and until this work it could not
read back a single index key suffix that Ptah's PostgreSQL renderer writes.

The renderer emits an operator class, its parameters, `DESC` and `NULLS
FIRST`/`LAST` as part of the key. The SQL frontend keeps each key list element
as one opaque string — which is fine — and the AST-to-IR converter then
classified anything that was not a bare identifier as an *expression*, so the
suffix came back glued to the column name and the next render wrapped the whole
thing in parentheses. Measured on PostgreSQL 17.10 against a database holding

```text
CREATE TABLE t (id integer PRIMARY KEY, code text, created_at timestamptz,
                score integer, tsv tsvector);
CREATE INDEX i_opclass  ON t (code text_pattern_ops);
CREATE INDEX i_desc     ON t (created_at DESC NULLS LAST);
CREATE INDEX i_nullsfst ON t (score NULLS FIRST);
CREATE INDEX i_siglen   ON t USING gist (tsv tsvector_ops (siglen = 64));
```

with `ptah-compat schema inspect --format '{{ sql . }}'` writing the plan that
creates the schema to a document
and `ptah-compat schema diff --from <that database> --to file://<that document>`
reading it back, the diff of a schema against its own description planned:

```text
DROP INDEX IF EXISTS "i_desc";
CREATE INDEX IF NOT EXISTS "i_desc" ON "t" (("created_at" DESC NULLS LAST));
DROP INDEX IF EXISTS "i_nullsfst";
CREATE INDEX IF NOT EXISTS "i_nullsfst" ON "t" (("score" NULLS FIRST));
DROP INDEX IF EXISTS "i_opclass";
CREATE INDEX IF NOT EXISTS "i_opclass" ON "t" (("code" text_pattern_ops));
DROP INDEX IF EXISTS "i_siglen";
CREATE INDEX IF NOT EXISTS "i_siglen" ON "t" USING gist (("tsv" tsvector_ops(siglen=64)));
```

Every one of those CREATEs is refused by PostgreSQL — `syntax error at or near
"tsvector_ops"`, psql exit 3 — and the DROP ahead of it is not. Replayed, the
index is gone and nothing replaces it, which is strictly worse than the silent
losses the rest of this section is about.

Three of the four predate #1242: only the parameterised class is new, and only
because the reader had nothing to write there before. The fix is one class
rather than four instances — the converter now reads a key list element as
`{ column | ( expression ) } [ opclass [ ( param = value, … ) ] ] [ ASC | DESC ]
[ NULLS { FIRST | LAST } ]`, and it also stops dropping the NULLS ordering of a
key handed to it already structured. A parameter list is re-spelled the way the
catalog reports it, `name(a=1, b=2)`, because that is the spelling it is
compared against; `siglen='64'` and `siglen=64` are one parameter.

The converter reads each key independently when one key has a suffix. MySQL
and MariaDB use the same typed key parts for standalone and table indexes,
including prefix lengths and directions. The operator class syntax belongs to
PostgreSQL and compatible targets.

On PostgreSQL and YugabyteDB the element also takes a `COLLATE` before the
operator class, and either name may carry its schema:
`name COLLATE "C" extensions.gin_trgm_ops`. The text `pg_get_indexdef` prints is
read by the same code, so a file and a catalog give one key.

### The index comment

An index's own comment is a member of the same family, read from
`obj_description` of the **index** relation. Measured on PostgreSQL 17.10:

```text
CREATE INDEX i ON t (name);
COMMENT ON INDEX i IS 'keep me';

Atlas CE v1.3.0:  CREATE INDEX "i" ON "t" ("name");
                  COMMENT ON INDEX "i" IS 'keep me';
                  index "i" { columns = [column.name]  comment = "keep me" }
Ptah, before:     CREATE INDEX IF NOT EXISTS "i" ON "t" ("name");
                  index "i" { type = "btree"  columns = [column.name] }
```

CE was **ahead** here, so this was a parity gap and not a shared one: replaying
Ptah's output exited 0, and CE re-diffing the replay against the source still
reported `COMMENT ON INDEX "i" IS 'keep me';` as missing. Ptah now reads it,
writes `comment = "keep me"` into the index block, and emits `COMMENT ON INDEX`
as its own statement — PostgreSQL's `CREATE INDEX` has no `COMMENT` clause,
unlike MySQL's index definition, so an index comment cannot ride along with the
create.

The fixture that pins it puts a *different* comment on the table, because the
index row joins both relations and `obj_description(t.oid, 'pg_class')` is the
same function on the same catalog reaching the wrong object.

The comment reaches the HCL surface, the `.sql` surface and the live target: a
`.sql` document written by `schema inspect` carries `COMMENT ON INDEX`, and the
SQL reader attaches it to its index.

A comment *change* on an index that already exists is one `COMMENT ON INDEX`,
as CE plans it. The comparison compares the comment of an index both sides hold
and the plan keeps, on a target that stores the comment apart from the index
(`index_comments`): PostgreSQL, CockroachDB and YugabyteDB. An index the plan
creates writes its comment after the `CREATE INDEX`, and one it drops takes the
comment with it, so neither needs the statement. Measured on PostgreSQL 18.6,
CockroachDB v26.3.2 and YugabyteDB 2026.1.2: `'first'` -> `'second'` -> none
plans one `COMMENT ON INDEX` each, and the diff after each apply is in sync.

The MySQL family is the other case. There the comment is part of the index
definition, kept in `STATISTICS.INDEX_COMMENT`, and no statement changes it in
place, so the comparator compares it and a change rebuilds the index. Ptah
writes the rebuild as one statement, `ALTER TABLE t DROP INDEX k, ADD INDEX k
(...) COMMENT '...'`. CE writes the drop and the add as two statements,
and MySQL 8.4.11 refuses the drop alone on an index a foreign key needs with
`ERROR 1553`, so we are stricter here, deliberately.

Table and column comments take the same shape on PostgreSQL. `COMMENT ON TABLE`
and `COMMENT ON COLUMN` are statements of their own, written after the statement
that creates the table or adds the column, and a changed comment is one `COMMENT
ON` statement. A column the plan adds carries its comment in the same migration,
a stored generated column included, and a generated column whose expression
changes keeps the comment that changes with it. Measured on PostgreSQL 18: the
diff after the apply is in sync, and `col_description` reads back each comment
(`integration/column_comment_convergence_e2e_test.go`).

In the up files of `ptah-compat migrate diff`, and in the plans `ptah-compat
schema diff` and `schema apply` print and run, the comments follow the table's
other statements, as CE writes them:

- On a table the plan changes they follow its one `ALTER TABLE` and its new
  indexes: the table's own comment first, then its columns' in the order the
  table holds them, then the comments of the indexes the table keeps, then those
  of its new indexes, each group by index name.
- On a table the plan creates they follow its `CREATE TABLE` and its indexes: the
  table's own comment first, then its columns' in the order the table holds them,
  then its indexes' in the order the plan creates them.

Measured against CE v1.3.0 on PostgreSQL 18, two plans are byte for byte the same
(`integration/atlas_migrate_diff_catalog_shape_e2e_test.go`). One is a new table
with comments on itself, a column and two indexes. The other is a changed table
that gains a commented column and three indexes, two of them commented, while its
own comment, a column's comment and the comments of two indexes it keeps change,
beside a second changed table with a new commented index.

A column comment between two of a changed table's column changes would split the
`ALTER TABLE` in two.

An index of a new table that has to wait for a view or a routine the plan creates
comes after that statement, and the table's comments follow the index there. CE
writes neither a view nor a routine, so this order has no reference.

Other files keep each comment right after the statement it describes, so a new
table's comments follow its `CREATE TABLE` and an index's follow its `CREATE
INDEX`. That holds for a `ptah-compat migrate diff` down file that recreates a
table the up file drops, for the plan file `ptah-compat schema plan` writes, and for
the native `ptah` files. CE writes the recreated table of a down file with
its indexes first and its comments after them.

### Attributes of the same family that are still dropped

None of these is closed. The reasons differ and are recorded per row, because
"CE drops it too" and "no surface below the model can carry it" are not the
same statement.

| Attribute | Read from | Atlas CE v1.3.0 | Ptah | Why it is still open |
| --- | --- | --- | --- | --- |
| Per-key collation, `(name COLLATE "C")`, in HCL | `pg_index.indcollation` | Dropped | Kept, in the text of `expr` | Better than parity. CE inspects the fixture as a bare `columns = [column.name]`. Ptah has no attribute for it either, and writes the text of the key. See below |
| Index storage parameters other than `pages_per_range`, in HCL | `pg_class.reloptions` | Dropped | Named in a warning and left out | Not a parity gap. Same reason: no HCL slot. See above |

A key with a collation is `expr = "\"name\" COLLATE \"C\""` in HCL. Ptah reads the
text back as the column under that collation, and so does PostgreSQL in
`CREATE INDEX ... ((name COLLATE "C"))`. A key written with `column` says nothing
about a collation, so applying the document leaves the index as it is.

`pg_index` has four per-key vectors — `indkey`, `indclass`, `indoption` and
`indcollation` — and the reader asks for all of them. SQL output writes every
one. A key's collation is compared as a column's is: a name without a schema
matches a collation of that name in any schema, and a key that names the
collation its column has anyway is the key that names none. The index comment is
not one of the four: it is a relation-level attribute like `reloptions`.

### The Go annotation surface cannot spell a storage parameter

`//ptah:schema:index` parses `name`,
`fields`/`columns`, `table`, `unique`, `comment`, `type`, `where`/`condition`,
`ops`, `include`, `nulls_distinct` and provider-owned platform properties, such
as a ClickHouse data-skipping index's granularity, but no storage parameters.

A comparison leaves a live parameter such as `fillfactor` alone, as it does for
HCL. `pages_per_range` is the exception, because the comparison holds every
source to the parameter HCL has an attribute for. Against a database holding
`CREATE INDEX i ON t USING brin (ts) WITH (pages_per_range = 32)`, a model
declaring `//ptah:schema:index name="i" fields="ts" type="BRIN"` plans:

```text
DROP INDEX "i";
CREATE INDEX "i" ON "t" USING BRIN ("ts");
```

which drops the parameter.

`ptah introspect` therefore refuses an index with `pages_per_range`, rather than
writing a declaration that would drop it when applied. It writes an index with
another parameter, a collation of a key, or a YugabyteDB key that says `HASH` or
`ASC`, and names what it leaves out in a note. The options of a YDB full-text or local index are
the exception: the YDB provider adds attributes for them to the directive.

`include` is outside this loss class: a model can
declare `include="b"`, and PostgreSQL, YugabyteDB, CockroachDB and SQL Server
preserve it as an `INCLUDE` clause, the Spanner provider writes it as an
`INCLUDE` clause too, and YDB writes it as `COVER`. Validation refuses the other dialects rather than dropping
the payload. It also limits methods to default/`BTREE`/`GIST` on PostgreSQL
12–13, adds `SPGIST` on PostgreSQL 14 and newer, and accepts default/`LSM` on
YugabyteDB. YugabyteDB's documented `BTREE` alias renders identically to its
default LSM. CockroachDB and SQL Server accept the default and `BTREE`. Closing the remaining class means adding a storage-parameter
attribute to the annotation surface, which is not attempted here.

### The access-method loss was not silent in general

An earlier version of this table said the access-method loss "replays at exit 0
and leaves a btree index". That is fixture-dependent and false in general. It
holds only when the indexed column's type has a default btree operator class.

Measured, a `gist` index on a `point` column:

```text
emitted:  CREATE INDEX IF NOT EXISTS "i_gist" ON "t" ("p");
replay:   psql exits 3
          ERROR: data type point has no default operator class for access method "btree"
```

The `int4range` fixture the original claim was generalized from does have a
btree operator class, so there the same loss degraded quietly. The loss is loud
for `point`, `box`, `tsvector` and every other type with no btree class, and
quiet otherwise. A green replay never proved the access method survived; it only
proved the column type tolerated losing it.

### Domains are where Atlas CE is wrong in the opposite direction

CE keeps the column's declared type but never emits the `CREATE DOMAIN`, so its
own `schema diff` output fails to replay with
`ERROR: type "positive_int" does not exist` — measured, psql exit 3. Ptah emits
both the `CREATE DOMAIN` and the domain-typed column, so closing this gap meant
keeping both halves rather than matching CE. Ptah's output replays at psql exit
0 where CE's does not. The same divergence reaches `schema apply`: applying this
source database to an empty target, CE exits 1 with
`create "t" table: pq: type "positive" does not exist` and Ptah exits 0 with the
domain created first.

### A domain column has to survive the comparator too, and the JSON surface

Rendering a domain and reconciling one are separate claims, the same way they
are for indexes below. Reading the domain fixed what `schema inspect` writes as
HCL and left two other surfaces on the base type. Measured on PostgreSQL 17.10
against one database holding `CREATE DOMAIN positive AS integer CHECK (VALUE >
0)` and a column of it:

| Surface | Atlas CE v1.3.0 | Ptah before | Ptah now |
| --- | --- | --- | --- |
| `schema inspect`, HCL | `type = sql("positive")` | `type = sql("positive")` | `type = sql("positive")` |
| `schema inspect --format '{{ json . }}'` | `"type":"positive"` | `"type":"integer"` | `"type":"positive"` |
| `schema inspect --format '{{ json . }}'`, domain off the search path | `"type":"doms.positive"` | `"type":"integer"` | `"type":"doms.positive"` |
| `schema diff --from X --to X`, one database against itself | Schemas are synced | `ALTER TABLE "t" ALTER COLUMN "qty" TYPE positive;` | Schemas are synced |
| `schema apply` run twice against the same target | — | plans and executes the same `ALTER` on every run, exit 0 each time | second run reports the schema synced |

The diff row is the one that made the rendered domain worth nothing: the desired
side answered `positive` and the database side answered `integer`, so a database
was never in sync with itself and `schema apply` executed an `ALTER COLUMN` on
every run while reporting success.

Two details decided whether any of this was visible:

- **The name of the domain.** The type comparison folded a spelling into a
  category by substring, so any domain whose name contains `int` — the issue's
  own `positive_int` fixture — compared equal to `integer` by accident and the
  churn did not appear. A domain is compared as the identifier it is instead,
  which is the subject of *A domain column is reconciled by identity* below.
- **The array column next to it.** An array column and a domain column both make
  the reader ask the server for its own spelling of the type, and the two want
  opposite answers on the JSON surface: CE prints the bare category `ARRAY` for
  an array and the domain name for a domain. The read carries which one it was,
  rather than letting each consumer guess from which field happens to be empty.

A domain column that also draws from an owned sequence is not a `SERIAL`
column. PostgreSQL's `SERIAL` shorthand only ever builds a column of an integer
type, so writing such a column back as `SERIAL` rebuilds it without the domain.
The domain wins, the sequence default is written out beside it instead of being
folded into the shorthand, and the sequence itself is reported rather than
treated as the column's implicit backing sequence — without it the emitted DDL
names a sequence nothing creates, which is measured as psql exit 3.

### A domain over a user-defined base type is a different catalog shape

`CREATE DOMAIN positive AS integer` and `CREATE DOMAIN d_enum AS color` do not
read back the same way, and the difference decides which code answers the
question "what type is this column declared as". Measured on PostgreSQL 17.10:

| Column | `data_type` | `udt_name` | `domain_name` | `format_type` |
| --- | --- | --- | --- | --- |
| `qty positive`, `positive AS integer` | `integer` | `int4` | `positive` | `positive` |
| `c d_enum`, `d_enum AS color` | `USER-DEFINED` | `color` | `d_enum` | `d_enum` |
| `plain color`, no domain | `USER-DEFINED` | `color` | *(null)* | *(not read)* |

For a domain over a built-in base type `data_type` is the base type, so a
consumer that falls through to `format_type` reaches the domain by accident. For
a domain over a user-defined base type — an enum, a composite or a range —
`data_type` is the bare category `USER-DEFINED` and `udt_name` names the BASE
type, identically to the plain column on the last row. A consumer that answers
from `udt_name` there flattens `c` to `color` and drops the domain's `CHECK`
with it, and only `domain_name` separates row two from row three.

The split is not a synthetic one. Two domains arrive with PostgreSQL's own
contrib modules and land on opposite sides of it: `lo`, from the `lo` module, is
a domain over the built-in `oid`, and `earth`, from `earthdistance`, is a domain
over `cube`, a base type the `cube` module supplies. Measured on PostgreSQL
17.10 against one table holding a column of each, with a plain `cube` column
beside them as the control:

| Column | Atlas CE v1.3.0 | Answering from `udt_name` | Ptah |
| --- | --- | --- | --- |
| `l lo` | `type = sql("lo")` | `type = sql("lo")` | `type = sql("lo")` |
| `w earth` | `type = sql("earth")` | `type = sql("cube")` | `type = sql("earth")` |
| `cu cube`, no domain | `type = sql("cube")` | `type = sql("cube")` | `type = sql("cube")` |

The middle column is this same code with the `domain_name` gate taken back out,
and it is the reason the gate is not optional: two domains a user never wrote
disagree with each other about whether a domain survives introspection, decided
by nothing but whether the base type happens to be built-in.

Measured with `ptah-compat` against one database holding rows two and three, and
against the composite and range shapes beside them:

| Probe | Atlas CE v1.3.0 | Ptah |
| --- | --- | --- |
| `schema diff --from X --to X`, one database against itself | Schemas are synced | Schemas are synced |
| `schema apply` of a byte-identical twin | — | Schema is synced, no changes to be made |
| `schema inspect --format '{{ json . }}'` | `"type":"d_enum"` | `"type":"d_enum"` |
| `schema inspect`, HCL | `type = sql("d_enum")` | `type = sql("d_enum")` |
| `schema inspect`, HCL, plain enum column beside it | `type = enum.color` | `type = enum.color` |
| `schema diff` from empty, replayed with psql, then compared to the source by CE | — | psql exit 0, Schemas are synced |

The last row is the round trip, and CE is the neutral observer in it: Ptah emits
`CREATE TYPE`, `CREATE DOMAIN` and a `d_enum` column, the replay runs at psql
exit 0, and CE then reports the replayed database in sync with the one it was
described from. A description that spells the column `color` replays at exit 0
too and CE reports `ALTER TABLE "t" ALTER COLUMN "c" TYPE d_enum;` — the replay
lost the domain and the exit code did not say so.

That row carries a second claim, and it is the emitted script's ORDER. Naming a
domain in a column is worth nothing if the statement that creates the domain
runs before the statement that creates its base type, and PostgreSQL has no
forward declaration for a type. The emitter ran kind by kind — every domain,
then every range, then every composite — so a database holding
`CREATE DOMAIN d_comp AS addr` was described as `CREATE DOMAIN "d_comp" AS addr;`
four statements ahead of `CREATE TYPE "addr" AS ("street" text, "city" text);`
and the replay stopped where it had to. Measured on PostgreSQL 17.10 with the
enum, composite and range shapes in one database:

| Emitted script | `psql -v ON_ERROR_STOP=1` | CE compares the replay to the source |
| --- | --- | --- |
| every domain first | `ERROR: type "addr" does not exist`, exit 3 | not reached |
| dependency ordered | exit 0 | Schemas are synced |

No fixed order of kinds fixes this, because the three kinds share one namespace
and name each other in both directions: `CREATE DOMAIN d_comp AS addr` needs the
composite first and `CREATE TYPE addr AS (f d_int)` needs the domain first.
Domains, composites and ranges are ordered against each other by what their
definitions name. Enums stay ahead of all three: an enum names no other
user-defined type, so it has nothing to wait for.

The drops a modification emits are ordered by a different graph, and reversing
the creation order is not a substitute for it. A `DROP` executes against the
database as it stands, so only the references that database holds now can block
it. Measured on PostgreSQL 17.10, one database holding
`CREATE TYPE cc AS (f integer)` and `CREATE DOMAIN dd AS cc`, reconciled against
a target of `CREATE DOMAIN dd AS integer` and `CREATE TYPE cc AS (f dd)`:

| Drops ordered by | Emitted order | `schema apply --auto-approve` |
| --- | --- | --- |
| the target definitions | `DROP TYPE cc`, `DROP DOMAIN dd` | exit 1, `cannot drop type cc because other objects depend on it` / `DETAIL: type dd depends on type cc` (SQLSTATE 2BP01) |
| the current definitions | `DROP DOMAIN dd`, `DROP TYPE cc` | exit 0 |

The same root cause shows without a flip in it. A database holding
`CREATE DOMAIN qty AS integer CHECK (VALUE > 0)` and
`CREATE TYPE meas AS (q qty, label text)`, reconciled against a target that
widens `qty` to bigint and gives `meas` a plain bigint field, has no edge at all
on the target side: `DROP DOMAIN "qty"` came out first and the server answered
`column q of composite type meas depends on type qty`. The current side still
has the edge, and dropping `meas` first exits 0.

### Reading an attribute and reconciling it are different claims

The table above records what introspection preserves. It does not say what
`schema diff` does with an index that already exists, and until
[#1272](https://github.com/stokaro/ptah/issues/1272) the answer was: nothing.
The PostgreSQL branch of the index comparator compared the partial predicate
and `NULLS DISTINCT` and returned before reaching anything else, so every
attribute the reader had learned to preserve was discarded at reconciliation
time. Each pair below reported
`Schemas are synced, no changes to be made.` while Atlas CE v1.3.0
binary planned `DROP INDEX` + `CREATE INDEX`. Measured on PostgreSQL 17.10 by
loading each side into its own database and diffing one against the other.

| Current index | Desired index | Now planned |
| --- | --- | --- |
| `USING btree (value)` | `USING hash (value)` | Rebuild |
| `USING gin (tsv)` | `USING gist (tsv)` | Rebuild |
| `(value)` | `(value text_pattern_ops)`, and the reverse | Rebuild |
| `(value NULLS FIRST)` | `(value DESC)` | Rebuild |
| `(value)` | `(value NULLS FIRST)` | Rebuild |
| `(value DESC)` | `(value DESC NULLS LAST)` | Rebuild |
| `(a) INCLUDE (b)` | `(a) INCLUDE (c)`, added, removed, reordered | Rebuild |
| `(a)` | `(lower(a))`, and the reverse | Rebuild |
| `(lower(a))` | `(upper(a))` | Rebuild |
| `(value)` | `UNIQUE (value)` | Rebuild |
| `(a)` | `(b)` | Rebuild |
| `USING gist (tsv tsvector_ops(siglen=64))` | `... (siglen=32)` | Rebuild |
| `USING brin (ts) WITH (pages_per_range = 32)` | `... = 8`, added, removed | Rebuild |

PostgreSQL cannot alter any of these in place, so the transition is a rebuild
rather than an `ALTER INDEX`. Every plan above was executed against the current
database with `psql -v ON_ERROR_STOP=1` at exit 0, and both Ptah and the pinned
binary reported the databases synced afterwards.

Equivalent spellings still compare equal, so nothing is rebuilt for the sake of
it: `btree` and `BTREE`; an omitted access method and `USING btree`; `ASC` and
`ASC NULLS LAST`; `DESC` and `DESC NULLS FIRST`; an index-level `ops` and the
same class written on each key.

Two consequences worth naming:

- The HCL surface now reads and writes `nulls_first` / `nulls_last` on an
  `index` `on` block. These are the attribute names Atlas CE's own
  `schema inspect` emits. `ptah-compat` previously dropped them under its
  unknown-attribute tolerance, so a file CE produced reached Ptah with the
  ordering gone; the native parser refused the file outright.
- An operator class is compared as written, case-insensitively. Ptah does not
  resolve a column type's *default* operator class, so a hand-written source
  that spells the default out — `ops = text_ops` on a `text` column — plans a
  rebuild on every run where CE reports the schemas synced. The catalog reports
  only non-default classes, so neither binary's `schema inspect` produces that
  input and no round trip reaches it. Omit a default class, which is how both
  binaries write one.

MySQL and MariaDB now compare uniqueness and the key columns, and nothing else.
That branch was added with the ownership rule below, which is what made a
database unique index reachable by the comparison at all; see
[#1245](https://github.com/stokaro/ptah/issues/1245) for what it deliberately
leaves out and why. SQLite, ClickHouse, CockroachDB and YugabyteDB keep
the comparison they had, because what makes two indexes the same index is a
per-dialect question and those dialects were not measured.

A key those two engines compare has to be read whole first, and one is read one
part at a time for that reason. `information_schema.STATISTICS` describes a key
as one row per part; joining the names in SQL and splitting them again in Go
lost a key two ways, both of which a schema is free to hit:

| Fixture on MySQL 9.7.1 | Read as | Applying a database's own `schema inspect` output |
| --- | --- | --- |
| `` KEY idx_weird (`a,b`) `` | two columns, `a` and `b` | exit 1, `Error 1072 (42000): Key column 'a' doesn't exist in table` |
| a 16-part key of 64-character names, 1039 bytes past `group_concat_max_len` | the last name cut at 1024 bytes | exit 1, same error naming the truncated column |
| `KEY idx_expr ((b + 1))` | nothing — the read failed | exit 1, `converting NULL to string is unsupported` |

Atlas CE v1.3.0 reported all three synced, and so does Ptah
now. A comma is a legal character in a MySQL identifier and
`group_concat_max_len` defaults to 1024 bytes on MySQL 9.7 (1048576 on MariaDB
11.8, which is why only the comma reaches it there). A functional key part has a
`NULL` `COLUMN_NAME` and an `EXPRESSION` column MariaDB does not have, so the
reader still cannot name it — it now reports the part as one it could not read
instead of failing, and the key-column comparison reads what was read rather than
treating it as the whole key, which would plan a rebuild of a key that never
changed on every run.

A partly-read key is compared as far as it was read. `KEY idx_mixed (b, (b + 1))`
arrives as the one named column `b` plus the record of a part that could not be
named, so a desired `idx_mixed (c, (c + 1))` is a different key by the only part
either side can name, and the difference is reported. Proof runs one way only: a
desired `idx_mixed (b, (c + 1))` names the same column and differs solely in the
expression, and that pair is still reported synced. Closing it means reading
`information_schema.STATISTICS.EXPRESSION`, which MariaDB does not have, so
comparing a MySQL expression key remains unsupported — as does rebuilding one,
because the down direction would recreate the key without its expression.

### A unique constraint and its index are one object, and the schema says which

PostgreSQL, MySQL and MariaDB enforce a `UNIQUE` constraint with an index of the
constraint's own name on the constraint's own table. Introspection reports that
one object twice — once in the index catalog, once in the constraint catalog —
and MySQL and MariaDB do not even have a separate notion to report:
`ADD CONSTRAINT c UNIQUE (a)` and `CREATE UNIQUE INDEX c ON t (a)` leave the
identical catalog row, which is why `schema inspect` writes MySQL uniqueness
back out as `index { unique = true }` on both binaries and never as a
constraint.

The other two engines Ptah supports do not share the name, so nothing brings the
two representations into collision there. SQL Server keeps a `UNIQUE` constraint
and a unique index as separate objects. SQLite backs one with an index it names
itself: `CREATE TABLE t (a TEXT, CONSTRAINT uq_t_a UNIQUE(a))` leaves
`sqlite_master` holding `sqlite_autoindex_t_1`, and no statement can name that
object or the constraint that owns it.

The two representations used to be compared in two pools, and the database index
was filtered out of its pool unconditionally. The desired side is never
filtered, so a desired state that spells the object as an index had nothing to
match: index comparison reported it **added** and constraint comparison, finding
no `UNIQUE` constraint on the desired side, reported the same name **removed**,
in the same plan. Measured by replaying a database's own `schema inspect` output
against the database it came from, where Atlas CE v1.3.0
reported the schema synced:

| Target | Fixture | Ptah before | Result of applying it |
| --- | --- | --- | --- |
| MySQL 9.7.1 | `UNIQUE KEY uq_users_email (email)` | `CREATE UNIQUE INDEX` + `DROP INDEX` | exit 1, `Error 1061 (42000): Duplicate key name` |
| MySQL 9.7.1 | `UNIQUE KEY uk_users_email (email)` | `CREATE UNIQUE INDEX` + `DROP INDEX` | exit 1, same error |
| MariaDB 11.8.8 | `UNIQUE KEY uq_users_email (email)` | `CREATE UNIQUE INDEX` + `DROP INDEX IF EXISTS` | exit 1, same error |
| PostgreSQL 17.10 | `CONSTRAINT uq_users_email UNIQUE (email)` against a desired `index { unique = true }` | `CREATE UNIQUE INDEX IF NOT EXISTS` + `DROP CONSTRAINT IF EXISTS` | **exit 0**, and the table left with no unique index at all |

The spurious pair rode along with real work. Adding one column to the MySQL
table above planned `ADD COLUMN`, then the same `CREATE UNIQUE INDEX` and
`DROP INDEX`; the apply added the column, failed on the create, and exited 1
with the migration half applied.

The PostgreSQL row is the one to read twice. The `IF NOT EXISTS` guard skipped
the create, the drop took the constraint and its index with it, and the command
reported success while deleting the uniqueness the desired state asked for.

Ownership now follows the desired state's spelling. An identity the desired
state declares as an index reaches index comparison, whichever filter would
otherwise have claimed it, and constraint comparison leaves that object alone; a
desired state that spells uniqueness as a constraint, or does not mention the
object at all, is unchanged — the constraint pool still owns it, and an
undeclared unique key is still reported removed. The rule never drops an object
the desired state did not ask to change: an identity only survives the filters
when the desired state names it, and a named identity is either matched, or
replaced by the definition the desired state gives it — an addition paired with
the drop of what it replaces, never a drop on its own.

Two objects that merely share a name stay two: index identity carries the owning
table, and a desired plain `index "uq_users_email"` against a database
`UNIQUE KEY uq_users_email` is reported as a replacement rather than being
collapsed into agreement.

**The drop half of that replacement is spelled per engine, because the object
is.** On MySQL and MariaDB the unique key and its constraint are one catalog row
and `DROP INDEX` removes it. On PostgreSQL the constraint is an object of its
own that owns the index, and the server refuses the index spelling. Both cells
below are the pinned binary's own plan, matched by Ptah:

| Target | Database | Desired | Plan |
| --- | --- | --- | --- |
| MySQL 9.7.1 | `UNIQUE KEY uq_users_email (email)` | `index "uq_users_email"` | `ALTER TABLE users DROP INDEX uq_users_email` then `ADD INDEX` |
| PostgreSQL 17.10 | `CONSTRAINT uq_users_email UNIQUE (email)` | `index "uq_users_email"` | `ALTER TABLE "users" DROP CONSTRAINT "uq_users_email"` then `CREATE INDEX` |

Dropping the PostgreSQL one as an index answers `cannot drop index
uq_users_email because constraint uq_users_email on table users requires it
(SQLSTATE 2BP01)`. The comparator therefore records **what the object is** — a
UNIQUE constraint's — for every engine that reports it under the constraint's
name, and each planner spells its own statement: the PostgreSQL-family planner
drops the constraint, the MySQL and MariaDB planner keeps `DROP INDEX` and their
plans are unchanged. SQL Server never reaches the rule, and SQLite names the
backing index itself, so neither records anything.

**The rollback restores a constraint, on every engine.** What the up direction
dropped was a UNIQUE constraint, so `ALTER TABLE … ADD CONSTRAINT … UNIQUE` is
what puts it back — on MySQL and MariaDB that lands the same catalog row
`CREATE UNIQUE INDEX` would, and on PostgreSQL nothing else restores the
`pg_constraint` row.

Reversing the removal into an index addition instead restored the wrong object
where it worked at all. Three facts govern the down direction:

- The down target is the introspected schema, which omits a constraint-backed
  index because the index is the constraint's. The index addition therefore had
  nothing to resolve, and generation failed outright with `invalid schema diff:
  added index users.uq_users_email at position 0 is missing or ambiguous in the
  target schema` — measured live on PostgreSQL 17.10 and MySQL 9.7.1, where no
  migration could be produced at all.
- Where it did resolve, it would rebuild a plain unique index in place of the
  constraint, leaving a catalog the migration never started from.
- `ADD CONSTRAINT … UNIQUE` builds an index of the constraint's name, so the
  plain index the up direction created is dropped first. Otherwise PostgreSQL
  answers `relation "uq_users_email" already exists` (SQLSTATE 42P07) and MySQL
  `Error 1061 (42000): Duplicate key name 'uq_users_email'`.

Applied end to end against a live `CONSTRAINT uq_users_email UNIQUE (email)`, the
up leaves a plain index and no constraint row, the down restores both, and a
second comparison against the post-up database reports synced:

| Target | up | catalog after up | down | catalog after down |
| --- | --- | --- | --- | --- |
| PostgreSQL 17.10 | exit 0 | `uq_users_email` a plain index, no `pg_constraint` row | exit 0 | `UNIQUE (email)` and its unique index, as before the up |
| MySQL 9.7.1 | exit 0 | `NON_UNIQUE=1`, no `TABLE_CONSTRAINTS` row | exit 0 | `NON_UNIQUE=0` and the `UNIQUE` row, as before the up |

**Losing the uniqueness is a destructive change, whichever statement says so.**
Replacing a unique key with a plain index deletes a data guarantee, and it was
classified only as `indexes_removed` — a warning, which passed
`--check-destructive` and every drift threshold keyed on destructive findings, on
all three engines. The diff now reports it as `unique_protections_removed`, and
on MySQL and MariaDB — where the removal is spelled `DROP INDEX`, exactly like
dropping an access path — the statement itself is classified destructive.

## An Omitted Attribute Is Not A Removal Request

A declaration that leaves an attribute out is not read as asking for the
attribute to be removed. That is the comparator's rule for every attribute a
declaration may omit, and it is chosen rather than incidental: inverting it
would make adopting Ptah over an existing database drop things nobody named.
The rule is applied to domains and ranges in `feature/pgtype/typecompare`.

The rule has a cost, and where it is still paid is worth stating rather than
leaving to be discovered. For an attribute the model carries as a bare string,
an empty value is indistinguishable from an absent one — so there is no
spelling that removes it, not merely no removal by omission.

A range's attributes are no longer in that position: the declaration records
which of them it wrote empty, so `subtype_diff = ""` says the range has none
while omitting the attribute still says nothing about it. A domain's `check` and
`default` are still only removable out of band.

| Object | Attribute | Removable through a declaration |
| --- | --- | --- |
| `range` | `canonical` | Yes, by writing it empty |
| `range` | `collation` | Yes, by writing it empty |
| `range` | `subtype_diff` | Yes, by writing it empty |
| `range` | `subtype_opclass` | Yes, by writing it empty |
| `domain` | `check` | No |
| `domain` | `default` | No |

Measured on PostgreSQL 18.6. A range type created with `SUBTYPE_DIFF = f8diff`,
described, and applied back with the `subtype_diff` line **deleted** answers
`Schema is synced, no changes to be made.` while `pg_range.rngsubdiff` still
holds the function — which is the adoption rule working, not a defect. Applied
back with `subtype_diff = ""` it plans the type's replacement, and the recreated
type has no function. A domain created with `CHECK (VALUE > 0)` and applied back
without its `check` line answers the first way and has no second spelling yet.

Changing an attribute has always planned normally — `subtype_diff = "f8diff2"`
against the same database plans the type's replacement — so it was removal alone
that had no spelling.

Why the empty spelling and not the omission: PostgreSQL has no
`ALTER TYPE … AS RANGE`, so removing a range attribute is planned as `DROP TYPE`
plus `CREATE TYPE`. That drop is non-`CASCADE` — it errors while the type is in
use and rebuilds the type without the function when it is not — which is why
reading an omitted attribute as a removal would be the wrong default for anyone
pointing Ptah at a database somebody else built.

A domain's expressions are resolved through the server before they are compared
and a `CHECK` is removed by name with `ALTER DOMAIN … DROP CONSTRAINT`, so that
half is a different path; removing one is still done out of band, and
[`stokaro/ptah#2223`](https://github.com/stokaro/ptah/issues/2223) carries it.

## SQLite: A Primary Key Is Not A NOT NULL

Ptah applied "a primary key column is NOT NULL" as if it were a rule of SQL. It
is a rule of most engines. In SQLite it is a rule of the **table**, and on the
ordinary rowid table it does not hold: `id INTEGER PRIMARY KEY` is an alias for
the rowid, `pragma table_info.notnull` reports 0, an explicit
`INSERT INTO t (id) VALUES (NULL)` is accepted, and a rowid is assigned for it.
Ptah folded the two together in six places — the AST node, the HCL reader, the
HCL writer, the SQL-DDL parser's shared node, the comparator, and the SQLite
renderer — so the assumption survived being fixed anywhere less than all of
them.

Two divergences followed, both at exit 0, measured on 2026-08-08 against the pinned
Atlas CE v1.3.0 with each binary in its own directory
([`stokaro/ptah#1235`](https://github.com/stokaro/ptah/issues/1235), findings
5.1 and 6.3):

| Command | Before | Atlas CE v1.3.0 |
| --- | --- | --- |
| `schema apply --to file://users.hcl --auto-approve`, key column `null = false` | wrote `"id" integer PRIMARY KEY`, dropping the declared NOT NULL. Asked whether that database matched the file it came from, the pinned binary planned a **full table rebuild** | wrote `` `id` integer NOT NULL ``, and answered `Schemas are synced, no changes to be made.` |
| `schema inspect --format '{{ json . }}'` over `id INTEGER PRIMARY KEY` | `"null"` omitted, meaning NOT NULL — the only column in the fixture whose flag the two binaries disagreed about | `"null": true` |

Both directions are now the source's answer on a rowid table, and both are
pinned: a declared NOT NULL survives onto the key column, and a key column
declared `null = true` does not acquire one. (On a `STRICT` or `WITHOUT ROWID`
table SQLite itself supplies the NOT NULL, whatever the document said; see
[the table's shape decides](#the-tables-shape-decides-not-the-dialect) below.)
After the fix the pinned binary answers
`Schemas are synced, no changes to be made.` at exit 0 for either document
against the database `ptah-compat schema apply` built from it.

The dialects that do imply NOT NULL from PRIMARY KEY keep doing so, but the rule
moved rather than vanished: it now lives in each renderer and in the comparator,
where the dialect is known. Their CREATE TABLE renderers had always applied it
themselves. Their **MODIFY COLUMN** renderers had not — PostgreSQL and SQL
Server read the flag — so a first version of this change made any modification
of a single-column key column plan `ALTER COLUMN "id" DROP NOT NULL`, which
PostgreSQL refuses outright with `column "id" is in a primary key`
(SQLSTATE 42P16). Both renderers take the primary-key branch now, and every
dialect in `builtin.SupportedDialects()` is pinned in both directions by
`TestModifyColumn_KeyColumnNeverRendersNullable` and
`TestModifyColumn_OrdinaryColumnStillRendersNullable`.

What that cost each engine, measured rather than reasoned about:

| Dialect | How it was established | Result |
| --- | --- | --- |
| PostgreSQL 17.10 | live: `ptah-compat schema apply` from SQL and from HCL, `ptah schema apply` from Go annotations, and `ptah-compat migrate apply` over a key column widened `integer` → `bigint`, with the catalog read back afterwards | plan byte-identical to before the change; applies at exit 0 |
| MySQL 9.7.1 | live: the same Go-model fixture through `ptah schema compare` | rendered SQL byte-identical to before the change |
| SQL Server | inspection only — no live server was available here | guarded in `renderColumnForAlter`; pinned by a renderer test, not by an engine |
| ClickHouse | inspection only | unaffected: its type renderer already excluded a key column from `Nullable()` wrapping on both paths |
| CockroachDB, YugabyteDB | inspection only; they share the PostgreSQL renderer | inherit the PostgreSQL guard |

Two adjacent defects were found while measuring this and are **not** fixed here,
because both predate the change and reproduce identically without it:

- A composite PRIMARY KEY whose columns are not spelled NOT NULL in the source
  plans `ALTER COLUMN ... DROP NOT NULL` for each key column on PostgreSQL, and
  is refused the same way. Only a single-column key reaches the flag this
  section is about.
- MySQL plans `ALTER TABLE users MODIFY COLUMN id BIGINT PRIMARY KEY` for a key
  column type change, which MySQL rejects with `Multiple primary key defined`
  when the key already exists.

### The table's shape decides, not the dialect

"SQLite key columns are nullable" is the rowid table's answer, and reading it as
SQLite's answer is the same mistake in the other direction. A `STRICT` or
`WITHOUT ROWID` table does enforce NOT NULL on its key columns, and the catalog
reports them that way. Measured with `pragma table_info` on SQLite 3.51.0, and
confirmed against Atlas CE v1.3.0, which models the same
nullability for each shape when it reads the same DDL through a dev database:

| Table | `notnull` on the key column(s) | Atlas CE v1.3.0 `{{ json . }}` |
| --- | --- | --- |
| `id TEXT PRIMARY KEY` | 0 | `"null": true` |
| `id INTEGER PRIMARY KEY` | 0 | `"null": true` |
| `PRIMARY KEY (team, member)` | 0, 0 | `"null": true` |
| `id TEXT PRIMARY KEY` + `WITHOUT ROWID` | 1 | `"null": false` |
| `id INTEGER PRIMARY KEY` + `WITHOUT ROWID` | 1 | `"null": false` |
| `PRIMARY KEY (team, member)` + `WITHOUT ROWID` | 1, 1 | `"null": false` |
| `id TEXT PRIMARY KEY` + `STRICT` | 1 | `"null": false` |
| `id INT PRIMARY KEY` + `STRICT` | 1 | `"null": false` |
| `PRIMARY KEY (team, member)` + `STRICT` | 1, 1 | `"null": false` |
| `id INTEGER PRIMARY KEY` + `STRICT` | 0 | `"null": true` |

The last row is not an exception to the rule but an instance of it: a `STRICT`
table still has a rowid, `id INTEGER PRIMARY KEY` is still its alias, and only
that exact declared type is — `INT` in the same position reports 1. A blanket
"`STRICT` or `WITHOUT ROWID` implies NOT NULL" would be wrong there, and
measurably so: it turns `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT
NOT NULL) STRICT` back into a permanent rebuild, which is this section's own
defect wearing a `STRICT` table.

The rule lives in `internal/sqlitekey`, and the comparator and the HCL writer
ask it rather than the dialect. Before they did, measured on 2026-08-08 at exit
0 with each binary in its own directory:

| Command | Table | Before | After |
| --- | --- | --- | --- |
| `schema apply --to file://schema.sql --auto-approve`, run twice | `WITHOUT ROWID` | second run planned a full table rebuild, and so would every run after it | `Schema is synced, no changes to be made` |
| the same | `STRICT` | second run planned a full table rebuild | `Schema is synced, no changes to be made` |
| the same | rowid | `Schema is synced, no changes to be made` | unchanged |
| `migrate diff <name> --to file://schema.sql`, run twice | `WITHOUT ROWID` | wrote a second migration file containing that rebuild | `The migration directory is synced with the desired state, no changes to be made` |

The pinned binary answered `Schemas are synced, no changes to be made.` against
those databases throughout: the disagreement was Ptah's with itself, between the
database it had built and the model it built that database from.

The NOT NULL flag on the rowid alias itself is not compared. SQLite stores no
NULL in the alias with or without the flag, because an explicit NULL gets the
next rowid either way, so `id INTEGER PRIMARY KEY` and
`id integer NOT NULL PRIMARY KEY` are one table. The comparison takes the
catalog's flag for the alias instead of planning a rebuild between the two
spellings ([`stokaro/ptah#3685`](https://github.com/stokaro/ptah/issues/3685)).
The pinned binary plans that rebuild, as the first table in this section
records, and Ptah deliberately does not: the rebuild drops and copies the table
and changes nothing SQLite does. A key column that is not the alias, such as
`id TEXT PRIMARY KEY`, keeps a flag that means what it says, and changing it
still rebuilds the table.

### The uniqueness half

The same fold applied to uniqueness, and there it invented a constraint rather
than dropping one. `reconcileColumnUniqueness` marked a column UNIQUE from *any*
single-column unique index, including one an author had created by name, while
leaving that index in the schema. Rendering the result emitted both.

Measured on the same day, `schema inspect --format '{{ sql . }}'` over

```sql
CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT UNIQUE, b TEXT UNIQUE, c TEXT);
CREATE UNIQUE INDEX ux_t_c ON t(c);
```

replayed into a fresh database with **four** indexes where the source had three.
The extra one, `sqlite_autoindex_t_3`, was a phantom unique index on `c` backing
a constraint the author never wrote — a dump-and-restore that silently tightened
the schema. SQLite distinguishes the two cases itself: `pragma index_list`
reports `origin` `u` for the implicit index behind a declared UNIQUE constraint
and `c` for a standalone `CREATE UNIQUE INDEX`. Only the first is part of the
column's declaration, and only the first is folded now. A declared column
`UNIQUE` still round-trips through its own implicit index.

### A domain column is reconciled by identity

The same split applies to the domain row of the table above. Reading a column's
domain is one claim; comparing it is another, and the comparison must not go
through type normalization. Normalization matches by substring — anything
containing `int` is an integer and anything containing `text` is text — which
is right for type names and wrong for a name a schema author picked. Measured
on PostgreSQL 17.10, two domains over `integer` with ordinary names:

```sql
CREATE DOMAIN waypoint AS integer CHECK (VALUE > 0);
CREATE DOMAIN context  AS integer;
CREATE TABLE t (id serial PRIMARY KEY, a waypoint NOT NULL, b context NOT NULL);
```

against a desired `a bigint, b text`, `waypoint` matched `bigint` and `context`
matched `text`, so neither `ALTER COLUMN ... TYPE` was planned while the
`DROP DOMAIN ... CASCADE` both columns depend on stayed. `schema apply
--auto-approve` exited 0, printed `Schema apply completed successfully`, and
left the table with only its `id` column and the row's other two values gone
([#1138](https://github.com/stokaro/ptah/issues/1138)).

A domain column now agrees only with a desired type that names the same domain,
in `ptah-compat schema diff`, `ptah-compat schema apply` and native
`ptah schema compare` alike. `information_schema.columns.domain_name` is what
separates a domain from a plain column of the same base type, and it is read
for that reason: a domain over an array is reported with `data_type` `ARRAY`
exactly like a plain array column, and an array's spelling is a type that must
keep normalizing like one.

`domain_schema` is read beside it, because a domain's identity is both halves.
Measured on the same server, one database holding `public.status` and one
holding `other.status`, over a table with one row:

| | plan for the column | outcome of `schema apply --auto-approve` |
| --- | --- | --- |
| name alone | none; only `DROP DOMAIN IF EXISTS "status" CASCADE` | exit 0, `Schema apply completed successfully`, table left with `id` only |
| identity | `ALTER TABLE "t" ALTER COLUMN "s" TYPE other.status` ahead of the drop | the column and its row survive |

A desired type that names its schema is held to that schema exactly. One that
does not is resolved through the domain the desired schema declares by that
name; with nothing declaring it, the bare name decides on its own, since which
domain an unqualified reference reaches is a search-path question and Ptah does
not answer that for the server.

One case is still open and is stated rather than claimed closed: when the desired
schema declares the same bare name in two schemas, an unqualified reference to it
stays undecided, and a column that should move between those two domains is
reported only if one side spells its schema. Measured on PostgreSQL 17.10 with
`public.status` and `other.status` both declared and both schemas selected, a
column of `other.status` against a desired `public.status` reported
`Schemas are synced`. Nothing is dropped in that shape, so the cost is drift
rather than data loss. Deciding it needs the desired column to carry its domain's
schema instead of a type string.

The reverse pair was missed as well, and there the pinned binary was right where
Ptah was silent. A plain `integer` column against a desired schema that declares
`waypoint` and types the column with it:

| | plan |
| --- | --- |
| Atlas CE v1.3.0 | `ALTER TABLE "t" ALTER COLUMN "a" TYPE waypoint;` |
| Ptah, before | `Schemas are synced, no changes to be made.` |
| Ptah, now | the same `ALTER`, executed at exit 0 with the row intact |

A desired type names a domain when the desired schema declares one by that
name, which is how every source Ptah reads carries it. A bare name with no
declaration behind it stays an ordinary type name.

## Output shape: twelve cells from the #1235 register

[`stokaro/ptah#1235`](https://github.com/stokaro/ptah/issues/1235) registers 51
places where `ptah-compat` and the pinned community binary agree on the
exit code and disagree on the bytes. Twelve of them are closed here. Every row was
measured with each binary in its own directory, every exit code read from an
unpiped invocation.

| Finding | Command | Pinned binary | Ptah, before | Ptah, now |
| --- | --- | --- | --- | --- |
| 6.2 | `schema inspect --format '{{ json . }}'` over `a TEXT UNIQUE, b TEXT UNIQUE` plus `CREATE UNIQUE INDEX ux_t_c` | 3 indexes | 5 — each implicit autoindex listed twice | 3 |
| 9.1–9.2 | `migrate validate --dir migrations`; the same on `migrate status` | The scheme hint ends with one ASCII space and a line feed (`20 0a`, 70 bytes) | The hint ended directly with a line feed (`3f 0a`, 69 bytes) | byte-identical |
| 9.3 | `migrate apply` over an already-applied directory | `No migration files to execute\n` | the same plus a period | byte-identical |
| 9.4 | `schema apply --auto-approve` against a synced database | `Schema is synced, no changes to be made\n` | the same plus a period | byte-identical |
| 9.5, 9.8 | A rejected migration-directory layout, on every verb that can name one: `new`, `hash`, `validate`, `lint`, `status`, `set`, `diff` and `import` under both `?format=bogus` and `--dir-format bogus`, and `apply` under `?format=bogus` | Exit 1, empty stdout, stderr `Error: unknown dir format "bogus"\n` (34 bytes) | Exit 1 with a contextual semantic diagnostic that differed by verb and spelling | byte-identical on all 17 rows |
| 9.8 | `migrate import --from file://nope` for a source directory that does not exist | Exit 1, stderr `Error: sql/migrate: stat nope: no such file or directory\n` | Exit 1, stderr `Error: cannot import a migration directory already in "atlas" format\n` — the format comparison ran ahead of any read of the source | byte-identical, and the format comparison still answers first for a source that exists |
| 9.6 | `migrate validate --dir file://migrations` with no directory; the same under `--dir-format goose` | Exit 1, empty stdout, stderr `Error: sql/migrate: stat migrations: no such file or directory\n` (63 bytes) | Exit 1, empty stdout, stderr `Error: migrations directory migrations: stat migrations: no such file or directory\n` (83 bytes) | byte-identical on both layouts |
| 9.11 | `migrate lint --dir file://nope --dev-url <SQLite> --latest 1`; the same for the default directory, Goose, absolute and nested paths, and `atlas.hcl` | Exit 1, empty stdout, stderr `Error: sql/migrate: stat nope: no such file or directory\n` (57 bytes) | Exit 1, empty stdout, stderr `Error: atlas migrate lint --dir: open migrations directory: openat nope: no such file or directory\n` (99 bytes) | byte-identical across every measured source and layout |
| 9.12 | `migrate lint --git-base nosuchbranch --dir file://migrations --dev-url <SQLite>` inside a two-branch repository | Exit 1, empty stdout, stderr `Error: git diff: exit status 128\n` (33 bytes) | Exit 1, empty stdout, stderr naming the whole `git diff --name-only --diff-filter=ACMR --end-of-options nosuchbranch...HEAD -- migrations` invocation and git's own `fatal:` line (203 bytes) | byte-identical |
| 9.13 | `schema apply --to file://schema.hcl --dry-run` with an unclosed HCL block | HCL parser diagnostic without loader context, path echoed in the form it was given | the same body prefixed by `load --to schema: parse HCL schema: `, path always absolute | byte-identical for relative, dot-relative, escaped, symlinked, directory-member and absolute `--to` |
| 9.14 | A missing or undriveable `--url`, on every verb where the pinned binary registers one: `migrate apply`, `migrate set`, `migrate status`, `schema apply`, `schema clean` and `schema inspect` | Exit 1, empty stdout, and one of four strings depending on the verb and on whether the flag was absent or empty — see the table below | Exit 1 with four different Ptah wordings that did not track the verb: `database URL is required`, `database URL is required; pass --url`, `--url is required`, and a 184-byte desired-state scheme message | byte-identical on all 18 measured cells |
| 9.15 | A missing or undriveable `--dev-url`, on the six verbs where the pinned binary registers one: `migrate diff`, `migrate lint`, `migrate validate`, `schema apply`, `schema diff` and `schema inspect` (twelve register it here) | Exit 1 with `required flag(s) "dev-url" not set`, `sql/sqlclient: missing driver`, `sql/sqlclient: unknown driver "notadriver"` or `--dev-url cannot be empty` by verb and by whether the flag was absent or empty — see the table below; `migrate validate` and `schema apply` exit 0 with no dev database | Exit 1 with `unsupported --dev-url dialect "notadriver://x"` on five verbs, a 130-byte wrapped connector error on `migrate validate`, and `--dev-url is required` where the required-flag wording belonged | byte-identical on 14 of 18 measured cells, up from 5; the four still open are named below |

**6.2 is not SQLite-specific, though the register is.** It reproduces on
PostgreSQL 17: a plain `email text UNIQUE` column printed `users_email_key`
twice. A UNIQUE constraint and the index that backs it are one entry in
`indexes`, deduplicated by index name — the constraint branch still runs for a
reader that reports a UNIQUE constraint with no index row of its own.

**6.1 — an empty schema is still a schema — is closed elsewhere and stays
closed.** The same divergence is
[`stokaro/ptah#1264`](https://github.com/stokaro/ptah/issues/1264), and the
realm document has named the schemas its READER described since that landed, so
an empty database answers `{"schemas":[{"name":"main"}]}` on SQLite and
`{"schemas":[{"name":"public","comment":"standard public schema"}]}` on
PostgreSQL 17, byte-identically to the pinned binary. Seeding the CONNECTED
schema instead would close the same cell one line earlier and reopen two shapes
that already matched — measured live on PostgreSQL 17, `--schema extra` on a
realm URL gained a second, empty `{"name":"public"}` entry that binary never
prints, and `--schema nosuch` answered `{"schemas":[{"name":"public"}]}` where
it answers `{}`. Which schemas exist is the reader's answer, not the
connection's.

**9.4 changes one verb only.** The pinned binary's `schema diff` answer,
`Schemas are synced, no changes to be made.`, does carry a period and already
matched; only the `apply` spelling grew one. The native `ptah schema apply`
sentence is untouched: no parity is owed on that surface.

**9.6 changes only the compatibility diagnostic.** The adapter recognizes the
command's own missing-directory `stat` error and changes its displayed text
while preserving the complete original error chain. Permission errors, regular
files, and unrelated errors keep their prior diagnostics. Native
`ptah migrations validate --migrations-dir nope` also stays distinct: exit 2, empty
stdout, and
`error: migrations directory nope: stat nope: no such file or directory\n` on
stderr.

**9.5 changes only the shared integrity adapter.** Both format spellings on
`migrate hash` and `migrate validate` now print the pinned diagnostic before
filesystem or database work. The invalid value stays verbatim, and the semantic
resolver retains its detailed error in the unwrap chain. Native `ptah` and
other Atlas-compatible errors keep their existing diagnostics.

**9.1–9.2 change only the compatibility diagnostic.** The final two stderr
bytes are `20 0a`: one ASCII space followed by the line feed. Hex makes the
space visible without relying on Markdown trailing whitespace. The shared
helper gives the same bytes to `hash`, `validate`, `status`, `lint`, `new` and
`diff`; named schemes, refusal ordering, no-write behavior and native `ptah`
commands keep their prior behavior.

**9.13 changes only the compatibility error adapter.** Measured 2026-08-11
with the file body `schema "main" {\n`, both binaries exited 1, wrote no stdout,
and terminated stderr with a line feed. `ptah-compat` inserted the exact
36-byte `load --to schema: parse HCL schema: ` prefix before the otherwise
identical body. It now strips only that pair. Missing-file and other loader
errors keep their context, and native `ptah schema apply` keeps both wrappers.

The cell has a second half, found by re-measuring on 2026-08-12: the pinned
binary echoes the `--to` path in the form it was given, and this surface
resolved every form to an absolute path. Four spellings, one fixture:

| `--to` | Pinned binary | Ptah, before | Ptah, now |
| --- | --- | --- | --- |
| `file://fx/bad.hcl` | `fx/bad.hcl:5,15-16: …` | the absolute path | byte-identical |
| `file://./fx/bad.hcl` | `fx/bad.hcl:5,15-16: …` — the `./` is normalized away, not echoed | the absolute path | byte-identical |
| `file://fx/sub/bad.hcl` | `fx/sub/bad.hcl:5,15-16: …` | the absolute path | byte-identical |
| `file://fx/escaped%20name.hcl` | `fx/escaped name.hcl:5,15-16: …` | the absolute decoded path | byte-identical |
| `file://fx/linked.hcl` | `fx/linked.hcl:5,15-16: …` | the resolved symlink target | byte-identical |
| `file://schemas` with malformed `schemas/bad.hcl` | `schemas/bad.hcl:5,15-16: …` | the absolute member path | byte-identical |
| `file://schemas` with `schemas/bad.hcl` linked to a malformed file elsewhere in the working tree | `schemas/bad.hcl:5,15-16: …` | the resolved symlink target | byte-identical |
| `file://<abs>/fx/bad.hcl` | the absolute path | the absolute path | unchanged, and it must stay so |

The absolute row is the reason the rewrite is conditional rather than a blanket
relativization: it already agreed before this adapter existed, and widening the
rewrite to cover it would break a passing cell. The match is anchored on the
resolved absolute path followed by the `:` that starts the HCL position. For a
schema directory, the adapter retains the loader's filename-ordered mapping
from each resolved HCL member to its authored entry, so a symlinked member does
not expose its target name. A diagnostic about a different file, a path-prefix
collision, or one that merely mentions the path is left alone. Native `ptah
schema apply` keeps the resolved absolute path.

**9.12 changes only the compatibility diagnostic.** This is one of the two cells
the original sweep carried over unverified, because it needs a throwaway git
repository with two branches and two commits. Measured 2026-08-12 on exactly
that fixture, with `GIT_CONFIG_GLOBAL` and `GIT_CONFIG_SYSTEM` neutralized so
the run cannot inherit host configuration. Both binaries exit 1 and write no
stdout. The pinned binary reports the git verb and the process status alone;
`ptah-compat` reported the full argument vector and git's own `fatal:` line,
203 bytes against 33.

A control runs alongside it: with a resolvable `--git-base main`, both binaries
analyze the changeset and report `1 version ok`. Without that control a fixture
whose git plumbing never worked would satisfy the failing row anyway, because an
unreadable repository fails the same way as a bad revision.

Only the `diff` invocation is adapted. A run started outside a git repository
fails this package's `rev-parse` preflight with status 128, where the pinned
binary reaches its own `git diff` and reports 129 — a different event, and
rendering one as the other would print a status no process returned. That case
keeps its own diagnostic and remains a divergence, recorded here rather than
silently folded into the adapted one. Native `ptah migrations lint` keeps the
full invocation, which is what makes a failed selection reproducible by hand.

### Shorthand-looking inspect format values can be literal text

Finding 6.6 in the same register was measured on August 11, 2026, against Atlas CE v1.3.0. Each invocation inspected an empty or populated
SQLite database, and each exit code came from an unpiped process:

| Format | Database | Pinned binary | Ptah, before | Ptah, now |
| --- | --- | --- | --- | --- |
| `--format sql` | empty | `sql` (3 bytes) | 0 bytes | byte-identical |
| `--format sql` | populated | `sql` (3 bytes) | rendered SQL | byte-identical |
| `--format json` | empty | `json` (4 bytes) | rendered JSON | byte-identical |
| `--format json` | populated | `json` (4 bytes) | rendered JSON | byte-identical |
| `--format hcl` | both | `hcl` (3 bytes) | rendered HCL | byte-identical |
| `--format ' sql '` | both | ` sql ` (hex `20 73 71 6c 20`) | rendered SQL | byte-identical |
| `--format ' json '` | both | ` json ` (hex `20 6a 73 6f 6e 20`) | rendered JSON | byte-identical |
| `--format ' hcl '` | both | ` hcl ` (hex `20 68 63 6c 20`) | rendered HCL | byte-identical |

None of those pinned literal outputs carries a line feed. The format value is a
Go-template body there, so a bare helper name is text and surrounding template
whitespace remains part of the output. The explicit
`--format '{{ hcl . }}'`, `--format '{{ sql . }}'`, and
`--format '{{ json . }}'` controls still render the empty or populated database
on both binaries. Omitting `--format` still renders HCL.

This is a compatibility-adapter rule after CLI/project-config precedence and
empty-value validation. Shared format normalization is unchanged. Native
`ptah schema inspect --format hcl|sql|json` still renders the named format,
with exact process tests guarding SQL and JSON over empty and populated SQLite.

### `migrate new` and `migrate diff` write the name they were given

Findings 8.6 and 8.7 of the same register: the Atlas-layout file name is
`<version>_<name>.sql` composed from the name verbatim on that binary, and Ptah
mapped spaces to hyphens and dropped every character outside `[-_0-9A-Za-z]`.
The name is covered by `atlas.sum`, so a rewritten name is also a different
checksum for the same command. Measured, each binary in its own directory:

| `migrate new …` | Pinned binary | Ptah, before | Ptah, now |
| --- | --- | --- | --- |
| `"add users table"` | `<version>_add users table.sql` | `<version>_add-users-table.sql` | matches |
| `"add_users.sql"` | `<version>_add_users.sql.sql` | `<version>_add_userssql.sql` | matches |

`migrate diff` composes its file names with the same code, in the Atlas layout
and in each external one, so one name gives one spelling on both verbs. A plan
split into several files adds the suffix of each part to that name.

That binary reads a directory Ptah writes this way at exit 0, and Ptah reads its
own back at exit 0.

These rules survive, and each is deliberate:

- Leading and trailing whitespace is still trimmed. That binary keeps it —
  `migrate new "  padded  "` writes `<version>_  padded  .sql` — but a file name
  with trailing spaces does not survive every filesystem this tool writes into,
  and no finding in the register asks for one.
- A name whose composed file name Ptah's own reader would classify as something
  other than a new up migration is refused before anything is written. Exactly
  one suffix does that today: `migrationfile.ParseAtlasFileName` reads
  `<version>_x.down.sql` as the down half of a pair, because Atlas importers emit
  that spelling for golang-migrate directories.
- A control character is refused, as in an external layout. A listing of the
  directory does not show the character as it is, so a reader cannot tell the
  name from another one. A line break also breaks the directory: `atlas.sum`
  holds one file on each line, and `migrate validate` then reports a checksum
  mismatch.

An omitted name leaves the version alone in the Atlas layout, `<version>.sql`,
as on that binary. In an external layout `migrate new` refuses an omitted name,
and `migrate diff` writes `migration` in its place, because golang-migrate and
Goose read a version only in front of an underscore.

The rule about `.down` is stricter than the pinned binary, which writes
`<version>_x.down.sql` at exit 0 and reads it back as a pending migration at exit
0. Refusing to write it does **not** close the reader gap: measured on
2026-08-08, a directory that binary wrote that way makes `ptah-compat migrate
status` exit 1 with `Atlas migration version <version> has down migration but no
up migration`, where it exits 0. That divergence is in the
"Ptah exits 1, the binary exits 0" direction the register lists as unfiled, and
it is reported here rather than closed.

### A rejected directory layout is one string on every CE-comparable path

Cell 9.8 was recorded as a rewording on two commands. Measured on 2026-08-12 it
is one string on nine CE-comparable paths: `unknown dir format "bogus"` is the
pinned binary's whole answer on `migrate new`, `hash`, `validate`, `lint`,
`status`, `set`, `diff` and `import`, under both `?format=bogus` and
`--dir-format bogus`, and on
`migrate apply` under the query — that verb registers no `--dir-format` on
either binary, and both answer `unknown flag: --dir-format` when it is passed.
Ptah answered it on `hash` and `validate` and printed its own longer wording on
the other seven, because the adaptation lived inside one wrapper rather than on
the refusal. All seventeen rows are byte-identical now.

The semantic diagnostic — the command, the flag that carried the value, and the
list of accepted layouts — is not discarded. It stays reachable through the
error chain, which is what makes this a display adapter rather than a loss of
information.

**Fuller-surface verbs deliberately keep the longer wording.** Commands such as
`migrate checkpoint`, `test`, `edit`, `rebase`, and `rm` do not reach a
comparable layout refusal in the pinned binary (see *Verbs Beyond the CE Pin*).
There is no CE text to match there and nothing to gain from shortening Ptah's
own diagnostic.

### `migrate import` shares the CE directory-resolution rules

Closing the cell above meant hoisting `migrate import` onto the shared
resolution, because it was the one verb still running a private one. That
resolver lowercased and trimmed its input, read a present-but-empty `?format=`
as no selection at all, and never required a scheme on either directory URL.
Measured on 2026-08-12 against the pinned binary on a Flyway source directory,
each exit code read from an unpiped invocation:

| `migrate import …` | Pinned binary | Ptah, before | Ptah, now |
| --- | --- | --- | --- |
| `--dir-format FLYWAY` | Exit 1, `unknown dir format "FLYWAY"` | **Exit 0, wrote the target** | matches |
| `--dir-format ' flyway '` | Exit 1, `unknown dir format " flyway "` | **Exit 0, wrote the target** | matches |
| `--from 'file://src?format=FLYWAY'` | Exit 1, `unknown dir format "FLYWAY"` | **Exit 0, wrote the target** | matches |
| `--from 'file://src?format=' --dir-format flyway` | Exit 1, the already-in-target-format refusal — an empty query value selects atlas and outranks the flag | **Exit 0, wrote the target** | matches |
| `--from src` | Exit 1, the missing-scheme hint | **Exit 0, wrote the target** | matches |
| `--from file://src --to dst` | Exit 1, the missing-scheme hint | **Exit 0, wrote the target** | matches |

Every one of those six was `ptah-compat` exiting 0 where the pinned binary exits
1, on the compatibility verb that WRITES a directory, and every one of them left
a converted directory and a fresh `atlas.sum` behind. The first four are the
same lower-and-trim coercion removed from `migrate diff` and `migrate lint`
earlier. None of them is in the #1235 register, which records only cells where
the two binaries agree on the exit code; they were found while measuring cell
9.8 and are closed with it.

The rows that had to stay, same fixture and same binary, all exit 0 on both:
`--dir-format flyway`, `--from 'file://src?format=flyway'`,
`--from 'file://src?nonsense=1' --dir-format flyway` (an unrecognized key selects
nothing and leaves the flag deciding), and
`--from 'file://src?format=flyway&format=goose'` (a repeated key takes the FIRST
value). The fixture is plain SQL that no other layout can read, so those rows
measure which layout won rather than that some layout was accepted.

The refusal order is the pinned binary's, measured rather than assumed: the
source scheme, then the layout value, then whether the source directory exists,
then whether it is already in the target layout, then the target scheme. Only
the third of those moved. The importer's own refusal for a source already in the
target layout stays exactly where it was — its position is deliberate and
documented — and the existence check is a read-only `stat` at the compatibility
boundary in front of it. Native `ptah migrations import` takes a plain
`--source-dir` path through a different command and is unchanged.

**One `migrate import` divergence is measured and NOT closed here.** With
`--from` and `--to` naming the same directory under an explicit non-atlas
layout, the pinned binary answers `target migration directory must be empty` and
Ptah answers `import --to must be different from --from for format "flyway"`.
Both exit 1. The register's own probe for that cell uses the default layout,
where the two are already byte-identical; this spelling is a different refusal
with a different predicate — Ptah refuses the same directory whatever it holds —
and folding it into the layout comparison was out of scope for this change.

### A missing `--url` is four strings, and which one is a property of the verb

Cell 9.14 was recorded as six probes. Measured on 2026-08-13, each binary run in
its own directory and every exit code read from an unpiped invocation, it is
eighteen cells over the six verbs where the pinned binary registers `--url`.
Every cell exits 1 and leaves standard output empty; the message is on standard
error, and there is no single string that produces it:

| `--url` on … | absent | `--url ""` | `--url notadriver://x` |
| --- | --- | --- | --- |
| `migrate apply` | `required flag "url" not set` (35 B) | the same | `sql/sqlclient: unknown driver "notadriver". See: https://atlasgo.io/url` (79 B) |
| `migrate set` | `sql/sqlclient: missing driver. See: https://atlasgo.io/url` (66 B) | the same | the unknown-driver string |
| `migrate status` | the missing-driver string | the same | the unknown-driver string |
| `schema apply` | `required flag(s) "url" not set` (38 B) | the same | the unknown-driver string |
| `schema clean` | the plural refusal | **the missing-driver string** | the unknown-driver string |
| `schema inspect` | the plural refusal | **`missing scheme. See: https://atlasgo.io/url`** (51 B) | the unknown-driver string |

Byte counts include the `Error: ` prefix and the trailing line feed. Three
separate facts are in that table, and matching one of them does not match the
others:

- **Singular against plural.** `migrate apply` answers `required flag "url" not
  set`; the three schema verbs answer `required flag(s) "url" not set`. Adopting
  the plural everywhere matches three of those four rows and quietly un-matches
  the fourth, so the spelling is carried to the refusal as per-verb data rather
  than decided at it.
- **Absent against empty.** `schema clean` and `schema inspect` refuse only a
  flag that was never given; an explicitly empty value passes their check and is
  answered further in. `migrate apply` and `schema apply` answer the value, so
  for them empty and absent read alike.
- **No check at all.** `migrate set` and `migrate status` have no required-flag
  check. Their absent `--url` is opened as the empty string and the client layer
  answers it, which is why the adaptation is a gate immediately in front of the
  open rather than an early refusal: an adapter that rejected an empty value up
  front could not produce those two rows. A bare word with no scheme reaches the
  same answer as an empty one, measured on both verbs.

Placement is measured as well as wording. On `migrate set` and `migrate
status` the directory integrity gate outranks the URL: against an unhashed
directory with no `--url` at all, both binaries print `checksum file not found`
on standard error and the same 143-byte guidance block on standard output. On
`schema apply` an absent `--url` outranks the missing desired state, while an
undriveable one loses to it. Those orderings are pinned alongside the wordings,
because a correct string emitted at the wrong point is still a divergence.

**Native Ptah keeps the clearer message, deliberately.** `ptah migrations
status` with no database URL still reports `database URL is required`, which
names the flag the caller forgot; `sql/sqlclient: missing driver` reports a
driver problem for what is actually a missing flag. Matching is this surface's
contract, not an improvement to be propagated (AGENTS.md compatibility rule
(b)). Measured before and after this change, native `ptah schema inspect`,
`migrations status`, `migrations up`, `migrations set`, `schema apply` and
`schema diff` are byte-identical on the same inputs.

**Two verbs register `--url` with nothing to match.** `migrate down` and
`schema test` accept one here; the pinned binary answers
`unknown flag: --url` on both, and reports `migrate down` itself as unavailable
in the community version. There is no wording to copy, so their own diagnostics
are unchanged — inventing a reference would be worse than having none, and
dropping the flags would remove a capability (rule (c)). A guard walks the built
command tree and requires every verb registering `--url` to be either pinned by
a row or named here, so a seventh cannot appear carrying the old wording.

**Two retained divergences, both measured.** `schema inspect --url <bare path>`
answers `missing scheme` on the pinned binary; Ptah resolves a bare path that
names a file or a directory as a local schema file, and refusing it would delete
a capability, so that value is still accepted. A bare path that names nothing,
`-u=` among them, gets the pinned binary's `missing scheme` line, since neither
binary can read it. And `schema apply --plan` has no row at all: the pinned binary
answers every `--url` spelling under it with
`Abort: 'atlas schema apply --plan' is not supported by the community version.`
The plan path carries the same plural spelling as the plan-free path so one verb
does not answer the same mistake two ways, but that is an internal-consistency
choice and is not claimed as a match.

**The `--dev-url` family is the same string, and cell 9.15 closes most of it.**
`--to` and `--from` remain open and are still reported rather than claimed.

### A missing `--dev-url` is three strings, and the empty one is not the absent one

Cell 9.15 is the sibling 9.14 named. Measured on 2026-08-13, each binary run in
its own directory and every exit code read from an unpiped invocation, twelve
compat verbs register `--dev-url` — enumerated by walking the built command tree,
not by hand — and six of them have a row on the pinned binary. Every message is
on standard error with standard output empty:

| `--dev-url` on … | absent | `--dev-url ""` | `--dev-url notadriver://x` |
| --- | --- | --- | --- |
| `migrate diff` | `required flag(s) "dev-url" not set` (42 B) | **`sql/sqlclient: missing driver. See: https://atlasgo.io/url`** (66 B) | `sql/sqlclient: unknown driver "notadriver". See: https://atlasgo.io/url` (79 B) |
| `migrate lint` | the required refusal | **the missing-driver string** | the unknown-driver string |
| `migrate validate` | exit 0, both streams empty | exit 0, both streams empty | the unknown-driver string |
| `schema apply` | exit 0, plan on stdout | exit 0, plan on stdout | the unknown-driver string |
| `schema diff` | `--dev-url cannot be empty` (33 B) | the same | the unknown-driver string |
| `schema inspect` | `--dev-url cannot be empty` (33 B) | the same | the unknown-driver string |

Byte counts include the `Error: ` prefix and the trailing line feed. Before this
change five verbs answered the last column `unsupported --dev-url dialect
"notadriver://x"` (54 B) and `migrate validate` wrapped a connector failure into
130 B. **Sixteen of the eighteen cells are byte-identical**; the two still open
are named below.

Two facts are in that table, and matching one does not match the other:

- **Absent against empty.** `migrate diff` and `migrate lint` refuse only a flag
  that was never given: an explicitly empty value passes their required check and
  is answered by the client layer. That is the difference between asking pflag's
  Changed bit and asking the string, and a build that asks the string matches
  both absent rows while un-matching both empty ones.
- **The unknown-driver row is shared with `--url`.** It is spelled once and
  reused, so the two flags cannot drift apart on a scheme one of them learns to
  open later.

Placement is measured as well as wording, and it splits inside one family.
Against an unhashed directory, `migrate diff` and `migrate validate` print
`checksum file not found` with the same 143-byte guidance block on standard
output, while `migrate lint` answers the URL there instead. That is cobra's own
order — `ValidateRequiredFlags` runs after the pre-run hooks — so a verb gating
integrity in a hook answers the checksum first. On `migrate validate` this is
what decides the call site: the refusal cannot sit in the forwarding wrapper,
because that wrapper runs before the integrity gate.

**cobra's `MarkFlagRequired` is deliberately not used**, for the reason 9.14 gave
for `--url`: it tests the Changed bit, which an `atlas.hcl` env supplying `dev`
never sets. Measured, the pinned binary runs `migrate lint --env local` with such
an env to exit 0, and so does ptah-compat; marking the flag required would refuse
both and delete a capability (rule (c)).

**Six verbs register `--dev-url` with nothing to match.** `migrate checkpoint`,
`migrate down`, `migrate test`, `schema plan new`, `schema plan validate` and
`schema test` all answer `unknown flag: --dev-url` on the pinned binary, and
`migrate checkpoint` reports the verb itself as unavailable in the community
version. Their own diagnostics are unchanged, and the same tree walk that
enumerated the twelve requires every verb registering the flag to be either
pinned by a row or named here, so a thirteenth cannot appear carrying the old
wording.

**Two cells stay open, each measured.** `schema apply` with the HCL desired
state and no dev database plans on both binaries, and each prints its own plan,
so the absent and empty cells match in exit status and stream but not in bytes.
A SQL desired state is refused on both, and `PTAH_ATLAS_APPLY_WITHOUT_DEV_URL`
plans it here.

`schema diff` refuses a side that needs a dev database in the pinned binary's
words, before any database is contacted: the 33-byte form above for an HCL
file or directory, and the 88-byte form below for SQL and a migration directory,
chosen by the first side that needs one (stokaro/ptah#3676). A file compared
with a database without one is refused too, as it is there; native `ptah
schema diff` compares the two, and `PTAH_ATLAS_DIFF_WITHOUT_DEV_URL` reaches
that here.

A `.sql` desired-state source moves the pinned binary's empty-value answer to
`--dev-url cannot be empty. See: https://atlasgo.io/atlas-schema/sql#dev-database`
(88 B) on all three schema verbs, and so does a directory of SQL files or a
migration directory; the split is the source kind, not the verb. Ptah prints
the same split on all three (stokaro/ptah#3680). `schema apply` asks for the dev
database after it parses `--tx-mode` and `--lock-timeout`, as the pinned binary
does, and before it contacts `--url`, where the pinned binary connects first: an
unreachable `--url` with a SQL `--to` is refused for the dev database here and
for the connection there, at exit 1 on both.

A `--dev-url` made of spaces is a value, not an absent flag. The pinned binary
opens it and answers `sql/sqlclient: missing driver. See: https://atlasgo.io/url`
on all six verbs, including `schema diff` between two databases, `schema apply`
to a database and `migrate validate`, which open no dev database when the flag
is absent or empty. Ptah answers the same on those six. `schema inspect` of a
database never opens the dev database on either binary, so a blank value there
is not judged. A tab is answered `sql/sqlclient: parse open url: net/url: invalid
control character in URL` by the pinned binary and `missing driver` here; both
exit 1.

One more measured divergence is recorded without being closed. `schema inspect
--url <database> --dev-url notadriver://x` exits 0 on the pinned binary, which
never opens the dev URL when the source is a database, where Ptah still validates the dialect match
in the shared inspection path after connecting to the source. The compat-only
`DevURLDiagnostic` hook is not involved. The unknown-driver row above is
measured on the file source, which is the scope the pinned binary was measured
to check.

**Native Ptah keeps the clearer message, deliberately.** `ptah schema inspect`
still answers `unsupported --dev-url dialect "notadriver://x"`, which names the
flag the operator has to change and quotes the whole value they typed; the
community wording reports a driver problem and shows only `"notadriver"`, so the
operator cannot see what they wrote. Matching is this surface's contract, not an
improvement to be propagated (rule (b)). Measured before and after this change
across fifteen cells on all seven native verbs registering the flag — `schema
inspect`, `schema diff`, `schema apply`, `schema plan`, `migrations lint`,
`migrations validate` and `migrations generate` — native is byte-identical on
both streams.

## Reports

- Offline corpus report:
  [`gaps.md`](https://github.com/stokaro/ptah-atlas-conformance/blob/main/gaps.md)
- Live round-trip report:
  [`gaps-live.md`](https://github.com/stokaro/ptah-atlas-conformance/blob/main/gaps-live.md)
- Atlas CE differential report:
  [`gaps-diff.md`](https://github.com/stokaro/ptah-atlas-conformance/blob/main/gaps-diff.md)
- External ORM provider report:
  [`gaps-orm-providers.md`](https://github.com/stokaro/ptah-atlas-conformance/blob/main/gaps-orm-providers.md)
- CLI surface report:
  [`cli-surface.md`](https://github.com/stokaro/ptah-atlas-conformance/blob/main/cli-surface.md)
- Parity scope:
  [`PARITY.md`](https://github.com/stokaro/ptah-atlas-conformance/blob/main/PARITY.md)

## Local Commands

From this repository:

```bash
make conformance
```

The Atlas reference workflow checks the committed checksum corpus against
the pinned Atlas CE binary. Its nightly build verifies the release tag,
archive checksum, and version line without using a cached binary.
The integration suite runs the migration-directory query, migrate-apply,
project data source, Flyway revision, and migration checksum tests.
Reproduce that reference locally:

```bash
scripts/build-atlas-ce-reference.sh
GOWORK=off \
  PTAH_ATLAS_REFERENCE="$PWD/bin/atlas-ce-reference" \
  go test -tags=integration -count=1 \
  ./integration/atlasreference/migratedirquery
GOWORK=off \
  PTAH_ATLAS_REFERENCE="$PWD/bin/atlas-ce-reference" \
  go test -tags=integration -count=1 \
  ./integration/atlasreference/migrateapply
GOWORK=off \
  PTAH_ATLAS_REFERENCE="$PWD/bin/atlas-ce-reference" \
  go test -tags=integration -count=1 \
  ./integration/atlasreference/flywayrevision
GOWORK=off \
  PTAH_ATLAS_REFERENCE="$PWD/bin/atlas-ce-reference" \
  PTAH_ATLAS_FUZZ_N=200 \
  go test -tags=integration -count=1 \
  -run '^TestSumFileNamesDifferentialFuzz(RealisticFlyway|OtherFormats)?$' \
  ./integration/atlasreference/migratehash
internal/atlasmigrateimport/testdata/ce-sums/regenerate.sh \
  "$PWD/bin/atlas-ce-reference"
git diff --exit-code -- internal/atlasmigrateimport/testdata/ce-sums
```

Atlas's GitHub release publishes no CE binary asset. The lock therefore pins
the release tag's commit and the digest of its immutable source archive. The
archive is built only into a disposable external test executable; no Atlas
source or compiled code is imported, vendored, or linked into Ptah. Atlas Cloud
and commercial binaries are outside this reference workflow.

From `ptah-atlas-conformance`:

```bash
make probe        # regenerate gaps.md / gaps.json
make budget       # offline regression budget
make gate         # full offline parity gate
make probe-live   # live DB round-trip report
make budget-live  # live DB regression budget
make gate-live    # full live parity gate
make probe-diff   # Atlas CE differential report
make budget-diff  # Atlas CE differential regression budget
make probe-orm-providers   # pinned GORM and SQLAlchemy provider report
make budget-orm-providers  # ORM provider regression budget
make gate-orm-providers    # full ORM provider gate
make probe-cli-surface   # Atlas CE CLI surface report
make budget-cli-surface  # Atlas CE CLI surface regression budget
make gate-cli-surface    # full CLI surface parity gate
```

Live and differential commands require real database URLs, and the differential
tier also requires an Atlas CE binary built from the pinned `atlas.version` in
the conformance repository.

## External Schema Coverage

The deterministic offline report includes a 20-observation external-schema
workflow. It covers static SQL files; external programs that emit SQL, HCL, and
YAML; the opt-in trust boundary for render, compare, drift, plan, and generate;
configuration and explicit CLI sources; migration generation and application
to an ephemeral SQLite database; table, primary-key, unique-index, and
cascading-foreign-key facts; and converged compare, drift, plan, and generate
results.

A separate ORM-provider tier installs pinned GORM and SQLAlchemy providers in
temporary isolated environments. Its regression-budget job requires the
committed report to remain current without adding non-OK results, while its
independent full gate requires every provider-output and Ptah-render
observation to pass.

This evidence applies to Ptah's native external-program source. It does not
claim evaluation of Atlas HCL `data.external_schema`, which remains a distinct
Atlas project-language feature.
