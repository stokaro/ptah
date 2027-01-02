---
title: Native commands
description: Every command path the native ptah binary answers to, and the notes a verb table cannot hold.
type: reference
audience:
  - "all-users"
readerQuestion: "Which command paths does the native `ptah` binary expose?"
goal: "Look up every command path exposed by the native `ptah` binary."
sourceOfTruth:
  - "internal/cli/root"
  - "internal/cmdref"
generated: false
overlaps:
  - "/reference/command-flags/"
  - "/reference/atlas-commands/"
disposition: keep
sourceMode: command-specific
---

The native `ptah` surface uses Ptah-owned spellings; Atlas aliases are
intentionally absent from this binary. The index below contains every command
path it answers to, followed by per-verb details. The separate `ptah-compat`
drop-in binary has its own reference:
[Atlas-compatible commands](../atlas-commands/).

Desired-schema inputs are command-specific; each verb below names its own
accepted selector, and [work with a schema source](../../schema/work-with-a-source/)
routes source-neutral tasks.

## Every native verb

The index below is generated from the `ptah` command tree, so it names every
command path the binary answers to and no path it does not. Rows are sorted,
which keeps a namespace's verbs together; which verb to reach for first is
[Choose a workflow](../../start/choose-a-workflow/). Use `ptah <command> --help`
for the exact flag set in an installed binary.

A flag that takes one of a fixed set of words, such as `--format` or `--fail-on`,
ignores letter case and the space around the value. A word outside the set is
refused with exit code `2`, and the message names the flag, the value and the
accepted words.

A row marked `group` is a namespace rather than an operation. Running one with
no verb prints its help, with one exception: `ptah assist` on its own starts a
conversation, which [A model of your own](#a-model-of-your-own) describes.

The tree is walked the way cobra finishes building it, so `ptah help` and the
four `ptah completion` shells have rows: they ship, and an index built from the
verbs `cmd/` registers by hand would leave them out. Two spellings stay outside
it. `__complete` and `__completeNoDesc` ship and exit `0`, and no walk reaches
them, because cobra registers them from an unexported function that removes them
again unless the invocation being parsed is one of the two. They answer a shell
rather than a person.

<div class="ptah-reference-filter" data-mode="next-table">
  <label for="native-command-filter">Filter commands <input id="native-command-filter" type="search" placeholder="schema apply, inference, OCI…" /></label>
  <p data-ptah-filter-status role="status" aria-live="polite"></p>
</div>

<!-- BEGIN GENERATED NATIVE COMMANDS -->
| Command | What it does | Notes |
| --- | --- | --- |
| `ptah assist` | Work with Ptah through a model you supply | group |
| `ptah assist context` | Prints what a question would send to a model provider and sends nothing; it opens neither a database nor an endpoint, and writes no file | — |
| `ptah assist explain` | Opens no connection of its own; it asks a model a question and lets the model call Ptah's own tools, each of which carries its own classification | — |
| `ptah assist provider` | Inspect and test the model providers this machine can reach | group |
| `ptah assist provider list` | Lists the provider profiles configured locally, and opens neither a database nor an endpoint | — |
| `ptah assist provider test` | Measures a provider profile by calling the model endpoint it names; no database is involved | — |
| `ptah assist sessions` | List, read and remove saved Ptah Assist conversations | group |
| `ptah assist sessions delete` | Removes one saved conversation file from the project; no database is opened, and the audit log is a separate file it does not touch | — |
| `ptah assist sessions list` | Lists the conversations saved under the project's .ptah directory; neither a database nor a model endpoint is opened | — |
| `ptah assist sessions prune` | Removes saved conversation files untouched for longer than a given age; no database is opened, and the audit log is left alone | — |
| `ptah assist sessions show` | Prints one saved conversation from disk, including what Ptah's tools answered during it; nothing is opened to do so | — |
| `ptah completion` | Generate the autocompletion script for the specified shell | group |
| `ptah completion bash` | Writes a bash completion script to stdout, generated from the command tree; it opens no database and writes no file | — |
| `ptah completion fish` | Writes a fish completion script to stdout, generated from the command tree; it opens no database and writes no file | — |
| `ptah completion powershell` | Writes a PowerShell completion script to stdout, generated from the command tree; it opens no database and writes no file | — |
| `ptah completion zsh` | Writes a zsh completion script to stdout, generated from the command tree; it opens no database and writes no file | — |
| `ptah db` | Inspect and manage live databases | group |
| `ptah db capabilities` | Reads the server's version and catalogs to report the capability profile Ptah resolves | — |
| `ptah db drop-all` | Drops every schema object in the database it is given | — |
| `ptah db read` | Introspects the database and prints what it found | — |
| `ptah db start` | Creates a database in a new container that keeps running and runs the baseline of a docker block there; it refuses a container name that is taken, so no existing database is changed | — |
| `ptah db stop` | Removes a container that db start started, with the database in it and its data | — |
| `ptah db verify` | Evaluates release assertions against the database it is given; every assertion is proved to be a read-only SELECT before it is sent, and the session is opened read-only wherever the engine has such a mode | — |
| `ptah db vulnerabilities` | Reads the database product, server version and installed extensions, then matches them against a reviewed advisory snapshot it carries built in or fetches over HTTPS, naming only each scanned engine's snapshot file | — |
| `ptah help` | Prints the help text of the verb it names, or of the root when it names none; the verb itself is not run and nothing is opened | — |
| `ptah inference` | Plan, run and cut over embedding-generation migrations | group |
| `ptah inference abandon` | Ends one run and releases its position in shared outbox history; the run-state row is written, and this command does not delete the generation or its vectors | — |
| `ptah inference backfill` | Reads the source, sends it to the embedding endpoint the specification names, and writes vectors and checkpoints into the target database | — |
| `ptah inference catchup` | Rereads the source rows recorded as changed and writes their vectors, which sends that text to the embedding endpoint, and deletes the change records every usable live feeder reading that source has processed | — |
| `ptah inference cutover` | Moves the pointer queries read to a different generation, and refuses when the pointer is not where the plan it was built from expects | — |
| `ptah inference describe` | Reads a specification file and reports what it says; it opens no database, and with `--spec` no connection at all, which is what makes it usable where every other verb here cannot be; `--release` fetches the release from a registry first | — |
| `ptah inference evaluate` | Searches the generation with queries from a corpus, which sends those queries to the embedding endpoint; the database is only read | — |
| `ptah inference index` | Builds the generation's vector index concurrently, which writes an index into the target database and drops an invalid leftover before rebuilding it | — |
| `ptah inference pause` | Stops a run at the boundary its last checkpoint reached, which writes the run's own row: it takes the run for this process, so a worker that was running is refused at its next commit | — |
| `ptah inference plan` | Resolves a specification against the database and prints what would happen; nothing is created and nothing is written | — |
| `ptah inference prepare` | Creates the run's own tables and, under the outbox mode, a companion table and two triggers on the source | — |
| `ptah inference probe` | Sends two fixed strings to the embedding endpoint the specification names and reports what came back; it opens no database, and nothing from one is sent | — |
| `ptah inference resume` | Returns a paused run to running, which writes the run's own row and takes the run for this process; nothing starts working here | — |
| `ptah inference retire` | Drops a generation's index and column; it is the one verb here that cannot be undone | — |
| `ptah inference rollback` | Moves the pointer queries read back to its recorded previous generation, when that generation is still measurably one you can go back to | — |
| `ptah inference status` | Prints a run's phase, progress and watermarks from the run-state tables | — |
| `ptah inference verify` | Reads the source and the generation and reports what a cutover would rest on; it writes nothing | — |
| `ptah introspect` | Reads a live database and writes annotated Go models to disk; the database is only read | — |
| `ptah license` | Prints license and attribution text compiled into the binary | — |
| `ptah mcp` | Opens no connection of its own; it serves other operations to an MCP client, and each of those carries its own classification | — |
| `ptah migrations` | Manage migration plans, files, and revision state | group |
| `ptah migrations baseline` | Records existing migrations as applied in the target's tracking table, and replays the directory into a disposable shadow database to verify it reproduces the schema | — |
| `ptah migrations checkpoint` | Squashes history into a checkpoint, replaying the directory into an ephemeral shadow database; the target is not touched | — |
| `ptah migrations create` | Writes an empty up and down migration file pair for someone to fill in by hand | — |
| `ptah migrations data` | Reads reference and seed data from the target and writes a migration file for the drift | — |
| `ptah migrations down` | Rolls back migrations against the target, after replaying and verifying the rollback plan in an ephemeral shadow database | — |
| `ptah migrations drift` | Replays the applied history into an ephemeral shadow database under the migration lock and reports how the target differs from it; the revision state is only read and the statements it prints are not run, but on Oracle the lock adds its row to ptah_locks, creating the table when absent if the account may create a table in that schema | — |
| `ptah migrations edit` | Rewrites a migration file and re-hashes the directory; the target is read to check whether the migration has been applied | — |
| `ptah migrations generate` | Writes migration files from schema differences; the dev database it replays into "is reset destructively" and the shadow database verifies the result | — |
| `ptah migrations hash` | Writes the directory's integrity file, so a later run can tell a hand-edited migration from an intact one | — |
| `ptah migrations import` | Converts another tool's migration directory into Ptah's format on disk | — |
| `ptah migrations lint` | Lints migration files; the dev database it names is cleaned and replayed into | — |
| `ptah migrations log` | Reads the target's record of past migration operations and prints it, changing nothing | — |
| `ptah migrations ls` | Lists the migration files in a directory, reading nothing but the directory | — |
| `ptah migrations plan` | Reads the target or replays migrations on a disposable dev database and resets it after planning | — |
| `ptah migrations pull` | Downloads a migration directory from an OCI registry, a Git repository or an HTTPS URL and writes it to disk | — |
| `ptah migrations push` | Uploads a migration directory from disk to a registry or a bucket; with `--store-schemas` it first replays the directory into `--shadow-db`, which is emptied before and after | — |
| `ptah migrations rebase` | Re-timestamps a migration to the end of history and re-hashes the directory; the target is read to check whether the migration has been applied | — |
| `ptah migrations repair` | Rewrites revision metadata in the target's tracking table | — |
| `ptah migrations rm` | Deletes a migration's file pair and re-hashes the directory; the target is read to check whether the migration has been applied | — |
| `ptah migrations rollout` | Roll a migration release out to many databases in stages | group |
| `ptah migrations rollout plan` | Validates a rollout definition and prints its stages and targets; no database and no registry is opened | — |
| `ptah migrations rollout resume` | Reads back every target a recorded rollout started, then runs pending migrations against the targets it still owes, each as `ptah migrations up` runs them | — |
| `ptah migrations rollout run` | Runs pending migrations against every target a rollout definition lists, stage by stage, each as `ptah migrations up` runs them | — |
| `ptah migrations set` | Sets the revision boundary in the target's tracking table to a named version | — |
| `ptah migrations show` | Prints the SQL of one or more migration files, reading nothing but the files | — |
| `ptah migrations status` | Reads the target's tracking table and reports which migrations are applied | — |
| `ptah migrations tag` | Records, lists or removes a tag in the target's tracking table; two of the three write | — |
| `ptah migrations test` | Runs declarative test cases against the database named by `--db-url`, whose own help calls it a "Throwaway database URL": the cases run raw SQL and apply schemas there | — |
| `ptah migrations up` | Runs pending migrations against the target; with `--check-drift`, or an atlas.hcl drift check, it first replays the applied history into an ephemeral shadow database and compares the target with it | — |
| `ptah migrations validate` | Validates the directory against its integrity file; the dev database it names is "used to clean and replay migrations for SQL validation" | — |
| `ptah oci` | Inspect Ptah artifacts in OCI registries | group |
| `ptah oci capabilities` | Asks the registry behind a reference which features it supports, and prints them | — |
| `ptah oci copy` | Copies an artifact between two registry repositories without rebuilding it | — |
| `ptah oci fetch` | Downloads the payload of metadata attached to an OCI artifact and writes it to disk | — |
| `ptah oci inspect` | Reports what an OCI artifact declares in its manifest, without downloading the payload | — |
| `ptah oci login` | Checks a registry credential and stores it; it touches no database and writes only Ptah's own credential file | — |
| `ptah oci logout` | Removes the credential Ptah stored for a registry, leaving a Docker-placed one alone | — |
| `ptah oci referrers` | Asks a registry which metadata artifacts refer to one subject and prints them | — |
| `ptah oci reindex` | Republishes attachments a registry's referrers index does not list, so a later query finds them | — |
| `ptah oci resolve` | Asks a registry which immutable digest a mutable tag currently names | — |
| `ptah oci tag` | Asks a registry to move a tag onto an artifact it already holds; nothing is uploaded | — |
| `ptah oci tags` | Asks a registry for the tags one repository carries and prints them | — |
| `ptah oci verify` | Checks an artifact against a verification policy before anything consumes it | — |
| `ptah project` | Read a project file and report what Ptah makes of it | group |
| `ptah project adopt` | Classifies every construct a project file declares as exact, compat-only or unsupported; `--check` reports that and writes nothing, the bare verb rewrites the compat-only spellings and refuses a project declaring anything unsupported, and `--preflight` also reads the revision history in the project's database, writing nothing there | — |
| `ptah project inspect` | Reads a project file and reports which of its settings Ptah acts on and which it read and ignored; it opens no database | — |
| `ptah providers` | Inspect provider configuration, verify trusted executables and install official providers | group |
| `ptah providers check` | Starts one explicitly trusted provider to verify its identity and protocol, then closes it without opening a database | — |
| `ptah providers install` | Downloads an official provider release whose minimum contract this Ptah meets, checks it against the release's checksums.txt and stores the executable in the user cache; it opens no database and never runs the downloaded file | — |
| `ptah providers list` | Lists official provider identities and checks configured executable bytes without starting a process or opening a database | — |
| `ptah schema` | Work with desired schema definitions | group |
| `ptah schema annotations` | Exports the Go annotation metadata compiled into the binary, as JSON or a JSON Schema | — |
| `ptah schema apply` | Applies a desired schema to the target; the dev database is where "the plan is rehearsed on before touching the target" | — |
| `ptah schema approve` | Signs a saved plan file with an SSH key and writes the signature beside it | — |
| `ptah schema compare` | Reads the target and reports the difference; on Oracle alone it creates a probe table in the dev database and drops it again, to learn how that engine spells a declared generated-column expression | — |
| `ptah schema diff` | Reads live databases named by `--from` or `--to` and can replay other sources into the dev database | — |
| `ptah schema drift` | Reads the target and reports how it differs from the desired schema | — |
| `ptah schema export` | Converts one desired-schema source format into another on disk; no database is opened | — |
| `ptah schema fmt` | Rewrites HCL schema files in the repository into canonical form; no database is opened | — |
| `ptah schema inspect` | Reads a schema source and prints it; the dev database it names "is reset destructively" | — |
| `ptah schema lineage` | Traces which columns each view and routine reads and writes; `--db-url` reads the target | — |
| `ptah schema lint` | Checks the desired schema against naming and custom rules without opening a database | — |
| `ptah schema plan` | Reads the live target or builds a starting schema on the dev database and saves a fingerprinted plan | — |
| `ptah schema pull` | Downloads a desired-schema document from an OCI registry, a Git repository or an HTTPS URL and writes it to disk | — |
| `ptah schema push` | Uploads a desired-schema document from disk to an OCI registry | — |
| `ptah schema render` | Renders the desired schema as SQL with no connection at all; the dialect comes from a flag | — |
| `ptah schema security` | Reads the target's roles, grants and policies and reports security findings | — |
| `ptah schema serve` | Serves a live read-only view of the schema over HTTP; it opens a listener, which is an exposure of its own even though the database is only read | — |
| `ptah schema stats` | Counts the objects in the target and emits them as OpenMetrics | — |
| `ptah schema test` | Runs declarative test cases against the database named by `--db-url`, whose own help calls it a "Throwaway database URL": measured on PostgreSQL 17.11, a case with an apply_schema step created a table there and an exec step inserted into it | — |
| `ptah schema validate` | Reports structural problems in a desired schema without a database | — |
| `ptah schema verify-approval` | Checks a saved plan's signature against an allowed-signers file | — |
| `ptah seed` | Applies environment-scoped SQL seed files to the database it is given | — |
| `ptah skill` | List and install the agent skills Ptah ships | group |
| `ptah skill install` | Writes the agent skills compiled into the binary to where a coding agent reads them, leaving a file with the same content alone and stopping before any write at one with other content unless told to overwrite; it opens no database | — |
| `ptah skill list` | Lists the agent skills compiled into the binary, each with the description an agent reads; nothing is opened | — |
| `ptah sql` | Work with standalone SQL files | group |
| `ptah sql lint` | Lints standalone SQL files on disk and reports findings; no database is opened | — |
| `ptah version` | Prints the version, commit and build date compiled into the binary | — |
| `ptah viz` | Renders diagrams from a desired schema; no database is opened | — |
<!-- END GENERATED NATIVE COMMANDS -->

`ptah migrations ls --dir-format atlas` lists the files in file-name order, the
order Atlas reads an Atlas directory in, so `10_b.sql` comes before `9_a.sql`.
A Ptah-format directory lists in version order.

## Sources and output formats

An index cell above says what the verb does to the databases it is given; on a
namespace row it is instead the line `ptah --help` prints beside the group.
Neither shape holds an enumeration, so the verbs that accept several inputs or
write several formats cannot state the set there. The set is here. For the
flags that select within it, `ptah <command> --help` is authoritative and
[Command flags](../command-flags/) is the same inventory as a page.

| Verb | Reads | Writes |
| --- | --- | --- |
| `ptah schema render` | Go annotations, YAML, HCL, SQL, or an external command | SQL on stdout; progress and dependency diagnostics on stderr, and a `warning:` line for each declaration the target left out |
| `ptah schema inspect` | a live database, a local schema file, an `oci://` schema artifact, or an Atlas-format migration directory | HCL, SQL, or JSON; `--output` and `--split` write files instead of stdout |
| `ptah schema diff` | two schema states, each a file, a database URL, or a migration directory | migration SQL or JSON |
| `ptah schema export` | any desired-schema source | HCL, an OpenAPI 3.0 component schema, a GraphQL SDL, a Protobuf Edition 2023 definition, or reference documentation as Markdown or a self-contained HTML page |
| `ptah schema test` | a desired schema from Go annotations, a SQL or HCL file, or a live database | a throwaway database the declarative seed, SQL and assert cases run against |
| `ptah migrations import` | a golang-migrate, Goose, Flyway, Liquibase, or dbmate directory, detected unless `--from` names one | Ptah's native migration format |
| `ptah viz` | a desired schema | Mermaid, DOT, or SVG; `--security` marks the tables the schema security rules find |

Connection errors name the input that failed. Check `--db-url` for a target
connection error and `--dev-url` for a development database error. If
`schema inspect` fails to replay a directory supplied with `--schema-file`,
its diagnostic names that flag and directory.

## Rendering for a specific server

Pass an explicit `--dialect` when the output must be executable by one target.
Without it, `schema render` attempts the built-in review targets and emits
labeled output only if every target can render the schema. An unsupported
feature fails atomically with empty standard output. The combined output is a
review artifact, not one executable SQL script.

`schema render` never connects, so a bare `--dialect` renders against that
dialect's default capability preset — the newest release line Ptah has measured.
Add `--server-version` to render for the server you actually run:

```bash
ptah schema render --root-dir ./models --dialect mysql --server-version 8.0.42
```

The flag requires `--dialect`, since without one the command renders every
supported target and a single server version cannot describe all of them. A
value that names no server is refused with exit code `2` rather than quietly
ignored, and a value that resolves to something other than an exact measured
release line is applied and announced on stderr as a `warning:` line. Accepted
shapes are a dotted version such as `17` or `8.0.42` and a server banner such as
`PostgreSQL 16.3 (Debian)`, `10.11.6-MariaDB`, or `CockroachDB CCL v25.4.0`.

A banner naming a different server product than `--dialect` is refused too:
`--dialect mysql --server-version 10.11.6-MariaDB` is a contradiction, not a
request, and it would otherwise render MySQL DDL against MariaDB capabilities.
Pass the banner with the dialect it names.

`ptah sql lint` also takes `--server-version`.

## Schema file paths

Native `--schema-file` inputs use the process working directory as their path
boundary. A relative path must resolve inside that directory after symbolic
links are followed. Ptah accepts a path that temporarily contains `..` when its
resolved destination is still inside the boundary, and refuses a symbolic link
whose destination is outside it.

Pass an absolute pathname when you intentionally read a schema file outside the
working directory, such as `--schema-file /srv/schemas/app.sql`. Absolute
pathnames retain their existing reach and are not confined to the working
directory.

## Reading a server's capability profile

`ptah db capabilities` connects, reads the server's own version surface, and
prints what Ptah resolved from it. It executes no DDL and modifies no schema
object. Beyond the metadata queries any Ptah connection makes — the server's
version string, and the session's current schema or database — it adds one
statement, `SERVERPROPERTY('ProductVersion')`, and only on SQL Server. Opening
the connection is still opening a connection: a `sqlite://` URL naming a file
that does not exist creates that file, exactly as any other command reaching the
same URL would.

```bash
ptah db capabilities --db-url "$DATABASE_URL"
```

Expected output includes:

```text
Dialect:            postgres
Server version:     18.4
Server product:     postgres
Banner:             PostgreSQL 18.4 (Debian 18.4-1.pgdg13+1) on x86_64-pc-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit
Capability preset:  Postgres17 (postgres)
Preset source:      version-ladder
Support level:      certified
Release line:       18
```

`Banner` is the version string the server reported verbatim; `Server version`
and `Server product` are what Ptah parsed out of it. The three differ where it
matters most: a MariaDB reached over a `mysql://` URL reports dialect `mysql`,
product `mariadb`, and a preset resolved on the MariaDB ladder. Below the block the command
prints the reason for the support level, the non-boolean behavior values —
identifier limit, enum modeling, foreign key reference — and every capability
key marked `supported` or `unsupported`. A version that selected no exact
measured release line adds a `Note:` line naming what was planned instead.

| Flag | Value |
| --- | --- |
| `--db-url` | Database URL. Required. |
| `--format` | `text` (the default) or `json`. |
| `--connect-timeout` | Maximum time to wait for the initial connection, default `10s`; `0` disables the timeout. |

The output answers four questions that a refused or unexpected operation
otherwise leaves open:

- **Which capability set is in force.** `Capability preset` names it, and the
  dialect in parentheses names whose resolution produced the set — a version
  ladder where the dialect has one, the dialect default or a banner match
  otherwise. It is not always the dialect the URL connected as.
- **Why that set.** `Preset source` names the rule that chose it:
  `version-ladder` when the version selected an exact measured release line,
  `unmeasured-line` when the dialect's ladder answered but no measured line
  matched, `newer-than-measured` when the server is newer than the newest line
  Ptah has measured, `dialect-default` when the dialect has no ladder at all,
  and `unrecognized-banner` when the version string named no server.
- **What Ptah promises about the release line.** `Support level` and
  `Release line`, with the reason underneath. A server on a line Ptah declares
  nothing about reports `best-effort` and is not refused: capabilities are
  resolved for it and the operations they allow are performed.
- **What this server can do.** Every registered capability key appears, present
  or absent, so an absent capability is distinguishable from one this build does
  not know about.

- **What this server decided rather than its release line.** A version alone
  does not settle every key. Where the server's own configuration answers
  differently, the profile says so in its own section (see below).

`--format json` carries everything the text form shows, plus each capability
key's documentation string, as a stable sorted document. Two runs against an
unchanged server produce identical bytes, so a diff of them reports a change
that happened rather than a reordering.

### When configuration, not the version, decides a capability

MySQL 8.4 reads its foreign-key reference policy from
`restrict_fk_on_non_standard_key`. Two servers on that release therefore answer
opposite ways about what a foreign key may point at, and the release line can
only be right about one of them. `ptah db capabilities` pins a session, reads
the set that session resolves, and names every key where the two differ:

```text
Behavior:
  identifier_limit       64 characters
  enum_modeling          inline
  foreign_key_reference  indexed

Set by this server rather than by its release line:
  foreign_keys_require_indexed_reference  supported    (the release line answers unsupported)
  foreign_keys_require_unique_reference   unsupported  (the release line answers supported)
  read from this server's session settings, not from its release line
```

That is the same MySQL 8.4 release as the profile above, started with
`--restrict-fk-on-non-standard-key=OFF`. `foreign_key_reference` is read from
those keys, so it moves with them — `unique` on a default server, `indexed`
here.

A YDB cluster's feature flags decide some keys the same way. When the `ydb://`
URL names the cluster's monitoring endpoint, the YDB provider reads the flags
([Feature flags](https://github.com/stokaro/ptah-ydb-plugin#feature-flags) in
the provider's documentation list the keys they decide). A 26.2 server started with the `enable_add_unique_index` flag
reports:

```text
Set by this server rather than by its release line:
  unique_index_on_existing_table  supported  (the release line answers unsupported)
  read from this cluster's feature flags at its monitoring endpoint, not from its release line
```

Without the `monitoring` parameter Ptah does not read the flags, and the
section is absent.

The last line of the section names where the connection read the keys. For an
engine a provider serves, it is the line the provider states for its engine
(`engine.connection-capability-source`), as the YDB provider names its
monitoring endpoint above. A provider that states none gets `read from this
server when Ptah connected, not from its release line`.

A PostgreSQL database with the TimescaleDB extension installed reports
`hypertables` and `continuous_aggregates` in the same section, read from
`pg_extension` rather than from a session setting:

```text
Set by this server rather than by its release line:
  continuous_aggregates  supported  (the release line answers unsupported)
  hypertables            supported  (the release line answers unsupported)
  read from the extensions installed in this database (pg_extension), not from its release line
```

Each key is listed under the source that decided it, so a server where two
sources changed keys prints two groups, each followed by its own source.

The section is absent when the version decided everything, which is the
ordinary case: a server whose configuration matches its release line renders
exactly what it rendered before the refinement existed. In `--format json` the
same information is the `configuration_refinements` array, omitted when empty.

The refinement reports; it does not change the server. Ptah reads settings and
plans by them, and never enables a database feature or writes a server
variable.

## Selecting what a comparison holds

`ptah schema compare` and `ptah schema drift` take the selectors `ptah schema diff`
takes, with the same meaning. Liquibase keeps `databasechangelog` and
`databasechangeloglock` in the selected schema by default, and Flyway keeps
`flyway_schema_history` there. The desired schema declares none of them, so without
a selection `schema drift` reports `tables_removed` and `schema compare` prints
`DROP TABLE` for each:

```bash illustration
ptah schema drift --schema-file schema.sql --db-url "$DATABASE_URL" --schemas public \
  --exclude public.databasechangelog --exclude public.databasechangeloglock
```

An excluded object leaves the exit code, the findings, the inventory and the
reconciling SQL, and a table's declared reference rows leave with it. Any other
difference is still reported.

An excluded role is left as the database holds it. The objects it owns are
still planned, and a view or a materialized view keeps the role as its owner: a
plan that drops the view and creates it again gives it back to the role, and
the plan's `before_plan` names the role.
[PostgreSQL](../../databases/postgresql/#view-and-materialized-view-owners)
gives the rule. A rebuilt
[logical replication publication](../../databases/postgresql/#logical-replication-publications)
goes back to its owner too, with or without a selector.

A drop that would remove an object the selection leaves out is not planned. A
table the desired schema does not declare stays while it holds an excluded
column, index, constraint or trigger, and a MySQL or MariaDB database stays
while it holds an excluded object. `schema drift` counts each such drop under
[`removals_blocked`](../drift-findings/#blocked-drops), and `schema compare` and `schema diff` print a warning that
names the object and the ways out. The table stays as the database holds it,
so no key, index, constraint or trigger of it reaches the SQL or the findings
either. `schema apply`, `schema plan`, `migrations plan` and `migrations
generate` refuse the run with the same text, because a plan without the drop
would not converge.

A selector that takes every object of a kind blocks no table drop, at any
scope: `*[type=trigger]`, `db.*[type=trigger]`, `db.u.*[type=index]` and
`*[type=constraint]` say the run does not manage that kind, and the trigger,
index or constraint goes with the table the run drops. This holds whether or
not the read lists the kind, and an account that cannot read a kind takes such
a selector to plan at all. A selector that names objects, such as `db.u.trg`,
`db.u.t*[type=trigger]` or `*.*.c`, still blocks the table that holds one. So
does a selector that may take a column, such as `*[type=column]`, because a
column holds the table's rows.

| Flag | What it does | When it selects nothing |
| --- | --- | --- |
| `--exclude` | Subtracts from both sides | A warning on standard error, and the selector in `unmatched_exclude` of the JSON report; the comparison and the exit status do not change |
| `--include` | Keeps only what it selects on both sides | Refused with exit `2` |
| `--schemas` | Limits the database read and selects both sides: an object outside the named schemas leaves both sides | An empty result alone is not refused |

A program that reads JSON output finds the exclude selectors that matched
nothing in the document rather than on standard error. `unmatched_exclude`
lists them as written, in the order the warning names them, in the documents of
`schema drift --format json` and `schema plan --format json`. The run document of
`migrations up --check-drift --format json` lists them in
`drift_check.unmatched_exclude`, and `migrations drift --format json` in
`check.unmatched_exclude`. The field is absent when every selector matched.
`schema compare` prints no JSON document.

A MySQL or MariaDB URL that names one database accepts only that database's
exact URL spelling in `--schemas`. A conflicting list is refused before
connecting. To select several databases with a whole-server command, remove
the database from the URL and name them in the list.

Under `--include` or `--schemas`, a selected object that depends on an object the
selection leaves out is refused with exit `2`, and the diagnostic names both. An
account that cannot see a whole kind on MySQL or MariaDB
[can leave the kind out](../../databases/mysql/#a-run-that-does-not-depend-on-a-kind).

`--include` names tables, views and the other top-level objects. A table it
selects keeps its columns, indexes, constraints, triggers, comments and grants
on both sides, and on PostgreSQL its row-level security policies and its
`ENABLE` and `FORCE` switches too. A change to any of them is reported and
applied the same way as without `--include`. A child cannot be selected on its
own: `--include 'notes_owner[type=policy]'` is refused with exit `2`, and
`--include notes_owner` names no object, so it is refused with exit `2` too.

`--exclude` names a row-level security policy through its table, as it names
an index, because PostgreSQL makes a policy name unique only on its table:
`--exclude 'notes.notes_owner[type=policy]'` leaves out the policy
`notes_owner` on `notes` and keeps a policy of the same name on another table.
Where the run covers every schema, `public.notes.notes_owner[type=policy]`
names the same policy. A selector that names a policy by its schema and its own
name, such as `public.notes_owner[type=policy]`, names no policy and is reported
as matching nothing. `*[type=policy]`, `public.*[type=policy]` and
`notes.*[type=policy]` leave out every policy, every policy in `public`, and
every policy on `notes`.

A ClickHouse row policy is named the same way, through its table, and
`[type=row_policy]` names a ClickHouse row policy alone. A selector that names
every row policy, `*[type=policy]` or `*[type=row_policy]`, keeps a ClickHouse
read away from `system.row_policies` altogether; see
[Row policies](../../databases/clickhouse/#row-policies). A selector that names
every object of a kind an owner models is never reported as matching nothing,
since the read may leave that kind out for it.

`--exclude` names a PostgreSQL `EXCLUDE` constraint through its table, as it
names a check constraint: `--exclude 'rooms.room_slot[type=constraint]'` keeps
the constraint `room_slot` on `rooms`, and `public.rooms.room_slot` names it
where the run covers every schema. `[type=index]` names it as well, since the
index that enforces the constraint carries its name.

Excluding a column of a composite primary key keeps the whole key out of the
comparison. Ptah does not plan a shorter key on the remaining columns.

`--exclude` names a primary key, a `UNIQUE` constraint and a `CHECK` constraint
through their table in the same way. `--exclude
'kinds.kinds_code_key[type=constraint]'` keeps the unique constraint
`kinds_code_key` and the index that enforces it. `[type=index]` names a primary
key or a `UNIQUE` constraint, whose index carries its name, and `[type=check]`
names a `CHECK` constraint. A foreign key answers `[type=fk]`,
`[type=foreign_key]` and `[type=foreign-key]`. The Atlas community binary keeps
a foreign key only under `[type=fk]`;
[retained divergences](../../atlas/retained-divergences/#a-constraint-an-exclude-selector-names)
records the difference. A `UNIQUE` written on a column is named by the name
the server gives it: `kinds_code_key` on PostgreSQL, the column's name on MySQL
and MariaDB. A name the target's server does not give the key names another
object: on PostgreSQL, `kinds.code[type=index]` names an index called `code`,
never the column's `UNIQUE`.

A primary key declared without a name is named by the database's primary key on
the same table, since the comparison pairs the two keys whatever each is called:
`pk_kinds` for a key an author named, or `kinds_pkey` on a table renamed to
`types` that kept it. Where the table holds no key, the name the server gives a
new one names it: `kinds_pkey` on PostgreSQL, `PRIMARY` on MySQL and MariaDB.
The primary key's columns keep the `NOT NULL` the key gives them, and `schema
compare` reports no difference on them. A `UNIQUE` constraint or a foreign key
the selector keeps does not keep `NOT NULL` on its columns: their nullability is
the declaration's.

On MySQL and MariaDB, `--exclude 'kids.kids_parent_fk[type=foreign_key]'`
also leaves out the index the server built for the foreign key, under the key's
name or, for a key written without one, under its first column's.

A foreign key into a table `--exclude` leaves out names a table the server
keeps, so the desired schema may declare it without declaring the table:
`--exclude parents` with `kids (parent_id) REFERENCES parents (id)`, qualified
or not. Beside `--schemas` the same holds: `--schemas app --exclude
app.parents` keeps the key out of scope with the table. A table that
`--schemas` or `--include` leaves out is still refused, because the selection
does not hold it. The first apply adds the key, and the next compares it with the key the
server holds and plans nothing. A key into an excluded table that the desired
schema leaves out is not dropped, and on MySQL and MariaDB the index the server
built for it stays with it.

An index the author declared stays in the comparison even where the key stands
on it, so a desired schema that leaves it out drops it. `DROP INDEX` alone
answers `ERROR 1553` while the key needs the index, so the plan gives the key an
index of its own over the key's columns, in the key's order, in the same
statement:
`ALTER TABLE kids DROP INDEX kids_parent_idx, ADD INDEX kids_parent_fk (parent_id)`.
The new index takes the name the server gives the index it builds for the key,
and a comment above the statement says why it is there. The selector leaves
that index out with the key, so the next run plans nothing.

A selector that leaves out every constraint, such as `*[type=constraint]`,
leaves out the index the server built with each key too. On MariaDB an account
that holds only `SELECT` gets the same plan;
[MySQL and MariaDB](../../databases/mysql/#a-run-that-does-not-depend-on-a-kind)
says how its read finds the keys.

On SQLite, a plan changes most of a table by writing a new one from the
declaration and copying the rows. A part of the table that a selector keeps out
of scope is not in the declaration, so the plan carries it into the new table
from its live definition: a column with its values, type, collation, default
and place among the columns, an index, a trigger, a `CHECK`, a `UNIQUE` and a
primary key the declaration leaves out. A column with `AUTOINCREMENT` keeps
the keyword on its own `PRIMARY KEY` clause where the declaration holds no
primary key. `--exclude 'kinds.extra[type=column]'` keeps the column `extra`
and its values while the plan drops another column, and `*[type=index]` keeps
every index, the `UNIQUE` and primary key that SQLite enforces with an index
included. A selector that leaves out every column of a table, such as
`kinds.*`, leaves out the table's constraints with them.

A view, or a trigger of another table, that names the rebuilt table stays as it
is, whether it is declared or kept out of scope;
[SQLite](../../databases/sqlite/#what-a-rebuild-still-refuses) says how the
rename leaves it alone.

Where a part cannot be carried as it stands, the plan names it and stops before
any change. A part is refused when it reads a column the new table drops: a
trigger, a `CHECK`, a generated column, a view, a constraint over the column,
and an index whose columns, key expression or `WHERE` clause read it. A primary
key beside the one the declaration holds is refused too, and so is a column with
`AUTOINCREMENT` beside a declared primary key, since SQLite takes the keyword
only on the column's own `PRIMARY KEY` clause. Keep the column, or exclude the
whole table.

On Oracle, a `UNIQUE` constraint written with `USING INDEX` and an index of
another name leaves that index in the comparison. A desired schema
that leaves the index out plans `DROP INDEX`, which Oracle refuses with
`ORA-02429`; exclude the index as well.

Use `ptah migrations plan --replay --dev-url sqlite://dev.db --migrations-dir migrations --schema-file schema.sql`
to preview a change against migration history without connecting to a target.
The command checks the directory and replays its contents on the disposable
database. Ptah resets that database after the comparison. Omit `--db-url`.
Use the same inputs with `migrations generate` to write the files.

`ptah migrations plan` and `ptah migrations generate` take `--exclude` and
`--include` with the same meaning, the include applied after the exclusion. The
selection reaches the desired schema, the current state read from the database
or replayed from the migration directory, and the shadow check;
[Generate migrations](../../versioned/generate/#leave-objects-out-with---exclude)
describes it.

The `exclude` list of the project file subtracts the same way on each of these
verbs, and on `schema serve`, `migrations up --check-drift` and
`migrations down --plan`, which take no `--exclude`. `--exclude` and
`PTAH_EXCLUDE` add to that list and never replace it, so a one-off selector
cannot bring back an object the file protects. The Atlas community binary
replaces the list instead; [Objects another tool owns](../configuration/#objects-another-tool-owns)
gives the rule and the measurement.

## What a machine reads, and from where

Read JSON results from **stdout** and diagnostics from stderr.
When a verb runs in JSON mode and exits 2, read its report or a failure
document with `command`, `contract_version` and `error.message`. This includes
both lint verbs. Invalid command lines rejected before the run print only a
diagnostic. See [Exit codes](../exit-codes/) for how to identify a target
database failure.

Check `contract_version` before you read a report. It is the version of that
command's document, and a reader that does not know it should refuse the
document. It rises when a field changes meaning or leaves, and a new field does
not raise it. `command` names the command that defines the document. Read both
by name, since their place in a document can differ. They are in the documents of
these commands:

- `migrations up`, `down`, `status`, `log`, `lint` and `drift`
- `migrations rollout plan`, `run` and `resume`
- `schema plan`, `apply`, `drift`, `lineage` and `security`
- `db capabilities` and `db vulnerabilities`
- `sql lint`

Exit 1 keeps the result. `ptah schema drift --format json`
writes its report to stdout and exits 1 when there is drift,
`ptah migrations status --format json --exit-code` writes its report to stdout and
exits 1 when migrations are pending, and `ptah migrations lint` and
`ptah sql lint` write their reports to stdout and exit 1 when a finding reaches
the failure threshold.

On exit 0 or 1, the lint verbs write reports to stdout in every format, including `text` and
`json` for `ptah sql lint`, and `text`, `json`, `github-actions`, `sarif` and
`gitlab` for `ptah migrations lint`. A note such as a rule running without the
input it reads goes to stderr, so stdout stays a document a consumer can decode.
A CI step can redirect stdout to a file and still fail on the exit code in the
same run.

Exit `0` means success, `1` an expected negative result, and `2` a command or usage error.

## The banner, and where it is not

Run `ptah` with no arguments in a terminal and it prints the Ptah wordmark, the
build version and `https://ptah.run` above the command list. `ptah-compat` and
`ptah-ls` print the same wordmark under their own names.

It appears only when the stream it would be written to is a terminal. Redirect
stdout, pipe it, capture it in CI, or read it from a program, and the output is
what it was: the entry screen alone, byte for byte. A `--help`, a `help`, and a
`--version` never carry it either — those are explicit requests whose output is
already parsed.

Two of the binaries take that further. `ptah-ls` writes its banner to **stderr**,
never to stdout, because stdout is the language-server protocol stream and a
client reads framed messages off it. `ptah-compat` under
`PTAH_ATLAS_STRICT_COMPAT=1` carries no banner at all, whatever the stream is:
the strict profile is the Atlas Community Edition surface, and the community
binary prints no banner.

## What an inference verb does not imply

No `ptah inference` verb implies another. A backfill finishing does not mean
the corpus is right; verification passing does not mean anything has cut over; and
cutting over does not make the old generation disposable. The task-oriented
walkthrough is [Inference migrations](../../inference/overview/).

## An AI client, over MCP

`ptah mcp` speaks the Model Context Protocol on stdin and stdout, so an AI
client or coding agent can drive Ptah's operations directly. It is not a command
to run by hand: a client starts it and speaks the protocol to it.

Eight reading tools, each forwarding to the operation that already owns the work:

| tool | answers |
| --- | --- |
| `describe_session` | what this session may do, and what it can reach |
| `validate_schema` | structural problems in a declared schema, for one dialect, with no database |
| `render_schema` | the DDL a declared schema becomes, in dependency order |
| `schema_lineage` | which base columns feed each view column |
| `search_docs` | what Ptah's own documentation says about a question, with the document and heading it came from |
| `read_database` | the schema a live database currently holds |
| `inference_plan` | what changing an embedding model would do, what blocks it, and what text would leave the database; runs no SQL from the specification |
| `inference_status` | how far a generation run has got, and why a cutover is blocked |

Three of Ptah's own reading verbs are absent — `schema inspect`, `schema diff`
and `migrations lint` — because each needs a scratch database Ptah resets
destructively. Run those from the CLI; the guide linked below states the rule.

`--provider-config` and `--provider-engine` serve the configured database
through an executable provider, as they do for the native commands, and the
inference tools then read the provider's embedding store. No tool argument
names a provider.

`--workspace` adds three artifact tools -- `read_artifact`, `preview_patch`
and `apply_patch` -- confined to the directories `--migrations-dir`,
`--schema-dir` and `--tests-dir` name.
Writing stays refused until `--allow-write` names an artifact class, and a named
class asks for approval per patch unless `--auto-approve` says otherwise.
Applying anything to a database is unavailable on this surface at any setting.
[AI and agents](../../operate/ai-agents/) routes to MCP setup, permissions,
patch workflow, troubleshooting, and tool reference.

Credentials are the client's to supply. The server holds none, stores none, and
sends nothing anywhere: it runs locally and talks to whatever the caller names.

The transport is stdio. A remote one brings authentication, which is a security
surface this release does not open.

## A model of your own

`ptah assist` talks to a model you choose, through a key you hold: a hosted API,
a gateway your organization runs, or one running on this machine. There is no
Ptah account and no Ptah-hosted model.

`ptah assist` holds a conversation and `ptah assist explain` asks one question:
either way the model calls Ptah's tools, and every call goes through the same
surface `ptah mcp` serves, over an in-memory transport. The answer is the
model's words and the tool trace is what Ptah did; `--trace` prints both, and a
run where no tool answered says so.

Conversations are saved to `.ptah/sessions/` in the project, one JSON object per
line; `--ephemeral` keeps no record and `--resume` continues an earlier one.
`ptah assist explain --format jsonl` prints those same records to stdout as they
happen, so a program reading a pipe and a program reading a saved session are
reading one format.

`ptah assist context` prints exactly what a question would send to the provider
and sends nothing, built by the same code that builds the real request. Every
run then reports how many bytes of project content actually went.

`ptah assist provider list` reports
the profiles this machine can reach, including ones inferred from a key already
in your environment, and `ptah assist provider test` measures whether one works
-- reachable, credential accepted, model served, and tool calling available,
which is the capability the workflow requires. The check sends nothing about
your project.

A profile carries a credential REFERENCE such as `env:OPENAI_API_KEY`; a key
written into configuration is refused, and Ptah stores none.
[Use Ptah Assist](../../operate/ai-assist/) is the task guide.

## A live view

`ptah schema serve` runs an HTTP server that renders the declared schema and how
a live database differs from it, re-reading both on every request. Every route
answers `GET` and `HEAD` and nothing else, and no code path writes to the
database. Nothing about it becomes a dependency of a migration.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--addr` | `127.0.0.1:7070` | Listen address. The address is read back from the listener, so `127.0.0.1:0` prints the port that was chosen. |
| `--refresh` | `30s` | Self-reload interval as a Go duration. `0` serves a page that does not reload. |
| `--title` | `Schema dashboard` | Heading, browser title and sidebar name. |
| `--root-dir` | working directory | Go annotation tree to read the declared schema from. Repeatable. |
| `--schema-file` | none | SQL, YAML, HCL or DBML file to read the declared schema from. Repeatable, and combines with `--root-dir`. An `oci://` reference is refused before the server listens. |
| `--schemas` | URL scope | Comma-separated schemas the database read is limited to. Empty reads what `schema apply` reads: the schemas the URL covers and every schema the desired schema names. |
| `--db-url` | none | Database to compare against. Required. |

[Serve a live schema view](../../schema/serve/) is the guide.

## Schema documentation

`ptah schema export` carries two targets that write a schema as a document for a
person: `--to markdown` and `--to html`. Both read the desired schema from any
source and connect to no database.

| Target | Output | Diagram |
| --- | --- | --- |
| `markdown` | One Markdown document written to stdout, or to `--output`. | none |
| `html` | One self-contained HTML file: the styling and the diagram sit inside it, and opening it fetches nothing. The one address it carries is the Ptah link in its footer. | inline SVG, laid out by Ptah |

`--title`, `--include-tables` and `--exclude-tables` apply to both.
[Generate schema documentation](../../schema/document/) is the guide.

## Plan approval

`ptah schema approve` signs a saved plan file with an SSH key,
`ptah schema verify-approval` checks that signature against an OpenSSH
`allowed_signers` file, and `ptah schema apply --plan <path> --require-approval`
refuses a plan that does not verify. `ssh-keygen` performs both halves, in the
`ptah-plan` namespace, over the plan document byte for byte; Ptah implements no
cryptography of its own.

Three outcomes stay distinct, because they call for different actions:

| Outcome | Meaning | Exit |
| --- | --- | --- |
| unapproved | no signature beside the plan — nobody reviewed it | `2` |
| unverifiable | the plan changed after approval, an unlisted key signed it, or `ssh-keygen` could not run | `2` |
| approved | verified, and the signer is named on stdout | `0` |

| Flag | Verb | Meaning |
| --- | --- | --- |
| `--plan` | `approve`, `verify-approval` | Path to the plan file. |
| `--key` | `approve` | Private key `ssh-keygen` signs with. |
| `--allowed-signers` | `verify-approval`, `apply` | Approver list. Default `./.ptah/allowed_signers`, resolved against the working directory. |
| `--signer` | `verify-approval` | Require the approval to belong to one named principal. |
| `--require-approval` | `apply` | Refuse a `--plan` that carries no verifying approval. |

[Plan and approve changes](../../direct/plan-and-approve/) is the guide.

## Staged rollouts

`ptah migrations rollout` applies one versioned migration release to the
databases a rollout definition lists, in stages:

| Verb | What it does |
| --- | --- |
| `plan` | Validates the definition and prints its stages, contacting nothing. |
| `run` | Binds the release, writes a new state file, and runs `ptah migrations up --format json` for each target in a process of its own. |
| `resume` | Reads every started target back from its revision table and continues the recorded run. |

`run` and `resume` exit `0` when every stage succeeded and `1` when a stage
failed or was blocked. [Roll a release out in stages](../../operate/staged-rollout/)
is the guide, and [Rollout definition and state](../rollout-definition/) lists
every key and status.

## Column lineage

`ptah schema lineage` derives column-to-column dependencies from the view,
materialized-view and routine bodies a schema declares, and the tables and
columns a routine writes. Without `--db-url` it reads a declared schema and
contacts nothing.

A body it cannot fully resolve is reported under `undecided` with a reason
rather than omitted, because "nothing reads this column" and "I could not tell"
call for different decisions.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--schema-file` | none | Schema file to read. Repeatable. |
| `--root-dir` | working directory | Go annotation tree to read instead. Repeatable. |
| `--dialect` | `postgres` | How the source is parsed. Not a render target. |
| `--db-url` | none | Read the database instead of a local source. `PTAH_DB_URL` sets it too, and then the run connects even when `--schema-file` is given. |
| `--schemas` | connection default | Comma-separated schemas to read from the database. |
| `--connect-timeout` | `10s` | Limit the initial connection. Set `0` to disable it or set `PTAH_CONNECT_TIMEOUT`. |
| `--format` | `table` | `table`, `json`, or `dot` for a Graphviz digraph. |

The run exits `0` whether or not any view landed in `undecided`, so a gate reads
the `undecided` key of the JSON output.
[Trace view column lineage](../../schema/lineage/) is the guide.

## Schema object counts

`ptah schema stats` reads a live database and writes one OpenMetrics gauge per
object kind, ending with a literal `# EOF` line. The selected build determines
the family list, independently of the target. Runs of that build emit the same
names in the same order. A zero counts captured values; it does not establish
that inspection covered every object of that kind. An unavailable feature
reporter fails the command before it writes the scrape.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--db-url` | none | Database to read. Required; a `ptah.yaml` `url:` does not satisfy it. |
| `--connect-timeout` | `10s` | Limit the initial connection. Set `0` to disable it or set `PTAH_CONNECT_TIMEOUT`. |
| `--schemas` | connection default | Comma-separated schemas. Selects what is counted on the PostgreSQL family, and adds a `schemas` label carrying the flag's value as one string on every engine. |

Every gauge is named `ptah_schema_<kind>` and carries a `dialect` label. The
`HELP` line of each family names what it counts;
[Count schema objects](../../schema/stats/) is the guide and shows the complete
set.

## Schema security findings

`ptah schema security` reads a live database and reports findings over what it
declares — who holds which privilege, which tables are reachable with no
row-level policy, which routines run as their owner.
`--connect-timeout` or `PTAH_CONNECT_TIMEOUT` limits the initial connection
to `10s` by default. Use `0` to disable that limit.
[Report schema security findings](../../schema/security/) is the guide; this
section is the per-code and per-engine detail behind a report.

The rules:

| Code | Finding | Severity |
| --- | --- | --- |
| `RLS01` | a PostgreSQL role with `BYPASSRLS` can reach a table protected by row security | warning |
| `PRV01` | a table granted without row-level security, or a view whose grants call for a review of the underlying tables; a grant on a routine, a sequence or a synonym is not one | info |
| `PRV02` | a `SECURITY DEFINER` routine, which runs with its owner's privileges | info |
| `PRV03` | a privilege granted to `PUBLIC`, which every current and future role holds | warning |
| `ROL01` | a role holding privileges on an object it was not observed using | warning |
| `ROL03` | two roles held by one member that grant nearly the same privileges | info |
| `ROL04` | a role that cannot log in and that nobody holds | info |
| `OWN01` | objects owned by a role that can log in | info |
| `OWN02` | an object whose owner revoked from itself privileges PostgreSQL gives an owner by default | warning |
| `roles/read-reach` | a role that can read more than `--reach-warn` percent of the relations (default 50), or more than `--reach-error` percent (default 100, which never reports) | warning, error |
| `roles/write-reach` | a role that can change the rows of more than `--reach-warn` percent of the relations, or more than `--reach-error` percent | warning, error |

`ROL01` needs something no catalog keeps. A privilege is not use: a role holding
`SELECT` on a table it has never read looks identical, in every catalog Ptah
reads, to one that reads it hourly. PostgreSQL's `pg_stat_user_tables` counts
scans without attributing them to a role, `pg_stat_statements` attributes to a
`userid` but is an optional extension that records statement text rather than an
object graph, MySQL and MariaDB keep no equivalent, and SQL Server's
`sys.dm_db_index_usage_stats` attributes nothing to a principal.

So the observation is supplied rather than read. `--role-usage <file>` takes a
JSON list of what something else saw — an audit stream, `pg_stat_statements`, a
proxy log. Without the flag `ROL01` reports itself skipped; with it, every grant
to a named role on an object absent from the list is reported.

Use `function` or `procedure` as the kind for a routine. Include its argument
types in the name, such as `app.copy(integer)` or `wipe()`, so each overload
has a separate usage record. `PRV03` groups `PUBLIC` privileges by object, including default `EXECUTE` privileges visible in PostgreSQL
routine grants.

The severity is `warning` rather than `error` because the signal is a window,
and a window is evidence of absence only for as long as it covers — a quarterly
job that did not run inside it holds a privilege the rule will name. Grants to
`PUBLIC` are left to `PRV03`, which has the better remedy for them.

`ROL03` and `ROL04` read the server's role graph — who holds which role — so they
run against a live database and report themselves skipped anywhere that graph was
not read. The PostgreSQL family reads it from `pg_auth_members`, MySQL from
`mysql.role_edges`, MariaDB from `mysql.roles_mapping`, SQL Server from
`sys.database_role_members` — where the fixed roles every database ships with,
and `public`, are excluded on the role side, because a membership nobody wrote
is not a finding — and YDB from `.sys/auth_group_members`. On YDB a role is a
user or a group and only a group has members, so `ROL04` names a group nobody
is in and a user that may not log in.

`OWN01` reads ownership from the PostgreSQL family, SQL Server and YDB, where
the scheme service reports the owner of the database, each directory and each
table, and `.sys/auth_users` whether that owner may log in. An owner that
`.sys/auth_users` does not list, such as `root@builtin`, or `metadata@system`
on the resource pool `default`, has a login state the read cannot establish.
`OWN01` names such an owner under `Not checked here:` and still checks the
others. MySQL has no object owner to read — a routine has a `DEFINER` and a table has nothing — so the
rule reports itself skipped there rather than answering from a concept the engine
does not have.

`roles/read-reach` and `roles/write-reach` count a role's tables, views and
materialized views (the write rule leaves materialized views out) through its
grants on whole relations, grants to `PUBLIC`, the roles it can use
through membership, ownership and grants on a whole database, and through access
no grant on a relation states. The engines read that access this way:

- PostgreSQL reads superuser and membership in `pg_read_all_data` or
  `pg_write_all_data`.
- MySQL and MariaDB read the privilege columns of `mysql.user`, the privileges a
  role holds on every database, and the database-level grants. Of those, each
  role counts only the one row the server applies to a session with that role
  active, a pattern that reaches the database included, or every row that may
  apply where the server's order between them is not established.
- Every other engine reports both rules skipped, CockroachDB and YugabyteDB
  included, whose `admin` and `yb_superuser` roles give the same access and are
  not read, because a reach measured without that access reports such a role
  as reaching nothing.

`OWN02` reports one finding per object whose owner revoked from itself privileges
PostgreSQL gives an owner by default, naming the owner and what it lacks. It reads
the owner's own ACL entry, so a privilege the owner reaches through `PUBLIC` or a
group is still missing. It reads the database alone: a revoke a schema file
declares is reported too, and `schema compare` is where a file decides whether the
privilege is managed. It runs where `OWN01` runs.

`OWN01` reports **one finding per owning role**, not one per object: an owner is
not a grant, so whoever holds that role's password can drop or alter everything
it owns and no revoke takes that away. It commonly fires — PostgreSQL makes the
creating role the owner — which is why it is `info` and why it is aggregated: a
row per table would bury every other finding.

Two details decide whether it answers at all:

- **The login flag is read from the catalog** beside the owner rather than looked
  up in the described roles, so the rule still answers where the owner is a role
  Ptah does not describe — the bootstrap superuser owns everything on a default
  PostgreSQL database. On SQL Server the same question is
  `authentication_type_desc`: `dbo` reports `INSTANCE`, while `guest` and a user
  created `WITHOUT LOGIN` report `NONE` and are nobody's password.
- **An object with no owner of its own** is owned by its schema's owner on SQL
  Server, which is what most objects are, so the read resolves through the schema
  rather than skipping them.

An edge granted **with admin option** is the right to grant a role onward rather
than evidence somebody uses it, and neither rule counts it. That is measured
rather than stylistic: `CREATE ROLE` on MariaDB inserts an admin edge from the
creator by itself, so counting those would make `ROL04` unable to fire on any
MariaDB server and would make `ROL03` name the creator on every one. The cost is
stated: an explicit `WITH ADMIN OPTION` grant to a real user is ignored too, so
`ROL04` can name a role one administrator could also use — a finding a reader
can dismiss beats one that never appears. `ROL03` reports a pair when they share at least two privileges and at
least half of the smaller role's set; one shared privilege is a coincidence on
any real schema. A login role with no members is not `ROL04`: it is its own
principal, and reporting every application account would bury the rule.

Severities are the ones the rest of Ptah speaks: `info` reports and never
blocks, `warning` asks for review, `error` blocks. `--fail-on error` (the
default), `any`, or `none` decides the exit code, spelled the way
`ptah migrations lint` spells it. Only `roles/read-reach` and `roles/write-reach`
can report at `error`, and only once `--reach-error` is below 100, so the
default passes on every finding unless that threshold is set; `--fail-on any`
gates on every finding.

`--format json` emits the same findings as a document, each with its structured
detail — the privileges, the roles, the routine's language — so a pipeline can
group or diff them without parsing prose.

A rule that cannot run is listed under `Not checked here:` with its reason,
because a rule that quietly did not run is indistinguishable from one that found
nothing. Row-level security has no meaning on a target that does not model it,
so `PRV01` reports itself skipped on MySQL and SQLite.

A connection that may not read the server's roles is refused rather than
analyzed, on every engine: every rule about roles would answer over an empty
set and report an access model nobody saw. The read decides, when the server
refuses the role catalog: YDB's `.sys/auth_*` tables, MySQL's and MariaDB's
`mysql.user`, ClickHouse's `system.roles` and Oracle's role views, or a
provider's read that leaves roles uninspected. Connect as an account that may
read them.

PostgreSQL's own `USAGE` on schema `public` to `PUBLIC` is excluded by name,
because a finding present in every database is one a reader learns to skip.
`CREATE` on that schema is not excluded — PostgreSQL 15 revoked it from `PUBLIC`
by default, so a database that grants it is stating something.

## OCI transport behavior

These native commands resolve an `oci://` reference, each through the flag
named beside it:

| Native command | OCI source flag | Artifact |
| --- | --- | --- |
| `ptah migrations up` | `--migrations-dir` | migration directory |
| `ptah migrations status` | `--migrations-dir` | migration directory |
| `ptah migrations drift` | `--migrations-dir` | migration directory |
| `ptah migrations ls` | `--migrations-dir` | migration directory |
| `ptah migrations show` | `--migrations-dir` | migration directory |
| `ptah migrations down` | `--migrations-dir` | migration directory |
| `ptah migrations rollout run` | `--migrations-dir` | migration directory |
| `ptah migrations rollout resume` | `--migrations-dir` | migration directory |
| `ptah migrations lint` | `--migrations-dir` | migration directory |
| `ptah migrations validate` | `--migrations-dir` | migration directory |
| `ptah schema render` | `--schema-file` | desired schema |
| `ptah schema validate` | `--schema-file` | desired schema |
| `ptah schema export` | `--schema-file` | desired schema |
| `ptah schema inspect` | `--schema-file` | desired schema |
| `ptah schema lineage` | `--schema-file` | desired schema |
| `ptah schema lint` | `--schema-file` | desired schema |
| `ptah schema compare` | `--schema-file` | desired schema |
| `ptah schema drift` | `--schema-file` | desired schema |
| `ptah schema plan` | `--schema-file` | desired schema |
| `ptah schema apply` | `--schema-file` | desired schema |
| `ptah schema push` | `--schema-file` | desired schema |
| `ptah schema test` | `--schema-file` | desired schema |
| `ptah migrations plan` | `--schema-file` | desired schema |
| `ptah migrations generate` | `--schema-file` | desired schema |
| `ptah sql lint` | `--schema-file` | desired schema |
| `ptah viz` | `--schema-file` | desired schema |

`migrations lint` can attach its canonical report with `--attach`, and a plan
with exactly one OCI schema source can attach its canonical safety report. Use
digest pins for reproducible runs and reserve `--plain-http` for an explicitly
trusted local registry. See [OCI registry
artifacts](../../operate/oci-registry/).

Every command that resolves an `oci://` source registers `--plain-http`, and
neither that pairing nor the table above is maintained by hand: a test walks the
built command tree for `--schema-file`, `--dir` and `--migrations-dir`, requires
every command whose value reaches the OCI loader to register the flag, drives it
at a registry to prove the value reaches the client rather than merely parsing,
and then requires the rows here to be exactly that set. A verb that starts or
stops resolving the scheme fails that test until this table says so.

`migrations validate --migrations-dir oci://...` answers the integrity question on the
artifact itself, with no database and nothing executed. Over a tag a successful
run adds the movable-tag qualifier on standard error, naming the digest the tag
resolved to; a digest-pinned reference prints nothing extra. `migrations hash`
refuses `oci://` by design, because it writes the integrity file back into the
directory it hashed and a registry artifact is immutable.

`ptah schema push` and `ptah migrations push` print a receipt for a person by
default. `--format reference` prints only the pinned reference of the manifest
the push wrote, and `--format json` prints one document whose first five fields
are those of `ptah oci resolve --format json`, followed by the artifact type,
the tags the push applied and its version tag. The reference is built from the
manifest the push wrote, never from a tag read back afterwards. A push that
fails prints nothing on standard output, and both machine formats refuse an
`oci-layout://` destination, which has no pinned reference. See [Read the result
of a push from a
script](../../operate/oci-registry/#read-the-result-of-a-push-from-a-script).

`ptah oci referrers <oci-reference>` lists direct attachment descriptors.
`--type` accepts `all`, `lint`, `plan`, or `deployment`; `--format` accepts
`text` or `json`. Unqualified subjects resolve to `:latest`, tags resolve to
their current manifest, and digest subjects remain immutable. Docker
credentials and HTTPS are the defaults; `--plain-http` is only for an
explicitly trusted local registry. The command lists metadata; `ptah oci fetch`
returns the payload.

`ptah oci resolve <oci-reference>` prints the pinned reference a tag currently
names, so a pipeline can record the digest once and pass it to every later step
instead of resolving the tag again at each one. `--format json` adds the
descriptor's media type and size. For an `oci-layout://` directory it prints the
digest alone, because a layout reference selects by tag only, and the JSON
document has no `pinned_reference`.

`ptah oci inspect <oci-reference>` reads the manifest and stops there: artifact
type, subject, annotations, and each file layer's name, media type, size, and
digest, without downloading the files. It also reports how each referrer was
discovered. Ptah writes both the standard referrers index and its own
content-derived durable tag, and a referrer reported as `durable-tag` was
returned by the second mechanism alone — Ptah finds it and another OCI client
may not. `--no-referrers` skips that lookup. It reads an `oci-layout://`
directory the same way.

`ptah oci fetch <oci-reference>` returns the bytes of an attached report, which
is how Ptah reads back the lint, plan, and deployment reports Ptah published.
Selection never guesses: one candidate is fetched, several are refused with the
digests printed. Narrow with `--type`, or name one with `--digest`. The same
rule governs the files inside the chosen referrer — one is written, several
require `--file`. `--output` writes to a path instead of standard output. The
reference can name an `oci-layout://` directory, as it can for
`ptah oci referrers`.

`ptah oci tags <oci-reference>` lists the aliases a repository carries, which
is the view that says which of them exist before a promotion moves one. It also
lists the tags of an `oci-layout://` directory.

`ptah oci tag <oci-reference> <tag>...` moves an alias onto an artifact that
already exists. Promotion through a push re-derives content that was already
reviewed, so what arrives in production is an artifact equal to the reviewed
one rather than the same one; moving the alias keeps the manifest digest
identical by construction, because nothing is built and nothing is uploaded.
Aliases move one at a time, and the ones already applied are named when a later
one fails. In an `oci-layout://` directory the alias is written to the layout's
index.

`ptah oci verify <oci-reference> --policy <file>` checks an artifact against a
verification policy and exits nonzero when a requirement is not met. It reads an
`oci-layout://` directory too. Such a reference cannot meet
`require_digest_pin`, because a layout selects by tag only.

`ptah oci copy <source> <destination>` copies an artifact between repositories
with its digest preserved. `--recursive` carries the artifact's referrers with
it; without it the copy arrives with its lint results, plans, deployment
reports, and signatures left behind in the source repository, which is how a
promotion loses the evidence it was promoted on. A digest destination is
refused, because a digest names content that already exists.

`ptah oci capabilities <oci-reference>` asks the registry whether it answers
the referrers API. Ptah publishes referrers both through the standard index and
through its own content-derived tag and merges them on read, so its own
discovery works whether or not the registry answers that API — and where the
API is absent, a referrer Ptah published is one another OCI client may never
find. The question is put with the client pinned to the API so a success cannot
have come from the tag-schema fallback, and a failure to ask is reported as an
error rather than folded into a no. An `oci-layout://` directory is refused, as
it is by `ptah oci reindex`.

The compatibility commands `migrate push` and `schema push` use the selected
[atlas.hcl repository storage](../../atlas/project-config/#the-repo-block-names-the-storage)
and its backups. Their strict CE mode refuses both commands.

## External desired-schema inputs

The native desired-schema consumers — `schema render`, `schema compare`,
`schema drift`, `migrations plan`, and `migrations generate` — accept external
commands that emit SQL, HCL, or YAML. Each command also reads
`ptah.yaml external_schema` when `--schema-cmd` is not set and
`--allow-config-exec` explicitly permits config-sourced execution. See
[Programs a project file names](../configuration/#programs-a-project-file-names).
