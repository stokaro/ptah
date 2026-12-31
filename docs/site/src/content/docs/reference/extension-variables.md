---
title: Extension environment variables
description: The PTAH_* booleans that turn on behavior the pinned Atlas community CLI has no counterpart for, one entry per variable.
type: reference
audience:
  - "all-users"
readerQuestion: "Which `PTAH_*` variables enable compatibility extensions?"
goal: "Look up the `PTAH_*` variables that enable compatibility extensions."
sourceOfTruth:
  - "cmd"
  - "core"
  - "migration"
generated: false
overlaps: []
disposition: keep
---

You want a capability Ptah models and the community CLI does not, on the
`ptah-compat` surface rather than on a native `ptah` verb. Each one is reached
through a `PTAH_*` boolean environment variable, and this page is the inventory:
what each variable's default is, what setting it turns on, and why the default
is what it is.

They are environment variables rather than flags on purpose, and
[Capabilities retained
deliberately](../../atlas/strict-ce-mode/#capabilities-retained-deliberately)
carries that argument. Most of them belong to `ptah-compat` alone. Native `ptah`
reads the ones that decide what a database read or an HCL document leaves out, and
the ones that waive a check; the entry of such a variable says so.

Every variable below is a boolean, and they all read the same way: leaving it
unset selects the default described here, a valid boolean is honored, and
anything else — including an exported empty value — fails the command before it
does any work, naming the variable and the value you typed. The accepted
spellings and the error shape are documented once, in
[Boolean environment variables](../configuration/#boolean-environment-variables).

The value is read on every run of the command that owns it, not only on the runs
that would have used the enabled behavior, so `PTAH_ATLAS_LINT_ALL_VERSIONS=yes`
in a CI environment file fails the next run rather than the next run that
happens to omit `--latest`.

## At a glance

Each entry below carries the default, the reason for it, and what the pinned
community CLI does on the same input.

| Variable | Set to `1` |
| --- | --- |
| [`PTAH_ATLAS_INSPECT_ALL_BLOCKS`](#ptah_atlas_inspect_all_blocks) | Emit every PostgreSQL block, unreferenced ones included |
| [`PTAH_POSTGRES_INSPECT_ALL_ROLES`](#ptah_postgres_inspect_all_roles) | Describe every role on the server |
| [`PTAH_ALLOW_RESERVED_ROLE_NAMES`](#ptah_allow_reserved_role_names) | Plan a reserved role name |
| [`PTAH_POSTGRES_ENUM_REORDER`](#ptah_postgres_enum_reorder) | Create a PostgreSQL enum again to change the order of its values |
| [`PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP`](#ptah_sqlite_allow_virtual_table_drop) | Plan a virtual-table drop |
| [`PTAH_SQLITE_ALLOW_UNREGISTERED_VIRTUAL_MODULE`](#ptah_sqlite_allow_unregistered_virtual_module) | Compare an unregistered module's storage |
| [`PTAH_ALLOW_TABLE_REBUILD`](#ptah_allow_table_rebuild) | Plan a change the target cannot make in place as a table rebuild |
| [`PTAH_RECREATE_MOVED_TABLES`](#ptah_recreate_moved_tables) | Drop a table moved to another schema or declared in another case, and create the declared one |
| [`PTAH_SKIP_CHECK_SCAN`](#ptah_skip_check_scan) | Add a ClickHouse `CHECK` without scanning the rows the table holds |
| [`PTAH_ALLOW_VALUE_ROUNDING`](#ptah_allow_value_rounding) | Give a column a type that rounds or cuts its values without reading the stored values, in a plan, apply or rollback |
| [`PTAH_ALLOW_SERVER_CLEAN`](#ptah_allow_server_clean) | Clean a whole MySQL or MariaDB server |
| [`PTAH_ATLAS_LINT_WITHOUT_DEV_URL`](#ptah_atlas_lint_without_dev_url) | Lint with no dev database |
| [`PTAH_ATLAS_DIFF_WITHOUT_DEV_URL`](#ptah_atlas_diff_without_dev_url) | Diff a schema file with a database, no dev database |
| [`PTAH_STRICT_DIR_QUERY`](#ptah_strict_dir_query) | Refuse an unknown `--dir` query key |
| [`PTAH_ATLAS_LINT_ALL_VERSIONS`](#ptah_atlas_lint_all_versions) | Lint the whole directory |
| [`PTAH_ATLAS_PLAN_LINT_FAIL_ON_ERROR`](#ptah_atlas_plan_lint_fail_on_error) | Let a plan-lint error decide the exit code |
| [`PTAH_ATLAS_TEMPLATE_EXTENSIONS`](#ptah_atlas_template_extensions) | Open Ptah's own `--format` helpers and members |
| [`PTAH_HCL_MERGE_REDECLARATIONS`](#ptah_hcl_merge_redeclarations) | Merge repeated blocks again |
| [`PTAH_HCL_STRICT_REDECLARATIONS`](#ptah_hcl_strict_redeclarations) | Refuse four more repeated block kinds |
| [`PTAH_HCL_SCHEMA_SCOPED_ENUMS`](#ptah_hcl_schema_scoped_enums) | Key `enum` blocks by qualified name |
| [`PTAH_ATLAS_REPEATABLE_MIGRATIONS`](#ptah_atlas_repeatable_migrations) | Run `R__<identity>.sql` again whenever it changes |
| [`PTAH_ATLAS_SECURITY_SCAN`](#ptah_atlas_security_scan) | Run the server vulnerability scan as `security scan` |
| [`PTAH_ATLAS_MIGRATE_DRIFT`](#ptah_atlas_migrate_drift) | Report drift from the applied history as `migrate drift` |
| [`PTAH_POSTGRES_INDEX_STORAGE_PARAMS`](#ptah_postgres_index_storage_params) | Write every storage parameter of a PostgreSQL index to HCL |
| [`PTAH_ATLAS_APPLY_WITHOUT_DEV_URL`](#ptah_atlas_apply_without_dev_url) | Apply a schema file or directory with no dev database |
| [`PTAH_ATLAS_IGNORE_ENV_SCHEMAS`](#ptah_atlas_ignore_env_schemas) | Describe every schema although the `atlas.hcl` env lists some |
| [`PTAH_ATLAS_REGISTRY_PLAIN_HTTP`](#ptah_atlas_registry_plain_http) | Reach the registry of `atlas://` references over plain HTTP |
| [`PTAH_ATLAS_TEST_PROFILE`](#ptah_atlas_test_profile) | Profile the marked steps of `migrate test` and `schema test` |
| [`PTAH_SERVER_DETAILS`](#ptah_server_details) | Print the server's details of a failed statement |
| [`PTAH_SKIP_BROWSER_OPEN`](#ptah_skip_browser_open) | Write a document or diagram without opening a browser |
| [`PTAH_SKIP_CHECKS`](#ptah_skip_checks) | Apply migrations without their pre-migration checks |
| [`PTAH_ALLOW_FOREIGN_METADATA_TABLE`](#ptah_allow_foreign_metadata_table) | Use a revision table another role owns |
| [`PTAH_ALLOW_UNVERIFIED_MIGRATION_DIR`](#ptah_allow_unverified_migration_dir) | Run a directory whose integrity file does not match |
| [`PTAH_ALLOW_UNVERIFIED_MIGRATION_LOCK`](#ptah_allow_unverified_migration_lock) | Migrate through a pooler that cannot hold the lock |

## `PTAH_ATLAS_INSPECT_ALL_BLOCKS`

By default, `ptah-compat schema inspect`
leaves an `extension`, `sequence` or `policy` block out of PostgreSQL HCL
output when nothing else in the document depends on it, and reports each
omission on standard error. For an extension, "depends on" is measured against
what the catalog says the extension supplies — `isn` supplies the type `isbn` —
rather than against its name, and against what the catalog resolved for the
document's indexes, since a GIN index over an `integer` column needs `btree_gin`
and prints no word of it. Set it to `1` and every block Ptah models is
emitted: the output describes the database in full, and the community CLI
refuses it.

## `PTAH_POSTGRES_INSPECT_ALL_ROLES`

By default, a PostgreSQL read describes
only the roles the inspected schemas use, because roles are cluster-wide and a
description of one database is not a place to list another tenant's roles. Each
read reports on standard error how many managed roles it left out. Set it to
`1` and every role Ptah manages on the server is described again, which is what
you need to reproduce one cluster's roles in another. It widens the description
only: comparison already treats undescribed roles as present, so the planned
statements are identical either way. Reserved `pg_` names and the bootstrap
`postgres` superuser are outside it in both directions.

## `PTAH_ALLOW_RESERVED_ROLE_NAMES`

By default, a desired schema that
declares a reserved PostgreSQL role is refused before anything is compared or
planned, naming the role and the rule, because Ptah manages neither the `pg_`
roles nor the bootstrap `postgres` superuser in either direction and the
declaration would otherwise become a `CREATE ROLE` the server rejects at
SQLSTATE 42939 or 42710. Set it to `1` and the declaration is planned instead,
as it was before the refusal existed. That is worth having on a cluster
bootstrapped under a name other than `postgres`, where `CREATE ROLE "postgres"`
succeeds.

## `PTAH_POSTGRES_ENUM_REORDER`

By default, a plan leaves a PostgreSQL enum whose values stand in another order
than the schema declares, and names the enum with both orders. PostgreSQL moves
no value of a type, so the change creates the type again and writes every table
with a column of it again under an `ACCESS EXCLUSIVE` lock. The order may differ
with no edit of the schema, so an unattended apply must not make that change on
its own, and no drift check fails on the order. Set it to `1` and the plan makes
the change, and every check counts the order as a difference. Native `ptah` reads
the variable as well, because both binaries plan the change the same way. An enum
that loses a value is created again without it. See
[Values in another order](../../databases/postgresql/#values-in-another-order).

## `PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP`

By default, a comparison whose database side holds a SQLite virtual table that
the desired side leaves out is refused before anything is compared, naming the
table and its module. Planning the removal deletes the index and everything in
it. Only a desired side that can declare a virtual table, a SQLite `.sql`
document or a database URL, reaches the refusal; Go annotations, HCL and YAML
cannot declare one, so a schema in them leaves the table in place. Measured on
Atlas CE v1.3.0, `schema diff` plans that drop plus one per
shadow table and exits 0.

- Set it to `1` and the removal is planned as before.
- `--exclude <table>` is the other direction: the table is kept and the rest of
  the schema converges.
- A malformed value refuses every SQLite comparison command and public
  migration-generator call before filesystem path resolution, schema source
  loading, database connection, or SQL. Non-SQLite operations ignore it.
- The opt-in covers only the removal. A desired ordinary table colliding with a
  live virtual one stays refused however it is set, because the planner cannot
  convert one kind into the other.
- `schema inspect` compares nothing and is unaffected.

See [SQLite](../../databases/sqlite/) for the whole picture.

## `PTAH_SQLITE_ALLOW_UNREGISTERED_VIRTUAL_MODULE`

By default, a comparison
whose database side holds a virtual table using a module this build does not
register is refused before anything is compared, naming the table, the module,
and the modules this build does register. SQLite marks a module's shadow tables
as `shadow` only while the module is loaded, so without it that module's private
storage is described as ordinary user tables — and a desired state that does not
name them reads as a request to drop them. Measured on `fts3` and `fts4`:
excluding the virtual table left the storage in the comparison and
`ptah schema apply` dropped all of it at exit 0, after which `MATCH` answered
`SQL logic error`. The `fts5` control, whose module this build does register,
reported a synced schema and changed nothing.

- Set it to `1` and the comparison proceeds against the module's storage as the
  ordinary tables it appears to be, accepting those drops. This is what Ptah did
  before the refusal existed.
- Excluding the virtual table is **not** an escape here and is not suggested:
  the tables at risk are the module's own storage, not the table an operator
  would name, and Ptah cannot list them without the module.
- It is separate from `PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP`, which permits
  dropping a virtual table Ptah can see. Neither implies the other.
- Adding such a table has no opt-in. A plan carrying
  `CREATE VIRTUAL TABLE ... USING fts4` fails on this build with
  `no such module: fts4`, and no value of a variable makes a module exist. This
  fires only where that statement would actually be planned — virtual on the
  desired side, absent from the database — so two databases that both already
  hold the same `fts4` index compare normally under the opt-in.
- A read is never refused. `ptah db read` and `schema inspect` print a note
  naming the table and module, and leave standard output and the exit code
  alone.
- A project that skips table drops is not asked for it. With
  `diff { skip { drop_table = true } }` in the project file — or
  `diff.skip: [drop_table]` in `ptah.yaml` — every table drop and the dependent
  removals it carries are deleted from the diff before any SQL is rendered, so
  the refusal, which is a claim about a `DROP TABLE`, does not fire. What still
  fires is a rebuild: a desired state that NAMES one of the module's storage
  tables and describes it differently is refused under the policy too, because
  `skip drop_table` filters removals rather than modifications and SQLite
  converges a modification by dropping and recreating the table.
- A change SQLite can make in place is not asked for it either. A table whose
  only change is a column the desired state adds is planned as
  `ALTER TABLE ... ADD COLUMN`, which drops and rebuilds nothing, so a narrowed
  comparison such as `--include users` against a database holding an `fts4`
  index runs at exit 0 and prints that one statement. Remove or change a column
  on the same table, or change a constraint, and it is a rebuild again and
  refused again.

See [SQLite](../../databases/sqlite/) for the whole picture.

## `PTAH_ALLOW_SERVER_CLEAN`

By default, `ptah-compat schema clean` and native `ptah db drop-all` refuse a
MySQL or MariaDB URL that names no database, dry run included, when the cleanup
would drop a database. That URL is the whole server, and the cleanup drops every
user database on it, so one confirmation or `--auto-approve` in a script would
drop databases nobody named. The refusal lists them in the form a dry run
prints them. Set it to `1` and the cleanup runs as the pinned community binary
runs it, with the confirmation and `--dry-run` as usual. A URL that names a
database is not affected. See
[Compatibility differences](../../atlas/retained-divergences/#a-whole-server-cleaned-without-an-opt-in).

## `PTAH_ALLOW_TABLE_REBUILD`

By default, `ptah-compat schema apply`, `schema diff`, `schema plan new` and
`migrate diff` refuse a change the target cannot make in place. On YDB that is a
primary key change, a column type change and `SET NOT NULL`. On ClickHouse it is a
change of the engine, `PARTITION BY` or `PRIMARY KEY`, or of an `ORDER BY` that
`MODIFY ORDER BY` cannot make. The refusal names this variable.

Set it to `1` and the YDB provider plans the change as a
[table rebuild](https://github.com/stokaro/ptah-ydb-plugin#native-table-rebuild): a new table, a copy of the
rows and a swap. The steps are not atomic and lose rows written during them.

On ClickHouse the plan creates the new table under another name, copies the rows into
it and swaps the two with `EXCHANGE TABLES`, with the same loss. See
[Creating a table again](../../databases/clickhouse/#creating-a-table-again).

The variable matches the native `--allow-table-rebuild` flag, which reads no variable.
A `diff "clickhouse" { allow_recreate = true }` block in `atlas.hcl`, at the top level
or in an env, asks for the same on ClickHouse alone. The variable asks on its own: set
to `1` it allows a rebuild a block set to `false` refuses, and set to `0` it withdraws
nothing a block asks for. The community CLI has no YDB or ClickHouse driver and plans
no rebuild.

## `PTAH_RECREATE_MOVED_TABLES`

By default, `ptah-compat schema apply`, `schema diff`, `schema plan new` and
`migrate diff` refuse a plan that drops a table and creates one of the same
name in another schema, or one whose name differs only in case, because the rows
of the dropped table would be lost; a column dropped and added under a name
that differs only in case is refused the same way.
The refusal names the statement that moves the table, such as
`ALTER TABLE "public"."t" SET SCHEMA "app"`, and names this variable. See
[A table declared in another schema](../../direct/apply/#a-table-declared-in-another-schema).

Set it to `1` and the plan drops the table and creates the new one. The
variable matches the native `--recreate-moved-tables` flag, which reads no
variable.

The pinned community CLI plans the drop and the create. Measured on v1.4.0
against PostgreSQL 19, with a database holding `public.t` and one row and a
file that sets `SET search_path TO app` and declares `t`: `schema apply
--auto-approve` planned `CREATE SCHEMA "app"`, `CREATE TABLE "app"."t"` and
`DROP TABLE "public"."t"`, exit `0`, and the row was gone.
`PTAH_ATLAS_STRICT_COMPAT=1` plans what that CLI plans, whatever this variable
says: strict mode is the policy of reference and conformance runs, which
compare plans on disposable databases.

## `PTAH_SKIP_CHECK_SCAN`

By default, `ptah-compat schema apply`, `schema diff`, `schema plan new` and
`migrate diff` scan a ClickHouse table for the rows it holds that a `CHECK` the
plan adds refuses, once ahead of `ADD CONSTRAINT` and again after it, because
ClickHouse checks only the rows written after the `ADD`. A refused row stops the
plan. Each scan reads the whole table.

Set it to `1` and the plan writes no scan. A comment above each `ADD CONSTRAINT`
says that the rows the table holds are not checked, the run warns once, and a held
row the `CHECK` refuses stays in the table. See
[CHECK constraints](../../databases/clickhouse/#check-constraints).

The native `--skip-check-scan` flag reads the same variable. The community CLI has
no ClickHouse driver and writes no scan, so the strict profile refuses the variable.

## `PTAH_ALLOW_VALUE_ROUNDING`

By default, `ptah-compat schema apply` and `schema plan new` read each column whose
type change rounds, cuts or replaces its values, such as a decimal with a lower
scale, a temporal type with a lower fractional-second precision, a decimal under a
floating-point type, a float under a decimal or an integer, a timestamp under a
date or a time of day, or an integer under a narrower one, and refuse the plan while
a row holds a value the server would change.
`schema apply --plan` reads them from the `--to` state for a `.plan.hcl` file, which
records none. The refusal names each column and this variable. An empty table, and
values whose extra digits are zero, plan as usual.

Set it to `1` and the plan reads no rows. The run warns once for each column, and the
server converts each value to what the new type keeps. See
[A change that rounds stored values](../../direct/plan-and-approve/#a-change-that-rounds-stored-values).

`ptah-compat migrate diff` writes a `-- +ptah check kind=rounded-values` into each
file that converts such a column, in every layout it writes, and with the
variable set to `1` a note that no check reads the rows instead. `ptah-compat migrate apply` and
`ptah-compat migrate down` evaluate the check each generated direction carries,
and refuse the migration while a row would change, with nothing applied.
Set the variable to `1` and the run
skips those checks alone, warns once for each, and evaluates every other check. See
[A check a generated file carries](../../versioned/integrity-and-safety/#a-check-a-generated-file-carries).

On `migrate down`, the choice also applies to verification on `--dev-url`, with
or without `--format`. `migrate down --plan` runs no down file: it reads the
rows of each column its derived rollback narrows, before the run shows the plan
and again right before the statements, and refuses while a row would change.
Set the variable to `1` and it reads no rows and warns once for each column.
An empty or malformed boolean is refused before the
command connects. Neither command accepts the native `--allow-value-rounding`
flag.

The variable matches the native `--allow-value-rounding` flag of `ptah schema plan`,
`ptah schema apply`, `ptah migrations plan`, `ptah migrations generate` and
the file execution commands `ptah migrations up` and `ptah migrations down`,
which read no variable for this flag. The community CLI reads no rows and
converts the column, so the variable restores what it does, and the strict profile
keeps it.

## `PTAH_ATLAS_LINT_WITHOUT_DEV_URL`

By default, `ptah-compat migrate lint` requires `--dev-url`, because the community CLI marks
it required and exits 1 without it. Ptah's analyzers read the migration files
and need no database, so set it to `1` and the run proceeds with no dev database
and reports what the static analysis finds, including under `coverage/unparsed-statement` each statement
the SQL parser could not read. Native `ptah migrations lint` needs no opt-in.

## `PTAH_ATLAS_DIFF_WITHOUT_DEV_URL`

By default, `ptah-compat schema diff` refuses a side that is a schema file, a
schema directory or a migration directory when no `--dev-url` is given, because
the community CLI refuses it. The message is the community CLI's own:
`--dev-url cannot be empty`, with a link to its dev-database page when that side
is SQL. Set it to `1` and a schema file is compared with a database without a
dev database, which native `ptah schema diff` does with no opt-in. The file is
then compared as written, not as the server would spell it; see
[PostgreSQL](../../databases/postgresql/) for what that plans. Two schema files
still need `--dev-url` to choose a dialect, and a migration directory still
needs one to be replayed on.

## `PTAH_STRICT_DIR_QUERY`

By default, a `--dir` URL query key other than
`format` is ignored, exactly as the community CLI ignores it, and named on
standard error so a misspelled `?fromat=goose` does not quietly read the
directory in the wrong layout. Set it to `1` and such a key is a refusal
instead, for a pipeline that wants a typo to stop the run. The value is read on
every run of the eight verbs that accept a `--dir` query — `apply`, `diff`,
`hash`, `lint`, `new`, `set`, `status` and `validate` — whether or not the URL
carries a query at all, so `PTAH_STRICT_DIR_QUERY=nope` in a CI environment file
fails the next run rather than the next typo.
`migrate checkpoint`, `down`, `edit`, `rebase`, `rm`
and `test` refuse a `--dir` query outright, so neither the note nor this
variable applies there.

## `PTAH_ATLAS_LINT_ALL_VERSIONS`

By default, `ptah-compat migrate lint`
refuses a run that names no scope, because the community CLI refuses it:
`--latest`, `--git-base` or an `atlas.hcl` `lint` block supplying one is
required, and without it the answer is
`Error: --latest or --git-base is required` at exit 1, before the migration
directory is read and before `--dev-url` is contacted. Set it to `1` and the
whole directory is linted instead, which is what Ptah's own linter does. Native
`ptah migrations lint` needs no scope and ignores the variable.

## `PTAH_ATLAS_PLAN_LINT_FAIL_ON_ERROR`

By default, `ptah-compat schema plan
lint` reports and does not gate: a plan carrying a destructive change is
described on stdout and the command exits 0. A plan is a document an operator
reviews and approves, and a report that refuses on their behalf is one they
cannot approve anything with. Set it to `1` when a pipeline needs the report to
gate, and an error-severity finding exits 1 with the report still on stdout.

Either way the command states on stderr what the report covers: Ptah's rule set
is its own and does not name every hazard a schema change can carry, so a report
without findings describes the rules rather than the plan. It is an environment
variable rather than a flag for the same reason the two above are — the
conformance `cli-surface` tier asserts flag parity with the pinned binary, and an
environment variable is invisible to the help surface.

## `PTAH_ATLAS_TEMPLATE_EXTENSIONS`

By default, a `ptah-compat` `--format` template reads what the pinned community
binary hands its template on the same verb, and calls the helpers that binary
defines there. A template that reads anything else fails as it fails there:
`migrate diff --format '{{ .MarshalSQL }}'` exits 1 with `can't evaluate field
MarshalSQL`, and `schema apply --format '{{ sql . }}'` exits 1 with
`function "sql" not defined`. The default stays narrow because a template that
renders here and fails on that binary passes in one pipeline and breaks the
next.

Set the variable to `1` and every verb opens what Ptah has beyond that:

- `migrate diff` and `schema diff` read Ptah's whole diff report, so each
  change carries its statement as `.Cmd` on `schema diff` too, and the shared
  helpers, `json` among them, are registered. `json` writes the engine-specific
  settings of `.From` and `.To`, such as a ClickHouse table's TTL, through the
  codecs of the runtime that compared them.
- `schema apply` registers `sql`, and a `--format` run may prompt, writing the
  report above the question with its changes still `Pending`. Without the
  variable, `--format` needs `--dry-run` or `--auto-approve`, as on that
  binary.
- `schema inspect` registers `dbml`, and a bare `--format dbml` writes the DBML
  document rather than the word `dbml`.
- `migrate lint` and `migrate status` register the rest of the shared set:
  `indent_ln`, `json_merge` and `upper` on lint, and `add`, `indent_ln` and
  `upper` on status.

Every verb the variable governs refuses a malformed value before it does any
work, with or without `--format`. Strict mode refuses the variable when it is
on. Native `ptah` needs no variable: its verbs write their own documents, such
as `ptah schema diff --format json`.

## `PTAH_HCL_MERGE_REDECLARATIONS`

By default, an HCL schema document that
declares one object twice is refused, naming the kind and the object. Before the
refusal existed the second declaration was folded into the first and the run
reported success, so a file declaring `table "users"` twice was read as one
table while the community CLI exits 1 on it with
`pq: relation "users" already exists`. Set the variable to `1` and the merge
comes back, on both the compatibility surface and native `ptah` verbs.

Which kinds refuse is measured rather than chosen: a repeat is refused where the
community CLI refuses the same document.

- Refused: `table`, `column`, `index`, a named `check` or `constraint`,
  `foreign_key`, `enum`, `sequence`, `domain`, `composite`, `range`,
  `extension`, `trigger`.
- Refused whatever the variable says: two `policy` blocks that declare one
  policy. The refusal names both blocks, since a merge would keep whichever
  came last.
- Merged only when equal: two `extension` blocks. Two that differ are refused,
  naming the extension, since a merge would drop one block's version, schema or
  comment.
- Exempt under every setting: `schema`, because a directory of HCL files is one
  document and its files each open with the same block; `function`, because two
  blocks sharing a name can be two legal overloads; `permission`, which renders
  a GRANT the engine accepts twice; and `data`, which declares no database
  object.

## `PTAH_HCL_STRICT_REDECLARATIONS`

By default, a repeated `view`,
`materialized`, `role` or `unique` block is read at exit 0, because the
community CLI reads it at exit 0: it drops the first three unread and merges two
`unique` blocks sharing a label into one. Refusing them is above the drop-in
floor rather than on it, so it is opt-in. Set the variable to `1` and each of
the four is refused within one document, which is the rule an HCL schema
*directory* already applies across its files. The kinds refused by default are
still refused with it set; the four exceptions above are still exempt.

## `PTAH_HCL_SCHEMA_SCOPED_ENUMS`

By default, two `enum` blocks sharing a bare
name are one object however they are spelled, because the community CLI keys
enums by their bare name and answers `duplicate enum "mood"` at exit 1 for
`enum "mood"` in two schemas and for the two-label `enum "public" "mood"` /
`enum "other" "mood"` alike. Set the variable to `1` and they are keyed by their
qualified name, which is what `public.mood` and `other.mood` are. This is the
setting under which `ptah-compat schema inspect` of a database holding one enum
name in two schemas can be applied again: the document names both, and reading
it back re-renders it byte for byte. The community CLI has no such setting and
refuses the document its own inspect writes for that database.

## `PTAH_ATLAS_REPEATABLE_MIGRATIONS`

By default, `ptah-compat migrate apply` reads `R__<name>.sql` in an Atlas
directory as the one-time version `R`, as the community CLI does: it runs once,
and an edit after it applied changes nothing. Set it to `1` and `migrate apply`
and `migrate status` read the file as a
[repeatable migration](../../versioned/repeatable/#the-compatibility-surface),
which runs after the versioned files and again whenever its content changes.
`atlas.sum` is the same either way. Unset over a database whose record of
repeatable migrations holds a row, `migrate apply` and `migrate status` refuse
and say to set it, except in strict mode, which reads no record.

While the variable is set, `migrate down` refuses a directory that
holds an `R__` file. In an Atlas directory `migrate set` refuses a target
that would record such a file as version `R`. Setting a lower target
removes any existing `R` row even when the directory holds several
repeatable files. `migrate diff` and `migrate lint` say on
stderr that they read such a file as the version `R`. The community CLI has no
re-run-on-change semantics, so strict mode refuses the enabled value.

## `PTAH_ATLAS_SECURITY_SCAN`

By default, `ptah-compat security` and `ptah-compat security scan` are unknown
commands, as on the community CLI: every spelling, help flags included, fails
with `unknown command "security"` and exit code 1, and `help security` prints
the root's help. Set it to `1` and `ptah-compat security scan` runs the
[server vulnerability scan](../../operate/vulnerability-scan/#from-ptah-compat),
`ptah db vulnerabilities`, with Atlas-style flags: `-u`/`--url` names a database
and repeats, `--env` reads the `url` of an `atlas.hcl` environment, and
`--format '{{ json . }}'` prints the JSON report. The scan's other options are
read from the native command's variables, such as `PTAH_FAIL_ON` and
`PTAH_ADVISORIES`. The community CLI has no security command, so strict mode
refuses the enabled value and its command tree has no `security` group.

## `PTAH_ATLAS_MIGRATE_DRIFT`

By default, `ptah-compat migrate drift` answers as on the community CLI: it
prints the `migrate` group help at exit code 0, a flag after it is refused as
unknown, and `help migrate drift` prints the group help. Set it to `1` and
`migrate drift` runs the
[drift report](../../versioned/drift/#from-ptah-compat),
`ptah migrations drift`, with Atlas-style flags, over every target of an
`atlas.hcl` env with `for_each`. A value that is not a boolean is refused by
every spelling of `migrate drift`. The community CLI has no `migrate drift`, so
strict mode refuses the enabled value and its command tree has no such verb.

## `PTAH_POSTGRES_INDEX_STORAGE_PARAMS`

By default, HCL output carries only `pages_per_range`, the one index storage
parameter the community CLI has an attribute for, and names the others it leaves
out. Set it to `1` and the document holds all of them in `storage_params`, which the
community CLI refuses. An HCL file with `storage_params` needs the same setting to be
read. Native `ptah` reads the variable too.

## `PTAH_ATLAS_APPLY_WITHOUT_DEV_URL`

By default, `ptah-compat schema apply` requires `--dev-url` for a schema file or a
directory, as the community CLI does. Set it to `1` and Ptah plans the change from
the file and the target alone. See
[schema commands](../../atlas/schema-commands/).

## `PTAH_ATLAS_IGNORE_ENV_SCHEMAS`

By default, the `schemas` attribute of an `atlas.hcl` env limits what is read, as
the community CLI limits it. Set it to `1` and the whole database is described, and
the attribute is reported as having no effect. A value the attribute cannot hold is
refused either way. See [project config](../../atlas/project-config/).

## `PTAH_ATLAS_REGISTRY_PLAIN_HTTP`

By default, an `atlas://` reference is read from its registry over HTTPS. Set it to
`1` to reach a local registry in a test over plain HTTP. See
[project config](../../atlas/project-config/).

## `PTAH_ATLAS_TEST_PROFILE`

By default, `ptah-compat migrate test` and `schema test` run marked steps without
measuring them. Set it to `1` to profile them. Native `ptah` takes `--profile` and
the limits instead; see [Profile a migration](../../testing/profile-migrations/).

## `PTAH_SERVER_DETAILS`

By default, a failed `ptah-compat migrate apply` prints the error the community CLI
prints. Set it to `1` to add the server's `DETAIL`, `HINT`, position and object names
after it. They can quote stored values. Native `ptah` binds the variable to
`--server-details`.

## `PTAH_SKIP_BROWSER_OPEN`

By default, `ptah-compat schema inspect --web` and native `ptah schema export
--open` open the file they wrote, except where CI is set or no browser is found. Set
it to `1` to write the file and open nothing.

## `PTAH_SKIP_CHECKS`

By default, `ptah-compat migrate apply` runs the pre-migration checks of a file
before its statements. Set it to `1` to apply the file without them. Native `ptah`
binds the variable to `--skip-checks`.

## `PTAH_ALLOW_FOREIGN_METADATA_TABLE`

By default, a run refuses a revision table that another role owns, because that role
can change the recorded history. Set it to `1` where the ownership cannot be
transferred. Native `ptah` reads the variable too; see
[maintain history](../../versioned/maintain-history/).

## `PTAH_ALLOW_UNVERIFIED_MIGRATION_DIR`

By default, a command that executes migrations refuses a directory whose integrity
file does not match its files. Set it to `1` to run the directory during a recovery.
The run warns that the check was skipped. Native `ptah` reads the variable too; see
[integrity and safety](../../versioned/integrity-and-safety/).

## `PTAH_ALLOW_UNVERIFIED_MIGRATION_LOCK`

By default, a run on a PostgreSQL connection that goes through a transaction pooler
is refused, because the pooler does not keep the session that holds the migration
lock. Set it to `1` where no other run can race this one. The lock is still taken;
only the proof that it excludes another run is skipped. Native `ptah` reads the
variable too; see [Transaction poolers](../../databases/postgresql/#transaction-poolers).

## `PTAH_RETAIN_CLICKHOUSE_PROFILE_SETTING`

For a dev database on managed ClickHouse, name the settings to retain
from the user's profile. Supply a comma-separated list or `auto`.
[ClickHouse profile settings](../../databases/clickhouse/#a-settings-profile-you-cannot-change)
explains the checks on the values. The native command uses
`--retain-clickhouse-profile-setting`. The community CLI has no equivalent,
so strict mode refuses the variable.

## One shape has no Atlas-readable form at all

Suppression can only leave out a block nothing else names. A **sequence behind a
column default** is named, so the block stays and the document is not readable
by the community CLI:

```sql
CREATE SEQUENCE order_seq;
CREATE TABLE orders (id integer NOT NULL DEFAULT nextval('order_seq'::regclass));
```

This is not a gap Ptah can close. Measured on PostgreSQL 17, the community CLI's
own inspect of that database emits
`default = sql("nextval('order_seq'::regclass)")` with no `sequence` block, and
then cannot read its own output back: `pq: relation "order_seq" does not exist`.
There is no faithful description of that database the CLI can read — not Ptah's
and not its own. Ptah keeps the sequence, so the document is at least readable
by Ptah and true about the database, and says so on standard error. Dropping the
column's default to make the file readable would describe a database you do not
have, which is the one outcome worse than a refusal.

So `ptah-compat schema inspect` is not a promise that every PostgreSQL database
produces community-CLI-readable HCL. It is a promise that the output is always
self-consistent, that nothing disappears without being reported, and that the
full description is one environment variable away.

## Next steps

- The argument these variables implement:
  [Capabilities retained deliberately](../../atlas/strict-ce-mode/#capabilities-retained-deliberately).
- The boolean grammar and the strict-compatibility selector:
  [Configuration](../configuration/#boolean-environment-variables).
- The per-verb flag surface that reads them:
  [Atlas-compatible commands](../atlas-commands/).
