# Ptah project config

`ptah.yaml` is Ptah's project-level configuration file. It selects command
defaults and can select an external desired-schema program; the program's
stdout is the schema source. Static schema input remains Go annotations, YAML,
HCL, or SQL files, with database introspection used by commands that compare
against a live target.

Ptah reads `ptah.yaml` strictly: unknown keys are errors. This prevents a typo
from being silently ignored while migrations run with different settings than
the operator expected.

Each command reads `ptah.yaml` once into the typed project configuration IR.
Database settings, migration settings, and online-DDL execution policy
therefore come from the same file generation. When an Atlas-compatible adapter
delegates to a native command, it hands that command the project configuration
it selected, and the native command does not open `ptah.yaml` or `atlas.hcl`
itself. `migrate down` receives the merged IR, and merges `ptah.yaml` only when
`--env` names an environment. Other adapters evaluate Atlas project
configuration once, map supported values to explicit native command arguments,
and hand the native command an empty configuration, so it cannot apply a
setting the adapter did not select, a top-level `ptah.yaml` `url` among them.
An explicit
`--config` path must exist; the conventional `./ptah.yaml` remains optional.

If only `ptah.yml` exists,
Ptah stops. Rename it to `ptah.yaml` or pass `--config ptah.yml` to a command
that accepts a project file.

A relative path that `ptah.yaml` declares, such as `migration.dir`,
`migration.pg_dump_to` or `external_schema.working_dir`, resolves against the
process working directory, not the directory that holds the file, so a
`--config` file in another directory reads the same paths as `./ptah.yaml`. A
relative path that `atlas.hcl` declares resolves against the directory that
holds `atlas.hcl`; see [Atlas Project Config](atlas_project_config.md).

## Named environments

Use `env` blocks to name reusable database targets:

```yaml
env:
  prod:
    url: postgres://user:pass@prod-host:5432/app
    dev: postgres://user:pass@localhost:5432/app_shadow
    schemas: [public]
    migration:
      dir: ./migrations
      format: atlas
      revisions_schema: atlas
      revisions_table: atlas_schema_revisions
      revision_format: atlas
      lock_timeout: 3s
      statement_timeout: 30s
      connect_timeout: 10s
      migration_lock_timeout: 15s
      migration_lock_name: billing
      exec_order: linear
      tx_mode: file
      runner: ptah
      pre_up_hook: ./scripts/backup-before-up
      pre_down_hook: ./scripts/backup-before-down
      pg_dump_to: ./backups/postgres
      mysqldump_to: ./backups/mysql
      webhook: https://ops.example/hooks/ptah-migration
    lint:
      dialect: postgres
      disabled-rules: [file-form/file-name]
    online_ddl:
      tool: ghost
      threshold_rows: 1000000
    diff:
      skip: [drop_table, drop_column]
      concurrent_index: true
```

An environment applies only when `--env <name>` (or `PTAH_ENV`) names it. A
file that declares exactly one environment does not make it the default:
without `--env`, no environment's values apply, on `ptah` and `ptah-compat`
alike. A command whose required inputs are all explicit does not need to
select an environment. An empty or blank `PTAH_ENV` beside a project file that
declares an environment is refused rather than read as none. A command that
lacks a value and selected none says so and names the environments the project
files declare:

```text
error: database URL is required: no --env given; ptah.yaml declares env "prod"
```

Top-level settings apply whether or not an environment is selected, and are
merged as defaults for every named environment. A top-level `url` is the
project's default target, so a command that reaches a database reaches that
one when neither `--db-url` nor an environment names another:

```yaml
migration:
  exec_order: linear

env:
  dev:
    url: postgres://localhost/dev
  prod:
    url: postgres://prod/app
    migration:
      exec_order: non-linear
```

## Supported keys

| Key | Meaning |
| --- | --- |
| `url` | Default target database URL for migration commands |
| `dev` | Disposable dev/shadow database URL for `migrations generate`, rollback verification in `migrations down` and the `migrations validate` replay; replay resets this database, and rollback verification requires a different live database/catalog realm from `url` |
| `schemas` | Default schemas to introspect when the command supports schema scoping |
| `exclude` | Selectors of objects the comparison verbs leave out; `--exclude` adds to the list (see [Excluded objects](#excluded-objects)) |
| `ignore_extensions` | PostgreSQL extensions the comparison verbs neither create nor drop, on top of `plpgsql`; `--ignore-extension` replaces the list for one run (see [extension ignore](postgresql_extension_ignore.md)) |
| `external_schema.program` | External schema command as an explicit argument list; the first item is the executable |
| `external_schema.format` | Command stdout format: `sql` (default), `hcl`, or `yaml` |
| `external_schema.timeout` | Positive duration for execution and parsing, such as `2m`. Defaults to 60 seconds. |
| `external_schema.working_dir` | Working directory for the external schema command |
| `external_schema.env` | Extra `KEY=VALUE` environment entries appended for the command |
| `migration.dir` | Default migrations directory |
| `migration.format` | Migration directory format: `auto`, `ptah`, or `atlas` |
| `migration.revisions_schema` | Migration metadata schema |
| `migration.revisions_table` | Migration metadata table; the commands that compare a schema with a database leave it out of the comparison |
| `migration.revision_format` | Revision table layout: `ptah` or `atlas` |
| `migration.lock_timeout` | Default per-migration lock timeout; on MySQL and MariaDB it bounds row-lock and metadata-lock waits; refused on YDB, where no statement waits for a lock |
| `migration.statement_timeout` | Default per-migration statement timeout; on YDB the provider puts it as a deadline on each query of the migration |
| `migration.connect_timeout` | Initial database connection timeout, including migration previews, schema comparisons, drift checks and saved plans |
| `migration.migration_lock_timeout` | Session-level migration advisory lock timeout |
| `migration.migration_lock_name` | Name of the session-level migration advisory lock; the default is `ptah_migrate`. Runners that share a name wait for each other. `migrations baseline` reads no project config and takes the name from its flag or variable only |
| `migration.exec_order` | Pending migration execution policy |
| `migration.tx_mode` | Migration transaction mode: `file`, `all`, or `none` |
| `migration.runner` | Runner for `migrations lint`, `up`, `down`, `repair`, `drift`, `checkpoint` and `validate`. The default `ptah` wraps each file in a transaction. `golang-migrate` leaves transaction control to the file. For `migrations baseline --shadow-db` use `--runner` or `PTAH_RUNNER`. |
| `migration.pre_up_hook` | Shell command that must succeed before `migrations up` changes the schema |
| `migration.pre_down_hook` | Shell command that must succeed before `migrations down` changes the schema |
| `migration.pg_dump_to` | Directory for a PostgreSQL-compatible pre-migration custom-format dump |
| `migration.mysqldump_to` | Directory for a MySQL/MariaDB pre-migration SQL dump |
| `migration.webhook` | URL that receives migration metadata before `migrations up` or `migrations down`; it must return HTTP 200 |
| `lint.dialect` | Default lint dialect |
| `lint.disabled-rules` | Default lint disabled Ptah rule names or categories |
| `lint.latest` | Default latest revision-key changeset for `migrations lint` |
| `online_ddl.tool` | Automatic online-DDL tool for MySQL/MariaDB: `ghost` or `pt-osc` |
| `online_ddl.threshold_rows` | Estimated row threshold that activates automatic routing |
| `online_ddl.args` | Extra arguments appended to every online-DDL tool invocation |
| `online_ddl.fallback` | Routing fallback policy: `error` or `plain` |
| `migration.log` | Keep the append-only record of migration operations (default true; the Atlas-compatible revision format keeps none) |
| `schema_apply.log` | Keep `ptah_schema_apply_log`, the record of each `schema apply` that sent a statement (default true; the Atlas-compatible `schema apply` keeps none) |
| `diff.skip` | Destructive change kinds the planner omits from generated migrations (`drop_table`, `drop_column`, `drop_index`, `drop_enum`, `drop_schema`) |
| `diff.concurrent_index` | Emit `CREATE INDEX CONCURRENTLY` for newly added indexes (PostgreSQL, capability-gated) |
| `diff.concurrent_index_drop` | Emit `DROP INDEX CONCURRENTLY` for standalone index removals (PostgreSQL, capability-gated) |
| `diff.add_table.if_not_exists` | Guard a `CREATE TABLE` statement |
| `diff.add_column.if_not_exists` | Guard an `ADD COLUMN` operation |
| `diff.add_index.if_not_exists` | Guard an index addition |
| `diff.drop_table.if_exists` | Guard a `DROP TABLE` statement |
| `diff.drop_table.cascade` | Let a table drop remove dependent objects |
| `diff.materialized.with_no_data` | Create a materialized view without filling it. Run `REFRESH MATERIALIZED VIEW` before reading it |
| `diff.materialized_lock_safe` | Build PostgreSQL materialized views and their indexes before the atomic swap |
| `diff.online_alter` | Ask the server to apply the plan without blocking writes (MySQL/MariaDB `ALGORITHM`/`LOCK`, PostgreSQL `NOT VALID`; capability-gated) |

`migrate.generate.shadow_db` is also accepted as the older spelling for `dev`.
When both are present, `dev` wins.

For `migration.pre_up_hook` or `migration.pre_down_hook` in a project file,
native Ptah requires `--allow-config-exec` or `PTAH_ALLOW_CONFIG_EXEC=1`.
Review the program first. A hook you supply directly with `--pre-up-hook`
or `--pre-down-hook` needs no further permission.

Custom pre-flight hook commands receive the raw `PTAH_DB_URL`, `PTAH_DIALECT`,
`PTAH_CURRENT_VERSION`, and `PTAH_TARGET_VERSION` environment variables.
`pg_dump_to` writes files named `ptah_pre_v{from}_to_v{to}_{ts}.dump`, and
`mysqldump_to` writes `ptah_pre_v{from}_to_v{to}_{ts}.sql`, with a
high-precision UTC timestamp. Webhooks have a 30-second timeout and redirects
are not followed. Dry-run migration commands do not execute hooks because
backups and webhooks are side effects.

## Excluded objects

`exclude` names the objects Ptah leaves alone, such as a table another
service writes. Each value is a selector in the grammar `--exclude` takes.

```yaml
exclude: [external_audit, "legacy_*"]

env:
  reporting:
    exclude: [reporting_cache]
  everything:
    exclude: []
```

The list in effect is the top-level list, or the selected environment's list
when that environment sets `exclude`, an empty list included. An `exclude` in
the selected `atlas.hcl` environment replaces the `ptah.yaml` list.

These native verbs leave the objects the list selects out of every state they
read, and so out of the plan and the report: `schema diff`, `schema plan`, `schema apply`, `schema inspect`,
`schema compare`, `schema drift`, `schema serve`, `migrations generate`,
`migrations plan`, `migrations up --check-drift` and `migrations down --plan`.
`schema serve` takes no `--config` or `--env`, so it applies the top-level list
of `./ptah.yaml`. `schema apply --plan` applies the selection the plan file
records.

The effective selection is the project list followed by `--exclude`, or by
`PTAH_EXCLUDE` when the flag is not typed, with each selector kept once. The
flag adds to the list and never replaces it, so a one-off selector cannot bring
back an object the file protects. To compare an excluded object, select an
environment whose `exclude` is empty, or name another file with `--config`.

The Atlas community binary replaces `env.exclude` with `--exclude`: measured on
v1.3.0, an environment with `exclude = ["t1"]` and `schema apply --exclude t3`
plans `DROP TABLE` for `t1`. `ptah-compat` keeps that rule for `atlas.hcl`;
the native verbs do not copy it.

A malformed selector in the list is refused before the run plans anything,
with exit status 2:

```text
error: invalid exclude in ptah.yaml: invalid Atlas exclude glob "us[ers": syntax error in pattern
```

A selector that matches nothing in any state the run reads is handled as one
from `--exclude`. `schema apply` and `migrations down --plan` execute the plan
they derive, and `ptah-compat schema clean` drops what its selection keeps, so
they refuse it, a dry run included, unless
`PTAH_ATLAS_ALLOW_UNMATCHED_EXCLUDE=1`; the other verbs that take `--exclude`
warn and do not read the variable. `migrations down` reads it on every run,
with `--plan` or without, so a value that is not a boolean is refused before
anything is read. The diagnostic names the file that lists the selector, as the
run spelled the path:

```text
Warning: the exclude selection from ptah.yaml matched no objects: "nosuch_table".
```

A selector the command line adds is named as `--exclude`'s, and one that
`PTAH_EXCLUDE` adds is named by the variable. `migrations up --check-drift`
warns and goes on, and names a selector it adds as `--drift-exclude`'s or by
`PTAH_DRIFT_EXCLUDE`. `schema serve` does not report it.

Verbs that compare nothing do not apply the list, among them `schema render`,
`schema validate`, `migrations lint`, `migrations status`, and `migrations up`
and `migrations down` without `--check-drift` or `--plan`. `project inspect`
and `project adopt` print it.

## Included objects

The selected `atlas.hcl` environment's `include` names the objects the env
manages, in the grammar `--include` takes. `ptah.yaml` has no such key.

The list is the default for `--include` on `schema apply`, `schema plan`, `schema diff`,
`schema inspect`, `schema compare`, `schema drift`, `migrations generate` and
`migrations plan`, and it narrows `schema serve`, `migrations drift` and
`migrations up --check-drift`, which have no flag. A flag, or `PTAH_INCLUDE`,
replaces the list rather than adding to it, since a selection that grew would
manage more than the file names. `schema plan` saves this selection in
the plan. `schema apply --plan` and `migrations down --plan` refuse an
environment that sets its own `include`.

## External desired schema

Use `external_schema` when an ORM, framework, or generator owns the desired
schema:

```yaml
external_schema:
  program:
    - .venv/bin/atlas-provider-sqlalchemy
    - --path
    - ./models
    - --dialect
    - postgresql
  format: sql
  working_dir: ./app
  env: ["APP_ENV=dev"]
```

`program` is an explicit argument list. Ptah executes it directly without a
shell, applies `--schema-cmd-timeout` or `PTAH_SCHEMA_CMD_TIMEOUT` over the configured timeout, reads stdout as `sql`, `hcl`,
or `yaml`, and surfaces bounded, secret-redacted, terminal-safe stderr and
parser diagnostics when the program fails. Empty or whitespace-only stdout is
rejected.
`working_dir` defaults to the process working directory; `env` entries are
appended to the current environment. `PATH` and `PWD` cannot be overridden:
use an explicit executable path in `program` and `working_dir` for the command
directory.

The block applies consistently to `ptah schema render`, `ptah schema compare`,
`ptah schema drift`, `ptah migrations plan`, and
`ptah migrations generate`. These commands use it only when `--schema-cmd` is
not set. When `--schema-cmd` is set, its `--schema-format` keeps CLI precedence
over the config block. An explicit empty `--schema-cmd=` disables the configured
external source. All commands honor `--config` and `--env` for this source.

Because `./ptah.yaml` is auto-discovered, merely entering a repository and
running a schema command must not execute repository-controlled code. Pass
`--allow-config-exec` or set `PTAH_ALLOW_CONFIG_EXEC=1` after reviewing the program.

```bash
ptah schema render --allow-config-exec --dialect postgres
```

Supplying `--schema-cmd` is already an explicit opt-in and does not require the
additional flag. Relative `working_dir` values must remain inside the current
working directory after symlink resolution; use an explicit absolute path when
the loader intentionally lives elsewhere. Ptah terminates the loader's complete
process group on Unix and its kill-on-close Job Object on Windows, including
descendants left behind after a successful parent exit.

See the canonical [ORM and external loaders](site/src/content/docs/schema/orm-and-external.md)
page and [composite desired schema](site/src/content/docs/schema/composite.md) rules.

## Diff policy

The `diff` block declaratively controls which changes `migrations generate`
emits, so a project can shape generated migrations without editing Go code or
hand-patching SQL. This mirrors Atlas's open-source `diff { skip { ... }
concurrent_index { ... } }` policy.

```yaml
diff:
  skip: [drop_table, drop_column, drop_index, drop_enum, drop_schema]
  concurrent_index: true
  concurrent_index_drop: true
```

**`diff.skip`** lists destructive change kinds to omit from the plan. A skipped
change is not emitted at all — a clearly-marked comment is written in its place,
for example:

```sql
-- SKIP: DROP TABLE of legacy_events omitted by diff policy (skip: drop_table)
```

Supported kinds: `drop_table`, `drop_column`, `drop_index`, `drop_enum`,
`drop_schema`.

Skipping `drop_schema` keeps every schema, and every MySQL or MariaDB database,
a plan would drop, with everything in it. A MySQL or MariaDB URL that names no
database compares the whole server, so a database the desired schema leaves out
is otherwise dropped. A foreign key a kept database holds into a table the plan
still drops is dropped with that table, since the server refuses to drop a
referenced table. Skipping `drop_table` also keeps a database that holds a table,
since dropping it would drop the table.

Skipping `drop_index` also preserves the retained index's comment. A replacement
that drops and recreates an index still runs, including its comment changes.

Skipping `drop_table` also omits the dependent removals (indexes, constraints,
triggers, RLS policies, table-level grants) that a kept table must retain, so the
plan stays consistent. When `drop_table` or `drop_column` keeps a PostgreSQL
table or column, Ptah also skips drops of the enum types, domains, sequences,
functions and extensions it needs. Each skipped drop names the policy that kept it.

A skipped column stays in its table's declaration, so a
SQLite table rebuilt for another change keeps it and its rows. A skipped index
goes back on the rebuilt table in the catalog's own words, and the plan refuses
an index over a column the rebuild removes. Every planner
honors the list, a provider's included: `migrations generate`, `migrations plan`,
`schema apply`, `schema plan` and `schema diff` apply the same filter. A plan opens with the
`-- SKIP:` comment for each omitted change, and a run left with nothing to
apply writes the same line to standard error beside `Schema is synced`.

The selected environment's `diff.skip` replaces the top-level list when the
field is present. An explicit empty list therefore clears inherited skip kinds.

This is finer-grained than the coarse `--check-destructive` / `--allow-destructive`
gate: `--check-destructive` blocks (or allows) the whole migration when it
contains any destructive statement, whereas `diff.skip` removes specific
destructive kinds from the migration entirely. Because a skipped change is never
emitted, it also never trips the destructive gate — the two features compose:
skip the drops you never want, and gate on whatever destructive changes remain.
The paired down migration is filtered the same way, so a skipped `drop_table`
does not become a `CREATE TABLE` on rollback.

Because a skipped drop deliberately leaves an object the Go schema no longer
declares, `skip` intentionally diverges the database from the desired schema. If
you also run `migrations generate` with shadow verification (`--shadow-db` /
`dev`), that verification compares the replayed result against the Go schema and
will report the retained object as drift. Use `skip` without shadow verification,
or reconcile the retained objects out of band.

**`diff.concurrent_index: true`** requests `CREATE INDEX CONCURRENTLY` for every
newly added index, superseding the built-in heuristic (which otherwise only
builds indexes on already-populated tables concurrently). The request fails
only when an index needs the concurrent form and the target lacks it.
An explicit `false` forces a plain build even on a populated table or when
the source declares `CONCURRENTLY`. An absent key lets the generator use the
declaration and the populated-table heuristic. Concurrent index builds cannot
run inside a transaction, so the affected statements are split into a
`-- +ptah no_transaction` migration file automatically.

**`diff.concurrent_index_drop: true`** requests `DROP INDEX CONCURRENTLY` for
standalone index removals, under the same bidirectional capability gate and the
same `-- +ptah no_transaction` split. Only a standalone removal needs concurrent drop support. An index that is dropped and recreated under the
same identity is a redefinition rather than a standalone removal, and keeps the
blocking drop the planner pairs with the rebuild. A removal that depends on a
table or column being dropped stays in the same transaction as that change.

When a new foreign key needs a new unique index, automatic selection keeps the
index in the transaction ahead of the foreign key. An explicit concurrent build
would run too late. For that request, generate a separate migration to build
the index first.

Each setting governs the up direction only. The rollback uses the matching
concurrent operation when the target supports it and otherwise uses an ordinary
blocking statement. For example, YugabyteDB emits a concurrent forward create
and a blocking reverse drop because its measured capability set lacks `DROP
INDEX CONCURRENTLY`. Only the direction carrying `CONCURRENTLY` requires
`no_transaction` execution.

Both settings **stop schema apply, schema diff and generation** when the index they name belongs to a
PostgreSQL declaratively partitioned parent. PostgreSQL has no concurrent form
of either statement for `relkind = 'p'` and refuses it with SQLSTATE `0A000` at
execution time, so honoring the request is impossible and downgrading it
silently would give a project that asked for a non-blocking statement a
blocking one. The error names the index and the table; unset the setting to get
the plain statement, or manage the index per partition. The built-in heuristic,
which nobody asked for, downgrades instead of failing.

## Precedence

Runtime values resolve in this order:

1. Explicit CLI flags
2. Environment variables such as `PTAH_DB_URL`
3. `atlas.hcl`
4. `ptah.yaml`
5. Built-in command defaults

A `PTAH_<FLAG>` value must parse as the corresponding flag type. Ptah rejects a
malformed value before argument validation, command hooks, or database work
begins. For example, `PTAH_DRY_RUN=notabool` fails with
`invalid boolean value "notabool" for PTAH_DRY_RUN` instead of running with
the default `false` value. An explicit CLI flag wins over its environment twin,
but the twin is still read: a boolean or unsigned integer value that does not
parse is rejected even when the flag is given. An empty value remains unset for
every flag type except boolean, where it is rejected.

Boolean `PTAH_*` variables — flag twins and direct feature toggles alike —
follow one rule: absence selects the documented default, a present value must
parse as a boolean, and anything else fails the command before it does work.
The accepted spellings and the error shape are documented once, in the
[Configuration reference](site/src/content/docs/reference/configuration.mdx).

Project-file merging preserves source presence. For a supported field, an
explicitly present value replaces the lower-precedence value instead of being
treated as absent. This includes an empty string, zero, `false`, or an empty
list when the field accepts that type. Thus `atlas.hcl` wins over `ptah.yaml`,
while environment variables and explicit CLI flags still win. `exclude` is the
exception to the order above: `--exclude` and `PTAH_EXCLUDE` add to the
project list rather than replace it. An
`atlas.hcl` `migration` block also selects the `atlas` directory format and
revision table layout without writing either, so `migration.format` and
`migration.revision_format` in `ptah.yaml` replace those two defaults.

After project sources are merged, a command applies its built-in default only
when a field is absent. An explicitly present empty or zero value instead
reaches the command's normal validation. Fields that do not accept empty values
fail during parsing or command validation.

`atlas.hcl` is translated into the same project config IR. The `ptah-compat`
binary's Atlas-compatible `schema ...` and `migrate ...` commands also accept
Atlas project flags such as `--config`, `-c`, `--env`, and repeated
`--var name=value`. See [Atlas Project Config](atlas_project_config.md) for the
supported Atlas subset.
