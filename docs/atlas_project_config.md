# Atlas project config

Ptah can read a limited Atlas project config subset from `atlas.hcl` and
translate it into Ptah's project config IR. This is project configuration for
commands, not schema HCL input. Schema HCL input is documented separately in
[HCL Schema Input](atlas_hcl_schema.md). `ptah-compat <command> ...`
invocations in this document run the separate `ptah-compat` drop-in binary.

## Supported subset

Ptah accepts top-level `variable`, `locals`, `data`, `env`, `dev`, `docker`,
`lint`, `diff` and `exporter` blocks.
[Project config](site/src/content/docs/atlas/project-config.md) lists the data
sources. `env` blocks may have either one label or no label:

```hcl
lint {
  git {
    base = "origin/master"
    dir  = "."
  }
}

env "local" {
  url = "postgres://user:pass@localhost:5432/app?sslmode=disable"
  dev = "postgres://user:pass@localhost:5432/app_shadow?sslmode=disable"
  src = ["file://schema.hcl", "schema.sql"]
  exclude = ["tmp_*"]

  schema {
    src = ["file://schema.hcl", "schema.sql"]
    mode {
      funcs       = false
      permissions = false
      roles       = false
      triggers    = false
    }
  }

  migration {
    dir              = "file://migrations"
    format           = "atlas"
    revisions_schema = "atlas"
    lock_timeout     = "3s"
    exec_order       = "linear"
    tx_mode          = "file"
  }

  lint {
    latest = 5
    destructive {
      error = false
    }
    concurrent_index {
      error = true
    }
  }

  format {
    schema {
      inspect = "{{ json . }}"
      apply   = "{{ sql . \"  \" }}"
      diff    = "{{ sql . \"\" }}"
    }
    migrate {
      apply = "{{ json . }}"
      diff  = "{{ sql . \"\" }}"
    }
  }

  diff {
    skip {
      drop_table = true
    }
    concurrent_index {
      create = true
    }
  }
}
```

An additional attribute in the selected `env` supplies a same-named variable
when a schema file is loaded directly. The value retains its HCL type and takes
precedence over a same-named `--var`. A string attribute can also be the source
of a URL such as `env://desired`. Files reached through `data.hcl_schema` use
that data block's `vars` scope.

The supported attributes map to Ptah settings as follows:

| Atlas setting | Ptah setting |
| --- | --- |
| `env.url` | `--db-url`, `ptah-compat schema inspect --url`, `ptah-compat schema apply --url`, `ptah-compat migrate apply --url`, or `ptah-compat migrate status --url` default |
| `env.dev` | Disposable replay database default for `migrations generate --shadow-db`, `migrations down --shadow-db`, `migrations validate --dev-url`, and compatible `--dev-url` workflows; rollback verification resets it and requires it to identify a different database from `env.url` |
| `env.src` | `ptah-compat schema apply --to` default |
| `env.schema.src` | `ptah-compat schema apply --to`, `ptah-compat schema diff --to`, or `ptah-compat migrate diff --to` default |
| `env.schema.mode.<object>` | Atlas-style exclusion defaults for the object kinds of the setting, on the `ptah-compat` schema verbs, `ptah-compat migrate diff`, and the native verbs that read `env.exclude` |
| `env.include` | `--include` default on the commands that take it; the `ptah-compat migrate diff` selection; the drift checks. See below |
| `env.exclude` | `ptah-compat schema inspect --exclude`, `ptah-compat schema apply --exclude`, or `ptah-compat schema diff --exclude` default; the `ptah-compat migrate diff` exclusion (in full compatibility mode, `PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE` replaces it); also read by `ptah-compat migrate down --plan` and the native verbs ([Excluded objects](project_config.md#excluded-objects)) |
| `migration.baseline` | `ptah-compat migrate apply --baseline` default; the flag still wins when passed |
| `migration.to_version` | Upper version bound for native `migrations up` and full-profile `migrate apply`; `--to-version` wins when passed |
| `migration.exclude` | Excludes objects from migration diff and drift comparisons in full compatibility mode |
| `migration.dir` | `--migrations-dir` or `--dir` default |
| `migration.format` | `--dir-format` default where the command exposes that flag; safety gate for `ptah-compat migrate apply` |
| `migration.revisions_schema` | `--migrations-schema` default |
| `migration.lock_timeout` | Default lock timeout for `migrate apply` and `migrate diff`, among other commands. |
| `migration.lock_name` | Default lock name for `migrate apply` and `migrate drift`. |
| `migration.skip_lock` | Default for `migrate apply --skip-lock`. `migrate drift` refuses `true`. |
| `migration.exec_order` | `--exec-order` default |
| `migration.tx_mode` | `migrations up --tx-mode` and `migrations validate --tx-mode` default |
| `lint.review` | Review policy for `schema apply`. `ERROR`, `WARNING`, and `ALWAYS` require interactive review |
| `lint.latest` | `migrations lint --latest` default |
| `lint.git.base` | `migrations lint --git-base` default |
| `lint.git.dir` | `migrations lint --git-dir` default |
| `lint.destructive.error` | severity of the lint rules the Atlas `destructive` analyzer covers |
| `lint.concurrent_index.error` | `locking/create-index` and `transaction/concurrent-index` lint rule severity |
| `lint.condrop.error` | the constraint-deletion lint rules and `integrity/drop-untyped-constraint` severity |
| `lint.non_linear.error`, `lint.non_linear.on_edit` | Set severity for out-of-order versions and edited or deleted migrations under `--git-base` in the default mode. |
| `lint.data_depend.error` | severity of the lint rules the Atlas `data_depend` analyzer covers |
| `lint.incompatible.error` | `rollout/rename`, `rollout/drop-table` and `rollout/drop-column` lint rule severity |
| `lint.nestedtx.error` | `transaction/explicit-transaction` lint rule severity |
| `lint.log` | `ptah-compat migrate lint` output template; shares the `format.migrate.lint` default |
| `format.schema.inspect` | `ptah-compat schema inspect --format` default |
| `format.schema.apply` | `ptah-compat schema apply --format` default |
| `format.schema.clean` | `ptah-compat schema clean --format` default |
| `format.schema.diff` | `ptah-compat schema diff --format` default |
| `format.migrate.apply` | `ptah-compat migrate apply --format` default |
| `format.migrate.diff` | `ptah-compat migrate diff --format` default |
| `format.migrate.down` | `ptah-compat migrate down --format` default |
| `security.min_severity`, `security.fail_on`, `security.cve` | Thresholds and accepted advisories of `ptah-compat security scan` when `PTAH_ATLAS_SECURITY_SCAN=1` |
| `format.migrate.drift` | Template for each target of `ptah-compat migrate drift` when `PTAH_ATLAS_MIGRATE_DRIFT=1` |
| `format.migrate.lint` | `ptah-compat migrate lint --format` default |
| `format.migrate.status` | `ptah-compat migrate status --format` default |
| `diff.skip.drop_table` | Drop-table suppression for local schema diff/apply planning |
| `diff.skip.drop_column` | Column-drop suppression for local schema diff/apply planning |
| `diff.skip.drop_index` | Standalone index-drop suppression for local schema diff/apply planning |
| `diff.skip.drop_schema` | Keeps every MySQL or MariaDB database a whole-server plan would drop, with everything in it |
| `diff.concurrent_index.create` or `diff.concurrent_index.add` | PostgreSQL concurrent index creation where the command can execute without a surrounding transaction |
| `diff.concurrent_index.drop` | PostgreSQL concurrent index removal for standalone index drops, capability-gated |
| `diff "<dialect>"` | At the top level or in an env, whose `skip` replaces the top-level ones. `allow_recreate = true` lets a ClickHouse plan create a table again, keeping its rows. Nested `skip` and `concurrent_index` apply to that dialect and refuse another dialect's plan they would change. Native `ptah` reads the block too. Strict compatibility refuses it |
| `env.migration.repo.name` | Accepted and type-checked; no local behavior, matching the community binary |
| `env.migration.repo.url` | The storage an `atlas://` migration directory resolves against: an `oci://` or `ecr://` namespace or an `s3://`, `gs://` or `azureblob://` bucket. Refused beside `PTAH_ATLAS_REGISTRY`; strict compatibility leaves it unread |
| `env.migration.repo.backup` | Storage roots read, in order, when `url` is unavailable. Strict compatibility leaves it unread |
| `env.schema.repo.name` | Accepted and type-checked; no local behavior, matching the community binary |

`format.schema.inspect` follows the Atlas-compatible command's template
semantics. The exact bare values `"hcl"`, `"sql"`, and `"json"` write those
literal bytes with no line feed. Surrounding whitespace is also preserved; for
example, `" sql "` writes hex `20 73 71 6c 20`. Use `"{{ hcl . }}"` or
`"{{ json . }}"` to render the inspected schema; `"{{ sql . }}"` writes the plan
that creates it on a new database, one statement a line under its change
comment, as the Atlas CLI does. The native
`ptah schema inspect --format hcl|sql|json` shorthands render the schema.

`env.src` and `env.schema.src` accept either one string or a list of strings.
The nested `schema.src` form matches Atlas project config syntax. They are the
desired schema of `schema apply`, `schema diff` and `migrate diff` when `--to`
is left out, read as `--to env://src` reads them: local schema files or
directories, a migration directory, one directly connectable database URL, or
a value the `hcl_schema`, `external_schema`, `composite_schema` or
`remote_schema` data source mints. Plain local schema paths and relative
`file://` schema URLs declared in `atlas.hcl` resolve relative to the directory
containing that `atlas.hcl` file, not the process working directory. Native
`ptah` applies the same rule to a file `--config` names elsewhere.

Explicit CLI `--to` and `--from` values keep CLI semantics and resolve
relative to the process working directory unless they are absolute.

`ptah-compat schema apply`, `ptah-compat schema diff`, and
`ptah-compat migrate diff` also accept explicit `env://` references.
`env://src` and `env://schema.src` expand the selected environment's schema
sources through the typed desired-schema resolver, so the expanded value can be
a supported local file or database URL. `env://url` and `env://dev` resolve the
corresponding database URL; `env://migration.dir` resolves the configured
migration directory and reads it in the layout that `migration.format`, or
`?format=` in the directory URL, declares. A directory with SQL files of which
that layout reads none is refused, and so is a file with the rollback of another
migration tool, which that layout would run with the migration. Nested
`env://` references fail explicitly.

`migration.dir` values resolve from the directory containing `atlas.hcl` and
must remain inside that project root after symbolic-link resolution. This rule
also applies to absolute values declared in the project file, and to native
`ptah` as to `ptah-compat`. Apply, down,
status, lint, set, and native repair commands open the resolved directory
through the project handle and capture an immutable snapshot before database
work. Relative CLI `--dir` paths remain rooted at the process working
directory, symlink escapes are rejected, and explicit absolute CLI paths remain
supported.

An Atlas HCL `data "external_schema"` block names a `program` as an argument
list. Ptah runs it directly and reads its output when an environment's `src`
selects the block's `.url`. Ptah also accepts `format`, `working_dir`, `env`
and `timeout`. The timeout covers execution and parsing. Set a positive
duration such as `timeout = "2m"` to override the 60-second default.

**Review the project before running `ptah-compat`.** Like Atlas, it runs
the selected program without asking for permission. Native `ptah` requires
`--allow-config-exec` or `PTAH_ALLOW_CONFIG_EXEC=1`. The same permission
applies to a native `external_schema` program in `ptah.yaml`.

Ptah parses Atlas's `atlas`, `golang-migrate`, `goose`, `flyway`, `liquibase`,
and `dbmate` migration format values so the project file can be evaluated
without changing Atlas syntax. `ptah-compat migrate apply` executes all of
them. The native `atlas` format is read from disk unchanged, preserving
`atlas.sum` verification, down migrations, and Atlas `R`/`<number>R`
repeatable migration tokens.

Every other format is read and converted in memory to Atlas single-file,
up-only migrations, so applying it runs only the source tool's forward (up)
SQL and never its rollback, undo, or metadata section. Flyway repeatables in
converted directories are represented as one-time versioned migrations. Unknown
formats still fail before the target database is opened.

An explicit `?format=` query on the effective directory URL, whether it comes
from `migration.dir` or CLI `--dir`, takes precedence over the
`migration.format` default, matching Atlas. An empty query value selects the
native `atlas` format.

```bash
# Apply a Goose directory directly, no conversion step required.
ptah-compat migrate apply --env local \
  --dir "file://migrations?format=goose"
```

Apply and `ptah-compat migrate import` share the format parsers and up/down
semantics. Conventional Liquibase import adds a persistence adapter that emits
one numeric Atlas file per changeset; direct apply retains its numbered-file
requirement and source-file boundary. See
[`stokaro/ptah#742`](https://github.com/stokaro/ptah/issues/742).

`env.exclude` accepts a list of strings. One bare string is refused with
`atlas.hcl "exclude" at atlas.hcl:3 must be a list of strings`, which is what the
community binary does with it too. `ptah-compat schema apply --env <name>` uses
it as the default resource exclusion filter unless an explicit `--exclude` flag
is provided.

`env.include` names the objects the env manages, in the grammar of `--include`.
It is the default for `--include` on the commands that take the flag
(`schema apply`, `schema diff`, `schema inspect` and `schema clean` on
`ptah-compat`, and the native verbs that register it), and a flag, or
`PTAH_INCLUDE`, replaces the list. `migrate diff` reads it too, where
`PTAH_ATLAS_MIGRATE_DIFF_INCLUDE` replaces it, and so do the drift checks. An
object the list does not select is neither compared, created nor dropped.

A selection that matches nothing on either side is refused, and so is a child
selector such as `users[type=column]`, each naming the project file. So is a
list whose entries are all empty, such as `[var.tables]` with nothing filling the
variable. An empty or `null` list selects everything and is reported as having no
effect. A run that
compares schemas and has no include filter refuses the env before it plans:
`schema plan`, `schema apply --plan` and `migrations down --plan`.

A drift check does not refuse a list it cannot narrow by: where the list matches
nothing on either side, or leaves out an object a selected one depends on, the
check warns and compares every object.

The community binary decodes the same list, copies it into `--include` on the
commands that have the flag, and its `schema apply` refuses that flag (read in
`cmd/atlas/internal/cmdapi`, not run). Strict mode refuses `env.include`.

`env.schema.mode` accepts `funcs`, `objects`, `permissions`, `roles`, `schemas`,
`tables`, `triggers`, `types`, and `views` booleans. Ptah maps each disabled
value to an Atlas-style resource exclusion of the kinds it covers:

| Setting | Exclusion |
| --- | --- |
| `schemas` | `*[type=schema]`, which leaves out every schema and everything in one |
| `tables` | `*[type=table]` |
| `views` | `*[type=view\|materialized_view\|continuous_aggregate]` |
| `triggers` | `*[type=trigger]` |
| `funcs` | `*[type=function\|aggregate]`; `function` names procedures too |
| `types` | `*[type=enum\|domain\|composite_type\|range\|type]` |
| `roles` | `*[type=role]` |
| `permissions` | `*[type=grant\|default_privilege]` |
| `objects` | The kinds only some engines have and no other setting names, such as `extension`, `sequence`, `publication`, and PostgreSQL `database_object` |

An env that manages only roles sets `schemas = false` and `objects = false`.
`objects = false` alone leaves tables, views, functions, and types managed.
Beside `roles = true`, with `schemas` unset and a desired schema that declares
none of those objects, a plan that would drop one is refused before anything
runs. So are a comparison and a drift check that would report the drop, and a
`schema clean` that would make it. The error names `schemas = false`, and the
settings that state the drops.

An exclusion a setting stands for is never reported as matching nothing. It
does not refuse a table whose columns are of a type it leaves out, and
`schema clean` drops an owned sequence with its table under `objects = false`.
A selector the run or `env.exclude` writes is refused in both cases.

`sensitive = DENY` describes the default. Ptah does not emit sensitive
values in the supported local workflows. Both `sensitive = ALLOW` and
`sensitive = "ALLOW"` are accepted with an ignored-construct warning. Strict
CE mode treats bare `ALLOW` as a variable reference.

`env.schema.repo` names a schema repository in a hosted registry. Its `name` is
accepted and type-checked as a string, and nothing reads it afterwards — the
same as the community binary, whose `schema inspect`, `schema apply --dry-run`
and `schema apply --auto-approve` output is byte-identical with and without the
block. Registry access itself stays refused on both: an `atlas://` URL fails,
and `ptah-compat schema plan --repo` reports that Ptah plans are local files.

`env.migration.repo` is the same construct in the other scope. Its `name` is
accepted and type-checked as a string and nothing reads it afterwards, so
`migration { repo { name = 1 } }` fails with
`atlas.hcl "name" at atlas.hcl:5 must be a string` while a well-formed name
produces the ignored-construct warning and exit 0. Its `url` and `backup` name
the storage the env's `atlas://` migration directory is read from; the
[project config reference](site/src/content/docs/atlas/project-config.md#the-repo-block-names-the-storage)
describes them. `PTAH_ATLAS_STRICT_COMPAT=1` leaves both unread, as the
community binary does, so strict mode refuses them as ignored names.

`format` blocks configure the same Atlas Go-template output strings accepted by
the matching commands. Ptah supports `schema.inspect`, `schema.apply`,
`schema.diff`, `migrate.apply`, `migrate.diff`, `migrate.down`,
`migrate.drift`, `migrate.lint`, and `migrate.status` for the command-specific
output contracts documented in the Atlas-compatible command reference. Any
other name inside `env.format.migrate` or `env.format.schema`, including a
nested block, is accepted and reported as having no effect, as the community
binary ignores a name it does not know. The names Ptah does support are still
type-checked there: `format { migrate { apply = { k = "v" } } }` fails with
`atlas.hcl "apply" at atlas.hcl:5 must be a string`.

`diff.skip.drop_table = true` removes table drops from `schema apply`,
`schema diff`, `schema plan` and `migrate diff` plans and also removes index or
constraint drops owned by those dropped tables. `drop_column` and `drop_index`
behave the same way for column and standalone index removals, through the filter
`ptah migrations generate` applies for `ptah.yaml`. `drop_schema` keeps every
MySQL or MariaDB database a whole-server plan would drop, with everything in it.
`drop_table` also keeps a database that holds a table, which is stricter than
the community binary. Those four are the names Ptah's own diff policy models.
For `add_schema`, `modify_schema`, `add_table`, `modify_table`, `add_column`,
`modify_column`, `add_index`, `modify_index`, `add_foreign_key`,
`modify_foreign_key` and `drop_foreign_key`, a true value stops a plan that
would include one of those changes. A plan with no matching change can proceed.

A non-boolean `drop_schema` value is refused, matching the community binary,
which reports `value of attr "drop_schema" cannot be read as bool` even on
commands that never plan a diff.

`diff.concurrent_index.create = true` maps to PostgreSQL concurrent index
creation in schema diff planning. For non-dry-run PostgreSQL `schema apply`
plans that actually emit `CREATE INDEX CONCURRENTLY`, Ptah requires
`--tx-mode none` because PostgreSQL does not allow concurrent index creation
inside a transaction. `ptah-compat migrate diff` splits mixed plans and tags
concurrent-index files with `-- atlas:txmode none`, so replay executes those
files outside a transaction.

`diff.concurrent_index.drop = true` maps to `DROP INDEX CONCURRENTLY` for
standalone index removals, gated on the target's `drop_index_concurrently`
capability. An index that is dropped and recreated under the same identity is a
redefinition, not a standalone removal, and keeps the blocking drop the planner
pairs with the rebuild. The setting governs the up direction only: the rollback
of a concurrent index build is always emitted concurrently where the target
supports it, because a blocking drop there would take the very write lock the
build avoided. A non-dry-run PostgreSQL `schema apply` plan that emits
`DROP INDEX CONCURRENTLY` requires `--tx-mode none` for the same reason the
create side does.

Either setting fails `migrate diff` before it writes anything when the index it
names belongs to a PostgreSQL declaratively partitioned parent: PostgreSQL has
no concurrent form of either statement for `relkind = 'p'` and answers with
SQLSTATE `0A000` at execution time. The error names the index and the table.

`lint.latest` and `lint.git` configure the migration changeset selected by
`migrations lint` and `ptah-compat migrate lint`. These selectors are mutually
exclusive. On Atlas-format directories they select repeatable migrations by
their revision token (`R` or `<number>R`), and bare `R` sorts after numeric
migration files. `lint.git.dir` matches Atlas's working-directory option for
Git changeset detection and defaults to the current directory when omitted.

The supported lint policy analyzer blocks map the Atlas `error` boolean to
Ptah lint severity only where the analyzer has matching Ptah rules.
`error = true` sets the mapped findings to error severity; `error = false`
sets them to warning severity.

On SQLite, `ptah-compat migrate lint` reads a table replacement the way the
community binary does: a copy named `new_<table>`, created, filled, then
renamed to `<table>` after `<table>` is dropped, is one change of the table.
A copy under any other name is a new table, and the `DROP TABLE` of the old
one reports Atlas `DS102`, as it does on the community binary. Native
`ptah migrations lint` reads a complete copy under any name as a rebuild.

For a `new_<table>` replacement, `ptah-compat migrate lint` uses the dev
database's starting column list. A copy that keeps every column produces no
destructive finding. A copy keeps a column when the `SELECT` item in the
place of that column in the `INSERT` column list reads the old column of the
same name, or passes it through `IFNULL` or `COALESCE`. With no column list,
the places are the replacement table's columns in `CREATE TABLE` order, and
`SELECT *` keeps a column only where the replacement declares it in the place
the old table does.

If the replacement omits a column, or fills it with `NULL`, a constant,
another column or any other expression, the report names that column as Atlas
`DS103` at the replacement table's `CREATE TABLE` line. Without a dev
database, Ptah cannot establish which old columns the copy lost. A column the
replacement declares `NOT NULL` without a `DEFAULT`, where the dev database
shows the old column accepts `NULL`, reports Atlas `LT101`, as on the
community binary: a row the copy writes `NULL` into that column fails it.

The summary follows the community binary's count. A replacement that creates
`new_<table>`, runs one statement, drops `<table>` and renames `new_<table>`
to `<table>` is one schema change, when each name is spelled as the server
spells the table. The steps of any other copy count one by one.

One finding deliberately differs from the community binary, which recognizes
a replacement by the `new_` name alone and compares schemas, not rows. A
`new_<table>` replacement whose copy leaves rows behind, through a `WHERE`, a
join or a `LIMIT`, reports `DS102` for the old table, where the community
binary reports nothing.

The supported mappings are `destructive` and `data_depend` to the rules each
analyzer covers, `incompatible` to `rollout/rename`, `rollout/drop-table` and
`rollout/drop-column`, `concurrent_index` to `locking/create-index` and
`transaction/concurrent-index`, `nestedtx` to `transaction/explicit-transaction`,
and `condrop` to the constraint-deletion rules plus
`integrity/drop-untyped-constraint`. In `ptah-compat` outside strict mode, a `check` block takes
precedence over the analyzer, regardless of order. `check "MF103" { error = true }`
raises severity to error. Set `error = false` for a warning or `skip = true`
to disable the rules that report the code. Unknown codes fail. Native Ptah
refuses Atlas check labels. Set severity by rule name in `.ptah-lint.yaml`. See
[Lint rules](./site/src/content/docs/reference/lint-rules.md) for rule names.

A `statement` block tests the SQL against each regular expression in order.
The first matching entry decides. A denial emits a warning unless the
block sets `error = true`. For example:

```hcl
lint {
  statement {
    error = true
    allow "temporary" { match = "(?i)CREATE TEMP " }
    deny "create" {
      match   = "(?i)CREATE "
      message = "Get approval for new objects."
    }
  }
}
```

`condrop` is a separate analyzer from `destructive` and from `data_depend`, not
an alias for either. On the community binary, a migration dropping a foreign key
is reported as a warning by default; `condrop { error = true }` turns that run
into an error while `destructive { error = true }` leaves it a warning. Ptah's
`integrity/drop-foreign-key`, `integrity/drop-check` and
`integrity/drop-primary-key` are the same constraint-deletion rules, and
`integrity/drop-untyped-constraint` is included because it is Ptah's untyped
fallback for the ANSI `ALTER TABLE ... DROP CONSTRAINT <name>` form — the exact statement the community binary attributes to
`condrop`.

Commands outside migration lint can load analyzer `force`, `allow_table`,
`allow_column` and per-change `message` options. In the default mode migration
lint refuses a policy with any of these options because it cannot enforce
them. Strict compatibility refuses nested analyzer blocks at load time and
treats `force` as an ignored attribute.

With `--git-base`, `non_linear { error = true }` makes an out-of-order version
or an edit or deletion of a versioned file an error. Set `on_edit = WARN`,
`ERROR` or `IGNORE` in the same block to override edits and deletions alone.
Strict compatibility keeps the community handling of an unknown block.

`lint.log` is an Atlas Go-template string that renders the `ptah-compat migrate
lint` output. It is parsed into the same format IR as `format.migrate.lint`, so
the two share one precedence chain: an explicit CLI `--format` overrides the
project template, and a selected `--env` `lint.log` overrides a global one. When
neither a CLI `--format` nor a project template is set, `ptah-compat migrate lint`
prints Ptah's compatibility report with per-version diagnostics, mapped rule
IDs, and a summary. Diagnostic prose is Ptah-owned. The native `ptah migrations
lint` output is unchanged.

A `lint.log` or `format.migrate.lint` template also renders a replay that
failed on the dev database. Its `.Files` then holds only the file the replay
stopped at, with the error in `.Error`, and the command exits `1`, as the pinned
community binary does. On SQLite the replay runs on the SQLite Ptah bundles,
which refuses a column rename to `oid`, `rowid` or `_rowid_` that the pinned
binary's older SQLite accepts; a template over such a directory lists the file
with the rename. The
[migrate lint reference](./site/src/content/docs/atlas/migrate-commands.md#a-statement-the-dev-database-refuses)
has the report shape.

`migration.tx_mode` accepts `file`, `all`, and `none`, matching
`ptah-compat migrate apply --tx-mode`. The value is also read without quotes,
as in `tx_mode = none`. Strict mode refuses that spelling, as the community
binary does. A leading `-- atlas:txmode file` or
`-- atlas:txmode none` header overrides global `file` or `none` for that file.
`all` is limited to dialects where Ptah can safely wrap data definition
language (DDL) in a single transaction and rejects every explicit file mode,
per-migration timeout, and pre-migration check in the selected batch. Under
global `none`, an explicit file mode restores a per-file transaction and may
use migration timeouts.

The Atlas header must be in the initial line-comment block: the unbroken run of
line comments that begins on line 1, each starting in column 1. A blank line
after the header is accepted but not required.

Ptah directives share one header rule, while Atlas transaction mode keeps its
own stricter header boundary. Each family also keeps its own rule for what a bad
directive costs:

- `-- +ptah no_transaction` is significant in the same region — before the
  first executable statement — but accepts indentation and blank lines inside
  it.
- A directive of either family outside its region is reported at `WARN` on
  stderr naming the file and line, never dropped in silence.
- A `-- +ptah` directive whose key is recognized but whose value cannot be read
  fails the run wherever the line sits.
- The `atlas:` spelling is only reported, never refused, outside its block:
  Atlas CE applies a directory whose `-- atlas:txmode bogus` sits below the
  statement.
Unknown, duplicate, and file-level `all` values fail before the affected
migration body or revision row changes.
Validation applies only to the migrations selected after amount and baseline
processing.

When an `atlas.hcl` `migration` block is present, Ptah also defaults
`revision-format` to `atlas`, so migration commands use
`atlas_schema_revisions` unless an explicit CLI flag, `PTAH_REVISION_FORMAT` or
`migration.revision_format` in `ptah.yaml` names another layout. The block's
`atlas` directory format is a default in the same way: `migration.format` in
`ptah.yaml` replaces it when `atlas.hcl` writes no `format`. `file://`
migration directories are normalized to local paths. Relative migration
directories declared in `atlas.hcl` resolve relative to the directory containing
that `atlas.hcl` file, not the process working directory. Both relative and
absolute project values must resolve inside that directory after symbolic-link
resolution. Explicit CLI `--dir` values keep CLI semantics and resolve relative
to the process working directory unless they are absolute.

A `migration.dir` can also name a remote directory. An `oci://`, `ecr://`,
`s3://`, `gs://` or `azureblob://` directory is pulled, and an `atlas://` directory is
read from the storage that `env.migration.repo.url` or `PTAH_ATLAS_REGISTRY`
names. Any other URI scheme is rejected.

## Expression evaluation

Ptah evaluates a scoped Atlas-compatible expression subset for local project
config workflows:

- `variable` blocks with `default` values and optional `description` metadata.
- `locals` blocks referenced as `local.<name>`.
- `getenv("NAME")` for environment-provided URLs and settings.
- `file("path")` for local file contents, relative to the `atlas.hcl` file.
- `fileset("glob")` for local file lists, relative to the `atlas.hcl` file.
- `toset(value)` for deterministic environment-instance expansion.
- `atlas.env`, plus `each.key` and `each.value` inside an env expanded with
  `for_each`.
- `data "hcl_schema" "name"` blocks with either `path` or `paths`, exposed as
  `data.hcl_schema.<name>.url`.
- `data "sql"`, `data "external"`, `data "runtimevar"`, and
  `data "template_dir"` blocks, with the Atlas-compatible result shapes
  described below.
- `format(format_string, values...)`, `jsondecode(value)`,
  `jsonencode(value)`, and `tolist(value)` for Atlas-style local project-config
  value construction.

Example:

```hcl
variable "database_url" {
  default = getenv("DATABASE_URL")
}

data "hcl_schema" "app" {
  paths = fileset("schema/*.hcl")
}

env "local" {
  url = var.database_url
  src = data.hcl_schema.app.url
  dev = getenv("DEV_DATABASE_URL")
}
```

`data.hcl_schema.<name>.url` returns one `file://...` URL when `path` is used
and a list of `file://...` URLs when `paths` is used. `fileset` returns stable
slash-separated relative paths sorted lexicographically and supports recursive
`**` path segments.

`path` and `paths` resolve relative to the directory holding `atlas.hcl` but are
not confined to it: `path = "../shared/schema.hcl"` resolves. An absolute path
and a scheme other than `file://` are refused, and each names its own rule
rather than blaming the supported `path` key:

```text
# path = "/etc/absolute.hcl"
error: atlas.hcl "path" at atlas.hcl:2: absolute paths are not supported: /etc/absolute.hcl: give a path relative to the directory holding atlas.hcl

# path = "s3://bucket/x.hcl"
error: atlas.hcl "path" at atlas.hcl:2: unsupported URL scheme: s3://bucket/x.hcl
```

An attribute the data source does not have keeps the construct wording:
`unsupported atlas.hcl construct "frobnicate"`.

`vars` supplies values for the `variable` blocks of the schema files this data
source names, and only those files:

```hcl
data "hcl_schema" "app" {
  paths = ["schema.hcl"]
  vars = {
    tenant = "acme"
  }
}
```

Another data source's `vars` never reach these files, and the run's global
`--var` does not cross the boundary either — a data source that declares no
`vars` still closes it. A file named directly, as `src = "file://schema.hcl"`,
is outside every data source and does take `--var`. So is a desired state the
operator names on the command line: `--to`, `--from`, `--file`, and schema
test's `--url` keep `--var` even when they name the very file a data source of
the loaded env selects.

A string, a number or a bool is carried as the text of the literal, so
`tenant = 42` reaches the file as `"42"`. A list, a set or a map reaches a
variable of a matching type, and its elements are converted to the element
type. A value that does not convert is refused with the name of the variable.
`schema test` reads the schema file with the same values. Its `.test.hcl` files
read the strings, numbers and bools under the same names, and no list, set or
map.

A name the file does not declare is ignored. `vars = null` and `vars = {}` are
both read as "no values given"; a value that is not a map is refused with
`atlas.hcl "vars" at atlas.hcl:3 must be a map of values`. Two data sources may
not both be selected by one `src` and select the same file with different
`vars`: the parse refuses and names both blocks, including when the two blocks
spell that one path differently (`"s.hcl"` and `"./s.hcl"`). A file the `src`
does not evaluate to is not part of that verdict, and a conditional — or an
index over one — counts only the branch it takes.

### SQL, external, runtime variable, and template directory data sources

The four project data sources are evaluated only when a selected environment,
a global `lint` or `diff` block, a top-level attribute, or a `locals` value
references them. Dependencies between locals and data sources are evaluated
first. A declared but unreferenced recognized source is not opened or executed.
This lazy behavior also applies to `hcl_schema`, `external_schema`, `blob_dir`,
`remote_dir`, `remote_schema`, `aws_rds_token`, `gcp_cloudsql_token`,
`databricks_lakebase_token` and `azure_db_token`. A token source mints a
short-lived password. Lakebase requires the Databricks CLI, an `endpoint`
and optionally a `profile`. Native Ptah needs `--allow-config-exec` to
run the CLI. Strict compatibility refuses the Lakebase declaration. An unknown source type fails during
structural validation even when unreferenced.

The default mode accepts an unused `data "cloud_databases"` block. A
reference to it fails because it requires Atlas Cloud. Query the staging
revision table with `data "sql"` or promote an artifact with `ptah oci tag`.
Strict compatibility rejects the declaration.

A referenced `composite_schema` merges its parts as repeated `--schema-file`
sources merge, with each labeled part checked against the schema its label
names. Strict CE mode refuses the block, referenced or not, as the community
binary does. The site page `atlas/project-config.md#composite-schema-data-source`
describes it.

A referenced `blob_dir` is a read-only migration directory of the plain files below
a bucket prefix, `atlas.sum` included. Its `url` takes the object-storage schemes,
parameters and credentials of an artifact reference, and no tag or digest. A prefix
that holds objects and no migration file is an empty history, with a warning. Strict
CE mode refuses the block, referenced or not.

A referenced `remote_schema` names the OCI artifact holding a desired schema.
`name` is required; `tag` selects a moving tag and defaults to `latest`, and
`version` selects a write-once tag. The mapping onto a registry reference is
the one `remote_dir` uses, so a project addressing a migration directory and a
schema in the same namespace cannot have the two disagree about what `version`
means. Set `PTAH_ATLAS_REGISTRY` to the namespace holding them.

The block resolves to an internal marker rather than to a registry URL, and it
does not fetch anything at parse time. Both are deliberate. A project file is
read by every verb, so pulling an artifact the run never uses would make an
unrelated command fail whenever the registry is unreachable. And the marker
keeps the capability off the flag surface: `--to oci://…` and `--url oci://…`
go on being refused on the Atlas-compatible commands, because the community
binary answers that spelling with `unknown driver "oci"`. Push the schema with
`ptah schema push`, then reference it:

```hcl
data "remote_schema" "app" {
  name = "app"
  tag  = "prod"
}

env "local" {
  url = "postgres://localhost:5432/app?sslmode=disable"
  src = data.remote_schema.app.url
}
```

Native Ptah reads the same artifact directly, with no project file and no
marker: `ptah schema inspect --schema-file oci://<registry>/<repository>:<tag>`.

A referenced `remote_dir` pulls a migration directory from an OCI registry.
`name` is required; `tag` selects a moving tag and defaults to `latest`, and
`version` selects an immutable one. `PTAH_ATLAS_REGISTRY` names the namespace
the repository resolves against, and `PTAH_ATLAS_REGISTRY_PLAIN_HTTP=1` reaches
a registry over plain HTTP. Both are Ptah extensions and
`PTAH_ATLAS_STRICT_COMPAT` refuses them. The pulled directory is read-only:
`migrate new`, `migrate diff` and `migrate hash` refuse against it.

`data "sql"` runs one query against `url` and accepts optional positional
`args` containing strings, booleans, numbers, or nulls. Whole numbers bind as
signed 64-bit integers, and out-of-range integers are refused. With
`args = [42]`, SQLite `SELECT typeof(?)` returns `integer` in Ptah and `real`
in Atlas CE v1.4.0. The integer binding preserves precision for whole numbers
above the exact range of a floating-point value.

The query must return one column, and every non-null row must have the same
HCL type. A heterogeneous result fails explicitly. Its object result has
`count`, the first row as `value` (null when there are no rows), and every row
as `values`:

```hcl
data "sql" "tenants" {
  url   = "sqlite://app.db"
  query = "SELECT name FROM tenant WHERE active = ? ORDER BY name"
  args  = [true]
}
```

`data "external"` runs the required `program` argv directly, without a shell,
and returns standard output as a string without trimming it. An optional
`working_dir` resolves relative to the process working directory when absent
and relative to the `atlas.hcl` directory when supplied as a relative path.
The caller can cancel execution. The default limit is 60 seconds. Set
`timeout` to a positive duration such as `"2m"` to change it. Standard
output is capped at 64 MiB, and failures include a sanitized bounded tail of
standard error.

`data "runtimevar"` reads the required `url` through Go CDK runtime variables.
Ptah registers `constant`, `file`, `http`, `https`, AWS Parameter Store and Secrets
Manager, Google Cloud Runtime Config and Secret Manager URL schemes. The
result is a string and preserves bytes exactly. An optional `timeout` query
parameter, such as `file://value.txt?timeout=2s`, overrides the 10-second
default and is removed before the provider opens the URL.

`data "template_dir"` parses every file below `path` into one shared Go
`text/template` set with an optional `vars` object. A root migration can
therefore invoke a definition declared in a nested shared file. Only root-level
files whose names end in lowercase `.sql` are executed and emitted as
migrations; nested files, uppercase `.SQL` files, and other extensions provide
templates but are omitted from the migration directory. Duplicate base file
names and missing template keys fail. Each
`vars` value must be a string, number, boolean, or homogeneous list of those
types produced with `tolist`. Whole numbers reach templates as `int64` values
and retain their decimal digits. Fractional numbers reach them as `float64`.
Integers outside the signed 64-bit range are refused.

Ptah computes `atlas.sum`, captures an immutable rendered migration directory,
and exposes its URL as `data.template_dir.<name>.url`. `migrate new` and a
writing `migrate diff` synchronize their new root SQL files and the resulting
`atlas.sum` back to the source `path`; existing template files are not
rewritten. A hash-only run keeps the computed checksum in the rendered view and
does not create `atlas.sum` in the source directory. `path` resolves relative
to the directory containing `atlas.hcl` and is confined to that directory,
including after symbolic-link resolution. The URL retains the source path form:
`path = "templates"` produces `mem://templates/<name>`, while an absolute path
produces `mem:///absolute/path/<name>`.

A `null` reaching a name Ptah acts on is refused, and the refusal names the type
the setting wants:

```text
# variable "s" { type = string, default = null }, then dev = var.s
error: atlas.hcl "dev" at atlas.hcl:8 must be a string
```

The declared type of the variable makes no difference: `dev = null` and
`dev = var.s` for a null `string` variable produce the same message, as do the
`bool`, `number` and `list(string)` spellings for the settings that take those.
This is stricter than the community binary, which reads a null as an unset field
and exits 0; it is the same standing divergence as the label-arity and duplicate
refusals, and it can only reject a file that binary reads, never accept one it
rejects. Names Ptah merely reports as ignored are the other case and do accept
`null` — see [Structural contract and ignored names](#structural-contract-and-ignored-names).

### The file() and fileset() sandbox

`fileset("schema/**/*.sql")` descends into `schema` and skips unrelated
directories. An unreadable directory that the pattern can reach still
fails the call. When the project path contains a literal `%` or `?`, Ptah
escapes the path as it builds a schema file URL.

Both functions are confined to the directory holding `atlas.hcl`. An absolute
path, a parent-traversal path, and a symbolic link whose target leaves the
directory are refused, and the error names the rule and points at `getenv()`
for a value that lives elsewhere. A `fileset` glob whose match leaves the
directory fails the whole call rather than dropping the entry, because the
returned paths become schema-source URLs that another reader opens. A relative
symbolic link that stays inside the directory is read normally.

The refusal is enforced twice on purpose. The loader resolves what it can
itself, so the message names the offending link instead of leaving an
`openat: path escapes from parent` to interpret; the directory is also opened
through a rooted handle, which is what catches a link chain the resolver stops
following and a path swapped for a link between the check and the read.
`ParseAtlasFSWithOptions` takes the filesystem from its caller, so a caller that
supplies one without that protection has chosen a weaker boundary; the loaders
in this package and in `internal/cli/atlas` supply a rooted one.

The same rule holds for `atlas.hcl` itself. A project file that is a symbolic
link to a file outside its own directory is refused, and the error names the
link: an error about the project file can quote it, so following the link could
show a file the repository does not hold. To share one project file, give its own
path with `--config`; its relative paths then resolve from the directory it is
in. A relative link that stays inside the directory is read. An absolute link is
refused wherever it points, as `file()` refuses one. `ptah.yaml` evaluates no
expression and is read through a link wherever it points.

This is deliberately stricter than Atlas. Atlas CE v1.3.0
reads all three shapes and exits 0, and the contents land somewhere observable,
so matching it would give any author of a repository-controlled `atlas.hcl` an
arbitrary-file read wherever the tool runs. The divergence is measured by the
`TestOracle*` runs in `config/projectconfig` under the Atlas CE Oracle
workflow. See [`stokaro/ptah#1042`](https://github.com/stokaro/ptah/issues/1042).

Atlas-compatible commands under `ptah-compat schema ...` and
`ptah-compat migrate ...` accept Atlas project flags:

- `--config path/to/atlas.hcl` or `-c path/to/atlas.hcl` selects the project
  config file. Ptah also accepts local `file://` config URLs and decodes percent
  escapes in them; a path without a scheme is used as it is written. Other URL
  schemes fail explicitly.
- `--env <name>` selects a named Atlas environment.
- `--var name=value` provides a variable override. The flag can be repeated;
  repeated values for the same variable become a string list, matching Atlas's
  local project-variable behavior.

`-c` and `--env` **select** a project file, so naming either one and having no
`atlas.hcl` is an error on both binaries. `--var` only **supplies values** to a
project file and names none: with `--var` and neither `-c` nor `--env`, the
command reads no project file, whether or not `./atlas.hcl` exists. This holds
on every verb, as on the pinned Atlas community binary
([#1241](https://github.com/stokaro/ptah/issues/1241) item 12).

Not requiring a project file is not the same as not reading the flag. The
**syntax** of `--var` is checked wherever it is spelled, with or without an
`atlas.hcl`, because the pinned binary parses it while parsing flags and refuses
a malformed value before it looks for a project file:

```console
$ ptah-compat migrate validate --dir file://migrations --var foo
Error: invalid argument "foo" for "--var" flag: variables must be format as key=value, got: "foo"
$ echo $?
1
```

The value is comma-separated, and each field is checked, so `--var a=1,b` is
refused naming `b`. An empty name is accepted here — `--var =v` passes, as it
does on the pinned binary — and refused later by the project loader, where a
file is actually being evaluated.

"Wherever it is spelled" includes the commands that never look at the value.
`--var` is registered once, on the `schema` and `migrate` groups, so every
descendant accepts it — including the group commands themselves, `schema fmt`,
and `migrate import`, none of which read a project file. A check that lived only
where a consumer asked for the values left those unrefused, which mattered most
on the one that writes:

```console
$ ptah-compat migrate import --from file://src --to file://dst --dir-format flyway --var foo
Error: invalid argument "foo" for "--var" flag: variables must be format as key=value, got: "foo"
$ echo $?
1
$ ls dst
ls: dst: No such file or directory
```

The refusal therefore runs for every command under both groups, before the
command does any work — so `ptah-compat migrate new nm --var foo` creates no
migration directory, no migration file and no `atlas.sum`, and
`ptah-compat schema fmt --var foo` reformats nothing.

A `variable` block without a `default` is valid when the invocation provides a
matching `--var name=value`. Variable blocks accept the `type` constraints
`string`, `number`, `int` and `bool`. Nest them in `list`, `set`, `map`,
`object` and `tuple` constraints, such as `list(object({name=string}))`.

- `--var` overrides convert to the declared type: `--var latest=3` becomes a
  number and `--var concurrent=true` becomes a bool. Bool conversion follows
  cty's rules: `1` and `0` convert, while `True` and `yes` fail with the
  wrong-shape error. Repeated `--var name=value` flags build a `list(string)`
  value.
- `map(string)` is available to defaults and HCL expressions. The string/list
  `--var` flag syntax does not encode map values.
- A `default` that does not convert to the declared type, an override of the
  wrong shape or an unsupported type produces a named error.
- `sensitive = true` is accepted. Parse-time conversion errors print
  `(sensitive value)` instead of the variable's value, or are withheld where
  what HCL reports holds a value of under five characters as a word and the
  failing expression reads a sensitive variable, by name (`var.x` or
  `var["x"]`) or through a local, `each`, a data block or a block nested in
  one; where it names the variable of a `for`, the whole attribute is read. A
  sensitive value
  interpolated into a path can still appear in downstream errors that print
  that path. A value that reaches the password, a secret query parameter or
  a whole user info of an address the file writes is shown as `redacted` in
  any `atlas.hcl` error, whether or not a variable declares it sensitive, and
  so is a sensitive value a program or data source receives as a bare
  argument. The values of a sensitive map are sensitive; the names of its
  items are not. The command that loads the file masks its later errors
  against the sensitive values and what reaches a secret part of an address,
  such as a schema file a `data "hcl_schema"` block passes a sensitive value
  to; a value whose part of the address cannot be read, such as an argument
  of a `format()` that takes its arguments by index, is masked in `atlas.hcl`
  errors alone. An address is read where it is a template or a call to
  `format()`, `join()` over written lists, `replace()`, `urlqueryset()` or
  `urluserinfo()`, with the address a value in it evaluates to written in
  where the file writes no `://` of its own, beside the other values of it
  that evaluate. An address another function writes, such as a `join()` over
  a `concat()`, a `flatten()`, a `for` expression or a list a variable holds,
  or a `replace()` in a string a variable holds, cannot be read where the call
  fails, so every value it holds is masked in `atlas.hcl` errors, the user
  name and the host among them.
- Each `validation` block checks its boolean `condition` against the final
  values, including defaults. A false condition reports `error_message`.
- `glob(pattern)` uses the project directory and ordinary file globs. Use
  `fileset(pattern)` for recursive `**` matches.

A cloud-specific source outside the recognized lazy set fails during
structural validation.

## Env selection

`ptah-compat` evaluates an `env` block only when `--env` names it, as the
Atlas community binary does. It reads `./atlas.hcl` only when `--env` or
`--config` names a project file, so a file that no flag names is not parsed.
With neither flag, the command flags are the whole configuration: beside a
file whose only env names a database, `migrate apply` with no `--url` fails
with `required flag "url" not set` and leaves that database alone. `--config`
with no `--env` parses the named file, evaluates its variables, locals and
top-level `lint` and `diff` blocks, and evaluates no `env` block. An empty
`--env ""` selects no env, and `--var` names no file.

The native `ptah` binary selects an `env` block the same way: only when
`--env` (or `PTAH_ENV`) names it. A file that declares one env does not make it
the default, and a file that declares several needs no tie-break. Without
`--env`, a native command reads `./atlas.hcl`, evaluates its variables, locals
and top-level blocks, and applies no env. A command that then lacks a value
says so and names the envs the file declares. On both binaries, an empty or
blank `PTAH_ENV` beside a file that declares an env is refused rather than read
as no env.

```text
error: database URL is required: no --env given; atlas.hcl declares env "prod"
```

An env block can expand into several instances with `for_each`. Labeled and
unlabeled blocks both support the meta-attributes:

```hcl
env {
  for_each = toset([
    "sqlite://bar.db?_fk=1",
    "sqlite://foo.db?_fk=1",
  ])
  name = atlas.env
  url  = each.value

  migration {
    dir = "file://migrations"
  }
}
```

For an unlabeled block selected with `--env`, `name` must depend on `atlas.env`;
a static name or a name based only on `each.key` does not define that selected
environment. Labeled blocks use their label as the initial candidate. Every
expanded instance of an admitted block is evaluated before its resulting name
is filtered, so an invalid nonmatching instance still fails the command. Tuple
and list instances keep source order; object, map, and set instances use stable
key order. As a Ptah extension, typed list and map values are accepted for env
`for_each` in addition to tuple, object, and set values.

`ptah-compat migrate apply --env local` runs every selected instance in that
order and stops at the first failure. With `--format '{{ json . }}'`, each
attempt writes one JSON document and adjacent documents are separated by one
newline. Other commands and the singular project-config Go APIs reject a
selection that produces more than one instance instead of choosing one. Several
env blocks with the selected name are such a selection too. A selection whose
`for_each` is empty has no instance and fails.

## Precedence

Ptah merges configuration in this order:

1. Explicit CLI flags
2. `PTAH_*` environment variables
3. `atlas.hcl`
4. `ptah.yaml`
5. Built-in command defaults

Project-file merging preserves source presence. For a supported field, an
explicitly present value replaces the lower-precedence value instead of being
treated as absent. This includes an empty string, zero, `false`, or an empty
list when the field accepts that type. Thus `atlas.hcl` wins over `ptah.yaml`,
while `PTAH_*` environment variables and explicit CLI flags still win.

After project sources are merged, a command applies its built-in default only
when a field is absent. An explicitly present empty or zero value instead
reaches the command's normal validation. Fields that do not accept empty
values, including Atlas format templates, fail during parsing or command
validation.

When a forwarded native implementation also consumes project configuration,
the adapter passes this merged snapshot instead of reopening either project
file. This currently applies to `migrate down`; other adapters map evaluated
Atlas project values to explicit native command arguments.

This means a repo can keep an Atlas-shaped migration setup while still letting
one-off CLI invocations override any value:

```bash
ptah migrations status --env local --format json
ptah migrations up --env local
ptah migrations up --env local --db-url postgres://override/db
```

## Commands

The project config is currently consumed by commands that need the mapped
settings:

- `migrations up`
- `migrations down`
- `migrations status`
- `migrations lint`
- `migrations generate`
- `ptah-compat schema inspect`
- `ptah-compat schema apply`
- `ptah-compat schema diff`
- `ptah-compat migrate apply`
- `ptah-compat migrate diff`
- `ptah-compat migrate lint`

Atlas command paths under `ptah-compat <command> ...` inherit this behavior
when they forward to one of these native commands. Dedicated Atlas-compatible
commands document their own project-config support. The separate `ptah-compat`
binary exposes the same Atlas-compatible command tree at process root for
drop-in script migration.

`ptah-compat schema inspect` reads `env.url`, `env.dev`, `env.include`,
`env.exclude`, `env.schema.mode`, and `format.schema.inspect`.

`ptah-compat schema apply` reads `env.url`, `env.src`, `env.schema.src`,
`env.dev`, `env.include`, `env.exclude`, `env.schema.mode`,
`format.schema.apply`, and supported `diff` policy.

`ptah-compat schema diff` reads `env.schema.src`, `env.dev`, `env.include`,
`env.exclude`, `env.schema.mode`, `format.schema.diff`, and supported `diff`
policy.

`ptah-compat schema clean` reads `env.url`, `env.include`, `env.exclude`,
`env.schema.mode` and `format.schema.clean`.

`ptah-compat migrate apply` reads `env.url`, `migration`, and
`format.migrate.apply`.

`ptah-compat migrate diff` reads `env.schema.src`, `env.dev`, `migration.dir`,
`format.migrate.diff`, and supported `diff` policy.

## Structural contract and ignored names

Ptah classifies every `atlas.hcl` name into one of three outcomes:

| Outcome | Behavior |
| --- | --- |
| Supported | Ptah parses the value into project config and evaluates its expression when the containing environment is selected. |
| Structurally unsupported | Ptah rejects the file with a location-aware error, even when the construct is in an unselected environment. |
| Ignored by Atlas CE | Ptah accepts the name for compatibility, records it in `Config.IgnoredConstructs`, and the CLI warns that it has no effect. |

Structurally unsupported data-source fields, labels on a supported block that
takes none, nested blocks inside a leaf body, and duplicate supported blocks fail
with a location-aware error. A second `schema` block in one `env` reports the
duplicate at its own line:

```text
unsupported atlas.hcl construct "schema" at atlas.hcl:6
```

Neither an unknown attribute name nor an unknown nested block is in that
category. `diff`, `env.diff`, `lint`, `env.lint`, `env.format.migrate` and
`env.format.schema` each accept a name they do not implement — written as an
attribute or as a block — and report it as having no effect, because the
community binary reads those files at exit 0. `lint { frobnicate9 { } }` and
`format { migrate { custom { } } }` are exit 0 on both binaries, which is why a
format extension written as a block is accepted rather than refused.

A nested block is refused in the leaf bodies only: `concurrent_index` and `skip`
under either spelling of `diff`; `concurrent_index`, `condrop`, `data_depend`,
`destructive`, `git`, `incompatible` and `nestedtx` under either spelling of
`lint`; `mode` and `repo` under `env.schema`; and `repo` under `env.migration`.
`lint { destructive { anything { } } }` and `diff { skip { anything { } } }` both
fail with `unsupported atlas.hcl construct "anything"`. All 21 of those
scope-and-leaf pairs were measured with `schema inspect --env local`, every exit
code read directly from an unpiped invocation: the community binary answers 0 on
each, so this refusal is a known remaining divergence in the loud direction, the
same standing policy as the label-arity and duplicate refusals above. It never
lets Ptah accept a project file that binary rejects.

Ptah does not turn a construct that Atlas CE decodes or enforces into a no-op.
An ignored top-level block can reference declared variables, locals and data
sources. Ptah evaluates those references before reporting the ignored block.
An undefined reference is still an error.

The ignored category is limited to names that Atlas CE itself accepts without
acting on. The CLI writes one warning line for a command. It names a single
ignored setting, and it counts several:

```text
warning: atlas.hcl attribute "project" at atlas.hcl:2 is ignored for Atlas compatibility and has no effect
warning: 3 atlas.hcl settings are ignored for Atlas compatibility and have no effect; PTAH_LOG_LEVEL=debug lists them
```

This distinction preserves Atlas CE's unknown-name behavior without hiding a
likely typo or a policy that does nothing. The warning goes to stderr; stdout
and the success exit code remain unchanged.

The tolerance is spelling-sensitive. A name Atlas CE decodes into a structure
takes a block body; the same name written as an attribute with an object value
reaches CE's object decoder, which refuses every member name it finds — including
the members the block spelling accepts. Ptah reproduces that refusal:

```text
atlas.hcl "lint" at atlas.hcl:3 must be a block, or an empty object
```

An empty object and `null` are accepted, because they carry no configuration.
The affected names are `diff`, `lint` and `test` at the top level; `diff`,
`format`, `lint`, `migration`, `schema` and `test` under `env`; `skip` under
either spelling of `diff`; `git` under either spelling of `lint`; and
`format.migrate`, `format.schema`, `migration.repo` and `schema.repo` under
`env`. Each was measured against the pinned community binary individually — the
set is not "every block name", and it is not the same at every scope.

Outside strict mode, `schema test`, `migrate test`, `schema plan test` and
`script test` read the matching `schema`, `migrate`, `plan` or `script` block
inside `test`. The selected environment's `test` block replaces the entire
top-level block. For example, to run named schema cases with a default variable,
use the following configuration.

```hcl
test {
  schema {
    src  = ["a.test.hcl", "b.test.hcl"]
    vars = { w = "7" }
  }
}
```

Sources can be files or directories relative to the project. Missing files
fail the command. Explicit paths replace `src` and `--var` overrides `vars`.
An environment's separate `script { src = "file://scripts" }` supplies the
scripts to execute with its `url`. Use `dev` for script tests. A `repo` block in it
takes `name`, `url` and `backup`: the repository that `script push` writes and an
`atlas://` script source is read from. Strict mode
keeps the community behavior for `test`. It validates object values for
`migrate` and `schema` but does not run cases.

`diff` and `lint` are the two blocks that may sit at the top level as well as
inside `env`, and Ptah routes both spellings through the same parser, so
top-level `diff { skip = { k = "v" } }` and `lint { git = { k = "v" } }` are
refused exactly as their `env` spellings are. `format`, `migration` and `schema`
are not decoded into their structures at the top level by either binary — a
top-level `format { schema = { k = "v" } }`, `migration { repo = { k = "v" } }`
and `schema { repo = { k = "v" } }` all exit 0 on the community binary, and Ptah
drops the whole block with an ignored-block warning at exit 0 — so those names
are `env`-scoped only.

Because this is a value rule rather than a structural one, it applies to the
selected environment only, and it reads the value after `var`, `local` and `data`
are available. An unselected `env` carrying the attribute spelling does not fail
the command, which is what Atlas CE does as well.

Ptah reads a top-level `env` as a block. As an attribute it can only be
`null`, which leaves the environment unset. Atlas CE follows the same rule.

`env.migration.exclude` takes a list, tuple, or set of strings, such as
`exclude = toset(["a", "b"])`. Invalid values such as a single string, an
object, or a list containing `null` produce a configuration error. The full
profile uses these filters when comparing migrations and checking drift.
An explicit `migrate drift --exclude` overrides them for that run.

The scope matters throughout. A `baseline` written at `env` level, inside `lint`,
or in a top-level `migration` block is not decoded by the community binary, and
neither is an `include` outside `env` or an `exclude` outside `env.migration` or
`env`, so
any value is accepted in those places. This rule has the same selection boundary
and the same reading order as the block rule above, so `drop_column = var.flag`
resolves normally.

`PTAH_ATLAS_STRICT_COMPAT=1` changes this reporting boundary for CE reference
runs. The strict policy refuses an ignored construct before command work, and
it rejects Ptah's list/map `env.for_each` extension while retaining CE tuple,
object, and set collections. It also refuses YAML schema sources and an
authored `schema apply` lint policy because the strict CE apply path cannot
enforce that policy without silently discarding it. The normal `ptah-compat`
process leaves the complete best-effort evaluator and apply policy enabled and
continues to report ignored names.

Structural validation covers every `env` block, including environments that
are not selected for the current command. An unsupported attribute, nested
block, label, or duplicate therefore fails even when it appears in another
environment. Expressions inside `env` blocks, including bodies and values of
ignored names, are evaluated only in the selected environment. An unselected
environment may therefore refer to variables, files, or environment values
unavailable in the current invocation. Global `variable`, `locals`, and `data`
blocks are evaluated separately to build the shared context before environment
selection.

Non-local URI schemes in `migration.dir` fail explicitly when a command needs
that configured value. An explicit CLI path flag still wins over the matching
`atlas.hcl` value before URI validation. A `schema.src` value with a scheme is
classified as `--to env://src` classifies it, and a scheme that names no source
kind fails explicitly.
