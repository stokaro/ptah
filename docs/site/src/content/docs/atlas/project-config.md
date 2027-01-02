---
title: Atlas project config
description: Supported `atlas.hcl` project configuration subset.
type: reference
audience:
  - "atlas-migrator"
  - "evaluator"
readerQuestion: "Which `atlas.hcl` blocks, attributes, and expressions does Ptah support?"
goal: "Look up the supported `atlas.hcl` blocks, attributes, and expressions."
sourceOfTruth:
  - "internal/cli/atlas"
  - "internal/atlascompatpolicy"
generated: false
overlaps: []
disposition: keep
sourceMode: command-specific
---

Ptah can read a strict subset of Atlas project configuration from `atlas.hcl`
and translate it into Ptah's project config IR. This is command configuration,
not schema HCL input. For schema HCL, see [HCL schema](../../reference/hcl-schema/).
`ptah-compat <command> ...` invocations on this page run the separate
`ptah-compat` drop-in binary; see the
[Atlas compatibility overview](../overview/).

## Supported blocks

Ptah accepts these local configuration blocks:

- top-level `variable`
- top-level `locals`
- `data "hcl_schema"` for local schema file data
- `data "external_schema"` for program-generated desired state
- `data "sql"` for a one-column database query
- `data "external"` for direct program output
- `data "runtimevar"` for Go CDK runtime-variable URLs
- `data "template_dir"` for rendered migration directories
- `data "composite_schema"` for a desired schema
  [assembled from parts](#composite-schema-data-source)
- `data "remote_schema"` and `data "remote_dir"` for artifacts in a
  [registry or object storage](#remote-schema-data-source)
- `data "blob_dir"` for a [plain directory in a bucket](#bucket-directory-data-source)
- the [cloud token sources](#cloud-database-tokens), such as
  `data "aws_rds_token"`
- top-level `dev` for a prepared PostgreSQL dev database
- top-level `docker` for a dev database started from a container image; see
  [Docker dev database block](#docker-dev-database-block)
- `env` blocks, with either one label or no label
- top-level and env-local `lint`
- top-level `exporter` for named output templates
- env-local `schema`, `migration`, `format`, `data`, and `diff`
- env-local `check "migrate_apply"` holding a `drift` block; see
  [Pre-apply drift check](#pre-apply-drift-check)
- top-level and env-local `security`; see [Vulnerability scan](#vulnerability-scan)

An unknown data source type fails. A source that needs Atlas Cloud, such as
`data "cloud_databases"`, fails when something refers to it.

## Example

```hcl
lint {
  git {
    base = "origin/master"
    dir  = "."
  }
}

env "local" {
  url     = "postgres://user:pass@localhost:5432/app?sslmode=disable"
  dev     = "postgres://user:pass@localhost:5432/app_shadow?sslmode=disable"
  src     = ["file://schema.hcl"]
  exclude = ["tmp_*"]

  schema {
    src = ["file://schema.hcl"]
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

## Mapping to Ptah behavior

| Atlas setting | Ptah behavior |
| --- | --- |
| `env.url` | Default database URL for compatible schema and migration commands. |
| `env.dev` | Default disposable replay database URL. Rollback verification resets it and requires it to identify a different database from `env.url`. |
| `env.src` | Default desired schema source for `schema apply`. |
| `env.schema.src` | Default desired schema source for `schema apply`, `schema diff`, and `migrate diff`. |
| `env.schema.mode.<object>` | `false` leaves the object kinds of the setting out of the comparison; see [what each setting covers](#leave-kinds-of-object-out). |
| `env.schema.mode "clickhouse"` | `policies = false`, `settings_profiles = false` and `named_collections = false` leave the ClickHouse row policies, settings profiles and named collections out before their catalogs are read. |
| `env.include` | Default `--include` selection: the objects the env manages. See [`env.include`](#envinclude). |
| `env.exclude` | Default Atlas-style resource exclusion filters. |
| `env.schemas` | Restricts the schema universe that compatible `schema inspect`, `schema apply`, `schema diff`, `schema plan`, `schema clean`, `migrate diff`, `migrate checkpoint`, and `schema test` operate over. |
| `migration.baseline` | Migration version `migrate apply` marks applied before running the pending ones; the config spelling of its `--baseline` flag, which still wins when passed. |
| `migration.to_version` | Upper version bound for native `migrations up` and full-profile `migrate apply`. An explicit `--to-version` wins. |
| `migration.exclude` | Excludes objects from migration diff and drift comparisons in the full profile. |
| `migration.dir` | Default migration directory. |
| `migration.format` | Default migration directory format where supported; safety gate for `migrate apply`. |
| `migration.revisions_schema` | Default revision metadata schema. |
| `migration.lock_timeout` | Default lock timeout for `migrate apply` and `migrate diff`, among other commands. |
| `migration.lock_name` | Default lock name for `migrate apply` and `migrate drift`. |
| `migration.skip_lock` | Default for `migrate apply --skip-lock`. `migrate drift` refuses `true`. |
| `migration.exec_order` | Default migration execution order. |
| `migration.tx_mode` | Default transaction mode for compatible apply paths. |
| `lint.review` | Review policy for `schema apply`. `ERROR`, `WARNING`, and `ALWAYS` require interactive review. |
| `lint.latest` | Latest-N migration lint selection. |
| `lint.git.base` | Git base for migration lint selection. |
| `lint.git.dir` | Git working directory for migration lint selection. |
| `lint.<analyzer>.error` | Severity mapping for the Ptah lint rules each supported analyzer covers. |
| `lint.log` | Atlas Go-template that renders `migrate lint` output; shares the `format.migrate.lint` IR and precedence. |
| `format.schema.inspect` | Default `schema inspect --format`. |
| `format.schema.apply` | Default `schema apply --format`. |
| `format.schema.diff` | Default `schema diff --format`. |
| `format.migrate.apply` | Default `migrate apply --format`. |
| `format.migrate.diff` | Default `migrate diff --format`. |
| `format.migrate.down` | Default `migrate down --format`. A run with `--plan` or a native flag does not use it and says so. |
| `format.migrate.lint` | Default `migrate lint --format`. |
| `format.migrate.drift` | Default template for each target of `migrate drift` with `PTAH_ATLAS_MIGRATE_DRIFT=1`. |
| `format.migrate.status` | Default `migrate status --format`. |
| `diff.skip.drop_table` | Omits table drops from `schema apply`, `schema diff`, `schema plan` and `migrate diff`. A primary key whose new name a kept table holds keeps its old one. |
| `diff.skip.drop_column` | Omits column drops from the same commands. |
| `diff.skip.drop_index` | Omits standalone index drops and their comment cleanup from the same commands. |
| `diff.skip.drop_schema` | Keeps every MySQL or MariaDB database the same commands would drop, with everything in it. |
| `diff.add_table.if_not_exists`, `diff.add_column.if_not_exists`, `diff.add_index.if_not_exists` | Requests `IF NOT EXISTS` on the selected additions. See [statement options](../../reference/configuration/#diff-statement-options). |
| `diff.drop_table.if_exists`, `diff.drop_table.cascade` | Requests `IF EXISTS` or `CASCADE` on table drops. A cascading drop can remove other objects. |
| `diff.materialized.with_no_data` | Defers populating the view until a refresh. |
| `diff.concurrent_index.create` or `diff.concurrent_index.add` | Requests PostgreSQL concurrent index creation where transaction mode allows it. |
| `diff.concurrent_index.drop` | Requests PostgreSQL `DROP INDEX CONCURRENTLY` for standalone index removals. |
| `diff "<dialect>"` | A top-level block, or one in an env, for the dialect its label names. `allow_recreate = true` lets a ClickHouse plan create a table again, and keep its rows, where the server has no `ALTER TABLE` for the change; see [Creating a table again](../../databases/clickhouse/#creating-a-table-again). Its `skip` and `concurrent_index` apply to a plan for that dialect, as the section below says. |
| `check "migrate_apply".drift.on_error` | Whether `migrate apply` stops on drift (`FAIL`, the default) or reports it and applies (`CONTINUE`). |
| `check "migrate_apply".drift.exclude` | Resource exclusion filters for the drift check; they replace `env.exclude` for it. |
| `security.min_severity`, `security.fail_on` | The lowest level `security scan` reports, and the lowest level that fails it. |
| `security.cve.min_severity`, `security.cve.ignore` | The lowest level of the `cve` check, and the advisory IDs it accepts. |

### Labeled `diff` blocks

Native `ptah schema apply`, `schema plan`, `schema diff` and
`migrations generate` read labeled blocks as `ptah-compat` does, with the same
precedence and the same refusal of a block for another dialect.

`allow_recreate` in a `diff "clickhouse"` block asks for the same plan as
`PTAH_ALLOW_TABLE_REBUILD=1`, scoped to ClickHouse: a change of the engine,
`PARTITION BY` or `PRIMARY KEY`, or of an `ORDER BY` that `MODIFY ORDER BY`
cannot make, is planned as the table created again with its rows kept, instead
of refused. The block may sit at the top level, in an env, or both:

```hcl
diff "clickhouse" {
  allow_recreate = true
}

env "prod" {
  url = getenv("CLICKHOUSE_URL")
  diff "clickhouse" {
    allow_recreate = false
  }
}
```

On the native commands, `--allow-table-rebuild` asks on its own as the
variable does.

The env block merges over the top-level one, so `prod` above refuses the
rebuild and every other env asks for it. An env block that sets nothing keeps
the top-level value. A block set to `false` asks for nothing, and it does not
withdraw `PTAH_ALLOW_TABLE_REBUILD=1`, which asks for every dialect on its own;
the variable set to `0` withdraws no block's request either. Two blocks for one
dialect in one scope are refused, its aliases included (`diff "clickhouse"`
beside `diff "ch"`). A label that names no dialect is refused, and so is
`allow_recreate` under the label of a dialect with no table rebuild. Ptah reports unknown
attributes and blocks as having no effect.

A labeled `diff` block applies its settings to a plan for the dialect the
label names. Within one level,
for each value, the labeled block wins over the unlabeled one. Between the
levels, an env block replaces the top-level one as the next section says. Here
a SQLite plan leaves out both the column drops and the index drops:

```hcl
env "local" {
  url = "sqlite://app.db"
  diff {
    skip {
      drop_column = true
    }
  }
  diff "sqlite" {
    skip {
      drop_index = true
    }
  }
}
```

A plan for another dialect than the label names does not read the block. Where
the block would change that plan, the plan is refused before anything is
applied. A value changes the plan when no nearer block sets it, it differs from
the value the plan follows, and the plan holds a change of the kind it governs:
a removal for a `skip` value, an index build or drop for a `concurrent_index`
value on a dialect that builds indexes concurrently, or a statement affected
by a guard or other statement option. The refusal names the
value and the change, as in `the diff "postgres" block of the project file sets
drop_table = true in its skip block, which Ptah applies only to a plan for
postgres. This plan is for "sqlite" and holds a change that value decides:
drop_table of "old"`. Move the value into an unlabeled `diff` block to apply it
to every dialect.

Any other plan goes ahead, and the error stream says that the block is not
applied to it. A top-level labeled `skip` block under an env that writes a
`skip` block is replaced, so it changes no plan and refuses none.

The community binary reads a labeled `diff` block as an unlabeled one, its
label ignored, and of two `diff` blocks in one env applies only the first one
written. Measured on v1.4.0 with a SQLite URL, Ptah differs from it in two
cases, both recorded under
[Compatibility differences](../retained-divergences/#a-diff-policy-block-under-a-dialect-label):

- With `diff "sqlite" { skip { drop_table = true } }` first and
  `diff { skip { drop_column = true } }` second, the community binary keeps the
  table and drops the column. Ptah applies both blocks and keeps both.
- With `diff "postgres" { skip { drop_table = true } }` and a plan that drops a
  table, the community binary leaves the `DROP TABLE` out of the SQLite plan.
  Ptah refuses the plan.

The community binary has no ClickHouse driver (`unknown driver "clickhouse"`)
and applies no `allow_recreate`, and an env that references the block with
`diff = diff.clickhouse` fails with `incorrect type ref`. The strict policy,
`PTAH_ATLAS_STRICT_COMPAT=1`, reads the block as ignored, at the top level and
in an env, and therefore refuses it, as it refuses every ignored construct.

### An env `diff` block over the top-level one

An env that writes a `diff` block replaces the top-level diff policy block by
block, labels ignored on both sides, as the community binary v1.4.0 does:

- An env `skip` block replaces every top-level `skip` block, even when it is
  empty.
- An env `diff` block that writes no `skip` block keeps the top-level `skip`
  blocks.
- Any env `diff` block replaces every top-level `concurrent_index` block.

With a top-level `diff { skip { drop_table = true } }` and an env
`diff { skip { drop_column = true } }`, a plan drops tables and keeps columns.
Measured with `schema apply --dry-run` on SQLite and PostgreSQL, both binaries
plan the same statements for each shape above. `allow_recreate` is merged value
by value, the env's over the top level's.

### `diff.skip`

`drop_table`, `drop_column`, `drop_index` and `drop_schema` go through the
filter `ptah migrations generate` applies for `diff.skip` in `ptah.yaml`, so
both binaries omit the same changes. Measured on SQLite, the pinned community binary
v1.3.0 plans `ALTER TABLE t ADD COLUMN c` and nothing else for a table
`t(id, a, b)` with an index on `a`, a desired `t(id, a, c)`, and
`drop_column = true` and `drop_index = true`; `ptah-compat` plans the same
statement.

Ptah departs from the community binary on purpose in what it reports and in
what a rebuild keeps. The community binary says nothing about what it left out;
a `schema apply`, `schema diff` or `schema plan` here opens its plan
with a `-- SKIP: ...` comment for each omitted change, and writes the same line
to standard error when nothing else is left to run. `migrate diff` keeps the
migration file byte for byte, because `atlas.sum` hashes it, and reports the
omissions on standard error only. And a skipped column stays in its table's
declaration: on SQLite, where a type change rebuilds the table, the community
binary rebuilds `t` without the column `drop_column = true` keeps, and Ptah
rebuilds it with the column and its rows.

On a [whole MySQL or MariaDB
server](../schema-commands/#a-whole-mysql-or-mariadb-server) a database the
desired schema does not declare is dropped. `drop_schema = true` keeps it with
everything in it: its tables, views, routines, triggers, sequences and grants.
A foreign key it holds into a table the plan still drops is dropped with that
table, since the server refuses to drop a referenced table. `drop_table = true`
also keeps a database that holds a table, because dropping the database drops
the table; this is stricter than the community binary, which skips no schema
drop for `drop_table`. A database that holds no table is still dropped then,
and so are the other objects of a kept one, as in a declared database.

A true value for `add_schema`, `modify_schema`, `add_table`, `modify_table`,
`add_column`, `modify_column`, `add_index`, `modify_index`, `add_foreign_key`,
`modify_foreign_key`, or `drop_foreign_key` stops a plan that would include that
change. A plan with no matching change can proceed.

### `migration.baseline`

`baseline` names the migration version `migrate apply` marks as already applied
before it runs the pending ones — the `atlas.hcl` spelling of the command's
`--baseline` flag. The flag still wins when it is passed, so a project file sets
the default and a caller can override it for one run.

The value is a version, resolved against the migration directory: one that the
directory does not hold fails with
`baseline version "20200101000000" not found` and the versions the directory has. `baseline = null` and
`baseline = ""` are both read as "no baseline", which leaves every migration
pending. A value that is not a string is refused with
`atlas.hcl "baseline" at atlas.hcl:5 must be a string`.

### `env.include`

`include` names the objects the environment manages, in the grammar of
`--include`:

```hcl
env "local" {
  url     = getenv("DATABASE_URL")
  include = ["users", "orders"]
}
```

It is the default for `--include` on the commands that take the flag, and a flag,
or `PTAH_INCLUDE`, replaces the list:

| Command | With `env.include` |
| --- | --- |
| `ptah-compat schema apply`, `plan`, `diff`, `inspect` and `clean` | the default for `--include` |
| `ptah` `schema apply`, `plan`, `diff`, `inspect`, `compare`, `drift`, and `migrations generate` and `plan` | the default for `--include` |
| `ptah-compat migrate diff` | the selection; `PTAH_ATLAS_MIGRATE_DIFF_INCLUDE` replaces it |
| `migrate apply` drift check, `migrations up --check-drift`, `migrations drift`, `schema serve` | narrows the comparison |
| `schema apply --plan`, `migrations down --plan` | refused before anything is planned |

An object the list does not select is not compared, created or dropped. A
selection that matches nothing on either side, a child selector such as
`users[type=column]`, and a list whose entries are all empty, such as
`[var.tables]` with nothing filling the variable, are refused with the project
file named. An empty or `null` list selects everything and is reported as having
no effect.

The drift checks of `migrate apply`, `migrations up` and `migrations drift`
do not refuse a list they cannot narrow by. Where it matches nothing on either
side, as before the migration that creates what it names, or leaves out an
object a selected one depends on, the check warns and compares every object.

The community binary decodes the same list and copies it into `--include` on the
commands that have the flag, and its `schema apply` refuses the flag (read in
`cmd/atlas/internal/cmdapi`, not run).
`PTAH_ATLAS_STRICT_COMPAT=1` refuses `env.include`.

### `env.schemas`

`schemas` names the schemas the environment operates over. It must be a list of
strings; a bare string, an object, or a list holding anything but strings is
refused with its source location, which is what Atlas CE does with the same
file.

The list restricts the schema universe rather than filtering the output, so a
schema it does not name is not read at all:

```hcl
env "local" {
  url     = getenv("DATABASE_URL")
  schemas = ["app", "audit"]
}
```

Semantics, all measured against a PostgreSQL database holding schemas `one`,
`two`, and `public`:

| Value | Schemas described |
| --- | --- |
| `schemas = ["one"]` | `one` |
| `schemas = ["one", "two"]` | `one` and `two` |
| `schemas = ["nosuchschema"]` | none; the command still exits 0 |
| `schemas = []` | all of them — an empty list is not a selection |
| attribute absent | all of them |

Each element is read as one `--schema` value, so it takes the flag's
comma-separated grammar. `schemas = ["one,two"]` names `one` and `two`,
`schemas = ["\"a,b\""]` names the one schema `a,b`, and `schemas = ["a\"b"]` is
refused with the message the flag prints for the same text.

An element that names no schema, such as `schemas = [""]`,
`schemas = ["\"\""]` or `schemas = [","]`, is refused too, with a message that
names the file and the env:
`atlas.hcl: env "local": schemas value "": every field is empty, so the value names no schema`.
Atlas CE reads `schemas = [""]` as no selection and describes every schema.
Ptah refuses it on purpose, for the reason the
[schema commands](../schema-commands/) page gives for `--schema`: an empty
variable would otherwise select every schema, and `schema apply` would plan a
`DROP` for each one the desired schema leaves out.
The [compatibility difference](../retained-divergences/#an-empty---schema-value)
records the measurement.

`--schema` outranks the attribute outright and does not intersect with it: with
`schemas = ["one"]` in the file, `--schema two` describes `two` alone. A
`PTAH_SCHEMA` that names a schema sets the flag, so it outranks the attribute
too. A `PTAH_SCHEMA` that names none, such as `PTAH_SCHEMA=`, is refused with
the attribute as without it: the variable was set, and the attribute does not
say what it was meant to name. A `--schema` typed on the command line wins
over the variable, which is then not read.

`schema clean` drops nothing outside the list, through the same grammar. A URL
that selects a schema the list leaves out is refused before anything is dropped,
and on a whole MySQL or MariaDB server the listed databases alone are dropped;
see [Clean a database](../schema-commands/#clean-a-database). Atlas CE does not
apply the list to this verb.

`migrate checkpoint`, `schema lint` and `schema test` also read the attribute.
Atlas CE does not run these commands. Ptah limits the checkpoint to the listed
schemas. Lint checks only those schemas and the test applies only those schemas.
On `migrate checkpoint` and `schema lint`, when both `--schema` and `PTAH_SCHEMA`
are absent, `PTAH_SCHEMAS` takes precedence over the attribute. An empty value
is refused. These commands pass their names on as one comma-separated list,
so an element naming a schema that holds a comma, such as
`schemas = ["\"a,b\""]`, is refused with a message that names the file and the
env.

Under `PTAH_ATLAS_STRICT_COMPAT=1`, an element keeps the white space around a
name, as Atlas CE keeps it: `schemas = [" one"]` names the schema ` one`, and
`schemas = ["one, two"]` names `one` and ` two`. See
[schema commands](../schema-commands/) for the `--schema` reading.

Restricting the universe means Ptah describes less than it did before the
attribute was honored. Set `PTAH_ATLAS_IGNORE_ENV_SCHEMAS=1` to keep the
realm-wide description; the attribute is then reported as having no effect, as
any other tolerated name is. The variable governs the selection only — a value
the field cannot hold is refused with it set exactly as it is without it,
because Atlas CE refuses that file and compatibility never exits 0 where the
community binary exits 1.

A present value the variable cannot hold is refused on every Atlas
project-config load or parse, before the document is read: whether the file is
absent, whether it parses at all, and whether the selected environment spells
`schemas` make no difference to the diagnostic. The variable is a property of
the environment, so the answer may not depend on the file under it.
`PTAH_ATLAS_STRICT_COMPAT=1` rejects an enabled opt-out because restoring the
realm-wide Ptah view is deliberately outside the CE-only profile.

`format.schema.inspect` follows the Atlas-compatible command's template
semantics. The exact bare values `"hcl"`, `"sql"`, and `"json"` write those
literal bytes with no line feed. Surrounding whitespace is also preserved; for
example, `" sql "` writes hex `20 73 71 6c 20`. Use `"{{ hcl . }}"`,
`"{{ sql . }}"`, or `"{{ json . }}"` to render the inspected schema. Native
`ptah schema inspect --format hcl|sql|json` keeps its rendered shorthands.

`migration.tx_mode` accepts `file`, `all`, or `none`, with or without quotes.
Strict mode refuses the bare word, as Atlas CE does. A migration's leading
`atlas:txmode file` or `atlas:txmode none` header overrides global `file` or
`none`; global `all` rejects every explicit file mode before the selected batch
starts. An explicit file mode under global `none` restores a per-file
transaction and permits migration timeouts. The header is significant only in
the unbroken run of line comments that begins on line 1; a directive outside
that block is ignored, as it is on Atlas CE, and reported at `WARN` rather than
dropped in silence.

Project config precedence is explicit CLI flags, environment variables,
`atlas.hcl`, `ptah.yaml`, then built-in defaults. For `ptah-compat`, a project
file takes part only when `--env` or `--config` names it. Project-file merging
preserves source presence. For a supported field, an explicitly present value
replaces the lower-precedence value instead of being treated as absent. This
includes an empty string, zero, `false`, or an empty list when the field
accepts that type.

After project sources are merged, a command applies its built-in default only
when a field is absent. An explicitly present empty or zero value instead
reaches normal validation. Fields that do not accept empty values, including
Atlas format templates, fail during parsing or command validation.

When a forwarded native implementation also consumes project configuration,
the adapter passes this merged snapshot instead of reopening either project
file. This currently applies to `migrate down`; other adapters map evaluated
Atlas project values to explicit native command arguments.

`env.exclude` and disabled `env.schema.mode` values compose with the
`schema apply`/`schema diff` positive selection flags in a fixed order:
`--schema` names define the universe for schema-owned resources, `--include`
selectors pick resources, and the configured exclusions subtract last, exactly
like CLI `--exclude`. A `--exclude` flag replaces `env.exclude` rather than
adding to it, as on the community binary; the native `ptah` verbs add it, as
[Objects another tool owns](../../reference/configuration/#objects-another-tool-owns)
describes. Database-wide extensions skip the schema ownership
restriction. An extension-only include filters their identities; a matching
non-extension resource carries all extensions as support even beside extension
selectors without treating an omitted desired extension as a removal.
Schema-only and extension-only scopes remain authoritative. Exclusions still
subtract afterward. See
[Scope the comparison with `--schema` and `--include`](../schema-commands/#scope-the-comparison-with---schema-and---include).

### Leave kinds of object out

A `false` value in `env.schema.mode` leaves the kinds of object the setting
covers out of both sides of every comparison the env's commands make. Nothing
is planned for them: a declared one is not created, and one the database holds
is not dropped. `schema inspect` does not describe them. `true`, or no value, is
what Ptah does without the setting, which is to manage the kind. The native
verbs that read the env apply the same settings.

`schema clean` drops none of them on its own. An object that lives on another
one goes with it, because the server drops the two together: under
`triggers = false`, a dropped table takes its triggers, and under
`objects = false` it takes the sequences its columns own. A cleanup that would
drop an object that a kept one depends on, such as a table under a view with
`views = false`, is refused.

| Setting | What `false` leaves out |
| --- | --- |
| `schemas` | Every schema, or database on MySQL and MariaDB, and everything in one, whatever the other settings say. |
| `tables` | Tables, with their columns, indexes, constraints, policies and triggers. |
| `views` | Views, materialized views and continuous aggregates. |
| `funcs` | Functions, procedures and PostgreSQL aggregates. |
| `triggers` | Triggers. |
| `types` | Enums, domains, composite types, range types and alias types. |
| `objects` | Extensions, sequences, publications, synonyms, extended properties, filegroups, partition functions and schemes, ClickHouse workload entities, settings profiles and named collections, collations, dictionaries, events, operators and PostgreSQL database objects such as event triggers, foreign servers, user mappings and foreign tables. |
| `roles` | Roles and users. |
| `permissions` | Grants and default privileges. |

To manage only roles and users, turn `schemas` and `objects` off:

```hcl
env "roles" {
  url = getenv("DATABASE_URL")
  schema {
    src = "file://roles.hcl"
    mode {
      schemas = false
      objects = false
      roles   = true
    }
  }
}
```

A grant on a schema, or on an object in one, leaves with the schema, also where
`permissions` is `true`. So do the default privileges in a schema, and an
extension installed into one. A role, a role membership and a grant on the
database are in no schema, so they stay.

`objects = false` alone does not leave tables, views, functions or types out.
Each has a setting of its own, and a database object the desired schema does not
declare is planned for removal unless its setting, or `schemas`, is `false`.

An env that sets `objects = false` and `roles = true` reads as one that manages
roles alone. Where it leaves `schemas` unset, and the desired schema declares no
table, view, trigger, function or type, a plan that would drop one is refused
before anything runs:

```text
the schema mode leaves drops undecided: the plan drops table public.users, and the desired schema declares no object a schema holds. The mode block sets objects = false and roles = true and says nothing about these objects. To leave them alone, set schemas = false in the block. To drop them, set tables = true
```

Set `schemas = false` to leave them alone. To drop them, write the settings the
message names, or `schemas = true`. The refusal covers every command that plans
or reports a drop from the env:

- `schema apply` and `schema diff` on both binaries, `migrate diff`,
  `migrations plan`, `migrations generate` and `migrations down --plan`;
- `schema compare`, `schema drift` and `schema serve`;
- `migrations drift`, and the drift check of `migrations up` and
  `migrate apply`. The check compares with the schema the applied migrations
  make. It reports that it could not decide, and no pending migration runs;
- `schema clean`, on a dry run too. A cleanup has no desired schema, so it is
  refused for each object it would drop that the block does not decide about.

A drop that the `skip` policy of the env leaves out is not refused, since no plan
makes it. `schema compare` and the drift checks still report the difference.

A kind a setting leaves out may have no object on a target the env reaches.
Ptah goes on without a word there, unlike for an `exclude` selector you wrote
that matches nothing, which `schema apply` and `schema clean` refuse.

A labeled `mode "clickhouse"` block sets what applies to ClickHouse alone. The
pinned community binary accepts the block, whatever it holds, and acts on none
of it; measured on v1.3.0, `schema inspect` against SQLite exits 0 with
`policies = false`, with `policies = "nope"` and with an unknown attribute,
and every `clickhouse://` URL is refused as an unknown driver. Ptah carries out
`policies = false`: it adds `*[type=row_policy]` to every exclusion the env's
commands resolve, and a ClickHouse read then sends no query to
`system.row_policies` (see
[Row policies](../../databases/clickhouse/#row-policies)). `settings_profiles = false`
and `named_collections = false` leave out the
[settings profiles](../../databases/clickhouse/#settings-profiles) and the
[named collections](../../databases/clickhouse/#named-collections) the same way.

A false value of an
attribute the unlabeled block carries out, such as `tables` or `schemas`, is
refused there, since Ptah cannot leave tables out of one engine alone. Other attributes are
reported as ignored, so strict CE mode refuses them, and a label that names no
engine Ptah knows is refused. `dictionaries`, `resources` and `workloads` turn on
objects Ptah manages anyway. An attribute that turns on objects Ptah does not
manage, such as `wasm_modules = true`, is named in the warning:

```text
warning: 2 atlas.hcl settings are ignored for Atlas compatibility and have no effect; Ptah does not manage the objects that wasm_modules would turn on; PTAH_LOG_LEVEL=debug lists them
```

`env.schema.mode.sensitive` accepts Atlas's `DENY` and `ALLOW` values, in the
unlabeled block and in an engine's block. Ptah does not emit sensitive values
through the supported local workflows, so `DENY` describes what Ptah already
does and is accepted without a word. `ALLOW` is recorded as an ignored
compatibility construct, with a warning that it has no effect. The default
mode accepts bare `ALLOW`. In strict CE mode the bare word is a variable
reference, so quote the value as `"ALLOW"`.

Ptah accepts Atlas's `atlas`, `golang-migrate`, `goose`, `flyway`,
`liquibase`, and `dbmate` values while evaluating `atlas.hcl`, and
`ptah-compat migrate apply` executes all of them.

The native `atlas` format is read from disk unchanged (preserving `atlas.sum`
verification, down migrations, and Atlas `R`/`<number>R` repeatable migration
tokens); every other format is converted in memory to Atlas single-file,
up-only migrations, so apply runs only the source tool's forward (up) SQL.
Flyway repeatables in converted directories are treated as one-time migrations.
Unknown formats still fail before the target database is opened.

An explicit `?format=` query on the effective directory URL, whether declared
by `migration.dir` or passed with CLI `--dir`, overrides this project default,
matching Atlas's URL precedence. An empty query value selects the native
`atlas` format.

```bash
# Apply a Goose directory directly.
ptah-compat migrate apply --env local \
  --dir "file://migrations?format=goose"
```

Apply and `ptah-compat migrate import` share the format parsers and up/down
semantics. Conventional Liquibase import adds a persistence adapter that emits
one numeric Atlas file per changeset; direct apply retains its numbered-file
requirement and source-file boundary. See
[`stokaro/ptah#742`](https://github.com/stokaro/ptah/issues/742).

`env.src` and `env.schema.src` are the desired schema of `schema apply`,
`schema diff` and `migrate diff` when `--to` is left out. Each verb reads them
as `--to env://src` reads them, so a default can be anything that reference
accepts:

- a local schema file or directory, or a migration directory;
- one directly connectable database URL;
- a value that the `hcl_schema`, `external_schema`, `composite_schema` or
  `remote_schema` data source mints.

Plain local schema paths and relative `file://` schema URLs declared in
`atlas.hcl` resolve relative to the directory containing that `atlas.hcl` file,
not the process working directory. The pinned community binary requires
`--to` on `schema diff` (`required flag(s) "to" not set`) and falls back to the
env's source on `schema apply` only; Ptah reads the env's source on both.
Explicit CLI `--to` and `--from` values keep CLI semantics and resolve relative
to the process working directory unless they are absolute.

The Atlas-compatible schema commands and `migrate diff` also accept explicit
`env://` references. `env://src` and `env://schema.src` expand the selected
environment's schema sources through the typed desired-schema resolver, so the
expanded value can be a supported local file, database URL, or declared
external schema program. `env://url` and `env://dev` resolve the corresponding
database URL; `env://migration.dir` resolves the configured migration directory.
Nested `env://` references fail explicitly.

`env://migration.dir` reads the directory in the layout the env declares, by
`migration.format` or by `?format=` in the directory URL, as `migrate apply`
does. A Goose or dbmate file then gives its up statements, and `atlas.sum` is
checked against the files that layout covers. An unknown layout is refused, and
so is a directory with SQL files of which the layout reads none, such as Atlas
files declared as `golang-migrate`. A directory without SQL files is an empty
schema.

A file with the rollback of another tool is refused as well: a section below
`-- +goose Down` of Goose or `-- migrate:down` of dbmate, or a
`/* liquibase rollback` block that ends its comment early. To any other layout
these markers are comments, so the rollback in the file would run with the
migration, and the desired schema would be empty. The message names the file and
the layout to declare. A Goose or dbmate directory in a project that sets no
`migration.format` is the common case, because the default is the Atlas layout.
`migrate apply` and `migrate diff` refuse such a file too.

## Pre-apply drift check

When the selected env declares a drift check, `migrate apply` compares the
target with the schema its applied migrations produce before any pending file
runs:

```hcl
env "prod" {
  url = getenv("DATABASE_URL")
  dev = "docker://postgres/17/dev"
  migration {
    dir = "file://migrations"
  }
  check "migrate_apply" {
    drift {
      on_error = FAIL
      exclude  = ["audit_log"]
    }
  }
}
```

The check is the one `ptah migrations up --check-drift` runs, and
[Check the schema against its history](../../versioned/apply/#check-the-schema-against-its-history)
describes what it compares and when it cannot decide. Under the migration lock,
it replays the migrations the revision table records as applied on the env's
`dev` database and compares that schema with the target's. The replay runs
through the dev replay guard, and `PTAH_TRUST_REPLAY_SQL=1` trusts the SQL it
refuses; `PTAH_DEV_SERVER_DISPOSABLE` is not read for it. See
[SQL you trust](../../concepts/database-urls-and-dev-databases/#sql-you-trust).

| Setting | Behavior |
| --- | --- |
| `on_error = FAIL` | The default. A target that differs stops the run before any pending file, and the command exits with status 1. |
| `on_error = CONTINUE` | The differences are reported and the pending files run. A check that cannot compare is reported, and the run goes on. |
| `exclude` | Replaces `env.exclude` for the check and takes the same selectors. The revision table and its schema are always left out. |

`on_error` is the identifier `FAIL` or `CONTINUE`, and an expression may choose
between them. Any other value is refused. A target with no applied migration
has no history to compare with, so the check is skipped and says so. The env
needs a `dev` database, and without one the run is refused before it connects:

```text
Error: atlas.hcl check "migrate_apply" drift at atlas.hcl:7 needs the env's dev database: the applied history is replayed on it
```

What the check found goes to standard error. Standard output and the
`--format` report stay what the community binary writes, and a refused run
writes no report:

```text
Drift check: the database differs from the schema its 1 applied migration produces:
  - extra column t.extra
No pending migration was run. Bring the database back to its history, or record the change in a migration, then run again.
Error: the database schema differs from the schema its 1 applied migration produces, in 1 place, so no pending migration was run; first: extra column t.extra
```

A clean check prints
`Drift check: the database matches the schema its 1 applied migration produces`
on standard error, and the run goes on.

Unknown drift settings and checks without a supported command label are
reported as ignored. A second `check "migrate_apply"` in
one env, or a second `drift` block in one check, is refused.

### Deployment rules

Use a `check "migrate_apply"` or `check "schema_apply"` block to guard
its own command. For example, to restrict file count and set a PostgreSQL
timeout in each migration transaction, put these blocks inside `env`:

```hcl
check "migrate_apply" {
  deny "file-limit" {
    condition = length(self.planned_migration.files) > 3
    message   = "Split the deployment."
  }
}
hook "sql" "timeout" {
  transaction {
    after_begin   = ["SET LOCAL statement_timeout = '30s'"]
    before_commit = ["INSERT INTO deployment_audit DEFAULT VALUES"]
  }
}
```

Ptah evaluates rules after planning, including on `--dry-run`. Every
`allow` must be true and every `deny` must be false. A refusal names the
rule and prints its message. A condition that cannot be evaluated stops
the deployment. Rules can inspect `self.planned_migration.statements`
on both commands. The schema plan has no migration files. Other commands
do not evaluate conditions. Rules can run alongside a drift check.

SQL hooks run in order on the transaction connection. The file rolls
back on failure where the engine supports transactional SQL. A file with
`txmode none` has no hooks. A shared `tx-mode all` transaction runs them
once around the batch. Each entry must be one statement and must leave
transaction control to Ptah. The native `ptah migrations up` command
accepts the same arrays under `migration.transaction` in `ptah.yaml`.

The pinned community binary has no drift check. It accepts `drift {}`, ignores
it and applies on top of a drifted database, and it refuses `on_error = FAIL`
as an unknown variable. Running the check is a capability Ptah adds, so
[strict mode](../strict-ce-mode/) refuses the block before connecting:

```text
Error: Atlas Community Edition strict compatibility refuses atlas.hcl check "migrate_apply" drift at atlas.hcl:8: the pre-apply drift check is a capability Community Edition lacks
```

The native binary reads the same block. `ptah migrations up --config atlas.hcl
--env prod` runs the declared check, with `--shadow-db` or the env's `dev`
database as the replay target. A `--check-drift` value, from the flag or from
`PTAH_CHECK_DRIFT`, wins over the block: `--check-drift=false` turns the check
off, and `--check-drift` refuses on drift whatever `on_error` says.

## Vulnerability scan

A `security` block gives `ptah-compat security scan` its thresholds:

```hcl
security {
  fail_on = HIGH
}

env "prod" {
  url = getenv("DATABASE_URL")
  security {
    min_severity = ELEVATED
    cve {
      ignore = ["CVE-2026-18022"]
    }
  }
}
```

A level is an identifier or a string. Ptah's advisories carry a CVSS score and no
Atlas level, so each level reads as one CVSS rating. Atlas grades a CVE on a scale
of its own, so one CVE can have another level there.

| Level | CVSS rating | Score |
| --- | --- | --- |
| `NORMAL` | `low` | from 0.1 |
| `ELEVATED` | `medium` | from 4.0 |
| `HIGH` | `high` | from 7.0 |
| `CRITICAL` | `critical` | from 9.0 |

The env's block takes each attribute it does not set from the top-level
one, so this run reports findings from `ELEVATED` and fails from `HIGH`. A list in
the env replaces the top-level list. Where both `security` and `cve` set
`min_severity`, the higher level applies.

`--fail-on` replaces `fail_on`, `--min-severity` replaces
`security.min_severity`, and `--ignore` adds to the list.
[Scan from `ptah-compat`](../../operate/vulnerability-scan/#from-ptah-compat)
describes the command.

Ptah sends no notification, so a `notify` block has no effect, and neither has
the `timeout` of the `cve` check. The command reports both on standard error. Atlas
CE ignores the whole block, and so does
[strict mode](../strict-ce-mode/).

## Functions

`atlas.hcl` is evaluated against the same function set as an HCL schema file —
`join`, `upper`, `replace`, `substr`, `sort`, `format`, `jsonencode`, `try`,
`can` and the rest. An expression that works in a schema file works here:

```hcl
variable "schemas" {
  type    = list(string)
  default = ["public", "app"]
}

env "local" {
  url     = getenv("DATABASE_URL")
  exclude = [join(",", var.schemas)]
}
```

Four functions build a database URL from parts that cannot be written
literally, and evaluate the same way in a schema file:

| Function | Result |
|---|---|
| `urlescape(s)` | `s` escaped for a query value: `a b@c` becomes `a+b%40c`. A space becomes `+`, which reads as a space only in a query. |
| `urluserinfo(url, user, pass)` | `url` with its user and password replaced and escaped. Without `pass`, or with `null`, the URL keeps the user alone. |
| `urlqueryset(url, key, value)` | `url` with one query parameter set, replacing every value it had; the query is written back sorted by key. |
| `urlsetpath(url, path)` | `url` with its path, the database name in most URLs, replaced. |

A URL with no `//` after its scheme, such as `sqlite:file.db`, has no user
or path to replace: `urluserinfo` and `urlsetpath` return it unchanged, as the
community binary does. Write it as `sqlite://file.db` to use them.

`urlqueryset` refuses a URL whose query does not decode, such as `?%zz=1`.
The community binary drops the pair it cannot decode and keeps going, which
removes part of the URL the author wrote.

The functions `file`, `fileset` and `glob` read inside the directory holding
`atlas.hcl`. Use `glob("s-*.hcl")` for ordinary patterns and `fileset` for
recursive `**` matches. The function `getenv` reads the process environment.

Both the project and schema readers limit nesting to 256 levels and reserve
4 MiB for evaluated locals, including the cost of collection entries. A limit
error gives the file and position.

`print` is not available here, unlike in a schema file. It returns its argument
and writes the value to stdout under `ptah-compat`. The project file is where a
`sensitive = true` variable exists — so `print(var.token)` would put a
credential in the command's output and in CI logs.

A `sensitive = true` variable is protected on both error paths, and the two
differ on purpose:

- an expression that **fails to evaluate** has its diagnostic withheld
  entirely, whatever functions the value passed through;
- a value that evaluates and then **fails a rule** is scrubbed when the
  expression names the variable directly, so the reason survives
  (`unsupported URL scheme: (sensitive value)`), and withheld when the value
  was derived — `upper(var.token)` puts bytes in the message that replacing the
  original value cannot find.

A sensitive value is scrubbed by the rule
[database addresses](../../concepts/database-urls-and-dev-databases/#secrets-in-errors-and-program-output)
use: a value of five characters or more wherever it occurs, and a shorter one
only where it stands as a credential. A diagnostic or a reason that still holds
a shorter value as a word of its own, as `open x: file does not exist` holds
the path `x`, is withheld whole when the expression it blames reads a sensitive
variable. An expression reads one in each of these ways:

- by name, as an attribute or as a string index: `var.token` and
  `var["token"]`;
- through a local, named either way, through the `for_each` that gives `each`,
  or through a data block or a block nested in one;
- through the variable of a `for` expression or a `%{ for }` directive, as
  `file(s)` reads `s` in `[for s in local.a : file(s)]`; the whole attribute is
  read then, since it holds what gives that variable its value.

The letters of the value inside a longer word, as `x`
stands in `exist`, leave it as it is, and so does a word of a diagnostic about
an expression that reads no sensitive variable. For a diagnostic, only the
summary and the detail HCL writes are read, not the file name and the position
before them, so a sensitive `hcl` or `14` withholds nothing on its own.

A non-sensitive expression keeps its full diagnostic either way, with one
exception. A value that reaches a secret part of an address the file writes is
a secret whether or not a variable declares it sensitive, so an error that
quotes it shows `redacted` in its place. With
`url = "postgres://app:${tonumber(var.pw)}@db/app"`, `--var pw=...` fails with
`cannot convert "redacted" to number`. A value shorter than five characters is
taken out where it stands as a credential, and where the diagnostic of a call
quotes it whole, as `cannot convert "x" to number` does.

The addresses read are those written by:

- a template that writes `://`;
- `format()` with a literal format;
- `join()` with a literal separator and lists written out in the file;
- `replace()` with a literal substring, in a string the file writes out;
- `urlqueryset()`, and the password argument of `urluserinfo()`.

A local the address names is read through its expression, down to the item
the traversal names, so `local.db.password` reads that item of the object and
nothing else of it. One that writes no `://` of its own is read with the
address a value in it evaluates to: with
`url = "${var.base}&password=${tonumber(var.pw)}"`, the password parameter is
read as part of the address `var.base` holds, and so is the one
`urlqueryset(var.base, "password", var.pw)` sets. The other values of such an
address that evaluate are written in too, so
`"${var.head}${tonumber(var.pw)}${var.tail}"` reads the password between the
`://` that `var.head` gives and the `@` that `var.tail` gives.

An address another function writes cannot be read where the call fails, because
the call's result is what would say which part each value fills. Each value
such an expression holds then counts as a secret, the user name and the host
among them:

- a `join()` over a `concat()`, a `flatten()`, a `for` expression, or a list a
  variable or a local holds;
- a `replace()` in a string a variable holds;
- a template whose address a failing call was to give, as
  `"${trimsuffix(var.base, tonumber(var.pw))}&password=${var.pw}"` is, and one
  whose address a variable gives where two other values fail;
- a part that a call which fails writes text around, such as the query
  `join("", concat(["password="], [var.pw]))` writes.

A scheme the file splits across strings, as `concat(["postgres:"], ["//app:"],
...)` does, is read as the `://` it writes. A call that converts one value, as
`tonumber(var.port)` does, is read by the part it stands in.

The secret parts are the password, a query parameter whose name says it holds a
secret, and a user info a single value fills: there, the text after the
value's first `:`. Where the part a value fills cannot be read, the whole value
counts as a secret: a user info value with no `:` that does not evaluate, each
argument of a `format()` that takes its arguments by index, and the value
`urlqueryset()` sets under a key the file does not write out.
The values read are what an expression in such a part evaluates to, in each
`for_each` instance too, the `--var` value of a variable it names, and a
`getenv()` value.
A value in any other part of an address that is read, such as the user name,
the host or a query parameter whose name says nothing secret, keeps its text,
and so do the other items of an object local.

A sensitive value passed to a program or a data source alone, with no name
beside it, is masked in what that source fails with too:
`program = ["./loader", var.token]` shows `redacted` for the token in the
error and in the standard-error tail it prints. The same holds for a value that
reaches a secret part of an address. The values of a sensitive map or object
are sensitive values; the names of its items are not, so a server's line that
says `password authentication failed` keeps the word.

The command that loads the file masks its later errors against the sensitive
values and what reaches a secret part of an address. A schema file that a
`data "hcl_schema"` block passes a sensitive value to through `vars` shows
`***` in its place when a call on it fails. A value counted as a secret only
because the part it fills cannot be read is masked in `atlas.hcl` errors
alone, so a migration directory named after it keeps its name in a later
error.

## Reading files with file() and fileset()

`fileset("schema/**/*.sql")` descends into `schema` and skips unrelated
directories. An unreadable directory that the pattern can reach still
fails the call. When the project path contains a literal `%` or `?`, Ptah
escapes the path as it builds a schema file URL.

`file("path")` inlines a file's contents into a config value, and
`fileset("glob")` expands to a list of paths. Both resolve relative to the
directory holding `atlas.hcl`, and both are confined to it. These are refused,
with the reason named:

| Argument | Refused because |
| --- | --- |
| `file("/run/secrets/db")` | absolute path |
| `file("../secrets/db")` | parent traversal |
| `file("link.txt")` where `link.txt` points outside the directory | symbolic link leaving the directory |
| `fileset("*.hcl")` where one match points outside the directory | the whole call fails; escaping entries are never dropped silently |

A relative symbolic link that stays inside the directory is read normally,
including one that walks up and back down inside it. An absolute link is refused
wherever it points.

Pass a value that genuinely lives elsewhere through the environment instead:

```hcl
env "local" {
  url = getenv("DATABASE_URL")
}
```

This is stricter than the community binary, deliberately. Measured against Atlas CE v1.3.0: an `atlas.hcl` calling `file("/etc/passwd")` or
`file("../../../../etc/passwd")` exits 0 there with the file read, and the
contents reach an observable place — a database URL, an error message on
standard error. An `atlas.hcl` is repository-controlled and evaluated before
anything is applied, so matching that would hand any config author an
arbitrary-file read on the machine running the migration. Both measured runs
exit 1, so no working configuration changes; Ptah's refusal names its reason.
See
[`stokaro/ptah#1042`](https://github.com/stokaro/ptah/issues/1042).

`atlas.hcl` itself is confined the same way. When it is an absolute symbolic link,
or a relative one to a file outside its own directory, Ptah refuses it and names
the link. To share one
project file between services, give its own path with `--config`; its relative
paths then resolve from the directory that holds it. `ptah.yaml` is read through
a link wherever it points, because it evaluates no expression.

The confinement covers what `file()` and `fileset()` read. It is not a claim
that `atlas.hcl` cannot name a path outside its directory at all: a schema
source such as `src = "../shared/schema.hcl"` is a path the author points the
tool at deliberately, and it still resolves.

## Local schema data source

`data "hcl_schema"` names local schema files and exposes them as
`data.hcl_schema.<name>.url` — one `file://` URL for `path`, a list of them for
`paths`.

Its paths resolve relative to the directory holding `atlas.hcl` but are not
confined to it: `path = "../shared/schema.hcl"` is a file the author points the
tool at deliberately, and it resolves. Two kinds of value are refused, and each
names its own rule rather than blaming the `path` key, which is supported:

| Value | Refusal |
| --- | --- |
| `path = "/etc/absolute.hcl"` | `atlas.hcl "path" at atlas.hcl:2: absolute paths are not supported: /etc/absolute.hcl: give a path relative to the directory holding atlas.hcl` |
| `path = "s3://bucket/x.hcl"` | `atlas.hcl "path" at atlas.hcl:2: unsupported URL scheme: s3://bucket/x.hcl` |

`paths` is refused the same way, naming `paths`. An attribute the data source
does not have is a different failure and keeps the construct wording:
`unsupported atlas.hcl construct "frobnicate"`.

### `vars` is scoped to the files the data source selects

`vars` supplies values for the `variable` blocks of the schema files this data
source names, and only those files:

```hcl
data "hcl_schema" "app" {
  paths = ["schema.hcl"]
  vars = {
    tenant = "acme"
  }
}

env "local" {
  url = "sqlite://app.db"
  src = data.hcl_schema.app.url
}
```

The scoping is the whole point, and it runs in both directions. Another data
source's `vars` never reach these files, and the run's global `--var` does not
cross the boundary either — a data source that declares no `vars` at all still
closes it, so a schema file behind one with a required variable and no value
fails rather than picking the flag up. A file named directly, as
`src = "file://schema.hcl"`, is outside every data source and does take `--var`.

The boundary belongs to the source the env selected, not to the file. A desired
schema the operator names on the command line — `--to`, `--from`, `--file`, or
schema test's `--url` — keeps `--var` even when it is the very file a data
source of the loaded env selects. For example, `schema apply --env local --to
file://schema.hcl` reads `--var tenant=…` and fails without one.

A string, a number or a bool is carried as the text of the literal, so
`tenant = 42` reaches the file as `"42"`. A list, a set or a map reaches a
variable of a matching type, such as `list(string)`, and its elements are
converted to the element type. A value that does not convert is refused with the
name of the variable. `schema test` reads the schema file with the same values.
Its `.test.hcl` files read the strings, numbers and bools under the same names,
and no list, set or map.

A name the file does not declare is ignored. `vars = null` and `vars = {}` are
both read as "no values given", and a value that is not a map — `vars = "acme"`, `vars = [1, 2]` — is
refused with `atlas.hcl "vars" at atlas.hcl:3 must be a map of values`.

Two data sources may not both select the same file with different `vars` and
both be selected by one `src`: the parse refuses and names both blocks, rather
than picking one and making the desired state depend on map order. Two spellings
of one path — `path = "s.hcl"` in one block and `path = "./s.hcl"` in the other —
are the same file and are refused the same way. A file that the `src` does not
evaluate to is not part of that verdict, and neither is the branch a conditional
did not take — `src = var.use_app ? data.hcl_schema.app.url :
data.hcl_schema.other.url` reads the vars of the branch it takes, even when both
blocks name the same file, and so does an index over that conditional.

A `null` reaching a name Ptah acts on is refused, and the refusal names the type
the setting wants. With `variable "s" { type = string, default = null }`, both
`dev = null` and `dev = var.s` produce
`atlas.hcl "dev" at atlas.hcl:8 must be a string`; the declared type of the
variable makes no difference, and the `bool`, `number` and `list(string)`
settings behave the same way. This is stricter than the community binary, which
reads a null as an unset field and exits 0. It is the same standing divergence
as the label-arity and duplicate refusals, and it can only reject a file that
binary reads, never accept one it rejects. Names Ptah merely reports as ignored
are the other case and do accept `null` — see
[Settings Ptah does not act on are still type-checked](#settings-ptah-does-not-act-on-are-still-type-checked).

## Project data source evaluation

Project data sources are lazy. Ptah evaluates a recognized source only when a
selected environment, a global `lint` or `diff` block, a top-level attribute,
or a local value references it. Dependencies between locals and data sources
run first. Declaring an unreferenced source does not open a database, start a
program, read a runtime variable, or render a directory.

The lazy set also recognizes `blob_dir`, `remote_schema`, `composite_schema` and
the three cloud token sources. `blob_dir` asks the bucket for nothing until a
command opens the directory. `remote_schema` resolves through Ptah's OCI backend
(see [Remote schema data source](#remote-schema-data-source)),
`composite_schema` merges its parts (see [Composite schema data
source](#composite-schema-data-source)), and a token source mints a password
(see [Cloud database tokens](#cloud-database-tokens)). An unknown type fails
during structural validation even when unreferenced.

### Read the staging version without Atlas Cloud

An unused `data "cloud_databases"` block can stay in a project in the
default mode. A reference to it needs Atlas Cloud and fails. Strict
compatibility rejects the block at declaration.

When a release job can read the staging database, use a query against
its revision table. This SQLite example assumes fixed-width versions.

```hcl
data "sql" "staging" {
  url   = "sqlite://staging.db"
  query = "SELECT version FROM atlas_schema_revisions WHERE applied = total ORDER BY version DESC LIMIT 1"
}
```

Read `data.sql.staging.value` in the selected environment. The value
identifies a revision for review. The `migration.to_version` setting
does not limit an apply. To promote the artifact that staging tested,
use [`ptah oci tag`](../../operate/oci-registry/).

## Cloud database tokens

These data sources mint a short-lived password from the cloud identity the
command runs as, so the URL in `atlas.hcl` holds no static password. Each one
is minted only when a selected value references it, and the token joins the
values every diagnostic is scrubbed of, in its URL-escaped spellings too.

| Data source | Token | Attributes |
|---|---|---|
| `aws_rds_token` | An RDS IAM authentication token, signed locally from the AWS credential chain. | `endpoint` and `username` required; `region` and `profile` optional. |
| `gcp_cloudsql_token` | An OAuth2 access token from Google application default credentials. | None. |
| `azure_db_token` | A Microsoft Entra access token from the Azure default credential chain. | `tenant_id` and `scope`, both optional. |
| `databricks_lakebase_token` | A Lakebase PostgreSQL OAuth token from the Databricks CLI. | `endpoint` required, `profile` optional. |

Install the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/reference/postgres-commands)
and configure [authentication](https://docs.databricks.com/aws/en/dev-tools/cli/authentication).
Choose a profile or set `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID` and
`DATABRICKS_CLIENT_SECRET` in the process environment. Ptah runs
`databricks postgres generate-database-credential` for the selected endpoint.
Native Ptah requires `--allow-config-exec` to run the CLI. Strict compatibility
mode rejects the declaration even if the selected environment does not use it.

```hcl
data "databricks_lakebase_token" "db" {
  endpoint = "projects/shop/branches/main/endpoints/primary"
}

env "lakebase" {
  url = urluserinfo("postgres://db.example.org/databricks_postgres?sslmode=require", "app", data.databricks_lakebase_token.db)
}
```

`azure_db_token` reads the `AZURE_*` environment variables, a workload
identity, a managed identity, and an Azure CLI, Azure Developer CLI or Azure
PowerShell login, in that order. `AZURE_TOKEN_CREDENTIALS` narrows the
chain, as the Azure SDK defines it: `dev` tries the three logins, `prod` the
first three sources, and a credential name such as `AzureCLICredential` that
one alone. Its default `scope` is
`https://ossrdbms-aad.database.windows.net/.default`, the resource Azure
Database for PostgreSQL and Azure Database for MySQL share. Another service
names its own, such as `https://token.postgres.cosmos.azure.com/.default` for
Azure Cosmos DB for PostgreSQL. An Entra user name holds `@`, so write the URL
with `urluserinfo`, which escapes both parts:

```hcl
data "azure_db_token" "db" {}

env "azure" {
  url = urluserinfo(
    "postgres://myserver.postgres.database.azure.com:5432/app?sslmode=require",
    "app@contoso.onmicrosoft.com",
    data.azure_db_token.db,
  )
}
```

An attribute other than `tenant_id` and `scope` is refused, so a misspelled
`tenant` cannot sign in to the default tenant without a word. The community
binary has no handler for `azure_db_token` and refuses a project that declares
one, with `missing data source handler for "azure_db_token"`. Under
`PTAH_ATLAS_STRICT_COMPAT=1`, `ptah-compat` refuses it the same way.

## Composite schema data source

`data "composite_schema"` assembles a desired schema from parts. Each `schema`
block names one part by `url`. The parts merge in the order they are written,
by the rules native Ptah applies to repeated `--schema-file` sources (see
[Composite desired schema](../../schema/composite/)), so an object that two
parts declare differently is a conflict.

```hcl
data "hcl_schema" "auth" {
  path = "schema/auth.hcl"
}

data "composite_schema" "app" {
  schema "auth" {
    url = data.hcl_schema.auth.url
  }
  schema "public" {
    url = "file://schema/public"
  }
}

env "dev" {
  url = getenv("DATABASE_URL")
  dev = "docker://postgres/17/dev"
  schema {
    src = data.composite_schema.app.url
  }
}
```

A part is a schema file or directory, or the value of an `hcl_schema`,
`external_schema` or `remote_schema` data source. An `hcl_schema` part keeps
that block's `vars`. An `external_schema` part runs under the same program
policy as an env-level program does. A database URL or
a migration directory is refused as a part, because reading either needs a
connection that the composition cannot scope to one part.

The label of a `schema` block names the schema the part's objects belong to,
and the composition declares that schema, so a SQL part needs no `CREATE
SCHEMA` of its own. Ptah checks where each object is and does not move it. An
object the part names in another schema is refused. An unqualified object is
refused too, unless the label is the run's default schema: the schema the URL
pins, or else `public` on PostgreSQL and `main` on SQLite. Moving an
unqualified table into the label's schema would leave the unqualified names in
its views, routines and triggers resolving through the target's search path, so
the refusal asks for the qualified name instead. A block with no label,
`schema { url = "..." }`, is read as written.

`migrate diff`, `schema apply`, `schema diff` and `schema inspect --url
env://src` read the composition. `schema plan`, `schema test` and `schema apply
--plan` also resolve the selected env's composition. To name it explicitly,
pass `--to env://src`, or `--url env://src` for `schema test`.

The block resolves to an internal marker, `ptah-composite-schema://<name>`,
which is valid only as an env's `src`; the same spelling on a
flag is refused. The pinned community binary has no handler for the data
source and refuses a project that declares one, referenced or not, and
`PTAH_ATLAS_STRICT_COMPAT=1` keeps that refusal:

```text
Error: missing data source handler for "composite_schema"
```

## Remote schema data source

`data "remote_schema"` names the artifact holding a desired schema. `name`
is required; `tag` selects a moving tag and defaults to `latest`, and `version`
selects a write-once tag. Set `PTAH_ATLAS_REGISTRY`, or the env's
[`schema.repo` url](#the-repo-block-names-the-storage), to the namespace
holding them.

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

The block resolves to an internal marker and fetches nothing at parse time. A
project file is read by every verb, so pulling an artifact the run never uses
would make an unrelated command fail whenever the registry is unreachable.

The marker also keeps the capability off the flag surface: `--to oci://…` and
`--url oci://…` remain refused on the Atlas-compatible commands, because the
community binary answers that spelling with `unknown driver "oci"`. Native Ptah
reads the artifact directly instead, with no project file:

```sh
ptah schema inspect --schema-file oci://ghcr.io/acme/app:prod
```

## Remote directory data source

`data "remote_dir"` pulls a migration directory from the selected repository.

```hcl
data "remote_dir" "app" {
  name = "app"
}

env "local" {
  migration {
    dir = data.remote_dir.app.url
  }
}
```

`name` is required and names the repository. `tag` selects a moving tag and
defaults to `latest`; `version` selects an immutable one. Naming both is
refused, because a tag moves and a version does not, so a block carrying both
names two different artifacts.

Set `PTAH_ATLAS_REGISTRY`, or the env's
[`migration.repo` url](#the-repo-block-names-the-storage), to the namespace the
repository resolves against —
for example `registry.example.com/acme`, which makes the block above resolve to
`oci://registry.example.com/acme/app:latest`. Without it the reference is
refused rather than guessed. Set `PTAH_ATLAS_REGISTRY_PLAIN_HTTP=1` to reach a
registry over plain HTTP, which is intended for a local registry in a test.
Both variables are Ptah extensions, so `PTAH_ATLAS_STRICT_COMPAT` refuses them.

The directory is read-only. Ptah pulls it and reads it; it does not write back
to a registry, so `migrate new`, `migrate diff` and `migrate hash` refuse
against it and name the reference they refused. Write to a local directory and
publish it with `ptah migrations push`.

### `migration.dir` takes the same reference

An env can name the registry directly, without declaring a data source:

```hcl
env "prod" {
  url = getenv("DATABASE_URL")

  migration {
    dir = "atlas://app?tag=prod"
  }
}
```

It resolves against `PTAH_ATLAS_REGISTRY` exactly as the data source does, or
against the storage the env's `repo` block names, and produces the same
read-only directory, so `migrate status`, `migrate apply`,
`migrate validate` and `migrate lint` work against it while the writing verbs
refuse and name the reference.

**Nothing is fetched while the project file is read.** A project file is read
by every command, so an env whose `migration.dir` names a registry does not
make `schema inspect --env prod` contact one — the pull happens when a command
opens the directory, and so does the refusal when `PTAH_ATLAS_REGISTRY` is
unset:

```text
Error: atlas migrate status --dir: capture migrations directory: capture filesystem snapshot:
atlas:// references require an OCI backing registry in Ptah: set PTAH_ATLAS_REGISTRY to the
namespace holding them, for example PTAH_ATLAS_REGISTRY=ghcr.io/acme, or write the oci://
reference itself
```

### The repo block names the storage

An env's `migration.repo` block says where its `atlas://` directory lives.
`url` is the primary storage and `backup` lists the stores read when it is
unavailable:

```hcl
env "prod" {
  url = getenv("DATABASE_URL")

  migration {
    dir = "atlas://app?tag=prod"
    repo {
      name   = "app"
      url    = "s3://acme-migrations/registry?region=eu-west-1"
      backup = ["gs://acme-migrations-backup/registry"]
    }
  }
}
```

The reference resolves beneath `url`: the block above reads
`s3://acme-migrations/registry/app:prod?region=eu-west-1`, and its backup
`gs://acme-migrations-backup/registry/app:prod`. A `--dir atlas://...` flag
resolves against the selected env's block the same way.

An `oci://` root such as `oci://registry.example.com/acme` takes credentials
from `ptah oci login`, `PTAH_OCI_USERNAME` and `PTAH_OCI_PASSWORD`, or Docker's
credential configuration, and `PTAH_ATLAS_REGISTRY_PLAIN_HTTP=1` reaches a
local registry. An `ecr://` root signs in to
[a private Amazon ECR registry](../../operate/amazon-ecr/) with the AWS
credentials of the environment. A bucket root such as `s3://bucket/path?region=...` takes the
parameters and credentials
[Store artifacts in object storage](../../operate/object-storage/#choose-a-reference)
lists.

A root carries no credentials: an `oci://` or `ecr://` root with a user name or
password, or a bucket URL with user information, is refused.

**One storage, never two.** A `url` beside `PTAH_ATLAS_REGISTRY` is refused
rather than ranked, because either order would read from a store the other
setting did not name:

```text
atlas:// references resolve against one storage, and two are named: the atlas.hcl repo url
s3://acme-migrations/registry and PTAH_ATLAS_REGISTRY=ghcr.io/acme; unset PTAH_ATLAS_REGISTRY
or remove the repo url
```

A block with `backup` and no `url` adds backups to the namespace
`PTAH_ATLAS_REGISTRY` names.

**A backup serves a read only when the primary cannot answer.** A connection
that cannot be opened or breaks, a server that closes it before it answers, a
request that times out, a name lookup the resolver calls temporary, or a server
error, 408 or 429 moves the read to the next store. Every other answer ends the
read: "not found" and "access denied", a certificate that does not verify, a
credential that cannot be obtained or is refused, a host name that does not
resolve or resolves to no usable address, and a proxy that cannot be reached.
So a backup never serves a version the primary does not hold, and
never hides a configuration error. Every layer is checked against its digest,
whichever store served it, and a read a backup served prints a warning that
names the backup and the primary's error:

```text
warning: s3://acme-migrations/registry/app:prod?region=eu-west-1 was read from the backup
gs://acme-migrations-backup/registry/app:prod, because the primary did not serve it: ...
```

**Publishing writes to every store.** Use `ptah-compat migrate push` with
an env whose `migration.dir` selects the local directory to publish. Use
`ptah-compat schema push` with an env whose `src` selects the desired
schema. The schema command uses the `schema.repo` block.

```bash
ptah-compat migrate push --env release app:prod
ptah-compat schema push --env release app-schema:prod
```

A push writes the artifact under the supplied repository and tag in the
primary and each backup. A backup write error fails the command. Use the
published digest to identify the same artifact in each store. To complete a
mirror after a partial push, copy the artifact by digest with `ptah oci copy`.

**An unsupported scheme is refused while the file is read**, with its line, so
a pipeline does not fall through to another store:

```text
atlas.hcl env.migration.repo at atlas.hcl:5: the repository storage
"ftp://files.example/registry" uses the scheme "ftp", which Ptah does not support; the supported
schemes are oci://, ecr://, s3://, gs:// and azureblob://
```

**An explicit location takes the backups too.** A `migration.dir` that names
an `oci://`, `ecr://`, `s3://`, `gs://` or `azureblob://` artifact beneath `url` is
mirrored at the same path in each backup, as the `atlas://` reference naming
that repository would be. A location outside `url` has no backup.

**The other remote sources read the same blocks.** `data "remote_dir"`
resolves against the env's `migration.repo`. `env.schema.repo` takes `url` and
`backup` too, and an `atlas://` desired state or a `data "remote_schema"`
resolves against it:

```hcl
data "remote_schema" "app" {
  name = "app"
  tag  = "prod"
}

env "prod" {
  url = getenv("DATABASE_URL")
  src = data.remote_schema.app.url

  schema {
    repo {
      url    = "gs://acme-schemas/registry"
      backup = ["oci://ghcr.io/acme"]
    }
  }
}
```

Both are refused beside `PTAH_ATLAS_REGISTRY` as `migration.repo` is, and both
resolve when the schema or the directory is read, not when the file is read.

A bucket holds the same OCI artifact a registry does, so an artifact copied
between a bucket and a registry keeps its digest, and a version tag is created
with the provider's conditional write. `ptah migrations push` and `ptah schema
push` publish to a bucket; see
[Store artifacts in object storage](../../operate/object-storage/).

`name` is type-checked and reported as having no effect.
`PTAH_ATLAS_STRICT_COMPAT=1` leaves `url` and `backup` unread, as the community
binary does, and so refuses them as ignored names. It also refuses a
`migration.dir` that names an `oci://`, `ecr://`, `s3://`, `gs://` or `azureblob://`
location, in the community binary's words, when a command opens the
directory:

```text
only local file:// migration directories are supported
```

**A backup is a root, as `url` is.** The repository name is appended to each
backup: `backup = ["gs://acme-migrations-backup/registry"]` holds `app` at
`gs://acme-migrations-backup/registry/app`. The Atlas documentation does not
say whether its backup URL is a root or the location of one repository, and
its examples end in a root-like segment (`atlas-backup`, `atlas-registry`), so
Ptah reads `url` and `backup` the same way and one backup list can serve every
repository of a project.

**Ptah cannot read a bucket Atlas wrote.** Ptah stores an OCI layout under the
root; Atlas writes its own layout, which Ptah does not read. When you move a
project from Atlas, publish each directory again with `ptah migrations push`
before you point the repo block at the bucket.

## Bucket directory data source

`data "blob_dir"` reads a migration directory of plain `.sql` files from a bucket,
such as one that a pipeline syncs there.

```hcl
data "blob_dir" "migrations" {
  url = "s3://acme-migrations/team/app?region=eu-west-1"
}

env "prod" {
  url = getenv("DATABASE_URL")

  migration {
    dir = data.blob_dir.migrations.url
  }
}
```

`url` names the bucket and the prefix of the files. It takes the `s3://`, `gs://`
and `azureblob://` schemes with the
[parameters and credentials](../../operate/object-storage/#choose-a-reference) of an
artifact reference. It takes no tag and no digest, because the prefix holds files
and not an artifact.

The files below the prefix are read as a local directory of them is. `atlas.sum` is
one of them, and the commands that check it for a local directory check it here:

```text
Error: checksum mismatch
```

Ptah reads the migration files and their sum, and leaves every other object in the
bucket. A prefix that holds no object is an error, since a bucket has no empty
directory. One that holds objects and no migration file is an empty history, as a local
directory is, and a warning on standard error says so. A directory may have 10,000 files, 64 MiB in one file and 512 MiB
together. A larger one is refused before a file is read.

The directory is read-only, so `migrate new`, `migrate diff` and `migrate hash`
refuse it. Write to a local directory and copy it to the bucket. To deploy a
directory with a digest and a tag, publish it with `ptah-compat migrate push` and
[name the storage in the repo block](#the-repo-block-names-the-storage) instead.

The pinned community binary has no handler for the data source and refuses a
project that declares one, referenced or not. `PTAH_ATLAS_STRICT_COMPAT=1` gives
the same answer:

```text
Error: missing data source handler for "blob_dir"
```

## SQL data source

`data "sql"` executes one query against `url`. The query must return one
column. Optional positional `args` accept strings, booleans, numbers, and
nulls. Whole numbers bind as signed 64-bit integers. Values outside that range
are refused. With `args = [42]`, SQLite `SELECT typeof(?)` returns `integer`
in Ptah and `real` in Atlas CE v1.4.0. The integer binding preserves precision
for whole numbers above the exact range of a floating-point value.

The result object contains the row count, the first row, and all rows:

```hcl
data "sql" "tenants" {
  url   = "sqlite://app.db"
  query = "SELECT name FROM tenant WHERE active = ? ORDER BY name"
  args  = [true]
}

locals {
  first_tenant = data.sql.tenants.value
  all_tenants  = data.sql.tenants.values
  tenant_count = data.sql.tenants.count
}
```

When no rows match, `value` is null and `values` is an empty tuple. Strings,
booleans, integers, floating-point values, byte strings, and timestamps are
preserved as HCL values. Every non-null row must have the same HCL type; a
heterogeneous result, a null result, or a query with more than one column fails
explicitly.

## External data source

`data "external"` runs an argv directly and returns its standard output as a
string without trimming it:

```hcl
data "external" "release" {
  program     = ["./release-version", "--format", "plain"]
  working_dir = "tools"
}
```

No shell runs, so metacharacters are literal arguments. A relative
`working_dir` resolves from the directory holding `atlas.hcl`; omitting it
inherits the process working directory. Caller cancellation applies.
The program has 60 seconds by default. To change the limit, set `timeout` to
a positive duration such as `"2m"`. Standard output is capped at 64 MiB. Errors expose
only a sanitized bounded standard-error tail.

## Runtime variable data source

`data "runtimevar"` reads `url` through Go CDK and returns the exact bytes as a
string:

```hcl
data "runtimevar" "password" {
  url = "file://./secrets/password?timeout=2s"
}
```

Supported URL openers are `constant`, `file`, `http`, `https`, AWS Parameter Store and
Secrets Manager, and Google Cloud Runtime Config and Secret Manager. The
optional `timeout` query parameter overrides the 10-second default and is
removed before the provider receives the URL.
[Keep a database password out of the project file](../../operate/database-credentials/)
has an example for each manager.

## Template directory data source

`data "template_dir"` parses its files as one shared Go `text/template` set and
exposes an immutable rendered migration-directory URL:

```hcl
data "template_dir" "tenant" {
  path = "migrations.tmpl"
  vars = {
    table = "tenant"
  }
}

env "local" {
  url = "sqlite://app.db"
  migration {
    dir = data.template_dir.tenant.url
  }
}
```

Duplicate base file names and missing template keys fail. Root migrations can invoke definitions from nested
shared files because every file below `path` joins the template set. Only
root-level names ending in lowercase `.sql` are executed and emitted as
migrations; nested files, uppercase `.SQL` files, and other extensions are not
emitted themselves. Each `vars` value must be a string, number, boolean, or a
homogeneous list of those types produced with `tolist`. Whole numbers reach Go
templates as `int64` values and retain their decimal digits. Fractional numbers
reach them as `float64`. Integers outside the signed 64-bit range are refused.

Ptah computes `atlas.sum` for the rendered files and captures the result before
database work. `migrate new` and a writing `migrate diff` synchronize their new
root SQL files and `atlas.sum` back to `path` without rewriting existing
templates. A hash-only run does not create `atlas.sum` in the source directory.
`path` resolves from the directory holding `atlas.hcl` and is confined to it,
including through symbolic links. A relative path remains relative in the
result URL, so the example produces `mem://migrations.tmpl/tenant`; an absolute
path produces a `mem:///absolute/path/tenant` URL.

## External schema data source

`data "external_schema"` declares a program whose standard output is the
desired schema. Selecting its `.url` as an env's desired-state source makes
that program the source of truth for the environment:

```hcl
data "external_schema" "app" {
  program = ["python3", "export.py"]
  format  = "sql"
}

env "dev" {
  url = "sqlite://app.db"
  src = data.external_schema.app.url
}
```

The program runs directly with an explicit argument vector — never through a
shell — and must print the complete desired schema to standard output. This is
the `atlas.hcl` spelling of the native `ptah.yaml` `external_schema` block and
the `--schema-cmd` flag; all three share one execution path. See
[External and ORM schema sources](../../schema/orm-and-external/).

| Attribute | Meaning |
| --- | --- |
| `program` | Required argv list. `program[0]` is the executable; no shell runs. |
| `timeout` | Positive duration for execution and parsing. The default is 60 seconds. Ptah extension. |
| `format` | Stdout format: `sql` (default), `hcl`, or `yaml`. Ptah extension. |
| `working_dir` | Program working directory. Relative values resolve against the `atlas.hcl` directory. Ptah extension. |
| `env` | Extra `KEY=VALUE` entries for the program. `PATH` and `PWD` cannot be overridden. Ptah extension. |

The data source follows strict placement rules:

- Its `.url` value is only valid as the selected env's desired-state source
  (`env.src` or `env.schema.src`) and must be that source's only value.
  Referencing it from `url`, `dev`, `migration.dir`, or `exclude` fails
  explicitly.
- A declared-but-unreferenced data source is ignored and never executed.
- When the selected env's desired state is an external schema source, it
  replaces a `ptah.yaml` `external_schema` block wholesale, so the two config
  files never mix into one hybrid program configuration.

The two binaries treat the program differently:

- `ptah-compat` runs it as Atlas does, with no opt-in of its own, so an
  `atlas.hcl` written for Atlas keeps working. The strict profile,
  `PTAH_ATLAS_STRICT_COMPAT=1`, refuses the data source as the community
  binary does.
- Native `ptah` commands that consume project config (for example
  `ptah schema render --env dev`) run it only with `--allow-config-exec` or
  `PTAH_ALLOW_CONFIG_EXEC=1`. Without either, the command fails before any
  database is contacted with `atlas.hcl data "external_schema" runs <program>:
  a program named in a project file does not run without permission; pass
  --allow-config-exec to run it`.

The same rules cover `data "external"` and the other programs a project file
can name; see
[Programs a project file names](../../reference/configuration/#programs-a-project-file-names).

`ptah-compat schema diff`, `schema apply`, `schema inspect` (spelled
`--url env://src`), `schema plan`, `schema test` and `migrate diff` consume
the source. Applying a Ptah plan with `schema apply --plan` resolves the
selected program and checks the resulting desired schema fingerprint before
executing the saved SQL.

Community Atlas rejects this data source entirely: measured 2026-08-01 with a
logged-out Atlas CE v1.2.0 binary, an `atlas.hcl` declaring
`data "external_schema"` fails with exit 1 and
`Error: data.external_schema is not supported by the community version of
Atlas.` Ptah evaluates it in the open build, behind the opt-in described
above.

When an `atlas.hcl` `migration` block is present, Ptah defaults
`revision-format` to `atlas`, so migration commands use
`atlas_schema_revisions` unless an explicit CLI flag, `PTAH_REVISION_FORMAT` or
`migration.revision_format` in `ptah.yaml` names another layout. `atlas.hcl`
has no spelling for that setting, so `ptah.yaml` is where a project keeps the
native table. The block's `atlas` directory format is a default in the same way:
`migration.format` in `ptah.yaml` replaces it when `atlas.hcl` writes no
`format`.
`migration.dir` values declared in `atlas.hcl` resolve relative to the directory
containing that `atlas.hcl` file and must remain inside that project root after
symbolic-link resolution. The same confinement applies when the project file
uses an absolute value. This holds for native `ptah` and `ptah-compat`.

Explicit CLI `--dir` values keep CLI semantics and resolve relative to the
process working directory unless they are absolute. Apply, down, status, lint,
set, and native repair commands open the resolved directory through a rooted
handle and capture an immutable snapshot before database work. Relative CLI
traversal and symlink escapes are rejected; explicit absolute paths remain
supported.

Parent-relative paths that resolve outside the project root, absolute paths
outside it, and symbolic links that leave it fail as `outside allowed root`.
A `migration.dir` with `oci://`, `ecr://`, `s3://`, `gs://`, `azureblob://` or `atlas://`
is read from that storage. Any other URI scheme fails when a command needs the
value; an explicit CLI path flag still wins before URI validation. A `schema.src` value with a scheme is classified as `--to
env://src` classifies it, and a scheme that names no source kind fails
explicitly.

## Row comparison

For `schema apply`, set a policy in the env's `data` block. It applies to
tables with [declared rows](../../versioned/reference-data/#row-comparison-modes)
in SQL, HCL or a referenced YAML file. In strict CE mode the policy is refused.

```hcl
env "ci" {
  url = getenv("DATABASE_URL")
  dev = getenv("DEV_URL")
  src = "file://schema.sql"
  data {
    mode     = SYNC
    max_rows = 100
    include  = ["public.countries", "tenant*.settings"]
  }
}
```

Use `INSERT` for missing rows only, `UPSERT` to also update declared
columns, or `SYNC` to also delete rows with undeclared keys. Quoted mode
names work too. A positive `max_rows` is required for `SYNC`. Omit
`include` to compare all declared tables. A pattern without a schema
matches table names across the selected schemas. Excluded tables keep
their existing rows.

## Prepare an empty PostgreSQL database

An existing dev database can supply objects your migrations depend on. Give
the project an empty scratch database that no other process uses.

```hcl
dev "postgres" "ci" {
  url      = getenv("CI_DEV_URL")
  baseline = "CREATE SCHEMA lookup;"
}

env "ci" {
  dev = dev.postgres.ci.url
}
```

Ptah takes the database lock before it runs the baseline. It checks the
entire database for existing objects, even when the URL selects a schema.
A nonempty database is refused. During replay, resets restore the declared
schema state under the same rules as a PostgreSQL container baseline.

Ptah restores the empty database before it releases the lock. If cleanup
fails or the lock is lost, the command returns an error. Inspect the database
after an interrupted run. Engines without starting point restoration and
strict CE mode refuse the reference.

## Docker dev database block

A top-level `docker "<type>" "<name>"` block declares a dev database started
from a container image, and an env names it with `docker.<type>.<name>.url`:

```hcl
docker "postgres" "dev" {
  image    = "postgres:custom"
  database = "dev"
  schema   = "public"
  build {
    context    = "."
    dockerfile = "Dockerfile"
  }
  baseline = <<-SQL
    CREATE SCHEMA audit;
  SQL
}

env "development" {
  dev = docker.postgres.dev.url
}
```

The block is read only when a selected env, a local or a data source
references its `url`. Otherwise it is reported as ignored, as Atlas CE ignores
every `docker` block. The reference evaluates to a
[`docker+<driver>://` URL](../migrate-commands/#a-dev-database-from-a-named-image),
so a command starts and removes the container as it does for any docker dev
URL:

- `build` runs `docker build` for `image` first, from a `context` relative to
  `atlas.hcl`, and the image is removed with the container.
- `command` supplies server arguments after the image name. For example,
  `command = ["-c", "max_locks_per_transaction=512"]` sets a PostgreSQL
  server parameter. Arguments are visible to other users of the machine.
- `init` takes SQL text or a list of SQL scripts. Ptah runs these in order
  when the server answers, before the baseline. A failure removes the
  container.
- `volumes` mounts regular project files read-only with a local container
  runtime. For example, `volumes = ["db.conf:/etc/db.conf:ro"]` mounts
  `db.conf` next to `atlas.hcl`. The source must stay inside the project
  after resolving symlinks. The destination must be an absolute container
  path. A remote runtime cannot access files on the client machine.
- `baseline` runs on the dev database once the server answers, before the
  command claims the database. A block that sets `schema` pins that schema,
  and the baseline's other schemas stay as they were, their grants included.
- On PostgreSQL, what the image and `baseline` leave is the dev database's
  starting point, in realm scope too. The claim records it rather than
  refusing a database that is not empty, so a Supabase image works as a
  realm-scoped dev database. Every reset returns the database to it: it drops
  what the run added in any schema, a trigger on `auth.users` included, and
  restores the defaults, nullability, row security, trigger states, owners,
  comments, routine and view definitions and privileges the run changed.
  A reset refuses, and the command fails, when the run dropped part of the
  starting point or changed what no statement restores, such as a column's
  type or storage mode. It also refuses renamed or moved objects, renamed
  columns and changes to a rule's enabled state. PostgreSQL takes back neither
  a column added to a view nor a default added to a routine's parameter, so a
  reset refuses those too. The error names each object. Rows are not part of
  the starting point. A comparison leaves the starting point out unless the
  other side declares it. A dev URL that names no block, and a MySQL or MariaDB
  block, keep Atlas CE's rule that a dev database is clean.
- `env` is passed to the container. Its values and those of build `args` do
  not appear in the arguments of the `docker` client, which every user of the
  machine can read. A build argument that is a setting of the client itself,
  such as `DOCKER_HOST` or `PATH`, is refused. The password and database variables Ptah
  sets come after it and win. Ptah sets no `POSTGRES_USER`, so an image that
  names its own user runs its init scripts as that user.
- `timeout` bounds the readiness wait. A container that exits before its
  server answers ends the wait at once, with its exit code and the end of its
  log.
- On PostgreSQL, `database` names the database and `schema` pins the
  `search_path`. Without `database` the block connects to `postgres`, which
  cleanup empties as it does any database on a server the run owns. On MySQL
  and MariaDB, `schema` is the database, and without it the dev database is
  the whole server.

Ptah reads `postgres`, `mysql` and `mariadb` blocks with `image`, `schema`,
`database` on PostgreSQL, `command`, `init`, `volumes`, `baseline`, `env`,
`timeout`, and a `build` with
`context`, `dockerfile`, `dockerfile_inline`, `target`, `args` and `platform`.
Any other engine, attribute or nested block is refused with
`unsupported atlas.hcl construct`. These names follow Atlas's configuration
reference. Atlas CE does not read the block and refuses a reference to its
`url` with `Unsupported attribute`, and strict CE mode answers the same way.

## Named output templates

An `exporter` block declares a Go template, and an env's `exporter` attribute
picks which one `--export` renders through:

```hcl
exporter "markdown" {
  template = "## Rollout\n\n{{ sql . }}"
}

env "local" {
  url      = "sqlite://app.db"
  dev      = "sqlite://dev.db"
  exporter = "markdown"
}
```

```bash
ptah-compat schema diff --env local --from file://schema.sql --to file://next.sql --export
ptah-compat schema inspect --env local --export
```

`{{ sql . }}` renders on both commands. Each command gives the template a report
of its own, so a field of one report, such as `.Changes` of `schema diff`, fails
on the other.

An exporter is `--format` with the template kept in the project instead of in
every invocation, over the same report that flag renders. That is the whole
design: the two verbs already render through templates, so a named format needs
no evaluator of its own, and a declarative description of output structure would
have been a second language to learn, document and version for the same result.

The block is top-level rather than env-local because an output format is not a
property of a database — every env can select the same one by name.

Every way an export can fail to name a template is refused rather than answered
with the ordinary report: no project config, an env selecting none, an env
naming one nothing declares, a block declaring no template, a name declared
twice, and `--export` passed alongside `--format`. Each of those would otherwise
print the default output and let you believe your exporter ran.

## Environment selection

Use Atlas project flags on commands under `ptah-compat schema ...` and
`ptah-compat migrate ...`:

```bash
ptah-compat schema inspect --config project.hcl --env local
ptah-compat migrate apply -c project.hcl --env local
ptah-compat migrate hash --env local --var dir=migrations
```

`--config` and `-c` select a local project config path. `file://` config URLs
are accepted; other URL schemes fail explicitly. In a `file://` URL a percent
escape stands for its character, so `file://my%20dir/atlas.hcl` names the file in
`my dir`. A path without a scheme is used as it is written. `--var name=value` can be
repeated. Repeating the same variable name produces a string list for supported
Atlas HCL expressions.

### Naming a project config from the native binary

The native `ptah` binary reads the same file. Discovery finds `./atlas.hcl`,
and `--config` names one anywhere else:

```bash
ptah migrations status --config conf/staging.hcl --env staging
```

`--config` takes a `ptah.yaml` as it always has; a path ending in `.hcl` is read
as an Atlas project config instead. The extension decides, not the contents, so
a path resolves the same way every time rather than changing meaning while the
file is being edited.

Naming one replaces discovery rather than adding to it: `./atlas.hcl` is not
also read, so an env defined in both files resolves from the one named. A
`./ptah.yaml` is still read underneath for what the Atlas file leaves unset,
which is the precedence discovery already had.

A relative path the named file declares resolves against the directory that
holds it, not the working directory, for `env://src` schema sources and
`migration.dir` alike, as on `ptah-compat`. A `migration.dir` outside that
directory is refused with `outside allowed root`. Row files a `data` block of
those schema sources names may be read from that directory too. Paths typed on
the command line, and paths `ptah.yaml` declares, resolve against the working
directory.

Before this, an Atlas project config that was not `./atlas.hcl` could be reached
from `ptah-compat` and not from `ptah` — backwards for a project moving from the
compatibility surface to the native one.

A `--var` carrying no `=` is refused where it is written, on every verb, in the
community CLI's own words
([#1231](https://github.com/stokaro/ptah/issues/1231)):

```bash
ptah-compat migrate status --dir file://migrations --url "$DATABASE_URL" --var novalue
# Error: invalid argument "novalue" for "--var" flag: variables must be format as key=value, got: "novalue"
```

The refusal precedes everything the verb itself requires — the missing `--url`,
the missing `--dir`, the arity check — and it fires on every verb, including the
ones that never read the flag. A value is checked field by field as CSV, so
`--var a=1,b` is refused naming `b`. Only the separator is required within a
field: an empty name and an empty value are both accepted, because both are
accepted there.

`PTAH_VAR` carries the same rule. The refusal names the environment variable and
the position of the field, and does not repeat the value: a flag stands on the
command line already, and a variable is where a job keeps a password.

```text
Error: PTAH_VAR: field 1 of variable override 1 is not name=value; an override is a CSV record
```

Native `--schema-file env://src` reads the `vars` of each `data "hcl_schema"`
block. A block without `vars` uses the schema file's defaults. Run-wide
`--var` values do not override the block.

`PTAH_VAR` also carries the same scope. `schema test` forwards to a native runner, and
a `data.hcl_schema` block that declares no `vars` refuses the run's values
whether they were spelled `--var` or `PTAH_VAR` — the variable is read once, by
this surface, and the native command receives only what the scope decided. A
scope closed against the flag but open to the environment would be no scope at
all, and the leak would be silent: the run still passes, against a schema
nobody asked for.

Variable blocks accept `string`, `number`, `int` and `bool`, and nested
`list`, `map`, `set`, `tuple` and `object` types. A single `--var` value
can fill a list. Repeated flags supply multiple elements. Use defaults or HCL
expressions for maps and objects. Ptah rejects values of the wrong type.
`sensitive = true` is accepted; parse-time conversion errors print
`(sensitive value)` instead of the variable's value, or are withheld where the
value is too short to take out of them, though a sensitive value
interpolated into a path can still appear in downstream errors that print that
path. A value that reaches a URL's password is masked wherever an error shows
it; see [Functions](#functions). Each `validation` block reads the resulting values,
including defaults, through `var`. When its boolean `condition` is false, Ptah
reports the block's `error_message` and stops.

`ptah-compat` evaluates an `env` block only when `--env` names it, as the
Atlas community binary does, and reads `./atlas.hcl` only when `--env` or
`--config` names a project file. With neither flag, the command flags are the
whole configuration: beside a file whose only env names a database,
`migrate apply` with no `--url` fails with `required flag "url" not set` and
leaves that database alone. `--config` with no `--env` evaluates the file's
variables, locals and top-level `lint` and `diff` blocks, and no `env` block.

The native `ptah` binary selects an `env` block the same way: only when
`--env` (or `PTAH_ENV`) names it. A file that declares one env does not make it
the default. Without `--env`, a native command evaluates the file's variables,
locals and top-level blocks and applies no env, and a command that then lacks a
value names the envs the file declares. On both binaries, an empty or blank
`PTAH_ENV` beside a file that declares an env is refused rather than read as
no env, and `ptah-compat` refuses it beside an `atlas.hcl` it cannot parse,
since it cannot tell whether the file declares one; see
[Variables that choose a lock, an engine or an env](../../reference/configuration/#variables-that-choose-a-lock-an-engine-or-an-env).

```text
error: database URL is required: no --env given; atlas.hcl declares env "prod"
```

### Expand one environment into several targets

Computed keys such as `local["${atlas.env}_url"]` select the named local.
When `data.hcl_schema[each.value]` selects a source, each instance resolves
its own key. The same execution permissions apply to a computed reference.

Use `for_each` when one Atlas environment applies the same migration directory
to several databases:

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

`atlas.env` is the requested `--env` value. `each.key` and `each.value` expose
the current collection entry. For an unlabeled block,
`name` must depend on `atlas.env`; a static name or a name based only on
`each.key` does not define the requested environment. A labeled block uses its
label as the initial candidate when `name` is absent. Every expanded instance
of an admitted block is evaluated before its resulting name is filtered, so an
invalid nonmatching instance still fails. Tuples and lists keep source order;
objects, maps, and sets use stable key order. As a Ptah extension, typed list
and map values are accepted for env `for_each` in addition to tuple, object,
and set values.

`ptah-compat migrate apply --env local` runs every selected target sequentially
and stops at the first failure. A formatted run emits one document per attempted
target with one newline between adjacent documents. Stages, a concurrency limit,
a failure policy and a resumable record across many databases are the native
[staged rollout](../../operate/staged-rollout/). The native
`ptah migrations drift` reports every selected target and goes on past one that
drifted or failed; see
[Report every target of an env](../../versioned/drift/#report-every-target-of-an-env).
Commands that require one project instance reject a multi-instance selection
instead of choosing one. Several env blocks with the selected name are such a
selection too. When `for_each` is empty, the env has no instance and every
command that selects it fails.

## Structural validation and ignored names

Ptah gives each project-config name one of three outcomes:

| Outcome | Result |
| --- | --- |
| Supported | Parsed into project config; expressions are evaluated for the selected environment. |
| Structurally unsupported | Fails with `unsupported atlas.hcl construct ...`, including in an unselected environment. |
| Ignored by Atlas CE | Accepted for compatibility and reported on stderr as having no effect. |

An ignored top-level block can reference declared variables, locals and data
sources. Ptah evaluates those references before reporting the ignored block.
An undefined reference is still an error.

The ignored category contains only names that Atlas CE itself accepts without
acting on. Ptah does not silently discard them. A command reports one ignored
name with its source location:

```text
warning: atlas.hcl attribute "project" at atlas.hcl:2 is ignored for Atlas compatibility and has no effect
```

Several are one line with how many, and `PTAH_LOG_LEVEL=debug` lists each with
its location:

```text
warning: 3 atlas.hcl settings are ignored for Atlas compatibility and have no effect; PTAH_LOG_LEVEL=debug lists them
```

`PTAH_ATLAS_STRICT_COMPAT=1` refuses an ignored name instead of reporting it,
naming the name and its location.

### Structured settings must be written as blocks

A setting Atlas CE decodes into a structure takes a **block** body. The same
name written as an **attribute** with an object value is refused:

```text
Error: atlas.hcl "lint" at atlas.hcl:3 must be a block, or an empty object
```

This is not a Ptah restriction. Atlas CE routes both spellings to the same
field, and its object decoder refuses every member name it finds there —
including the members the block spelling accepts, so `lint = { latest = 1 }`
and `lint = { anything = 1 }` both fail on the community binary. The attribute
spelling carries no configuration on either binary. The two values that are
accepted are an empty object and `null`, for the same reason: they carry
nothing.

The affected names were measured one at a time and the set is neither "every
block name" nor scope-independent:

| Scope | Must be a block | Tolerated as an attribute |
| --- | --- | --- |
| top level | `diff`, `lint`, `test` | `atlas`, `data`, `format`, `locals`, `migration`, `schema`, `variable` |
| `env` | `diff`, `format`, `lint`, `migration`, `schema`, `test` | — |
| `diff` and `env.diff` | `skip` | `concurrent_index` |
| `lint` and `env.lint` | `git` | `concurrent_index`, `condrop`, `data_depend`, `destructive`, `incompatible`, `nestedtx` |
| `env.format` | `migrate`, `schema` | — |
| `env.migration` | `repo` | `skip_report` |
| `env.schema` | `repo` | `mode` |
| `test` and `env.test` | `migrate`, `schema` | everything else |

`diff` and `lint` are the two blocks that may sit at the top level as well as
inside `env`, and their nested names behave the same in both places: top-level
`diff { skip = { k = "v" } }` and `lint { git = { k = "v" } }` are refused, the
same as their `env` spellings.

The `format`, `migration` and `schema` rows stay `env`-only, and that is measured
rather than assumed. A top-level `format`, `migration` or `schema` block is not
decoded into those structures by the community binary, so top-level
`format { schema = { k = "v" } }`, `migration { repo = { k = "v" } }` and
`schema { repo = { k = "v" } }` all exit 0 — Ptah drops the whole block with an
ignored-block warning and exits 0 too.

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
[names the repository of published scripts](../../reference/atlas-commands/#script-commands).
Strict mode
keeps the community behavior for `test`. It validates object values for
`migrate` and `schema` but does not run cases.

Writing any of these as a block is unaffected.

This refusal is a value rule, not a structural one, so it follows the same
selection boundary as every other value: it applies to the environment the
command selects. An `env "prod"` carrying `lint = { k = "v" }` does not fail a
command run with `--env dev`, because Atlas CE does not decode an unselected
environment either. The value is read after `var`, `local` and `data` are
available, so `lint = local.nothing` resolves normally.

### Settings Ptah does not act on are still type-checked

Ptah reads a top-level `env` as a block. As an attribute it can only be
`null`, which leaves the environment unset. Atlas CE follows the same rule.

`env.migration.exclude` takes a list, tuple, or set of strings, such as
`exclude = toset(["a", "b"])`. Invalid values such as a single string, an
object, or a list containing `null` produce a configuration error. The full
profile uses these filters when comparing migrations and checking drift.
An explicit `migrate drift --exclude` overrides them for that run.

The scope matters throughout — a `baseline` written at `env` level, inside
`lint`, or in a top-level `migration` block is not decoded by the community
binary, and neither is an `include` outside `env` or an `exclude` outside
`env.migration`, so any value is accepted in those places.

The membership is measured name by name and is not "every change kind":
`add_view`, `drop_func`, `modify_trigger`, `add_type`, `drop_sequence`,
`add_check`, `drop_role`, `add_policy`, `add_extension` and `drop_domain` are
among the names the community binary does not decode inside `skip`, so any value
is accepted for them.

### An unknown block is tolerated where an unknown attribute is

A body that tolerates a name it does not implement tolerates it in either
spelling. `diff`, `env.diff`, `lint`, `env.lint`, `env.format.migrate` and
`env.format.schema` accept an unknown attribute **and** an unknown nested block,
so a format extension such as `format { migrate { custom { } } }` is accepted
and reported as having no effect rather than refused, exactly as the community
binary reads it.

The bodies that refuse a nested block are the leaves, and they are the whole
list:

| Scope | Leaf bodies that refuse a nested block |
| --- | --- |
| `diff` and `env.diff` | `add_column`, `add_index`, `add_table`, `concurrent_index`, `drop_table`, `materialized`, `not_null`, `skip` |
| `lint` and `env.lint` | `concurrent_index`, `condrop`, `data_depend`, `destructive`, `git`, `incompatible`, `nestedtx` |
| `env.schema` | `mode`, `repo` |
| `env.migration` | `repo` |

```text
Error: unsupported atlas.hcl construct "anything" at atlas.hcl:5
```

All 21 scope-and-leaf pairs were measured one at a time and the community binary
exits 0 on every one of them, so this is a known remaining divergence in the
loud direction — the same standing policy as the label-arity and duplicate
refusals. It never accepts a project file that binary rejects.

Structural validation covers every `env` block, including environments that
are not selected for the current command. A structurally unsupported construct
therefore fails even when it appears in another environment: a data-source
field, a label on a supported block that takes none, a duplicate supported
block, or a nested block inside one of the leaf bodies above. An unknown
attribute and an unknown nested block in a tolerant body are not in that
category and are accepted in a selected and an unselected environment alike.

Expressions inside `env` blocks, including ignored attributes and
block bodies, are evaluated only in the selected environment. An unselected
environment may therefore refer to variables, files, or environment values
unavailable in the current invocation. Global `variable`, `locals`, and `data`
blocks are evaluated separately to build the shared context before environment
selection.
