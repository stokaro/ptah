---
title: Validate and format schema files
description: Check a desired schema for structural problems with ptah schema validate and keep HCL files canonically formatted with ptah schema fmt, both without a database.
type: how-to
audience:
  - "schema-author"
readerQuestion: "How do I check a desired schema for structural problems with ptah schema validate and keep HCL files canonically formatted with ptah schema fmt, both without a database?"
goal: "Validate schema structure and enforce canonical HCL formatting."
sourceOfTruth:
  - "internal/cli/schema"
  - "internal/schemavalidate"
generated: false
overlaps: []
disposition: keep
sourceMode: command-specific
owns:
  - cli-ptah-schema-fmt
  - cli-ptah-schema-validate
---

Two native verbs check schema files before anything connects to a database.
`ptah schema validate` reports structural problems in a desired schema, once per
target dialect. `ptah schema fmt` rewrites HCL schema files into HashiCorp HCL's
canonical layout, or reports the ones that are not in it.

Use them as a pre-commit hook and as the first job of a pipeline. Neither one
takes a `--db-url`, so both run on a machine with no database and finish in the
time a linter takes.

| Command | Reads | Answers |
| --- | --- | --- |
| `ptah schema validate` | the supported sources listed below | Is this schema structurally sound for the dialects I target? |
| `ptah schema fmt` | `.hcl` files on disk | Are these files in canonical HCL layout? |

<!-- source-support-command: ptah schema validate -->

| Source | Selector | Source-specific limitation |
| --- | --- | --- |
| SQL file | `--schema-file schema.sql` | Accepts a leading UTF-8 byte order mark. Validates the Ptah DDL parser subset for the selected dialect. |
| YAML file | `--schema-file schema.yaml` | Validates Ptah YAML schema objects and documented dialect overrides. |
| HCL file | `--schema-file schema.hcl` | Validates the Atlas-compatible HCL subset plus Ptah extensions. |
| DBML file | `--schema-file schema.dbml` | Accepts a leading UTF-8 byte order mark. DBML cannot express every Ptah object. |
| Go annotations | `--root-dir ./models` | Reads the native Go annotation model from a Go source tree. |
| OCI artifact | `--schema-file oci://registry.example/app:v1` | Validates the canonical HCL stored in the artifact. |
| Composite source | repeat `--schema-file` with compatible inputs | Uses the union of the selected formats; conflicting definitions fail. |

The source-support manifest records focused command evidence separately from
accepted transport. A supported input that lacks a focused command test is not
a claim that its format can express every Ptah object.

Prerequisites: an installed `ptah` binary ([Install Ptah](../../start/install/))
and a desired schema as local files.

## Starting state

Save this as `broken.yaml`. It declares one table with two problems: an index
over a column the table does not have, and a foreign key to a table nothing
declares.

```yaml
tables:
  orders:
    columns:
      id:
        type: SERIAL
        primary: true
      customer_id:
        type: INTEGER
        not_null: true
        foreign: customers(id)
    indexes:
      idx_orders_status:
        fields: [status]
```

Save this beside it as `schema.hcl`. It declares a sound schema in a layout
that is not canonical:

```hcl
schema "public" {}
table "customers" {
schema = schema.public
column "id" {
type = int
}
column   "email"   {
   type = varchar(255)
     null = false
}
}
```

## Validate against one dialect

`--dialect` is required, because a declaration valid for one target can be
invalid for another:

```bash
ptah schema validate --schema-file broken.yaml --dialect postgres
```

Expected output includes:

```text
postgres: index "idx_orders_status": names column "status", which table "orders" does not declare
postgres: schema: invalid foreign key: field "customer_id" references unknown table "customers"
2 structural problems
```

The run exits `1`. Every line names the dialect it was found under, then the
object, then what is wrong with it. A valid schema exits `0`, so a hook can read the status alone. Cancellation or failure to
perform validation returns an error instead of schema findings. Those errors
exit `2`. A missing file, an unreadable directory or a failed OCI pull
also exits `2`, including when you select several dialects.

On PostgreSQL and SQLite, `schema validate` warns on standard error when a
foreign key action sets a `NOT NULL` column to `NULL`. The definition is
valid. The action fails if it has to change a referencing row. On PostgreSQL,
a foreign key needs a matching key that is not `DEFERRABLE`. On Oracle, a
standalone unique index cannot replace a primary key or `UNIQUE` constraint.

`schema plan`, `schema apply`, `schema compare`, `schema drift`,
`migrations plan` and `migrations generate` check the desired schema before
comparing it with a database. `schema render` checks it before it writes a
statement. `schema diff` checks both sides when they are read from documents.
An index must name a declared table. Indexes, primary keys and unique
constraints must name columns their table declares. The commands report the
same diagnostic as `schema validate` and exit `2` before producing SQL, a
plan, a comparison or a drift report. `ptah-compat schema diff` and
`ptah-compat migrate diff` refuse these documents and exit `1`. The check
reads the whole document, including objects outside the selection made by
`--exclude` and `--include`.

On a PostgreSQL URL that pins no `search_path`, those commands first place a
table the schema names without a schema in the connection's current schema
([PostgreSQL](../../databases/postgresql/#connecting)), so the line names the
table with that schema, as `table "public.orders"`. `schema diff` of two
documents places it in the dev database's current schema. `schema validate`
connects to no database, so it names the table as the source writes it.

A `--to` document of `schema diff` is also held to the target's declaration
rules, which `schema plan` applies to a desired schema: the types, features
and keys the target accepts. These rules read the tables a run selects.

A `--from` document describes the state a plan starts from, so it is held to
one of those rules: the referenced-key rule, which refuses a foreign key whose
referenced columns the target's
[referenced-key policy](../../reference/capabilities/#what-capabilities-decide)
does not accept as a key. The rule applies to a `--from` document only on an
engine whose server refuses such a key when it creates the table. The line
starts with `load --from schema:`, and the command exits `2` (`1` on
`ptah-compat`). A fault of another rule in a `--from` document, such as
`ON DELETE SET NULL` on a `NOT NULL` column, does not stop the diff and does
not hide a key the rule refuses.

On such an engine the referenced-key rule reads each document whole, on both
sides, as the index check does: the Atlas CLI creates each document on its dev
database before it selects, so `--exclude` and `--include` do not hide the
fault. With `--dev-url`, a `--from` document compared with a database or a
migration directory is created on the dev database first, so that server
judges it too.

SQLite creates such a table and, with foreign keys enforced, refuses the first
write to it. A SQLite database can hold that state, so a `--from` document on
SQLite is not held to the rule, as on the Atlas CLI. A `--to` document on
SQLite is refused, where the Atlas CLI plans it: the plan would create a table
no row can be written to.

## Validate against every dialect you ship to

`--dialect` is repeatable, and each value is checked separately with its own
lines:

```bash
ptah schema validate --schema-file broken.yaml --dialect postgres --dialect mysql
```

Expected output includes:

```text
postgres: index "idx_orders_status": names column "status", which table "orders" does not declare
postgres: schema: invalid foreign key: field "customer_id" references unknown table "customers"
mysql: index "idx_orders_status": names column "status", which table "orders" does not declare
mysql: schema: invalid foreign key: field "customer_id" references unknown table "customers"
4 structural problems
```

A problem that only one target has is reported under that target alone. A
schema declaring a foreign key validates on `postgres` and fails on
`clickhouse` with `clickhouse: schema: clickhouse does not support foreign
keys`, because ClickHouse models none.

`--root-dir` reads [Go annotations](../go-annotations/) instead of a file, and
`--schema-file` is repeatable. Naming both merges them into one
[composite desired schema](../composite/). `--server-version` refines the
capability set a dialect stands for, for example `--dialect postgres
--server-version 17`.

## Fail when a target would drop a declaration

Structural validation asks whether the schema is sound. It does not ask whether
the target keeps everything the schema declares, and those are different
questions: a table carrying `ENGINE=InnoDB` is sound, and PostgreSQL renders no
table engine at all. With `--no-skipped`, validation also fails when the
target skips a routine written in a language it cannot run.

```bash
ptah schema validate --schema-file schema.sql --dialect postgres --no-skipped
```

Expected output includes:

```text
postgres: table "users": table option AUTO_INCREMENT=100 would be skipped; declare the start on the key column with identity_start
postgres: table "users": table option CHARSET=utf8mb4 would be skipped
postgres: table "users": table option COLLATE=utf8mb4_bin would be skipped
postgres: table "users": table option ENGINE=InnoDB would be skipped
4 problems
```

PostgreSQL renders `id INT NOT NULL AUTO_INCREMENT` as
`"id" SERIAL PRIMARY KEY NOT NULL`. Inserts can omit the key. To start at
100, declare an identity column with `identity_start`.

Each lost declaration is one line, so fixing some of them shortens the report
rather than leaving it unchanged. A remedy is printed only where one works on
that target. The run exits `1`, the same status a structural problem carries,
and a target that keeps every declaration prints nothing and exits `0`.

The check reads what the renderer decided, not what it wrote in a comment. That
matters because the targets are not equally talkative: the PostgreSQL family
names a dropped table option on a `skipped` comment and SQLite, SQL Server and
Oracle drop the same option without a word. A check built on the comment would
report the quiet targets as the strict ones. `ptah schema render` reads the same
decisions, names each one in a warning on stderr, and still exits `0`:

```text
warning: sqlite: table users: table option ENGINE=InnoDB was skipped (unsupported)
```

A render the target refuses outright fails this mode too, as a `schema` problem
carrying the refusal.

The flag is opt-in because a schema written for several engines is expected to
lose engine-specific declarations on the others. It reports only a declaration
the target dropped on its own, so it stays quiet about:

- an object a `dialects=` scope excludes from this target, which was never part
  of that target's desired state;
- a declaration a [platform override](../../reference/go-annotations/) replaced
  for this target, where the schema already says what this target gets;
- a declaration made for one engine alone, such as a ClickHouse materialized
  view's `refresh` schedule, which was never part of another target's view.

The check reads a render of the create statements, so what it can see is what
a `CREATE` carries: tables, columns and indexes. It covers what a renderer names
as skipped, the table options a target cannot carry, every property a column
declares, and an index's condition, operator class, storage parameters, part
order and uniqueness.

It also covers what a whole object declares: a table's partitioning, a schema's
character set and collation, and a role's comment.

The check renders creates, so it cannot check a `DROP`. It reports an
index type that a target skips, such as `HASH` on SQLite, SQL Server or
Oracle.

A comment rendered only as a SQL comment does not reach the catalog.
SQLite loses table, column and index comments. SQL Server stores table and
column comments as `MS_Description` extended properties. Oracle and ClickHouse
also keep table and column comments. All three skip index comments. The MySQL
family and PostgreSQL keep all three kinds.

A partial index reports its condition wherever the target drops it. That one is
worth a gate on its own: the MySQL family and ClickHouse render the index over
the whole table instead, so a unique index starts rejecting rows the author
meant to allow.

A FULLTEXT parser is a platform property of the MySQL family, so another
target leaves it out without a report, as it leaves out any other target's
properties. The rest of an index reports the same way:

| Property | Kept by | Dropped by |
| --- | --- | --- |
| Operator class | the PostgreSQL family | every other target |
| Storage parameters | the PostgreSQL family | every other target |
| Descending part | every target but ClickHouse | ClickHouse |
| `UNIQUE` | every target but ClickHouse | ClickHouse |

ClickHouse builds a data-skipping index, which enforces nothing and is ordered
by the table's sorting key, so a unique index accepts every duplicate and a
descending part is built ascending. The render writes a `--` line about the
first of those; the server stores none of it, which is why the report names it
as well.

A covering index's `INCLUDE` payload is the one property that is refused rather
than reported. A target without the clause fails the render, and a plan that
adds the payload to an existing index fails the same way, which is the louder
answer, so nothing is dropped for a report to name.

Some declarations belong to a whole object rather than to a column or an index:

| Property | Kept by | Dropped by |
| --- | --- | --- |
| Table partitioning | the PostgreSQL family | SQLite, SQL Server, Oracle, ClickHouse |
| Unlogged table | PostgreSQL | every other built-in target |
| Schema character set and collation | the MySQL family | PostgreSQL, SQL Server, ClickHouse |
| Role comment | PostgreSQL, YugabyteDB | CockroachDB, the MySQL family, SQL Server, Oracle, ClickHouse |

Losing the partitioning produces one ordinary table where a partitioned one was
declared. The MySQL family refuses this partition key instead of dropping it:
its own partitioning holds partition definitions the key does not, and is
declared with `PARTITION BY` or the `partition_by` platform property (see
[MySQL table partitioning](../../databases/mysql/#table-partitioning)). CockroachDB
refuses it too. SQLite reports a schema and a role as unsupported objects.
Oracle reports a schema as unsupported. It renders a role and reports any
role comment it skips.

Ptah reports a key setting when the target loses its effect. PostgreSQL
writes an auto-increment integer as `SMALLSERIAL`, `SERIAL` or `BIGSERIAL`
according to its width. The first insert can omit the key. A table option
such as `AUTO_INCREMENT=100` still needs an explicit identity start.
PostgreSQL reports an auto-increment flag on an unsupported type such
as `text`. ClickHouse reports the flag on any type.

The rest of a column's properties are reported wherever the target drops them:

| Property | Kept by | Dropped by |
| --- | --- | --- |
| Collation | the MySQL family, PostgreSQL, SQLite, Oracle on `MAX_STRING_SIZE=EXTENDED` | CockroachDB, YugabyteDB, SQL Server, ClickHouse |
| NOT NULL constraint name | PostgreSQL 18 and later | the MySQL family, SQLite, SQL Server, Oracle, ClickHouse |
| Column `UNIQUE` | every target but ClickHouse | ClickHouse |

Two of these are worth more than their storage. A dropped collation changes
which values a comparison and a unique index treat as equal, and a dropped
`UNIQUE` lets the database accept rows the author meant to exclude.

A column's character set and `ON UPDATE` clause are not in the table. Every
source binds them to MySQL and MariaDB, so another target leaves them out
without a report; see
[column character set and ON UPDATE](../../databases/mysql/#column-character-set-and-on-update).

A NOT NULL constraint name is the one case where a target refuses instead of
reporting. The PostgreSQL family accepts the syntax on a server that stores no
such name and would lose it on the way in, so it fails the render rather than
carrying on; every other target drops the name, keeps the constraint, and
reports the loss. The name PostgreSQL 18 gives a `NOT NULL` nobody named,
`<table>_<column>_not_null`, is not refused, because a server that keeps names
gives the column the same one; see
[a NOT NULL name on PostgreSQL 17](../../databases/postgresql/#a-not-null-name-on-postgresql-17).

## Format HCL schema files

`ptah schema fmt` walks the paths it is given, or the current directory when it
is given none, and rewrites every `.hcl` file whose layout is not canonical. It
prints the files it changed:

```bash
ptah schema fmt .
```

Expected output includes:

```text
schema.hcl
```

Only files whose content changed are printed, so a run that changes nothing
prints nothing. The rewrite is HashiCorp HCL's own canonical layout —
indentation, alignment and spacing — and it changes no value the file declares.
`schema.hcl` becomes:

```hcl
schema "public" {}
table "customers" {
  schema = schema.public
  column "id" {
    type = int
  }
  column "email" {
    type = varchar(255)
    null = false
  }
}
```

The command stops at the first file it cannot parse. It prints the files it has
rewritten by then, and `--check` the files it has found, before the error.

Ptah writes each changed file beside its destination and replaces it only
after the write succeeds. It preserves the file mode and follows a symbolic
link to its target. The parent directory must be writable. A hard link to
the old file keeps the old contents.

If you name a linked directory, both modes walk it and print paths under
the name you gave. They skip links to subdirectories inside that tree.

## Gate a pipeline on formatting

`--check` rewrites nothing. It prints the files that are not canonically
formatted and refuses:

```bash
ptah schema fmt --check .
```

Expected output includes:

```text
schema.hcl
error: 1 file(s) are not canonically formatted; run `ptah schema fmt` to rewrite them
```

That run exits `2`, not `1`: an unformatted file is reported as a command
failure rather than as an expected negative result. A pipeline step that treats
any non-zero status as a failure needs no special handling; one that
distinguishes `1` from `2` has to know this.

## Failure modes

| Message on stderr | Cause | Exit |
| --- | --- | --- |
| `error: --dialect is required: validation is per target, and a declaration valid for one dialect can be invalid for another` | `schema validate` with no `--dialect`. | `2` |
| `error: schema fmt nosuch.hcl: stat nosuch.hcl: no such file or directory` | `schema fmt` given a path that does not exist. | `2` |
| `error: 1 file(s) are not canonically formatted; run \`ptah schema fmt\` to rewrite them` | `schema fmt --check` found files to rewrite. | `2` |

See [Exit codes](../../reference/exit-codes/) for the contract these follow.

## Limitations

- `ptah schema validate` checks structure, not renderability, unless
  `--no-skipped` is passed. Without it a declaration the renderer refuses for
  the same dialect validates cleanly: a `SERIAL` column validates against
  `clickhouse` and exits `0`, while `ptah schema render --dialect clickhouse`
  over the same source exits `2` with `clickhouse: SERIAL has no auto-increment
  equivalent`. Either pass the flag or render as well as validate before
  trusting a target.
- `--no-skipped` reports the declarations the render path names, the table
  options a target cannot carry, and the properties a target reads past on a
  column, an index or a whole object. This check cannot establish portability. Two targets that both keep every declaration can
  still store and compare the data differently.
- `ptah schema fmt` reads `.hcl` files only. A YAML, SQL or DBML schema file in
  the same directory is left alone and not reported, so a formatting gate over a
  mixed directory covers the HCL half of it.
- `ptah schema fmt` takes no `--config` and no `--env`. It works on paths, not
  on the schema sources a project configuration names.

## Exact reference

Run `ptah schema validate --help` and `ptah schema fmt --help` for the flag sets
with their environment variables.
[Native commands](../../reference/native-commands/) places both verbs in the
tree, and [Exit codes](../../reference/exit-codes/) carries a row for each.

## Next steps

- Ready to see the SQL the schema renders to?
  [Work with a schema source](../work-with-a-source/).
- Want the same check against a live database?
  [Compare and drift](../../direct/compare-and-drift/).
- Adding these to a pipeline? [Continuous integration](../../testing/ci/).
