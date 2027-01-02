---
title: Import from another tool
description: Convert a golang-migrate, Goose, Flyway, Liquibase, or dbmate migration directory into Ptah's native format.
type: how-to
audience:
  - "database-engineer"
  - "ci-operator"
readerQuestion: "How do I convert a golang-migrate, Goose, Flyway, Liquibase, or dbmate migration directory into Ptah's native format?"
goal: "Convert and verify a third-party migration directory."
sourceOfTruth:
  - "internal/cli/migrations"
  - "migration"
generated: false
overlaps: []
disposition: keep
owns:
  - cli-ptah-migrations-import
---

Your project already has migration history in another tool, and you want Ptah
to own it from here — without hand-rewriting years of files. This page shows
how `ptah migrations import` converts that history, what the converted
directory looks like, and how to pick up the lifecycle afterward.

Prerequisites: a built `ptah` binary and the source tool's migration
directory. The example imports a golang-migrate directory; Goose, Flyway,
Liquibase, and dbmate work the same way.

## Starting state

Ptah pairs golang-migrate files by numeric version and keeps the name of
the up file. The down file can have another name. In this example the
second migration has no down file.

```text
db/migrations/
  000001_create_users.up.sql
  000001_create_users.down.sql
  000002_add_posts.up.sql
```

## Preview the conversion

`--dry-run` lists what would be written without writing it. It refuses an output
directory that the import would refuse:

```bash
ptah migrations import \
  --source-dir ./db/migrations \
  --migrations-dir ./migrations \
  --dry-run
```

Expected output includes:

```text
Dry run: would write 4 migration file(s) to ./migrations
  0000000001_create_users.up.sql
  0000000001_create_users.down.sql
  0000000002_add_posts.up.sql
  0000000002_add_posts.down.sql
```

## Plan before the import

`ptah migrations plan --replay` reads the directory of a project whose
`migration.format` is `golang-migrate` as it is, because a plan writes no file beside
the existing ones. It refuses a directory of Goose, Flyway, Liquibase or dbmate:
import it first, and pass the new directory with `--migrations-dir` and
`--dir-format ptah`.

## Run the import

```bash
ptah migrations import \
  --source-dir ./db/migrations \
  --migrations-dir ./migrations
```

Expected output includes:

```text
Wrote 4 migration file(s) to ./migrations
Wrote ./migrations/ptah.sum
  0000000001_create_users.up.sql
  0000000001_create_users.down.sql
  0000000002_add_posts.up.sql
  0000000002_add_posts.down.sql
```

Import converts the source files into Ptah's native
`NNNNNNNNNN_name.up.sql` / `.down.sql` layout, preserving version order, and
rewrites `ptah.sum` itself — validation passes immediately:

```bash
ptah migrations validate --migrations-dir ./migrations
```

```text
OK: migrations directory matches ptah.sum
```

An output directory that already has a `ptah.sum` must match it. If a migration
there changed after it was hashed, the import names the file and writes nothing,
because a new `ptah.sum` would hide the change.

A source migration with no rollback gets a placeholder down file, so the
directory satisfies [the down-file contract](../rollback/):

```text
-- No rollback was provided by the source migration.
```

The file holds no statements, so [`ptah migrations down` refuses
it](../rollback/#a-down-file-with-no-statements) until you write the rollback or
state that it has none. A Liquibase changeset that already says so, with
`--rollback empty`, `--rollback not required` or an empty `<rollback/>`, is written
with that statement instead:

```text
-- +ptah empty_rollback
-- The source migration states that it has no rollback.
```

## Supported source tools

The source tool is auto-detected from the directory layout; set `--from` to
assert it explicitly (`golang-migrate`, `goose`, `flyway`, `liquibase`,
`dbmate`).

| Tool | Notes |
| --- | --- |
| golang-migrate | `NNN_name.up.sql` / `.down.sql` pairs. A file's own `BEGIN` and `COMMIT` are copied as written; set `migration.runner: golang-migrate` in `ptah.yaml` so on PostgreSQL `migrations up`, `migrations down` and `migrations repair` run a file's as golang-migrate does and `migrations lint` does not report them as `transaction/explicit-transaction`. |
| Goose | Annotated single files (`-- +goose Up` / `-- +goose Down`); `-- +goose NO TRANSACTION` becomes `-- +ptah no_transaction` on both imported directions, and a variable in an `ENVSUB` section is refused. |
| Flyway | Including dotted versions, undo `U__` scripts, and repeatable `R__` scripts; `--repeatables` chooses what a repeatable becomes. A `${name}` placeholder is refused; `--flyway-no-placeholders` keeps the text for a project that sets `placeholderReplacement` to `false`. The script configuration of one migration, `V2__a.sql.conf`, is read for that file. |
| Liquibase | Formatted-SQL changelogs (`--changeset` / `--rollback`), and XML, YAML or JSON changesets that carry SQL. Typed changes such as `createTable` convert with `--dialect`; a changeset carrying a selector, or a change type Ptah does not convert, is refused by name. |
| dbmate | Annotated single files (`-- migrate:up` / `-- migrate:down`); a directive keeps its options out of the SQL, and `transaction:false` on one direction becomes `-- +ptah no_transaction` on that direction alone. |

This is native Ptah-format import, distinct from the Atlas-compatible
`migrate import` verb of the `ptah-compat` binary, which writes an Atlas-format directory with
`atlas.sum`.

### What a repeatable becomes

Flyway's `R__name.sql` re-runs whenever its body changes. `--repeatables`
chooses what the import writes for it:

- `--repeatables on-change` writes a Ptah
  [repeatable migration](../repeatable/), `R__<identity>.sql`, with the same body
  and no down file. `ptah migrations up` runs it after the versioned migrations
  and again whenever its content changes, which is the Flyway contract. The
  identity is the Flyway description with every character outside ASCII
  letters, digits, underscores and hyphens replaced by an underscore, so
  `R__report.v2.sql` becomes `R__report_v2.sql`; two descriptions that land on
  one identity are refused. Ptah runs repeatable migrations in byte order of
  their identities, which can differ from Flyway's order for descriptions that
  differ in punctuation or letter case. On an engine that does not run
  repeatable migrations (see [Repeatable migrations](../repeatable/)), `ptah
  migrations up` refuses the directory, so import with the default there.
- `--repeatables once`, the default, writes a one-time migration ordered after
  every versioned file, named `repeatable_<name>`. A directory imported this
  way keeps that meaning: importing again with `on-change` is a different
  directory, not an upgrade of the first.

#### A one-time import of a repeatable

Under `--repeatables once`, editing the file means something else. The converted file is checksummed
like every other migration: `ptah migrations validate` refuses the directory
once you edit it, and re-hashing only seals the files to each other. The
database separately recorded the checksum of what ran, so `ptah migrations up`
refuses with a checksum mismatch until the file is back, and the edited body
never runs.

The recovery has an order. Put the file back as it was first, because the
refusal precedes every migration in the directory, and then carry the change in
a new versioned migration. Re-importing the source directory is the other way
back, where that directory is still the source of truth. `ptah migrations
repair` is not the route — it edits recorded state, and nothing has gone wrong.
[Migrate from Flyway](../../migrate-from/flyway/) runs the whole sequence.

The Atlas-compatible `migrate import` verb of the `ptah-compat` binary gives a
converted repeatable the number after the last versioned migration, because an
Atlas directory takes each migration's version from the file name. It runs once,
like the default here.

## After the import

The converted directory is ordinary Ptah history; what comes next depends on
the database:

- **The database already has the schema** (it ran the source tool's
  migrations): record the history as applied without executing it —
  `ptah migrations baseline`, covered step by step in
  [Adopt an existing database](../../start/adopt-an-existing-database/).
- **A fresh database**: [apply the directory](../apply/) from version zero.

Either way, future changes follow the regular loop starting at
[Generate migrations](../generate/).

## Failure modes

**Import never overwrites.** Running it into a directory that already
contains a converted file fails (exit `2`) and writes nothing:

```text
error: refusing to overwrite existing migration file "0000000001_create_users.up.sql" in ./migrations
```

Point `--migrations-dir` at an empty directory, or remove the partial result
and rerun.

**A Liquibase changeset that cannot convert is rejected by name.** A typed
change such as `<createTable>` carries no SQL until a database is chosen, so it
converts only with `--dialect`, and the migration it becomes is written for
that dialect alone. `context`, `contexts`, `labels`, `dbms` and `preConditions`
decide at run time whether a changeset applies, and `runAlways` and
`runOnChange` make Liquibase run it again. A migration directory cannot express
either, so no flag converts them, `--dialect` included, and neither converts a
changeset attribute a migration has no form for, such as `failOnError="false"`.
The message names the changeset, the file and the construct.
[Migrate from Liquibase](../../migrate-from/liquibase/) works through both.

A changelog for SQL Server needs `--dialect sqlserver` even when it holds SQL
alone, if a change follows one that ends in a trigger or a procedure. Only `GO`
ends such a body, and the import writes it for the dialect that has it. Without
the flag the changeset is refused.

Some Liquibase constructs do convert, each leaving the history as Liquibase ran
it:

- `runInTransaction="false"` becomes a no-transaction migration.
- A changeset with `ignore="true"`, which Liquibase never runs, is left out and
  named on standard error, and so are the lines an `--ignoreLines` directive
  skips in formatted SQL.
- A formatted-SQL rollback becomes the down migration whether it is written as
  `--rollback` lines or as a `/* liquibase rollback` block, joined as Liquibase
  joins it. `--rollback empty` and `--rollback not required` become a down
  migration that runs nothing. A block whose lines Liquibase runs together into
  other SQL is refused by name.
- `dbms` converts once `--liquibase-dbms` names the database the history ran
  on, in Liquibase's spelling (`postgresql`, `mysql`). The import keeps the
  changesets and changes whose `dbms` selects it, and names the rest on
  standard error.

## Next steps

- Database already migrated by the old tool?
  [Adopt an existing database](../../start/adopt-an-existing-database/).
- Fresh database to bring up? [Apply migrations](../apply/).
- Long imported history slowing fresh setups? [Checkpoints](../checkpoints/).
