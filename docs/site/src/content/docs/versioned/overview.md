---
title: Versioned migrations
description: The migration lifecycle in Ptah - what a migration directory is, the core loop, and where each task lives.
type: landing
audience:
  - "database-engineer"
  - "ci-operator"
readerQuestion: "When should I use versioned migrations, and which task comes next?"
goal: "Choose the versioned workflow when appropriate and open the correct next task."
sourceOfTruth:
  - "internal/cli/migrations"
  - "migration"
generated: false
overlaps:
  - "/start/choose-a-workflow/"
  - "/concepts/migration-directory/"
disposition: keep
sourceMode: source-neutral
---

Use versioned migrations when a database change must be reviewed before it runs,
replayed across environments, and visible in deployment history. Each change
becomes an ordered pair of files that Ptah hashes, validates, applies, and
records in the database. The files are SQL, or, for an engine without SQL,
the format its provider declares; see
[the migration directory](../../concepts/migration-directory/).

You may write those files yourself or let Ptah derive them from a desired
schema. That choice changes only how the files originate; the review and
execution lifecycle is the same.

Treat migration files as code. They live in your repository, they are covered
by an integrity file, and they go through review before they reach a shared
database.

For an executable database provider, [select a trusted provider](../../extend/executable-providers/#run-versioned-migrations)
on each supported migration command.

## Where the files come from

Two ways, and the lifecycle after them is the same. Only the first step differs,
so a project that never describes a desired schema uses every verb below except
`plan` and `generate`.

### You write them

```bash
ptah migrations create add_orders --migrations-dir ./migrations
# write the SQL in the generated *.up.sql and *.down.sql
```

`create` scaffolds the pair and leaves their contents to you. Nothing here reads
a schema source, and nothing later asks for one.

Ptah-format SQL files keep literal text such as `{{ .Env }}`. Only
Atlas-format SQL migrations can render Go templates. The `.Env` value
comes from `--atlas-env` or, when omitted, the selected project
environment. The same choice applies when `migrations validate` replays
on a dev database, `migrations generate --replay` builds the starting
schema, `migrations checkpoint` writes a snapshot and `migrations test`
runs a case. In `ptah-compat`, `--env` selects the template branch.
Checksum verification alone reads the original file bytes.

### Ptah derives them from a desired schema

```bash
ptah migrations plan \
  --schema-file schema.sql \
  --db-url "$DATABASE_URL"

ptah migrations generate \
  --schema-file schema.sql \
  --db-url "$DATABASE_URL" \
  --migrations-dir ./migrations
```

`plan` previews the SQL for the difference between the desired schema and the
database. `generate` writes that difference as a pair of files. If the
plan contains only notes, such as a change that requires a manual
migration, `generate` prints the notes and reports that the schema is
not synced. It writes no files.

## The lifecycle both share

```bash
ptah migrations hash --migrations-dir ./migrations
ptah migrations validate --migrations-dir ./migrations

ptah migrations up \
  --db-url "$DATABASE_URL" \
  --migrations-dir ./migrations \
  --verify-sum
```

Seal the directory, check it against its own integrity file, and apply what is
pending. Each step is covered in depth on its own page:

| Task | Page |
| --- | --- |
| Write a migration by hand, or plan and write one from schema differences | [Generate migrations](../generate/) |
| Apply pending migrations and inspect state | [Apply migrations](../apply/) |
| Keep a view or a routine in one file that runs again when it changes | [Repeatable migrations](../repeatable/) |
| Roll back to an earlier version | [Roll back migrations](../rollback/) |
| Hash the directory, validate it, and assert preconditions | [Integrity and safety](../integrity-and-safety/) |
| Lint the SQL and gate destructive changes | [Lint and gate unsafe SQL](../lint/) |
| Edit, reorder, delete, or repair migrations | [Maintain migration history](../maintain-history/) |
| Adopt an existing golang-migrate, Goose, Flyway, or Liquibase directory | [Import from another tool](../import/) |
| Squash long history into a bootstrap snapshot | [Checkpoints](../checkpoints/) |
| Reconcile reference/lookup rows declaratively | [Reference data](../reference-data/) |

## The migration directory

A migration directory holds one `*.up.sql`/`*.down.sql` pair per version plus
the `ptah.sum` integrity file, and each target database records its applied
versions in a revision table (`schema_migrations` by default). Pending work
is the set of directory versions not yet in that table. A directory may also
hold [repeatable migrations](../repeatable/), `R__<identity>.sql`, which have
no version and run again when their content changes. The full model —
file layout, version ordering, integrity files, checkpoint markers, and the
native and Atlas directory formats — is on
[The migration directory](../../concepts/migration-directory/).

Atlas-compatible command paths for the same lifecycle live in the separate
`ptah-compat` drop-in binary:

```bash
ptah-compat migrate hash --dir file://migrations
ptah-compat migrate apply --url "$DATABASE_URL" --dir file://migrations
```

Use these commands in place of the native ones, not after them on the same
directory and database. `ptah migrations up` and `validate` refuse a directory
that holds both `ptah.sum` and `atlas.sum` until `--dir-format` names one, and
`ptah-compat migrate apply` refuses the database that native `up` migrated as
not clean.

## Next steps

- Producing your first migration files? [Generate migrations](../generate/).
- Starting from a database or migration history built outside Ptah?
  [Adopt an existing database](../../start/adopt-an-existing-database/).
- Still deciding between versioned files and direct applies?
  [Choose a workflow](../../start/choose-a-workflow/).
