---
name: ptah-adopt
description: "Bring an existing database under Ptah. Find the engine and the tool that migrates it today, export the live schema to a file, prove with a drift check that the file describes the database, and record the current state as applied without running any SQL on it. Use it when a person wants to start using Ptah on a database that already has tables, or to move from Atlas, golang-migrate, Goose, Flyway, Liquibase or dbmate. For a schema change in a project that already uses Ptah, use ptah-schema."
---

# Bring an existing database under Ptah

The goal is a project in which Ptah plans every later change, and a database
that nobody touched on the way there. Adoption reads the database, writes files
in the repository, and adds one bookkeeping table. It never creates, alters or
drops an object of the application.

## Rules for the whole task

- Read a shared, staging or production database only after the person asked for
  it in this conversation. Ask for a read-only account.
- A person approves each command that changes a database. Show the exact
  command and name the database first. In this skill these commands are
  `migrations baseline` without `--dry-run`, and everything that runs on a
  scratch database.
- Keep credentials out of the conversation. Do not print, store or commit a
  database URL with a password. Ask the person to put it in an environment
  variable, such as `PTAH_DB_URL`, and leave `--db-url` out.
- `--dev-url` and `--shadow-db` name a database that Ptah empties. Use only one
  that the person named as disposable. It is never the database you adopt.
- Each step has a **Done when**. Do not start the next step before it holds.
- When Ptah refuses something, tell the person what it said. Do not add
  `--force`.

## 1. Find out what is there

Look in the repository before you ask:

- **The engine.** A database URL, a Compose file, an ORM configuration or a
  driver in the dependencies names it.
- **The tool that migrates the database today.** See the table.
- **Who applies changes.** A CI job, a deployment hook or a person. That job
  has to stop before Ptah takes over, or two tools change one database.

| Found in the repository | Tool | Continue with |
| --- | --- | --- |
| `ptah.yaml`, `ptah.sum` or `//ptah:` comments | Ptah | The `ptah-schema` skill |
| `atlas.hcl` or `atlas.sum` | Atlas | **Take over an Atlas project** |
| `<version>_<name>.up.sql` and `.down.sql` | golang-migrate | **Keep the history of another tool** |
| `-- +goose Up` in SQL files | Goose | **Keep the history of another tool** |
| `V1__name.sql` | Flyway | **Keep the history of another tool** |
| A changelog with `databaseChangeLog` or `--liquibase` | Liquibase | **Keep the history of another tool** |
| `-- migrate:up` in SQL files | dbmate | **Keep the history of another tool** |
| None of these, or an ORM that creates tables | None | Step 2 |

**Done when** you can name the engine, the tool and the person or job that
applies changes, and the person agreed that Ptah takes over.

## 2. Export the schema

The commands below run on a small example, and this skill's own tests run them
exactly as written. The database to adopt is `sqlite://app.db`, and the scratch
databases are `sqlite://empty.db` and `sqlite://shadow.db`. In a real project,
use the URLs the person gave you.

The example database comes from a script that nobody runs again. Save this as
`legacy.sql`:

```sql
CREATE TABLE customers (
    id   INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);

CREATE TABLE orders (
    id          INTEGER PRIMARY KEY,
    customer_id INTEGER NOT NULL REFERENCES customers (id),
    total       INTEGER NOT NULL
);
```

Only the example needs this command. It creates the database to adopt:

```console
ptah schema apply --db-url sqlite://app.db --schema-file legacy.sql --auto-approve
```

Ask the person which form the schema should have from now on: HCL, SQL or Go
structs. HCL describes the most objects, and this example uses it. The command
reads the database and changes nothing.

In Bash:

```bash
ptah schema inspect --db-url sqlite://app.db > schema.hcl
```

In PowerShell, whose redirection writes an encoding Ptah does not read:

```powershell
ptah schema inspect --db-url sqlite://app.db | Set-Content -Encoding ascii schema.hcl
```

For SQL, use `ptah db read`. For Go structs, use
`ptah introspect --output ./models --package models`.

Read the warnings on standard error. Each one names an object that the file
does not describe. Add it to the list for your report.

**Done when** `schema.hcl` is in the repository and every warning is on that
list.

## 3. Prove that the file describes the database

```console
ptah schema drift --schema-file schema.hcl --db-url sqlite://app.db
```

Expected output on standard output:

```text
No schema drift detected.
```

Any other result means that the file lacks something or says it differently.
Export again in another form, or leave the object out on purpose with
`--exclude`, after the person agreed. Never change the database to make this
check pass.

**Done when** the drift check finds nothing.

## 4. Write the first migration

A new environment has to get the whole schema from the migration directory. The
difference between an empty database and the file is that migration:

```console
ptah migrations generate --schema-file schema.hcl --db-url sqlite://empty.db --migrations-dir ./migrations --name init
```

Expected output includes, on standard output:

```text
Generated migration files for sqlite://empty.db:
```

Seal the directory:

```console
ptah migrations hash --migrations-dir ./migrations
```

Expected output on standard output:

```text
Wrote ./migrations/ptah.sum
2 migration file(s) hashed
```

**Done when** the directory holds one pair of files and `ptah.sum`.

## 5. Record the migration as applied

The database has these tables already, so the migration must never run there.
`migrations baseline` writes one row that says so. Preview it:

```console
ptah migrations baseline --db-url sqlite://app.db --migrations-dir ./migrations --dry-run
```

Expected output includes, on standard output:

```text
=== DRY RUN BASELINE ===
No metadata rows will be written.
```

Show the person the preview and the next command, and wait for an answer. With
`--shadow-db`, Ptah first runs the migration on the scratch database and
compares the result with the database you adopt. It writes the row only when
the two are equal.

```console
ptah migrations baseline --db-url sqlite://app.db --migrations-dir ./migrations --shadow-db sqlite://shadow.db
```

**Done when** the status shows one applied migration and none pending:

```console
ptah migrations status --db-url sqlite://app.db --migrations-dir ./migrations
```

Expected output includes, on standard output:

```text
Applied Migrations: 1
Pending Migrations: 0
```

Repeat this step for every database that has this schema. Ask before each one.
A database that differs fails the comparison. Stop there, and show the person
the difference.

## 6. Hand over

- Write a `ptah.yaml` with an environment for each database, and let it read the
  URL from a variable. Do not write a password into it.
- Remove the job that applied changes until now, in the same pull request.
- Add `ptah migrations lint` and `ptah schema drift` to CI.
- Install the `ptah-schema` skill for the next change.

**Done when** the drift check still finds nothing and the old job is gone:

```console
ptah schema drift --schema-file schema.hcl --db-url sqlite://app.db
```

Expected output on standard output:

```text
No schema drift detected.
```

## Take over an Atlas project

Nothing has to be exported. `ptah-compat` reads `atlas.hcl` and continues the
history that Atlas wrote. First ask the person whether they want to keep the
Atlas files and commands, or move to native Ptah.

To keep them, replace the `atlas` program with `ptah-compat` and compare the
output of `migrate status` before anything else.

To move, let Ptah say what stands in the way. This writes nothing, and
`--preflight` reads the history in the database:

```bash illustration
ptah project adopt --env production --check --preflight
```

It reports whether native Ptah may take over, and it names each refusal. Resolve
them with the person. Without `--check`, the command rewrites the project file.

**Done when** the report says that the project and its history are ready.

## Keep the history of another tool

`migrations import` converts the directory and keeps the versions. It detects
the tool. Preview the files first, and then run it without `--dry-run`:

```bash illustration
ptah migrations import --source-dir ./db/migrations --migrations-dir ./migrations --dry-run
```

It refuses a construct that it cannot carry, by name. Tell the person about it,
because half a history is worse than none.

The database has all of these migrations, so continue with step 2, skip step 4,
and baseline the imported directory in step 5. The shadow run proves that the
imported files build the database you adopt.

**Done when** the status shows every imported migration as applied.

## Report back

End with the engine, the tool you replaced, the files you added, and the result
of the drift check. Name each object that the schema file does not describe, and
each database that has no baseline yet. List the commands that changed a
database and who approved them.
