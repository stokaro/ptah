---
name: ptah-schema
description: "Change a database schema in a project that uses Ptah. Edit the desired schema (Go structs with //ptah: comments, or SQL, HCL, YAML or DBML schema files), then follow the project's direct apply, Ptah migration or Atlas migration workflow on a disposable database. Use it when a task adds, removes or changes tables, columns, indexes, constraints, views or other database objects, and the project has a ptah.yaml, //ptah: comments or a migration directory sealed by ptah.sum or atlas.sum."
---

# Change a schema with Ptah

Ptah turns a desired schema into the SQL that brings a database to it. Your
part is the desired schema. Ptah's part is the plan, the migration files and
the checks. Keep to that split:

- Change the desired schema, never a live database by hand.
- Do not write migration SQL that Ptah can plan. Write SQL by hand only for
  what no schema declares, such as a data backfill, and say so in your summary.
- Never edit a migration that a database has already applied. Add a new one.
- Run commands that change a database only against a database you were told is
  disposable. A shared, staging or production database is for a person to
  migrate.
- When Ptah refuses something, read the refusal and change the schema. Do not
  look for a flag that silences it.

## Find the project's inputs

Look for these before you change anything:

- `ptah.yaml` or `atlas.hcl` at the project root. An environment in it names a
  database URL and a migration directory, and `--env <name>` selects it.
- Go structs with `//ptah:` comments. Ptah reads them from the directories
  `--root-dir` names, the current directory by default. The comments sit on the
  struct and on its fields; an index comment belongs on a field.
- Schema files in SQL, HCL, YAML or DBML, passed with `--schema-file`.
- The migration directory the project selects, if any. Check its checksum file.
- The database engine. Commands that read no database need `--dialect`, for
  example `postgres`, `mysql`, `sqlite` or `clickhouse`.

If none of these exist, the project does not manage its schema with Ptah. Stop
and ask before you add it. When the person agrees and the database already has
tables, continue with the `ptah-adopt` skill. `ptah skill install` installs it.

## Choose the workflow before running commands

Edit the desired schema in the project's format. Use only the workflow that
matches the project and the selected environment.

- **`ptah.sum`**. Use the paired migration steps below. Each version has a
  `<version>_<name>.up.sql` and a `<version>_<name>.down.sql` file.
- **`atlas.sum`**. Skip the paired migration steps. Follow **Atlas migrations**
  below. Never generate Ptah pairs or write `ptah.sum` in this directory.
- **Project file without a migration directory**. Follow **Direct apply**
  below. Ask the person before starting a migration history.
- **Both checksum files, or a migration directory with neither**. Stop and
  ask which workflow and history to use before changing the directory.

## Paired Ptah migrations

The commands below run on a small example, and this skill's own tests run them
exactly as written: a desired schema in `schema.sql`, migrations in
`./migrations`, an application database `sqlite://app.db` and a scratch
database `sqlite://dev.db`. In a real project, use its schema sources in place
of `--schema-file schema.sql`, for example `--root-dir ./models` for Go
structs, its migration directory, and the database URLs the person gave you.

- `migrations plan` and `migrations generate` diff the desired schema against
  the database `--db-url` names. That database must hold every migration in the
  directory and nothing else. Run `migrations up` on it first. A database
  behind the directory puts other people's pending changes into your migration,
  and one ahead of it, or changed by hand, gives a wrong or empty one. With no
  such database, add `--replay --dev-url <url>` to `migrations generate`, and
  Ptah builds the current state from the directory instead.
- A `--dev-url` database is reset destructively. It is never the application
  database, and never one a person did not name as scratch.

The example starts with one table. Save this as `schema.sql`:

```sql
CREATE TABLE users (
    id    INTEGER PRIMARY KEY,
    email TEXT NOT NULL
);
```

In this empty example the person chose paired migrations. Generate the
first pair and seal the directory. Skip this setup in an existing project.

```console
ptah migrations generate --schema-file schema.sql --db-url sqlite://app.db --migrations-dir ./migrations --name create_users
```

Expected output includes, on standard output:

```text
Generated migration files for sqlite://app.db:
```

```console
ptah migrations hash --migrations-dir ./migrations
```

Expected output on standard output:

```text
Wrote ./migrations/ptah.sum
2 migration file(s) hashed
```

The example database then takes the first migration:

```console
ptah migrations up --db-url sqlite://app.db --migrations-dir ./migrations
```

Expected output includes, on standard output:

```text
✅ Migrations completed successfully!
```

## Make a change

### 1. Change the desired schema

Edit the schema source, and nothing else. Here the task is a name for each
user, so `schema.sql` now reads:

```sql
CREATE TABLE users (
    id    INTEGER PRIMARY KEY,
    email TEXT NOT NULL,
    name  TEXT
);
```

A new `NOT NULL` column on a table that holds rows needs a default, or the
plan is refused. Ptah says which column and why.

### 2. Validate it

Validation reads no database. It reports structural problems, such as a
foreign key to a missing column, and prints nothing when there are none:

```console
ptah schema validate --schema-file schema.sql --dialect sqlite
```

### 3. Preview the plan

`ptah migrations plan` prints the SQL the change needs and how risky each
statement is. It writes no file and changes no database:

```console
ptah migrations plan --schema-file schema.sql --db-url sqlite://app.db
```

Expected output includes, on standard output:

```text
Safety classification:
ALTER TABLE "users" ADD COLUMN "name" TEXT;
```

Read the safety classification. A statement that drops data or tightens a
constraint is something to tell the person about, not something to work
around.

### 4. Generate the migration and seal it

```console
ptah migrations generate --schema-file schema.sql --db-url sqlite://app.db --migrations-dir ./migrations --name add_user_name
```

Expected output includes, on standard output:

```text
Generated migration files for sqlite://app.db:
```

Read both new files. The up file must do what the plan showed, and the down
file must undo it. Seal the directory again. Both `ptah migrations lint` and
`ptah migrations up` refuse files that disagree with `ptah.sum`. A successful
`status` or `generate` does not verify that checksum.

```console
ptah migrations hash --migrations-dir ./migrations
```

Expected output includes, on standard output:

```text
4 migration file(s) hashed
```

### 5. Lint it

The linter replays the migrations on the scratch database, which it resets,
and reports risky statements. `--latest 1` lints the new migration only:

```console
ptah migrations lint --migrations-dir ./migrations --dev-url sqlite://dev.db --latest 1
```

Expected output on standard output:

```text
No lint findings.
```

On an error, stop before applying or generating anything else. A second
migration can hide the rejected pair from `--latest 1`. Follow **Recover
from a lint error** below. Include warnings in your summary.

### 6. Apply it to a disposable database, and check for drift

Only when the person told you the database is disposable:

```console
ptah migrations up --db-url sqlite://app.db --migrations-dir ./migrations
```

Expected output includes, on standard output:

```text
Pending migrations: 1
✅ Migrations completed successfully!
```

The database now matches the desired schema, and a drift check says so:

```console
ptah schema drift --schema-file schema.sql --db-url sqlite://app.db
```

Expected output on standard output:

```text
No schema drift detected.
```

### Recover from a lint error

Get the person's approval and remove only the version you generated.
If it is shared, applied anywhere, or its status is uncertain, stop and ask.
Never use `--force`. The database check covers only the database you name.

This example uses the disposable database from step 6. Suppose the proposed
schema in `rejected.sql` drops the name column.

```sql
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);
```

```console
ptah migrations generate --schema-file rejected.sql --db-url sqlite://app.db --migrations-dir ./migrations --name drop_name
```

```console
ptah migrations hash --migrations-dir ./migrations
```

Lint refuses the table rebuild with exit code 1.

```console exits=1
ptah migrations lint --migrations-dir ./migrations --dev-url sqlite://dev.db --latest 1
```

Set `version` to the numeric prefix of the rejected pair. In this example
there is one such pair. Check that the prefix matches the lint report.

In Bash, use the generated up file.

```bash
files=(migrations/*_drop_name.up.sql)
test "${#files[@]}" -eq 1
version=$(basename "${files[0]}" _drop_name.up.sql)
```

In PowerShell, read the same prefix.

```powershell
$files = @(Get-Item migrations/*_drop_name.up.sql)
if ($files.Count -ne 1) { throw "Expected one rejected pair" }
$version = $files[0].Name.Split('_')[0]
```

Remove that version. This rewrites `ptah.sum` and checks the applied state
on the disposable database.

```console
ptah migrations rm --version "$version" --migrations-dir ./migrations --db-url sqlite://app.db
```

```console
ptah migrations validate --migrations-dir ./migrations
```

Correct the desired schema and repeat steps 2 through 5. Generate only once.
Check that only the corrected pair is pending before step 6. If the correction
restores the current schema, as `schema.sql` does here, there is nothing to apply.

```console
ptah schema drift --schema-file schema.sql --db-url sqlite://app.db
```

Expected output on standard output:

```text
No schema drift detected.
```

## Direct apply

Save a plan for the disposable target. This example uses the desired
`schema.sql` from step 1 and a separate SQLite database.

```console
ptah schema plan --schema-file schema.sql --db-url sqlite://direct.db --output plan.json
```

Review the statements and their risks. Check the saved plan against the
same target without changing it.

```console
ptah schema apply --plan plan.json --db-url sqlite://direct.db --dry-run
```

After approval, run the same command without `--dry-run` and confirm.
If the target changed, stop and review a fresh plan.

## Atlas migrations

Select the project's `atlas.hcl` environment. Verify its desired source,
migration directory, disposable target and separate scratch database.
The scratch database is reset.

This isolated example uses `atlas.hcl`.

```hcl file
env "local" {
  url = "sqlite://atlas.db"
  dev = "sqlite://atlas-dev.db"
  src = "file://schema.sql"
  migration {
    dir = "file://atlas-migrations"
  }
}
```

Generate the change. Review the migration and the updated `atlas.sum`.

```console
ptah-compat migrate diff create_users --env local
```

If the diff generated one file, lint it. For multiple files, increase
`--latest` to cover them all. Stop on any error.

```console
ptah-compat migrate lint --env local --latest 1
```

Apply only reviewed migrations to the disposable target.

```console
ptah-compat migrate apply --env local
```

```console
ptah-compat migrate status --env local
```

Expected output includes, on standard output:

```text
Migration Status: OK
```

## When Ptah is connected as an MCP server

A client that started `ptah mcp` offers Ptah's tools directly. Use them in
place of the commands where they fit:

- `validate_schema` and `render_schema` check and render a declared schema with
  no database.
- `read_database` reads the schema a configured database holds, if the session
  allows it.
- `search_docs` answers a question from Ptah's own documentation. Prefer it to
  what you remember about Ptah's flags.
- `preview_patch` and `apply_patch` change a migration, schema or test file
  only after a preview, and only in the classes the session allows.

`describe_session` says what the session may do. A tool it denies is a decision
the person made; ask, do not work around it.

## Report back

End with what you changed in the desired schema, the files Ptah generated, the
plan's safety classification, every lint finding, and what you applied and
where. Name the steps you skipped and why.
