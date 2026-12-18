# GORM shared pool example

## What this example demonstrates

This program runs embedded Ptah migrations through the connection pool GORM
already opened, then queries the migrated table through GORM. Ptah borrows the
pool: closing its connection leaves the pool open, and a second run finds no
pending migration.

## Prerequisites

- The Go toolchain declared in the repository's `go.mod`.
- A Ptah checkout. The module replaces `ptah.run` with that checkout, so it
  builds against the code beside it.
- An empty PostgreSQL database. GORM's PostgreSQL driver opens its pool through
  pgx, the driver Ptah reads PostgreSQL with.

## Run

From this directory, with the address of the empty database:

```bash
DATABASE_URL='postgres://postgres:secret@localhost:5432/app?sslmode=disable' go run -mod=mod .
```

`-mod=mod` lets Go add a dependency the Ptah checkout gained since this
module's `go.mod` was written.

## Expected result

The command exits 0 and prints three lines to standard output:

```text
first run: 2 migrations applied
second run: 0 migrations applied
rows in notes, read through GORM: 1
```

The migrator's progress goes to standard error.

## Verify

List the tables the run created:

```bash
psql "$DATABASE_URL" -c '\dt'
```

The database holds `notes`, the table the migrations create, and
`schema_migrations` and `schema_migrations_log`, where Ptah records the applied
revisions and each run.

## Cleanup

Drop the three tables, or the database:

```bash
psql "$DATABASE_URL" -c 'DROP TABLE notes, schema_migrations, schema_migrations_log'
```

## Learn more

Read [Migrate through the application's pool](https://docs.ptah.run/edge/extend/application-pool/)
for what the pool must provide: the driver it is opened with, a selected
database, and the connections a run holds at once. [Migration directory](https://docs.ptah.run/edge/concepts/migration-directory/)
covers file naming and revision state.
