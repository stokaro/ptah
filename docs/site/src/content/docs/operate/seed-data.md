---
title: Seed data
description: Apply one-off, environment-scoped SQL seed files with ptah seed and track them in schema_seeds.
type: how-to
audience:
  - "platform-engineer"
readerQuestion: "How do I apply one-off, environment-scoped SQL seed files with ptah seed and track them in schema_seeds?"
goal: "Apply a seed file once and confirm its tracked state."
sourceOfTruth:
  - "internal/cli/seed"
  - "migration/seeder"
generated: false
overlaps: []
disposition: keep
owns:
  - cli-ptah-seed
---

Use `ptah seed` to load one-off setup rows — development fixtures, demo
accounts, initial admin users — into an environment without putting them in
migration history. You need a built `ptah` binary, a reachable database, and a
directory of seed files.

`ptah seed` is the imperative data path: it runs each matching SQL file once
and records it in the `schema_seeds` table. For lookup tables whose exact
contents Ptah should converge on every migration, use
[declarative reference data](../../versioned/reference-data/) instead.

## Name the seed files

Seed files follow the `NNN_description.env.sql` convention inside a seeds
directory (default `./seeds`):

- `NNN` is a numeric version; files apply in version order.
- `env` selects the environment: `002_demo_users.dev.sql` applies only with
  `--env dev`, and `001_countries.all.sql` applies in every environment.
- Use lowercase `.sql`. A malformed seed name, including a suffix such as
  `.SQL` or `.Sql`, stops the run before Ptah applies any seed.

For a Kubernetes ConfigMap or Secret volume, pass the mount directory as
`--seeds-dir`. Ptah tracks each seed under its published path, so rotating
the volume with the same files leaves applied seeds recorded under the
same names.

Starting state for the steps below:

```text
seeds/
  001_countries.all.sql
  002_demo_users.dev.sql
app.db
```

```sql
-- seeds/001_countries.all.sql
INSERT INTO countries (code, name) VALUES ('US', 'United States');
INSERT INTO countries (code, name) VALUES ('DE', 'Germany');
```

```sql
-- seeds/002_demo_users.dev.sql
INSERT INTO users (email, display_name) VALUES ('dev@example.com', 'Dev User');
```

## Apply seeds to an environment

```bash
ptah seed --db-url "sqlite://app.db" --env dev
```

Expected output includes:

```text
=== SEED ===
Database: sqlite://app.db
Dialect: sqlite
Seeds directory: seeds
Environment: dev

Matching seeds: 2
Applied seeds: 2
Skipped seeds: 0
Seeds completed successfully.
```

Re-running the same command is a no-op, because both files are recorded in
`schema_seeds`:

```text
Matching seeds: 2
Applied seeds: 0
Skipped seeds: 2
Database seed data is already up to date.
```

Add `--verbose` to list which files were applied or skipped, and
`--seeds-dir <path>` when the directory is not `./seeds`.

If no file matches, the command warns and lists the available environments.
It exits successfully. If a later seed fails, the summary still reports the
applied and skipped counts. Use `--verbose` to identify those files.
SQL comments keep neighboring tokens separate, including arithmetic signs.

## Verify

Query the tracker table:

```bash
sqlite3 app.db "SELECT seed_path, env FROM schema_seeds ORDER BY seed_path;"
```

Expected output includes:

```text
001_countries.all.sql|dev
002_demo_users.dev.sql|dev
```

## The tracker table

`ptah seed` creates `schema_seeds` when at least one seed file matches the
environment and the table is absent, and leaves an existing table in place. It
holds the same columns on every engine: `seed_path`, `env`, `checksum` and
`applied_at`.

On MySQL and MariaDB, Ptah checks the ledger's `seed_path` collation before
applying any file. If the collation treats different selected or recorded paths
as equal, the run stops and lists the conflicting paths. Use distinct names or
a binary collation that preserves the existing ledger records.

The table is Ptah's own bookkeeping, as `schema_migrations` is: a schema read
leaves it out, so `schema apply` and `migrations generate` never plan its
removal, and a declaration does not manage a table of that name. A provider
that keeps a ledger of its own reports it as reserved storage under
`schema.reserved-seeds`, with the same effect.

ClickHouse, SQL Server, Oracle, Spanner and YDB do not take the statement the
other engines get, so each has its own:

- On ClickHouse the table is a `MergeTree` ordered by `seed_path`, with `String`
  columns and `applied_at` as `DateTime`. The key does not keep a second row out,
  so a forced run deletes the record of a file before it writes the new one.
- On SQL Server the statement is guarded with `IF OBJECT_ID(...) IS NULL`, and
  `applied_at` is `DATETIME2`. In T-SQL, `TIMESTAMP` is a row version the
  server fills in, not a point in time. The table sits beside the migration
  history, in the schema the URL's `schema` parameter names or else in `dbo`,
  so every account that seeds one database reads one ledger; see
  [SQL Server](../../databases/sqlserver/).
- On Oracle the table is created from a PL/SQL block that ignores `ORA-00955`
  (name already used). The same block runs on Oracle 21, which has no
  `IF NOT EXISTS`, and on Oracle 23. Ptah writes the name quoted, as it writes
  every table of its own, so Oracle stores it in lower case as
  `"schema_seeds"`. A table `SCHEMA_SEEDS` with the ledger's columns, which an
  unquoted name creates, stops the run before it applies anything while
  `"schema_seeds"` is absent: the error names
  `ALTER TABLE SCHEMA_SEEDS RENAME TO "schema_seeds"`, which keeps its records
  as the ledger. Dropping the table instead starts a new ledger and applies
  every seed again.
- On Spanner the [provider](../../extend/providers/spanner/) creates the
  table, with `checksum` as `TEXT` and `applied_at` as `TIMESTAMPTZ`: Spanner's
  PostgreSQL interface has neither `CHAR(64)`, which arrives as `bpchar`, nor
  `TIMESTAMP`. It runs a seed file and its record in one read-write
  transaction.
- On YDB the provider creates the table: the key is declared in a
  `PRIMARY KEY` clause of its own, every text column is `Utf8`, because YDB has
  no length-limited string, and `applied_at` is a `Timestamp`. The table sits
  at the database root, and a seed is recorded with `UPSERT` in the transaction
  the seed runs in.

On YDB the provider runs a seed file as one serializable transaction with the
row that records it, and runs it again when YDB aborts it for a conflicting
transaction. A seed file holding a schema statement, or a `BATCH UPDATE` or
`BATCH DELETE`, is refused before it runs, because YDB runs those only outside
a transaction.
[Rows, row writes and seeds](https://github.com/stokaro/ptah-ydb-plugin#rows-row-writes-and-seeds)
in the provider's documentation has the details.

## Protect production-like environments

`--env prod` and `--env production` are refused unless `--allow-prod` is set:

```text
error: refusing to seed protected environment "prod" without --allow-prod
```

The command exits with code 2 (see [Exit codes](../../reference/exit-codes/)).
Add protected names with repeatable `--protected-env` flags or a comma-separated
`PTAH_PROTECTED_ENV`. Both keep `prod` and `production` protected.
Use repeatable `--protected-table` flags, or a comma-separated
`PTAH_PROTECTED_TABLE`, to require `--allow-prod` whenever a named
table exists in the target, whatever the seed files write. An entry names the
table alone or qualified by the connection's schema, such as `public.accounts`,
and matches either spelling case-insensitively. A part may be quoted as SQL
quotes it, so `"public".accounts` and `public."accounts"` name the same table,
and a part whose name holds a dot is quoted: `"tenant.one".accounts`:

```text
error: error applying seeds: refusing to seed target database because protected tables exist: public.accounts; pass --allow-prod to override
```

The fence checks the tables of the connection's schema only. An entry
qualified by another schema could never match one, so it is refused before
any seed runs, and so is an entry of three parts. A quoted schema is compared
with the connection's exactly, so `"App2".accounts` beside a connection to
`app2` names another schema. To fence a table of another schema, seed a
connection to that schema:

```text
error: error applying seeds: refusing to seed target database: the protected table entry "app2.extra" names a schema other than "public", and the fence checks the tables of "public" alone; name the table without a schema, or qualified by "public"
```

## Edit an applied seed

`schema_seeds` records a SHA-256 checksum of each file's bytes alongside its
path, and the next run reads it. A seed file that changed after it was applied
is refused rather than reported as skipped:

```text
error: error applying seeds: seed 001_countries.all.sql changed after it was
applied: recorded checksum 85d0..., current 5bbc...; add a new seed file with
the change, or pass --force to re-apply this one
```

The command prints that on one line, and the two checksums are full SHA-256 hex
digests; both are wrapped and elided here.

Adding a new seed file is the normal answer, for the same reason it is with
migrations: the rows the old file wrote are already in the database, and the new
file says what changes about them. `--force` re-applies the edited file and
records its new checksum.

On PostgreSQL and MySQL, each seed file runs on its own session. Settings
such as `search_path` and `FOREIGN_KEY_CHECKS` stay local to that file.
The ledger stays in the schema where Ptah read it, even when a dump changes
the current schema. Qualify table names in a file that clears `search_path`.

Ptah manages the transaction for each transactional seed file. Leave out
statements such as `BEGIN` and `COMMIT`. On MySQL and MariaDB, schema statements
can commit earlier rows even when the file fails. With `--idempotent`, use
direct data statements. Ptah rejects files that could end the savepoint before
it runs their first statement.

ClickHouse has no transaction that undoes an `INSERT`. A seed file that fails
there keeps the rows its earlier statements wrote, and the file is not recorded.
The next run executes it again from its first statement. Delete those rows before
you run it again, or put one statement in each file.

## Re-run seeds

- `--force` re-runs seeds that are already recorded in `schema_seeds`, and is
  what gets past the checksum refusal above. Plain `INSERT` statements then hit
  duplicate-key errors on tables with primary or unique keys.
- `--idempotent` treats a duplicate-key conflict as already-applied data, using
  the driver error code or provider conflict report. It uses a per-file
  savepoint, so `--force --idempotent` re-runs cleanly over existing rows. The
  savepoint is spelled for the engine: SQL Server gets `SAVE TRANSACTION` and
  `ROLLBACK TRANSACTION`, Oracle gets `SAVEPOINT` and `ROLLBACK TO SAVEPOINT`,
  and neither has a statement that releases one. YDB has no savepoint, and a
  conflict ends the transaction it happens in, so there the whole file is rolled
  back and the seed is recorded in a transaction of its own; either way nothing
  of the file is applied. The flag is refused on ClickHouse, which has neither
  transactions nor savepoints.

## Limitations

- Seed files are plain SQL applied once per environment; there are no down
  files and no rollback command.
- Seeds are outside migration history: `ptah migrations hash`, `validate`, and
  the revision table do not cover them.

## Next steps

- Ptah should own a table's exact contents:
  [Reference data](../../versioned/reference-data/).
- Wiring seeds into a scripted environment setup:
  [Native commands](../../reference/native-commands/).
- A seed run failed: [Troubleshooting](../troubleshooting/).
