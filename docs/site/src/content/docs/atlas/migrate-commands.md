---
title: Atlas migrate commands
description: Run Atlas-style migration workflows with ptah-compat migrate apply, down, status, diff, lint, and the directory-maintenance verbs.
type: reference
audience:
  - "atlas-migrator"
  - "evaluator"
readerQuestion: "What does each ptah-compat migrate verb accept, do, and return?"
goal: "Look up the behavior and runnable form of an Atlas-compatible migration verb."
sourceOfTruth:
  - "internal/cli/atlas"
  - "internal/atlascompatpolicy"
generated: false
overlaps: []
disposition: keep
---

You have an Atlas-format migration directory — or scripts that manage one with
`atlas migrate ...` — and want to run that workflow through Ptah. This page
covers the `ptah-compat migrate` verbs: what each one does, a worked example,
and the behavior details that differ from a first guess. Every invocation on
this page uses the separate `ptah-compat` drop-in binary; the install steps
plus the flag translation rules are on the
[Atlas compatibility overview](../overview/).

## Command behavior

| Atlas-compatible command | Ptah behavior |
| --- | --- |
| `ptah-compat migrate apply` | Atlas-format apply path equivalent to `ptah migrations up`; executes every Atlas OSS directory format and refuses an Atlas directory whose `atlas.sum` is missing or stale. |
| `ptah-compat migrate down` | Forwards to `ptah migrations down` with mapped Atlas flags, reads the directory in the Atlas layout `migrate apply` reads, and uses the Atlas revision-table layout by default; `--dev-url` verifies the rollback plan first. With no amount or version it reverts the last applied migration. Failed rollbacks retain Ptah's recoverable dirty state. |
| `ptah-compat migrate status` | Atlas-format migration status with Atlas revision-table metadata; refuses an Atlas directory whose `atlas.sum` is missing or stale. |
| `ptah-compat migrate hash` | Forwards to `ptah migrations hash`; writes `atlas.sum` by default. |
| `ptah-compat migrate validate` | Silently verifies `atlas.sum` on success; `--dev-url` replays migrations to validate SQL execution. |
| `ptah-compat migrate lint` | Forwards to `ptah migrations lint` with Atlas changeset selectors, dev-database replay, and Atlas report output. |
| `ptah-compat migrate new` | Creates an Atlas single-file skeleton migration; equivalent to `ptah migrations create`. |
| `ptah-compat migrate set [version]` | Moves Atlas revision history to the selected version without executing migration SQL; accepts the directory's non-numeric versions, such as `R`; refuses an Atlas directory whose `atlas.sum` is missing or stale. |
| `ptah-compat migrate diff` | Replays local migrations on `--dev-url`, diffs them against the desired state, and writes the selected layout with `atlas.sum` updated atomically. |
| `ptah-compat migrate import` | Imports local `file://` migration directories from Atlas-supported formats into a separate Atlas single-file directory. |
| `ptah-compat migrate checkpoint [tag]` | Forwards to `ptah migrations checkpoint`; writes a cumulative-schema checkpoint, Atlas single-file format by default or the ptah pair under `--dir-format ptah`. |
| `ptah-compat migrate test [paths]` | Runs YAML and Atlas `.test.hcl` cases from files or directories through `ptah migrations test`. |
| `ptah-compat migrate edit {name \| version}` | Forwards to `ptah migrations edit` and rewrites the directory checksum. |
| `ptah-compat migrate rebase {name \| version}...` | Forwards to `ptah migrations rebase`; moves the migrations in the order given. |
| `ptah-compat migrate rm {name \| version}` | Forwards to `ptah migrations rm` and rewrites the directory checksum. |
| `ptah-compat migrate ls` | Forwards to `ptah migrations ls`; lists the directory's migration files with `-s/--short` and `-l/--latest`, and refuses an Atlas directory whose `atlas.sum` is missing or stale. |
| `ptah-compat migrate show {name \| version}...` | Forwards to `ptah migrations show`; prints each named migration's SQL, and refuses an Atlas directory whose `atlas.sum` is missing or stale. |
| `ptah-compat migrate push` | Publishes the migration directory to its configured repository. Use `ptah migrations push` for a native OCI reference. |

Per-verb status detail — Atlas differences, waivers, and the inputs that fail
explicitly — is on [Atlas-compatible commands](../../reference/atlas-commands/).

### The `--dir` default

Almost every `migrate` verb registering `--dir` defaults it to
`file://migrations`, so `ptah-compat migrate apply --url "$DATABASE_URL"` run
from a project root reads `./migrations` with no flag at all. That is `apply`,
`diff`, `edit`, `hash`, `lint`, `ls`, `new`, `rebase`, `rm`, `set`, `show`,
`status`, `test` and `validate`, and it includes the eight verbs Atlas
documents the default on, with the same value
([#1241](https://github.com/stokaro/ptah/issues/1241)).

Two verbs are outside it, and the difference is worth knowing before a run:
`migrate checkpoint` reaches `./migrations` without the flag carrying a default,
and `migrate down` refuses a run with no directory at all —
`migrations directory is required` — because rolling back against a directory
nobody named is a destructive guess.

The default is a default, not a fallback. Every layer that names a directory
outranks it — `--dir`, `PTAH_DIR`, and `atlas.hcl` `migration.dir` — and a
`--dir` naming a directory that is not there fails rather than quietly reading
`./migrations`:

```bash
ptah-compat migrate apply --url "$DATABASE_URL" --dir file://migrtions
# Error: atlas migrate apply --dir: open migrations directory: openat migrtions: no such file or directory
```

The default also does not skip anything. A defaulted directory reaches the
`atlas.sum` gate exactly as an explicit one does, so an unhashed or drifted
`./migrations` is still refused with `Error: checksum file not found` or
`Error: checksum mismatch`.

The writing verbs create the directory they are pointed at, including missing
parents: `ptah-compat migrate new add_users --dir file://db/migrations` creates
`db` and `db/migrations`. A path component that already exists and is not a
directory is still refused, and nothing is written.

### Native environment variables

No `ptah-compat migrate` verb reads the native `PTAH_MIGRATIONS_DIR`,
`PTAH_SHADOW_DB` or `PTAH_MIGRATION_LOCK_TIMEOUT`. A directory comes from
`--dir`, `PTAH_DIR` or `atlas.hcl`, and a dev database from `--dev-url`,
`PTAH_DEV_URL` or `atlas.hcl`. A database comes from `--url`, `PTAH_URL` or
`atlas.hcl`, so `migrate down --env prod` rolls back the database `prod` names
while `PTAH_DB_URL` is exported for the native commands, as `migrate apply` and
`migrate status` do. `migrate edit`, `migrate rebase` and `migrate rm` register
no `--url`, so they read `PTAH_DB_URL` for their applied-version check.

## Worked example: an Atlas-format directory

Atlas-style migration files can include `migration.sql`, `down.sql`, the
default `checks.sql`, and ordered `checks/*.sql` sections inside txtar archives.
Ptah executes `migration.sql` on apply and `down.sql` on rollback, and enforces
every check file as a pre-migration gate. Each assertion must be a top-level
`SELECT` returning exactly one column and one row with a truthy scalar. All
assertions in a file must pass unless a file-level `-- atlas:assert oneof`
requires at least one; an empty `oneof` file fails closed.

Dialect-aware splitting preserves PostgreSQL escape strings and MySQL/MariaDB
semantic comments instead of rewriting assertion SQL. Checks use a dedicated
physical session that Ptah discards afterward. Transaction-capable drivers roll
back, while ClickHouse uses the disposable session directly because its driver
does not implement transactions.

For MySQL/MariaDB executable comments, Ptah validates the effective SQL and
evaluates version guards against the connected server. Numeric prefixes shorter
than five digits remain part of the executable SQL body. Hidden statement
delimiters and non-`SELECT` effective bodies fail closed before query execution.

A guard counts as live whenever it is less than or equal to the server's own
version number (`major*10000 + minor*100 + patch`), so `/*!80000 ... */` runs on
MySQL 8.0 and on every later release too. A large guard is not a way to keep SQL
inert: MySQL 26.7 encodes as `260700` and honors `/*!99999 ... */`. MariaDB
ignores the MySQL `50700`-`99999` band whatever its own version is, and treats
higher numbers as MariaDB versions.

A failure aborts before any body statement, matching Atlas's
enforcement point. Ptah refuses unknown sections. Put transaction modes and
timeouts inside `migration.sql` or `down.sql`. A directive between
`-- atlas:txtar` and the first section causes an error.

A SQL template uses its own named definitions first. When a migration refers
to a block defined in another file, exactly one file must supply it. If two
files define that block, Ptah reports both paths.

Create an Atlas-style migration:

```text
-- atlas:txtar

-- migration.sql --
CREATE TABLE users (
  id integer PRIMARY KEY,
  email text NOT NULL UNIQUE
);

-- down.sql --
DROP TABLE users;
```

Name the file with a migration version, for example:

```text
migrations/20260721120000_create_users.sql
```

Hash and validate the directory:

```bash
ptah-compat migrate hash --dir file://migrations
ptah-compat migrate validate --dir file://migrations
```

Successful `hash` and `validate` commands are silent. The hash command writes
`migrations/atlas.sum`; commit that file with the migration.

Apply it, then check status:

```bash
ptah-compat migrate apply \
  --url "$DATABASE_URL" \
  --dir file://migrations

ptah-compat migrate status \
  --url "$DATABASE_URL" \
  --dir file://migrations
```

Expected output includes:

```text
Migrating to version 20260721120000 (1 migrations in total):

  -- migrating version 20260721120000
    -> CREATE TABLE users (
         id integer PRIMARY KEY,
         email text NOT NULL UNIQUE
       );
  -- ok (8.420708ms)

  -------------------------
  -- 8.420708ms
  -- 1 migration
  -- 1 sql statement
```

`migrate apply` prints the report the Atlas community binary prints: each
migration with the statements it ran, then a summary. The durations change from
run to run. When the database refuses a statement, the report ends at that
statement with the database's answer under it, the summary counts the
migrations and statements that failed, and the error goes to standard error.
`--dry-run` prints the same report for the statements it would run, and a
database with nothing pending prints `No migration files to execute`.

```text
Migration Status: OK
  -- Current Version: 20260721120000
  -- Next Version:    Already at latest version
  -- Executed Files:  1
  -- Pending Files:   0
```

`migrate status` is the one compatibility verb whose output a pipeline parses
with a machine rather than reads, so it mirrors the Atlas report shape by
default — field names, sentinel strings and value encodings included. A deploy
gate written as `grep -q 'Migration Status: OK'` works unchanged, `-- Current
Version:` matches, and a database with nothing applied reports the sentence
`No migration applied yet` rather than `0`. Native
[`ptah migrations status`](../../versioned/apply/) keeps its own block: the two
surfaces are allowed to differ and only the compatibility one is a contract.

## Recovering from a migration body that failed part-way

When a transactional body fails and `Rollback` succeeds, `ptah-compat` removes
the zero-progress revision row. The next apply retries the whole file without
`--allow-dirty`, matching Atlas. Native `ptah migrations up` keeps its durable
failure record instead.

On MySQL and MariaDB a `file` rollback does not always reach zero progress: the
server may commit around DDL. `ptah-compat` does not guess the boundary from SQL
keywords. The Atlas revision row is an InnoDB witness updated on the same
physical transaction before and after each statement. An implicit server commit
makes the matching `applied` count and `partial_hashes` durable with the body;
an ordinary rollback removes both the user DML and its witness. A plain-DML body
that rolls back leaves no committed prefix and is retried whole. A witnessed
DDL/DML prefix stays dirty because retrying it would repeat committed SQL.

This recovery mode requires InnoDB for the Atlas revision table, the session's
default storage engine, and every existing base table in the selected database.
An explicit non-InnoDB `CREATE`, `ALTER`, or storage-engine setting is refused
before the migration runs. Resetting an engine setting to `DEFAULT` is refused
because its effective value can differ from the verified session default.
`CREATE TABLE ... LIKE` is also refused because the new table inherits an engine
that the session default does not prove.

On MySQL, the migration account must hold `TRIGGER` at database or global scope
so Ptah can see a complete trigger catalog. MariaDB exposes each trigger's
identity and target table without `TRIGGER`, so it does not require that
privilege for this catalog check. Ptah refuses MySQL `file` mode when it cannot
prove complete visibility.

Ptah reads a grant as the server applies it. A pattern such as ``GRANT ALL ON
`app%`.*`` covers `app`, a more specific row that leaves `TRIGGER` out hides the
pattern, and with `partial_revokes` on a name in a grant is literal. See
[what a grant proves](../../databases/mysql/#what-the-connecting-account-needs)
for the rules.

MySQL-family `file` bodies fail closed on SQL whose effects Ptah cannot tie to
the InnoDB witness:

- Transaction controls such as `BEGIN`, `COMMIT`, and `SET autocommit`.
- Durable server-state operations such as `SET GLOBAL`, `SET PERSIST`, `RESET`,
  and `CREATE`, `ALTER`, or `DROP DATABASE` or `SCHEMA`.
- Any `sql_mode` assignment, because changing grammar or quoting rules after
  preflight can make the server execute SQL that Ptah did not inspect.
- `SELECT` or `TABLE` with `INTO OUTFILE` or `INTO DUMPFILE`, which writes
  outside the InnoDB transaction.
- `USE`. The connection URL must name the database whose engines Ptah
  validates. A qualified reference to another database is allowed, and that
  database is inspected on the same terms as the connected one.
- Executable comments, nested or dynamic SQL, and table locks.
- Definitions of indirect database objects, references to existing views or
  trigger-bearing tables, and stored-routine calls.
- Custom migration functions, whose inner statements are opaque to Ptah.
- Statement interceptors, which can replace inspected SQL with another
  execution path.

Preflight also refuses a session that already enables parser-changing
`ANSI_QUOTES`, `MSSQL`, or `NO_BACKSLASH_ESCAPES` behavior, including through
the connection DSN or a server default.

Statement-level rejection errors identify the statement number and safety class
without echoing the SQL. Migration-function and interceptor refusals identify
the affected direction instead because their inner statements are opaque.

MySQL and MariaDB do not support `--tx-mode all`, along with every other target
that commits DDL as it runs; see
[what `--tx-mode all` cannot carry](../../versioned/apply/#what---tx-mode-all-cannot-carry).
Ordinary session settings
remain valid. Ptah runs the bodies of a run on one pinned session, discards it
when the run ends, and replays safe settings such as `SET SESSION time_zone`
from a verified committed prefix before an automatic retry.

Temporary tables are also allowed: their DDL does not make permanent InnoDB
work durable by itself, and discarding the session prevents temporary state
from leaking into a retry. If a later implicit commit makes a prefix containing
a temporary object durable, automatic resume refuses because that object cannot
be reconstructed safely.

A same-named temporary table cannot shadow the Atlas revision table: before
reading or writing revision metadata, Ptah refuses and discards a pinned
session that already contains that temporary table. It also rejects statements
that directly reference the metadata relation, including through a
schema-qualified name. A durable unknown-outcome witness blocks automatic retry
until the database is inspected and the revision is repaired.

The migration advisory lock serializes Ptah clients that use the same lock
name. It cannot freeze DDL from a client that ignores that lock. Do not run
out-of-band DDL from the safety preflight until the migration finishes.

When a statement committed under `--tx-mode none`, or its outcome is unknown,
`ptah-compat` preserves the revision row. `migrate status` reports that row as
a half-applied file, because `Current Version` counts it:

```text
Migration Status: PENDING
  -- Current Version: 20260721120100 (1 statements applied)
  -- Next Version:    20260721120100 (1 statements left)
  -- Executed Files:  2 (last one partially)
  -- Pending Files:   1

Last migration attempt had errors:
  -- SQL:   ALTER TABLE users ADD COLUMN email TEXT
  -- ERROR: failed to execute migration SQL: ...
```

Fix the migration, rerun `ptah-compat migrate hash`, and rerun the apply with
`--allow-dirty`. The retry reuses the dirty row instead of recording a second
one and skips the statements the earlier attempt committed — under
`--tx-mode none` above, statement 1 — only after proving that committed source
prefix is unchanged. Atlas-format rows use the cumulative `partial_hashes`
entry at `applied`. Editing the unapplied suffix is allowed, and a later retry
failure cannot lower `applied` below that committed prefix even when the
transaction mode changed. Atlas needs no flag here; `--allow-dirty` stays
required so a half-applied migration is never resumed by accident.

The dirty source file must still be present. If an exact Flyway identity remains
dirty after its file is removed, `--allow-dirty` refuses before pre-migration
checks, apply preflight, or another migration body and names that exact identity.
Restore the reviewed source file or repair the recorded history explicitly; a
different pending file cannot supply the missing body or committed-prefix
contract.

Automatic resume refuses and names metadata repair when
a run was interrupted mid-statement, the statement count changed, the committed
source prefix changed, or `partial_hashes` is malformed or disagrees with
`applied`. It also refuses negative `applied` or `total` values and
`applied > total`. A row without `partial_hashes` may resume only while the
stored full-file hash still matches. Rows of an older Atlas have none, and on
ClickHouse Ptah records none when the list is longer than 128 KiB, which is
about 2600 statements. Revision listing, status, and
version operations reject the same invalid counters instead of classifying an
equal negative pair as clean. Inspect the database and finish any missing SQL
before `ptah migrations repair --version <v> --force` records an incomplete up
migration applied.

## Rolling back

Roll back using the `down.sql` section. A bare `ptah-compat migrate down` reads
the Atlas revision rows `migrate apply` wrote and starts the rollback without
reading stdin:

```bash
ptah-compat migrate down \
  --url "$DATABASE_URL" \
  --dir file://migrations \
  --to-version 0
```

Expected output ends with:

```text
✅ Migration rollback completed successfully!
Database is now at version: 0
```

Review the URL, migration directory, and target before running the command.
The Atlas-compatible surface has no confirmation prompt and does not accept
the native `--confirm` flag. Native `ptah migrations down` keeps its prompt.

Ptah validates every selected down body before rollback starts. If one is
missing, the command leaves both the schema and Atlas revision rows unchanged.
Dry runs use the same dirty-state, checksum, checkpoint, and down-body
validation path as real rollbacks, while suppressing schema and revision writes.

If a rollback fails after execution starts, the Atlas-format revision row stays
dirty and records `Ptah/down` in `operator_version`. Resume through the native
repair command because the drop-in surface intentionally has no repair verb:

```bash
ptah migrations repair \
  --db-url "$DATABASE_URL" \
  --migrations-dir ./migrations \
  --dir-format atlas \
  --revision-format atlas \
  --version 2 \
  --resume-from 2
```

Use the failed version and next down-statement number reported by status. If
the compat command used `--revisions-schema`, pass that value as
`--migrations-schema` here. A refusal on this surface that names a
`ptah migrations repair` command also says that this surface has no repair
verb and that the `ptah` binary runs the repair. The command it names carries
`--revision-format atlas`, `--dir-format atlas` where the directory needs it,
and `--migrations-schema` with the schema the run was given on
`--revisions-schema` or as `revisions_schema` in `atlas.hcl`. So it runs as
printed with `PTAH_DB_URL` and `PTAH_MIGRATIONS_DIR` set. The repair of a
repeatable migration's row over an Atlas directory always carries
`--dir-format atlas`, so it tells a row whose file is still in the directory
from one no file carries.

`migrate down` refuses to roll back over a revision a failed run or rollback
left dirty, with or without `--format`, and prints the command that ends it
under the refusal. Where that is a retry, it names
`ptah-compat migrate apply --allow-dirty`. A repair, and a
`ptah migrations set --version <previous>` that moves the boundary back, run
with the `ptah` binary, as the hint says: this surface has no repair verb, and
its `migrate set` refuses version 0.

Add `--dev-url` to reset a disposable dev database, replay the migration
directory to the target's current version, and verify the rollback there before
the target is touched:

```bash
ptah-compat migrate down \
  --url "$DATABASE_URL" \
  --dev-url "$DEV_DATABASE_URL" \
  --dir file://migrations \
  --to-version 0
```

The dev database must select a different live database or catalog from
`--url`. Ptah rejects equivalent URL aliases first, then connects and verifies
the actual dialects and selected database/catalog names before resetting the
dev database. Equal live names fail closed across different endpoints.

Native `ptah migrations` commands read the same directory when `--dir-format
atlas` is passed; the native lifecycle is documented under
[Versioned migrations](../../versioned/overview/). If parsing fails, force
`--dir-format atlas` and inspect the migration file for section names: Ptah
recognizes `migration.sql` and `down.sql`, and other section names are not
executed.

## Apply a migration directory

`ptah-compat migrate apply` reads a local Atlas migration directory and records
runtime history in Atlas revision-table format by default. The optional
positional `amount` applies only the first N pending migrations. Use
`--baseline` to mark earlier migration files as applied without executing their
SQL bodies before applying the remaining pending migrations.

The amount is read as the pinned community binary reads it: a base-10
integer of at least `1` that fits in 64 bits, with an optional sign. `+1` and
`01` apply one migration. Anything else exits `1` before the database is
opened, with the binary's line: `0` and `-1` with
`Error: cannot apply '0' migration files`, and `x`, ` 1`, `1.5` or `0x1` with
`Error: invalid amount argument "x" (invalid syntax). Omit the argument or pass a valid integer instead`.
Pass a negative amount after `--`, as in `migrate apply -- -1`, or the flag
parser reads it as a flag.

`--baseline` names a file by the version its file name spells. A number also names
the one file whose version has that value, as it does for `--to-version` and
`migrate set`: both `000001` and `1` name `000001_a.up.sql`. Atlas takes the
spelling alone, and so does `PTAH_ATLAS_STRICT_COMPAT=1`.

An operand that names no file, or a number that two files have, exits `1` with the
binary's line, followed by the versions the directory holds:
`Error: baseline version "7" not found; the file names in the directory spell its versions, from "01" to "12"`.

The directory's integrity is checked before anything executes, matching
official Atlas:

- An Atlas directory whose `atlas.sum` does not verify is refused with
  `Error: checksum mismatch`.
- An Atlas directory that carries no `atlas.sum` at all is refused with
  `Error: checksum file not found`; run `ptah-compat migrate hash` once and
  commit the file. A directory holding no top-level `.sql` file is not a
  checksum error — it reports `No migration files to execute` and exits `0`,
  matching Atlas. The scan is top-level-only because the executed set is the set
  `atlas.sum` covers: a `.sql` file in a subdirectory, or a top-level `.SQL`, is
  not a migration on either tool
  ([#976](https://github.com/stokaro/ptah/issues/976)). Each such file is named
  on stderr as declined, which Atlas does not do — see
  [Integrity and safety](../../versioned/integrity-and-safety/).
- Directories read through `?format=` (goose, flyway, liquibase, dbmate,
  golang-migrate) are gated on the `atlas.sum` the **source** directory carries,
  verified before the source layout is parsed. The covered file set is the one
  Atlas uses for that layout, so a golang-migrate down file and a Flyway undo
  file are not covered, and a layout whose covered set is empty is not refused.
  Run `ptah-compat migrate hash --dir 'file://migrations?format=goose'` to write
  it. "Not covered" also means "not executed": for every layout the set apply
  runs is the set the verified checksum covers. A covered file whose name gives
  Ptah no version, such as `seed.sql` in a Goose directory, is
  [refused by name](#a-covered-file-with-no-version-in-its-name).

Both refusals exit `1` with output identical to `ptah-compat migrate validate`
on that directory, no migration runs, and the target database is never created.

Migrations that carry the `-- atlas:checkpoint` directive get
measured Atlas checkpoint semantics — a fresh database applies only the
latest checkpoint plus later migrations, and a database that already applied
pre-checkpoint history skips the checkpoint silently.

The directive may sit on any line of the comment block that starts on line 1,
as on Atlas CE. That binary ignores it when the SQL follows the block with no
blank line between them, and runs the file as an ordinary migration on top of
the history it replaces. `ptah-compat` reads the file as a checkpoint in that
shape too.

### A statement the database refuses

A statement the database answers with an error stops the run with exit `1` and
the pinned binary's one line:

```text
Error: sql/migrate: executing statement "INSERT INTO nosuch VALUES (1);" from version "2": SQL logic error: no such table: nosuch (1)
```

The statement is quoted as the file spells it, terminator included where the
file wrote one. It is quoted as Go quotes a string, so a statement that spans
lines stays on one line. A comment above the statement is left out and one
inside it is kept. A delimiter the file declared, such as `$$` after
`-- atlas:delimiter $$`, ends the statement and is not part of the quote. Under
`--format`, `.Error` is the same line, and the failed file's `.Error` holds the
statement as `.Stmt` and the database's answer as `.Text`. The failed file's
`.Applied` lists the statements it sent, the refused one last.

The answer is the driver's message. On SQLite, Ptah's driver writes
`SQL logic error: no such table: nosuch (1)` where the pinned binary's writes
`no such table: nosuch`. A statement interrupted by a lost connection or a
canceled run is reported in the same line, with the driver's error as the
answer. A failure that is not a statement sent to the database, such as a failed
commit, a pre-migration check or a statement the migrator refused before sending
it, keeps Ptah's own text. That text names the migration by the version its
directory holds, `1.5` for a Flyway `V1.5__b.sql`, and never by the numeric key
a converted directory runs under. Native `ptah migrations up` reports every
failure with Ptah's own context.

### Adopting a database that already has objects

`migrate apply` refuses to adopt a database that already holds objects no
migration recorded, matching Atlas. What counts as such an object depends on
what the URL pinned, and the two answers are different.

**A URL that pins a schema** — `?search_path=public` on PostgreSQL, or a
database on a MySQL URL — puts the run in schema scope. The refusal names a
table in that one schema:

```text
Error: sql/migrate: connected database is not clean: found table "legacy_stuff" in schema "public". baseline version or allow-dirty is required
```

On SQLite the same refusal reports a count instead of a name:
`found multiple tables: 2`. Views, sequences, and tables in other schemas are
not tables in the connected schema and do not trigger it, and neither does the
revision table itself. Under `PTAH_ATLAS_REPEATABLE_MIGRATIONS=1`, outside
strict mode, the record of repeatable migrations beside it,
`<revision table>_repeatable`, does not trigger it either. On any other run a
table of that name counts, as it does for the community binary, and so does a
table of that name without every column of the record, which is not the record
on any run.

**A plain PostgreSQL URL that pins no `search_path`** puts the run in realm
scope, where the whole database is under review and the operand is schemas
rather than tables. An empty extra schema is enough:

```text
Error: sql/migrate: connected database is not clean: found schema "extra". baseline version or allow-dirty is required
```

At that scope only two schemas are tolerated: an empty `public`, and the one
holding this run's revision table. Anything else — another schema, empty or
not, or a table in `public` — refuses, and the refusal names the first offender
by name. A `public` holding a table is reported as `found schema "public"`, not
as a table. A revisions schema holding more than the revision table, and that
record on a run that keeps it, reports a count:
`found 2 tables in schema "atlas_schema_revisions"`.

Only the `search_path` query parameter selects schema scope. A search path set
through libpq's `options=-c search_path=…` moves the session but leaves the run
at realm scope, which is what Atlas does.

On PostgreSQL, what an extension created is not counted at either scope, as in
Atlas. A database holding TimescaleDB's schemas, or PostGIS's `spatial_ref_sys`
in `public`, applies, and so does a user table inside a schema an extension
owns. A partition is not counted either; its parent is, in the schema the
parent lives in. The first table a schema-scope refusal names is the first
table that counts.

The check is an adoption gate, not a standing drift check. It runs only while
the revision table holds no rows, so it fires on the first apply against a
database somebody else's tooling owns and never again — a managed database that
later grows an unmanaged table applies its next migration normally. The refusal
also fires under `--dry-run` and on a directory with nothing pending, because
the question it answers is about the database rather than about the work.

Two flags opt in, and they cannot be combined:

- `--allow-dirty` applies every pending migration against the existing schema.
- `--baseline <version>` records history as starting at that version and applies
  only what comes after it.

Passing both exits `1` with
`Error: sql/migrate: baseline and allow-dirty are mutually exclusive` before
anything is recorded.

The gate is enforced on PostgreSQL, MySQL, MariaDB, and SQLite. Other dialects
are not gated, because the behavior to match has not been measured on them.
Native
[`ptah migrations up`](../../versioned/apply/) has no equivalent gate; see
[#1231](https://github.com/stokaro/ptah/issues/1231).

On MySQL and MariaDB, realm scope is a URL that names no database, which is the
whole server. There the gate counts databases, as Atlas does: every user
database, plus the database that holds the revision table, which Atlas creates
before it looks. One other database, even an empty one, reads
`found multiple schemas: 2`, and two read `3`. The bookkeeping database alone,
holding a table besides the revision table, reads `found multiple tables: 2`.
`migrate status`, `migrate apply` and `migrate set` read such a URL, and
`migrate down` refuses it. As a dev database it is a dev server; see
[A whole dev server](#a-whole-dev-server).

The revision table lands in the schema Atlas uses, `atlas_schema_revisions`,
whenever the URL names a PostgreSQL-family database and neither
`--revisions-schema` nor the project file says otherwise. That is what lets the
same database be handed between the two binaries: each reads the history the
other wrote, and reports `No migration files to execute` rather than treating
the database as never migrated.

`migrate apply`, `migrate status`, `migrate set` and `migrate down`, with or
without `--format`, read the history there. When that schema holds no revision
table and the connection's schema holds one, each refuses before it changes
anything, and creates no schema or table, rather than read an empty history:
the message names `--revisions-schema <schema>` to keep using the table where
it is. `migrate status` refuses too, rather than report no migration applied
over a migrated database.

`migrate status` and `migrate set` refuse under `PTAH_ATLAS_STRICT_COMPAT=1`
as well, which is stricter than the community binary. Measured over a history
in `public` and a URL that pins no `search_path`, its `migrate status` reports
the database as pending from version 1, and its `migrate set` writes a second
history into schema `atlas_schema_revisions`. Both answers tell the user to
start again at version 1 over a database that is already migrated.

The default is scoped to that family because the location is a per-dialect
fact. On MySQL a schema is a database, so the table stays in the one the
connection opened; SQLite has no schema to name at all. A MySQL or MariaDB URL
that names no database opened no database, so there the table lands in the
database `atlas_schema_revisions`, as Atlas puts it. A migration directory for a
whole server qualifies every name with its database, and a file that creates a
database runs with `-- atlas:txmode none`, because a `file` body refuses
`CREATE DATABASE`, as the list above says.

On MySQL and MariaDB the two binaries create the table with different column
types, and the community binary's `migrate apply` changes a table `ptah-compat`
created, even with no file to run: `description` becomes `varchar(255)` and
`type` becomes `bigint unsigned`. Each binary continues the history either way,
and resumes a file the other left partly applied under `--tx-mode none`. On
MariaDB the community binary finds the table only in the collation `utf8mb4_bin`,
in which both binaries create it, and stops with Error 1050 where the table has
another one.
`ptah-compat` needs `--allow-dirty` for that; see
[A dirty revision left by a non-transactional body](../retained-divergences/#a-dirty-revision-left-by-a-non-transactional-body).

```bash
ptah-compat migrate apply 2 \
  --url "$DATABASE_URL" \
  --dir file://migrations
```

`--tx-mode` takes `file` (the default), `all` or `none`, spelled exactly. Any
other value, an empty one included, is refused with Atlas's
`unknown tx-mode "<value>"` before the run connects. Atlas's own dry run
accepts such a value, and its real run refuses it only after creating the
revision table; Ptah refuses both, so a dry run cannot pass a run that fails.

Supported Atlas apply flags include `--dry-run`, `--tx-mode`, `--exec-order`,
`--allow-dirty`, `--baseline`, `--revisions-schema`, `--lock-timeout`,
`--to-version`, `--lock-name`, `--skip-lock`, and `--format`. The pinned
community binary registers every one of those except `--to-version`,
`--lock-name`, and `--skip-lock`, which are documented on the wider Atlas
distribution's `migrate apply` and adopted here under
[#951](https://github.com/stokaro/ptah/issues/951).

Use `--log` or `--format` to select the output template. Passing both is an
error. The hidden `--context` flag accepts Atlas deployment metadata. With
`--env`, Ptah validates its JSON before applying migrations.

`--format` executes a Go template against a Ptah apply result that mirrors
Atlas's public apply-template fields:
`Pending`, `Applied`, `Current`, `Target`, `Start`, `End`, `Driver`, `URL`, and
`Dir`; `{{ json . }}` emits the same result as JSON with database credentials
redacted. With `--env`, Ptah can read `env.url`, `migration`, and
`format.migrate.apply` from `atlas.hcl`. Dry-run plans read the stored Atlas
revision rows and include only migrations that a real apply would select. They
also run the same dirty-state, checksum, execution-order, and transaction-mode
validations as a real apply.

As on the pinned binary, the JSON leaves out a member that has no value:
`Current` for a database with nothing applied, `Target` for a run with nothing
to execute, `Version` for a Flyway repeatable, and an applied file's `Skipped`,
`Applied`, `Checks` and `Error` when it has none. A template reads `Current`,
`Target` and `Version` as empty strings there.

An out-of-order refusal writes no document, as on the pinned binary: stdout
stays empty and the error goes to stderr, exit `1`. A failure inside the run is
reported in the document's `Error`. That includes a file Ptah refuses before
sending its first statement, such as `VACUUM` inside a transaction, which the
pinned binary sends and reports with the database's answer; Ptah's document
carries the refusal and lists no statement for that file.

### Apply an inserted migration out of order

The default `--exec-order linear` refuses a pending migration that was added
out of order, with the pinned binary's line. In an Atlas-format directory that
is a file whose name sorts before an applied file's, or whose version string
sorts below the highest applied version, both compared byte for byte as the
pinned binary compares them: `10_b.sql` added after `1_a.sql` is refused, and
`3__x.sql` added after `20260101000000_ts.sql` applies, because `"3"` sorts
above `"20260101000000"`. A refusal of several files names each of them, as
`migration files 2_b.sql, 3_c.sql were added out of order`:

```text
Error: migration file 2_b.sql was added out of order. See: https://atlasgo.io/versioned/apply#non-linear-error
```

`--exec-order linear-skip` leaves the file pending and writes one warning per
skipped file on stderr, which the pinned binary does not:

```text
level=WARN msg="Skipping out-of-order migration" version=2 currentVersion=3
```

Use non-linear order when the insertion is intentional:

```bash
ptah-compat migrate apply \
  --url "$DATABASE_URL" \
  --dir file://migrations \
  --exec-order non-linear
```

`migrate status` reports the same files under `OutOfOrder`, leaves them out of
`Pending`, prints no `Next`, and carries the refusal in `Error`, as the pinned
binary does. It keeps listing the directory under `Available`, which the pinned
binary leaves out while a file is out of order.

An `atlas.sum` entry is a running hash over the files before it. Adding an
earlier migration changes later entries even when those later files are
byte-identical. Ptah verifies them against the chain projected from applied
migrations, excluding the pending insertion.

After the insertion succeeds, Ptah reconciles clean revision rows to the new
chain while it still holds the migration lock. It computes the full update set
first, then commits every affected row in one transaction where the driver
supports transactions. A failed row update leaves the whole set on the prior
chain, so the next apply can retry it. A dry run, execution failure, or process
stop before the revision is applied never rewrites later clean rows.

Equal non-zero application timestamps remain one candidate group. Ptah retries
only when exactly one prior applied-set projection explains every affected row
and each later row still matches the projection from its own application-time
group. Mixed old and new hashes, ambiguous groups, and edited files fail closed.

ClickHouse permits one synchronous checksum mutation. A reconciliation that
needs multiple row updates fails before the first mutation because the
configured driver has no multi-statement transaction.

An env `for_each` can select several database targets. `migrate apply` runs
them sequentially in stable expansion order and stops at the first failure.
Formatted output contains one document per attempted target with one newline
between adjacent documents. A structured execution failure stays in that
target's report; stderr remains empty and the process exits `1`.

`--to-version` bounds the run at a migration version: every pending migration up
to and including that version runs, and nothing above it does. A version the
directory does not carry is refused before any migration executes, and the bound
cannot be combined with the positional `amount`, because the two select
different prefixes and neither outranks the other. Under `--dry-run` the bound
narrows the reported plan the same way.

```bash
ptah-compat migrate apply \
  --url "$DATABASE_URL" \
  --dir file://migrations \
  --to-version 20240101000002
```

`--lock-name` replaces the name of the session advisory lock that serializes
migration runs (`ptah_migrate` by default). Two runs serialize only when they
name the same lock, so this is how a Ptah run coordinates with another tool on
the same database. A lock another process holds makes the run wait, bounded by
`--lock-timeout`: a duration, `10s` by default, where zero or a negative value
tries the lock once without waiting, as on Atlas. An elapsed timeout fails the
run before any migration executes. An empty value is refused rather than falling back to the default
name.

`--skip-lock` acquires no lock at all: no wait, no timeout, and no
serialization against another runner. The lock is taken before the pending set
is computed, so a run with nothing left to apply still waits on a held lock,
and exits `0` under `--skip-lock` in the same state. It cannot be combined with
`--lock-name`, because there is no lock to name. On dialects with no
advisory-lock semantics — SQLite, ClickHouse, and CockroachDB — an
explicit `--lock-name` prints a note on stderr naming the lock that was not
acquired.

For MySQL online DDL, `ptah-compat migrate apply` rejects a selected migration
that names an `atlas:executor` or requests a tool with `+ptah online_ddl_tool`.
It stops before running the first migration, even if the environment lists
no executor. Use the native `ptah migrations up` command with the Ptah
directive to run gh-ost or pt-online-schema-change.

Atlas migration files may override global `file` or `none` with a leading
header. A blank line after the header is accepted but not required:

```sql
-- atlas:txmode file
ALTER TABLE users ADD COLUMN email TEXT;
```

The header must sit in the unbroken run of line comments that begins on line 1,
each comment starting in column 1. Measured on Atlas CE `v1.3.0` with
`migrate apply --tx-mode all` over one-statement directories, `atlas:txmode
none` is honored on line 1 and on line 2 below another comment, and ignored
when a blank line precedes it, when it is indented, when a blank line separates
it from an earlier comment, and when it follows the statement. Ptah matches
every one of those, and adds the thing CE does not do: an ignored directive is
reported at `WARN` on stderr with its file, line and text, rather than dropped
in silence. Ptah's own `-- +ptah` directives answer to the same "before the
first executable statement" rule with a more forgiving acceptance inside it —
see [Apply](../../versioned/apply/).

`-- atlas:sensitive` above a statement keeps its values out of every report,
error and revision row. See [Hide the values of a
statement](../../versioned/apply/#hide-the-values-of-a-statement).

The accepted file values are `file` and `none`. File-level `all`, unknown
values, duplicate values, and any explicit file mode under global `all` fail
before the affected migration body or revision row changes. Validation follows
the selected plan: global `all` validates the complete selected batch first;
global `file` and `none` validate each file as execution reaches it. An amount
or baseline that excludes a malformed file does not validate that file.
On `ptah-compat`, these failures use Atlas's leaf diagnostic without Ptah's
internal `error applying migrations:` wrapper. The native command keeps its
`error running migrations:` context.

Inside a Ptah-supported txtar migration, `migration.sql` and `down.sql` carry
independent modes. Ptah rejects a transaction-mode header placed before
`-- atlas:txtar`; this safety check prevents the archive from being executed as
one plain SQL stream. Atlas CE instead ignores section-local modes and
can classify that malformed outer-header shape as plain SQL, so this contour is
an intentional safety difference rather than a parity claim.

A clean successful `ptah-compat migrate apply` writes nothing to stderr,
matching Atlas CE: there is no progress narration, in a dry run or otherwise,
so `--format` output survives the usual CI idiom of folding both streams
together.

```bash
ptah-compat migrate apply --url "$DATABASE_URL" --dir file://migrations \
  --dry-run --format '{{ json . }}' 2>&1 | jq
```

Three diagnostics still reach stderr, by design. A command that fails prints its
`Error: …` diagnostic there and exits `1`. A Warn-level runtime diagnostic that
exists on no other channel — such as function ordering or a dev database that
would not close — is still reported. An `atlas.hcl` name that Atlas CE accepts
without acting on also produces a location-aware warning that the construct has
no effect. Valid circular foreign keys are rendered in two phases and do not
produce a warning. None of these diagnostics appears on a clean run.

`ptah-compat migrate down` holds the same contract, with or without `--format`.
Without `--format` it forwards to the native `ptah migrations down`, which
starts its own run log; the Atlas surface pins that log to the same Warn
threshold the rest of this binary uses, so a successful dry run and a successful
rollback both leave stderr empty (stokaro/ptah#969).

The equivalent native command, `ptah migrations up --dry-run`, does narrate each
statement it would execute through its run log; that narration is selected by
the native `--log-level` and `--log-format` flags. The Atlas surface does not
model those flags, but a forwarded verb passes through any flag its native
target registers, so `ptah-compat migrate down --log-level info` is accepted and
restores the full narration. `PTAH_LOG_LEVEL` sets the level of `migrate down`
too, and `--log-level` wins over it. See [Apply migrations](../../versioned/apply/).

The apply path executes every Atlas OSS migration directory format selected by
`migration.format` or the directory URL `?format=` parameter: `atlas`,
`golang-migrate`, `goose`, `flyway`, `liquibase`, and `dbmate`. The native
`atlas` format is captured unchanged, preserving `atlas.sum` verification and
down migrations.

Every other format is captured first and then converted in memory to Atlas
single-file, up-only migrations, so apply executes only the source tool's
forward (up) SQL and never its down, rollback, undo, or metadata section. This
shares format parsers and up/down semantics with `ptah-compat migrate import`.
Both commands preserve blank lines inside quoted SQL text, including
double-quoted strings and strings with backslash-escaped quotes.
Conventional Liquibase import adds a persistence adapter that splits changesets
into numeric Atlas files; direct apply retains its numbered-file requirement and
source-file boundary.

A report still names each file as the source directory holds it: a
golang-migrate `2_b.up.sql` runs as `2_b.sql`, and the `--format` report's
`Pending` and `Applied` records and the out-of-order refusal name it
`2_b.up.sql`, as the binary does.

An explicit `?format=` query on the effective directory URL, from either
`migration.dir` or CLI `--dir`, overrides the `migration.format` project
default, matching Atlas; an empty query value selects the native `atlas`
format.

The local directory is opened through a rooted handle and captured twice before
the target database is opened. The command aborts when the captures differ or a
migration symlink escapes the root. Apply planning, execution, `atlas.sum`
verification, and `--format` output all use the resulting immutable filesystem
instead of reopening the path.

```bash
# Apply a Goose directory directly — no separate import step.
ptah-compat migrate apply --url "$DATABASE_URL" \
  --dir "file://migrations?format=goose"
```

#### Transactions in a golang-migrate directory

golang-migrate opens no transaction around a file; it sends the file as it is.
A golang-migrate directory is applied the same way, instead of with a
transaction of the migrator's around each file:

- A PostgreSQL file that opens and closes its own transaction runs as
  golang-migrate's default mode runs it, on one session, outside any
  transaction of the migrator's. Its revision row is written after the file's
  last statement.
- A PostgreSQL file of one statement runs without a transaction, unless the
  file asks for one with `-- atlas:txmode file`. golang-migrate sends such a
  file on its own, and PostgreSQL runs a statement sent on its own outside a
  transaction block, so `CREATE INDEX CONCURRENTLY`, `VACUUM`, or a `DO` block
  that commits inside applies there. On other engines only a statement the
  engine refuses inside a transaction leaves the per-file transaction.
- Every other file keeps the per-file transaction. A file that opens its own
  transaction is refused before any migration runs under `--tx-mode all`, and
  when it carries `-- atlas:txmode file`.

golang-migrate's default mode sends the file as one query, and PostgreSQL runs
its statements in an implicit transaction. Statements before a `BEGIN` join the
transaction it opens, `COMMIT` ends it, and the statements after the last
`COMMIT` run in one more transaction, committed at the end of the file. A
failure takes back everything not yet committed. Ptah sends the statements one
at a time, so it can record progress, and runs them in the same transactions.
Measured with golang-migrate v4.20.1 on PostgreSQL 15.19:

| file | golang-migrate leaves | Ptah leaves |
| --- | --- | --- |
| `CREATE TABLE a; BEGIN; CREATE TABLE b; COMMIT; CREATE TABLE c; INSERT INTO missing ...;` | `a`, `b` | `a`, `b` |
| `CREATE TABLE a; BEGIN; CREATE TABLE b; INSERT INTO missing ...; COMMIT;` | nothing | nothing |
| `CREATE TABLE a; BEGIN ISOLATION LEVEL SERIALIZABLE; CREATE TABLE b; COMMIT;` | nothing: `SET TRANSACTION ISOLATION LEVEL must be called before any query` | nothing, with the same error |

A `COMMIT` outside every block ends the transaction the statements before it
run in, as it does in golang-migrate's single query. This is how a file uses an
enum value it adds: `ALTER TYPE color ADD VALUE 'green'; COMMIT; CREATE TABLE
a (c color DEFAULT 'green');` applies with golang-migrate and with Ptah.

A `BEGIN` that follows statements of its transaction, or comes inside a block
the file opened, is not sent, because PostgreSQL would only warn that a
transaction is in progress. Its modes are applied with `SET TRANSACTION`, which
is what PostgreSQL does with the modes of such a `BEGIN`: an isolation level
after the transaction's first query is refused, as the third row shows, and one
after a `SET` applies. `SAVEPOINT`, `RELEASE` and `ROLLBACK TO` inside a block
run as written; a resumed apply starts after a committed transaction, so it
never needs a savepoint back.

Under `--tx-mode none`, and in a file that carries `-- atlas:txmode none`, the
file's own transactions run as written and each statement outside them commits
on its own, as golang-migrate's `x-multi-statement=true` mode runs the file. A
`COMMIT` outside every block then does nothing but warn.

Progress is recorded where a transaction commits. The revision row of a failed
file records the statements that stayed committed, four in the first row of
the table. A transaction the failure interrupted is rolled back on the session
first, and none of its statements count. What the next `migrate apply` does
depends on what committed:

- After a failure that left statements committed, it refuses the failed
  revision, as it does after any failure. With `--allow-dirty` it resumes
  after the committed statements, on a fresh session. It first replays the
  `SET` and `RESET` statements among them, those inside a committed
  transaction included, and skips `SET LOCAL`, `LOCK` and the file's own
  transaction control, which ended with their transaction. A `DO`, `SELECT`,
  `WITH` or `CALL` inside a committed transaction needs nothing replayed,
  unless its text can set session state that outlives a transaction
  (`set_config`, `SET`, `PREPARE`, `LISTEN`, a temporary object, a session
  advisory lock), which refuses the resume. A function or procedure such a
  statement calls is not read: session state it sets itself is not restored.
- A failure that left nothing of the file committed, such as one in its first
  transaction, removes the revision row instead, as a file that failed in the
  migrator's transaction does, and the next apply runs the file from its
  start.

golang-migrate marks the version dirty in both cases and refuses the next `up`
until `migrate force`, after which it runs the whole file again. Measured, the
first row's file then fails at `CREATE TABLE a`, which already exists.

A run killed while a commit was in flight leaves the outcome of that commit
unknown, and `--allow-dirty` refuses to resume. The refusal names the
statements the commit decides together, such as `statements 1 to 4 commit
together, and whether the COMMIT at statement 4 took effect is unknown`, and
the statements to run by hand in either case. Run them, then record the
migration applied with `ptah-compat migrate set <version>`. When nothing of the
file took effect, `ptah-compat migrate set <previous version>` removes its
revision instead, and the next apply runs the file from its start.

`migrate set <version>` settles a failed revision for `ptah-compat`: the next
apply goes on after it. Atlas CE keeps the counts of the failed attempt in the
row, as `ptah-compat` does, but its next apply resumes the revision at the
statement that failed.

The reading of a file's own transactions is the one the dev database replay
uses, so `migrate lint`, `migrate validate` and `migrate diff` read each file
the way apply runs it, where the replay admits the file: the replay refuses
`SET search_path` on every dev server, and `DO` and `CREATE FUNCTION` unless
the dev server is declared disposable; see
[Database URLs and dev databases](../../concepts/database-urls-and-dev-databases/).
`COMMIT AND NO CHAIN` is a plain `COMMIT`. These forms are refused before any
migration runs, naming the statement:

- `ROLLBACK` and `ABORT`, which golang-migrate applies: a file that takes its
  own work back cannot be recorded as a history of what it did;
- `SAVEPOINT`, `RELEASE` and `ROLLBACK TO` outside a block, which PostgreSQL
  refuses there, so golang-migrate fails at them too;
- `AND CHAIN` and the prepared-transaction statements;
- a block the file leaves open. golang-migrate's two drivers settle that file
  in opposite ways: measured, `postgres://` (lib/pq) rolls the block back and
  leaves the version dirty, while `pgx5://` commits it together with the
  version.

`ptah-compat migrate down` does not roll a golang-migrate directory back: it
refuses `?format=golang-migrate` and `format = golang-migrate`. Native
`ptah migrations down --runner golang-migrate` rolls a down file back the way
this section applies an up file; see
[Roll back migrations](../../versioned/rollback/#a-directory-written-for-golang-migrate).
With `PTAH_RUNNER=golang-migrate`, a directory in Atlas's layout whose down
files open their own transactions rolls back the same way. The variable
reaches the native rollback `migrate down` forwards to, and `migrate down
--format`, which rolls back without forwarding, reads it too. On both, the
`--dev-url` replay runs each down file the same way. `ptah-compat` takes no
`--runner` flag of its own, and a value that names no runner is refused before
the directory is read. `PTAH_ATLAS_STRICT_COMPAT=1` refuses `PTAH_RUNNER` on
every command, whatever its value, because the community binary has no runner
to select.

Atlas CE v1.3.0 wraps these files in a transaction of its
own, and a file with its own block nests in it. Measured on PostgreSQL 18: over
`BEGIN; CREATE TABLE t1 (id int); INSERT INTO t1 VALUES (1); COMMIT;` the
binary applies the block, records it, and then exits `1` with
`pq: unexpected transaction status idle`, because the file's `COMMIT` already
ended its transaction. It fails the lone `CREATE INDEX CONCURRENTLY` with
`cannot run inside a transaction block`. Ptah does not copy that defect; see
[A golang-migrate file that runs its own transaction](../retained-divergences/#a-golang-migrate-file-that-runs-its-own-transaction).
Directories in Atlas's, Goose's, dbmate's, Flyway's and Liquibase's layouts
keep the per-file transaction, which a file opts out of with its layout's own
marker.

#### Session state from one file to the next

`migrate apply` runs the files of one run on one database session, in every
directory layout and transaction mode, and discards the session when the run
ends. A setting a file leaves, such as `SET search_path`, holds for the files
after it in the same run, and so do a temporary table and a prepared
statement. Measured on PostgreSQL 18.6 with three files, `CREATE SCHEMA s1;`,
then `SET search_path = s1; CREATE TABLE t2 (id int);`, then
`CREATE TABLE t3 (id int);`:

| run | where `t3` lands |
| --- | --- |
| golang-migrate v4.20.1 `up`, through `postgres://` and `pgx5://` | `s1` |
| Atlas CE v1.3.0, golang-migrate and Atlas layouts, `--tx-mode` `file`, `none` and `all` | `s1` |
| `ptah-compat migrate apply`, the same layouts and modes | `s1` |
| `up 2` then `up`, or `migrate apply 2` then `migrate apply`, on each | `public` |

Nothing carries from one run to the next. A resumed apply starts on a new
session and restores only the session state of the resumed migration's
committed prefix, as described above, not what the files of an earlier run
set. The revision table is qualified with its schema, so a setting a file
leaves cannot move it. On SQLite the files run on the connection pool's
sessions instead, so that the run keeps what a caller attached to the pool.

`migrate lint`, `migrate validate` and `migrate diff` replay a directory on one
session as well, so a setting reaches the same files there; the replay refuses
`SET search_path` itself on every dev server.

Flyway versions are compared component-wise like Flyway itself (`V1.5` sorts
before `V2`, `V1.10` after `V1.9`). Ptah gives each file two deliberately
separate values:

- The exact Flyway token is the revision identity. Apply records `1.5`, `01`,
  `.foo`, `1R`, or another opaque token byte for byte; set addresses that token;
  `--baseline` and the extended `--to-version` address that same token; and
  status and lint print it. An ordinary version token ending in `R` remains
  versioned rather than inheriting native Atlas repeatable behavior.
- A numeric key governs execution order and linearity. Uniquely scored ordinary
  versions keep a stable key when another file is inserted. Equal-order tokens
  such as `1` and `01`, or two nonnumeric tokens in the same score band, use a
  walk-position tie slot; a surviving baseline also occupies its own lower band.

The ordering key uses a fixed-width `major.minor.patch` projection when the
token has that shape (minor and patch `0`–`99`) and also covers timestamp and
nonnumeric forms. It is an implementation detail, not a version an operator
must copy from output or a revision table.

Exact identity lets Atlas CE consume a history Ptah wrote. Reusing a history in
the other direction can still stop at Ptah's per-revision checksum validation:
CE and Ptah encode those checksums differently, so Ptah refuses rather than
silently adopting a body it cannot verify.

A same-token `V2` to `B2` transition has one extra ambiguity when both files
carry identical SQL. CE records both as ordinary applied rows and retains
neither source prefix; Ptah therefore refuses that CE row by name. A baseline
executed by Ptah carries an internal combined applied/baseline marker, still
displayed as `applied`, so its later runs are
provable without treating it as a `--baseline` history boundary. `migrate set`
adds the manual bit to that marker and displays `manually set`; Atlas CE can
still read the row, while Ptah retains enough information for a later apply.

A successful explicit `--baseline` that selects the surviving `B2` is different:
its pure baseline row carries a durable source-baseline marker and settles that
exact identity plus every migration below its boundary. Baselining `V2` before
introducing `B2` does not carry that marker, so the later ambiguous replacement
still fails closed instead of silently skipping the baseline body.

Persisted exact tokens remain visible after the Flyway source mapping no longer
owns them. This keeps CE's `V.foo` revision `.foo` readable after a baseline
squashes it or its source file is removed, without materializing a pending
migration. The exact retired token still participates in Flyway source-order
checks. Atlas's measured `.atlas_cloud_identifier` bookkeeping row remains
excluded. Status reports Current using CE's textual maximum over applied source
tokens while numeric high-water remains internal to execution.

`migrate set` answers a different question from status and linearity: whether a
retired row lies above the selected target in Flyway's numeric component order.
It therefore keeps retired `V9` history when setting `V10`, but removes retired
`V2` history when setting `V1`. When two source tokens need missing file-role or
walk-position context to break a tie, such as `01` versus `1` or `x` versus
`y`, Ptah refuses before changing revision metadata instead of guessing from
their byte order.

Ptah-written mapped rows carry `operator_version='Ptah/source-identity'`. The
marker does not change the exact version or Atlas-visible status; it proves that
a numeric revision value is a source token rather than an older Ptah ordering
key. If a retired numeric token collides with a current migration's historical
ordering-key candidate, apply refuses without repair SQL instead of rewriting
the valid history row.

That numeric order governs `atlas.sum` and execution, and it is **not** the
comparison that decides whether a migration was added out of order. Flyway
answers that on the version token as text, where `"10"` sorts below `"2"`, so a
project's tenth migration added beside an already-applied `V2__x.sql` is refused
rather than executed:

```text
Error: migration file V10__y.sql was added out of order. See: https://atlasgo.io/versioned/apply#non-linear-error
```

The refusal names the Flyway file, and the `linear-skip` warning names its
exact **source version**; neither exposes the internal numeric order key. `--exec-order=non-linear` runs the migration,
`--exec-order=linear-skip` leaves it pending, and a directory with no recorded
history is unaffected —
applying `V2__x.sql` and `V10__y.sql` together for the first time runs both, in
that order. A repeatable (`R__`) is version `""` to Atlas, which sorts below
every token, so one added to a database that already has history is refused by
the same rule. Once its empty revision is settled, editing and rehashing the
single repeatable remains a no-op, matching the pinned community binary.

Several inputs still fail before Ptah opens the target database rather than guess
at semantics: unknown formats; goose files whose directives are out of order;
dbmate files that dbmate refuses; a covered file with no version in its name;
golang-migrate and Goose versions that do not sort as numbers; and two source
files that resolve to the same identity. A single Flyway repeatable migration is converted and executed
with Atlas CE's exact empty revision identity; its reserved numeric slot is only
its ordering key. Two repeatables would share that empty identity, so Ptah
refuses them before mutation instead of reproducing Atlas CE's partial apply and
panic. See
[`stokaro/ptah#742`](https://github.com/stokaro/ptah/issues/742) and
[`stokaro/ptah#1098`](https://github.com/stokaro/ptah/issues/1098).

#### The history of a directory applied in place

`migrate apply`, `status` and `set` read a history that the Atlas community
binary recorded from the same directory, in every layout. That binary records the
hash of each file from the `atlas.sum` of the source directory. Ptah accepts that
hash and leaves the row as it is.

A row that Ptah writes holds the SHA-256 checksum of the up SQL, as the source
file writes it. A header or a semicolon that the conversion adds is not part of
the checksum.

Both commands refuse a file that changed after it ran, and print the statements
that accept the present files:

```text
Error: migration 1 checksum mismatch: stored c2de…03c1, current fa19…026f; the file is not the one that was applied. Restore that file, or, if the present one describes what ran, record its checksum and run the command again:
UPDATE "atlas_schema_revisions" SET hash = 'fa19…026f' WHERE version = '1';
```

Restore the file first. Run the statements only when the present file describes
what the database ran, for example after a change of a comment.

`migrate import` writes a new `atlas.sum`, so a history that the community binary
recorded from the source directory does not match the imported one. The statements
are the way to go on there too. A history that Ptah recorded goes on without them,
unless the import completes a statement: a Goose `StatementBegin` block whose text
ends in no semicolon gets one.

### Goose directive parsing

Goose directives accept any letter case. Spaces or tabs after the dashes are
optional. Separate the marker and the directive name with one or more spaces
or tabs. For example, `-- +goose Up`, `-- +goose up` and
`--+goose  Up` all open the up section. `ptah migrations import` reads a file by
the same rules.

A line that only resembles a directive, such as `-- +goose Frobnicate` or
`-- +goose Up extra`, stays in the migration body as a comment at the top of a
file. Below the `Up` or the first statement it is refused, because it may be a
mistyped `Down`. Inside a statement block it is literal SQL.

The whole-file `-- +goose NO TRANSACTION` line becomes Atlas transaction-mode
metadata in Ptah's converted view, so a direct `migrate apply` runs that source
migration outside a transaction. Ptah consumes the annotation as metadata even
inside `StatementBegin`; it does not leak into the SQL body.

A block between `StatementBegin` and `StatementEnd` is one statement. Where its
SQL ends in no semicolon, Ptah adds one, as Atlas does.

A goose file that contains **no** section directive at all is executed in full:
the whole file is the migration. Such a file has no rollback section that could
leak onto the apply path, so there is nothing to protect against. A file with a
**broken** directive set is a different thing and is still refused — `Down`
before any `Up`, a second `Up`, `StatementBegin` outside a section, an
unmatched `StatementEnd`, or any section directive inside a `StatementBegin`
block. See [`stokaro/ptah#981`](https://github.com/stokaro/ptah/issues/981).

The up section runs from the **start of the file** through the first `Down`, so
SQL written above the `Up` directive is executed rather than silently dropped.
An intentionally empty up section is recorded as an applied revision with zero
statements rather than being skipped.

### Deliberate divergences

The behaviors below differ from Atlas on purpose. In each of them matching
would mean reproducing a defect.

#### A Goose directive in another spelling

`-- +goose down` instead of `-- +goose Down`, or `--+goose Down` with no blank
after the dashes.

Atlas exits 0. The spelling is not recognized, so the line folds into the body as
a comment and the rollback SQL under it executes — the migration is created,
dropped, and recorded as successful. Where the `Up` has such a spelling and a
`Down` follows, Atlas refuses the file.

Goose runs both files, and so does Ptah.

An annotation Goose does not have, such as `-- +goose Dwon` or
`-- +goose Down extra`, has the same effect in Atlas when it stands inside the up
section. So has an indented `Down`, and one with the prefix `+Goose`. Ptah
refuses them there, with the line.

#### A misspelled dbmate directive

`-- migrate:down;`, `-- migrate:dwon` or `-- migrate: dwon` in a file with no
`-- migrate:down`.

Atlas exits 0 and runs the rollback under the line as part of the up migration.
dbmate refuses a file with no down section. Ptah refuses the file and names the
line. An up section with no such line runs: nothing in it is lost.

#### A second up section in a Goose file

Atlas exits 0 on a file with `Up`, `Down` and `Up` again, runs the first up
section and leaves out the second. Goose refuses the file, and so does Ptah.

#### A variable in a Goose `ENVSUB` section

Between `-- +goose ENVSUB ON` and `-- +goose ENVSUB OFF`, Goose replaces
`${NAME}` with a value from the environment. Atlas runs the reference as literal
text and exits 0. Ptah refuses the file, naming the line and the reference.

#### A dbmate directive Atlas does not read

Atlas reads `-- migrate:up` and `-- migrate:down` only in that exact form and
with nothing behind them. It exits 0 on every row below. Ptah splits a file where
dbmate splits it, and refuses a file dbmate refuses.

| Input | Atlas | Ptah |
| --- | --- | --- |
| `--migrate:down`, `-- migrate:down extra` | Runs the rollback at the end of the up migration. | Starts the down section, as dbmate does. |
| `-- migrate:up transaction:false` | Records the migration with 0 statements. | Runs the up section outside a transaction. |
| `-- MIGRATE:DOWN`, an indented directive | Runs the rollback at the end of the up migration. | Refuses the file, naming the line. |
| SQL above the first directive | Leaves the SQL out. | Refuses the file, naming the line. |
| A second pair of up and down sections | Leaves the pair out. | Runs both up sections, in file order. |

#### A dbmate file with no `-- migrate:up`

Atlas exits 0, records the revision with 0 of 0 statements and creates nothing,
so the migration is marked done and never runs. `migrate import` then writes a
zero-byte file over the authored SQL and hashes it into `atlas.sum`.

Ptah refuses, because nothing in the file would execute.

#### A Goose or dbmate file without its layout

A directory without `?format=` and without `migration.format` is read in the
Atlas layout, where `-- +goose Down` and `-- migrate:down` are comments.

Atlas exits 0, runs the rollback behind the migration and records the version.
With `CREATE TABLE IF NOT EXISTS`, the rollback drops a table that was there
before, with its rows.

Ptah refuses the directory on `migrate apply` and `migrate diff`, names the file
and says which layout to declare. The same holds for any other layout that is not
the one of the file. A file with the markers of another tool and nothing to roll
back is accepted, and so is a file with the markers in a block comment or a
string.

#### A covered file with no version in its name

For example `seed.sql` beside `1_init.sql` in a Goose directory, or `2.up.sql`
in a golang-migrate directory.

Atlas exits 0 and runs the file under the version `seed` or `2.up`. The source
tool does not run it: golang-migrate, dbmate and Goose read a version from the
digits at the start of the name, and golang-migrate needs an underscore behind
them.

Ptah refuses the directory on `migrate apply`, `status`, `lint` and `import`,
and names the file. A name that holds only the version, such as
`20240101120000.sql`, is a migration on both binaries in every layout except
golang-migrate.

#### A file the source tool runs and `atlas.sum` does not cover

`atlas.sum` covers a file by its name, and the source tool has its own rule for
names. Atlas leaves each file below out and exits 0. Ptah refuses the directory on
`migrate apply`, `status`, `lint` and `import`, and names the file. `migrate hash`
and `migrate validate` write and check the same `atlas.sum` as Atlas.

| File | What the source tool does |
| --- | --- |
| `2_b.up.pgsql`, `2_b.up.SQL` | golang-migrate runs it as version 2: it takes any extension. |
| `V2__b.SQL`, `R__views.SQL` | Flyway reads the extension in any letter case. |
| `beforeMigrate.sql`, `afterMigrate__log.sql` | Flyway runs the callback around the migrations. |
| `changelog.SQL` that starts with `--liquibase formatted sql` | Liquibase runs its changesets. |

Rename the file, or move it out of the directory. Put the SQL of a callback into a
migration.

#### A Flyway baseline beside versions of another width

On a new database Flyway starts from the highest baseline and runs the versions
above it. It compares versions as numbers. Atlas compares them as text, where `10`
sorts in front of `2`, so it leaves out a file that Flyway runs:

| Directory | Flyway runs | Atlas runs |
| --- | --- | --- |
| `B2__base.sql`, `V10__c.sql` | 2, 10 | 2 |
| `B6__a.sql`, `B11__b.sql` | 11 | 6 |

Ptah refuses such a directory on `migrate apply`, `status`, `lint` and `import`, and
names the file and the baseline. Give the versions the same number of digits, such
as `B02` and `V10`.

The opposite case runs as in Atlas: `V2__b.sql` beside `B10__base.sql` is in
`atlas.sum`, so it runs after the baseline. Flyway leaves it out, because the baseline
holds it. Move the versions that a baseline replaces out of the directory.

#### The script configuration of a Flyway migration

Flyway reads `V2__b.sql.conf` as the configuration of `V2__b.sql`. Atlas does not
read it, and runs the migration in a transaction. Ptah reads it on `migrate apply`
and `migrate import`:

| Key | Effect |
| --- | --- |
| `executeInTransaction=false` | The file runs outside a transaction. |
| `placeholderReplacement` | None: both binaries run a `${name}` as the text it is. |
| `shouldExecute` other than `true`, `encoding` other than `UTF-8`, an unknown key | The directory is refused, naming the file and the key. |

#### Versions that do not sort as numbers

For example `2_b.up.sql` beside `10_c.up.sql`, in a golang-migrate or Goose
directory that is applied in place.

golang-migrate and Goose run version 2 first. Atlas runs a directory in file-name
order, so it runs version 10 first on a new database, and exits 0.

Ptah refuses the directory on `migrate apply`, `status`, `lint` and `diff`, and
names both files. It does so with no migration pending too, so a pipeline over such
a directory stops until the names change. Give the versions the same number of
digits and run `migrate hash`, or convert the directory with
[`migrate import`](#versions-of-the-imported-files). On a database that already ran
the files, the next `migrate apply` then prints the `UPDATE` statements that respell
the versions its history holds. dbmate runs its files in file-name order itself, so
its directories are not affected.

#### An Atlas directory holding an R-suffixed migration

For example `1R_view.sql` or `R__view.sql`.

Both binaries execute it once, keyed on the version string the file name spells
(`1R`, `R`), and record that string in the revision table. Atlas sorts directory
entries by file name, so `1R_view.sql` runs *before* `1_users.sql`, while
`2_view.sql` runs after it, and `R__view.sql` runs after every numbered file.

The divergence is a directory with two `R__` files, which share the version `R`.
Atlas applies the first and then panics. Ptah refuses the directory before
anything runs. With `PTAH_ATLAS_REPEATABLE_MIGRATIONS` set, `ptah-compat` reads
`R__<identity>.sql` as a [repeatable migration](../../versioned/repeatable/)
instead, which runs again when its body changes.

#### An Atlas file whose version is not a number

For example `1.x.sql`, `v1_x.sql`, `x_y.sql` or `00_x.sql`.

Both binaries read the version as the text before the first underscore of the
name (`1.x`, `v1`, `x`, `00`), run and list the files in file-name order, and
record that text in the revision table. `migrate status` reports as current the
highest applied version as text, so `v1` is current beside `1`, and a `2_b.sql`
added after `v1_x.sql` ran is out of order. `migrate set` orders the versions as
text too, which is not always file-name order: `10` sorts between `1` and `2`,
so `migrate set 2` keeps `10_c.sql` applied and removes `v1_x.sql`.

A name with no underscore keeps its direction suffix in the version: Atlas
records `v1.up.sql` as `v1.up`, and runs `v2.down.sql` as a migration of its
own, version `v2.down`. Ptah reads them the same way.

The divergences are a name that starts with an underscore, such as `_x.sql`,
whose version is empty, and a name that starts with a dot, such as
`.draft_x.sql`, whose version `.draft` looks like a row the revision table keeps
for itself. Atlas runs both. Ptah refuses the directory before anything runs,
because no `--to-version`, `--baseline` or `migrate set` argument can name an
empty version, and because it reads every row whose version starts with a dot
as the table's own, so the file would run and stay pending. See
[A file whose Atlas version is empty](../retained-divergences/#a-file-whose-atlas-version-is-empty).

Native `ptah migrations up --dir-format atlas` runs such a file over the Atlas
revision table (`--revision-format atlas`). Native output names it by its
version, so `migrations status` prints `Current Version: v1`,
`migrations down --target v1` rolls back to it, and `migrations set`,
`migrations baseline` and `migrations repair` take `--version v1`. The repair
hint of a dirty revision names it the same way, and a structured log line
carries it under the `version` key, which holds a number for a numbered file.

In such a directory a number is a version like any other: `--version 00` names
`00_x.sql` and `--version -5` names `-5_x.sql`. A number no file carries, such
as `--target 3` or `--version 3` beside `1_a.sql`, `2_b.sql` and `v1_x.sql`, is
refused, and `0` names the empty history. The repair hint carries
`--revision-format atlas`, and `--dir-format atlas` where the default would read
other files, so the command it prints runs as printed.

Over the Ptah revision table, which records a number, the native commands refuse
the directory before anything runs or any row is written, `migrations set`
included. Ptah runs such a directory under each file's position in file-name
order, so a file added before another moves its position, and the row would
then name another file. The refusal names the file and points at `--revision-format atlas`. It
applies to the native defaults too (`--dir-format auto`,
`--revision-format ptah`) on a directory that holds an `atlas.sum`: the sum
makes it an Atlas directory, and the sum covers the file, so leaving the file
out would apply the rest and report success.

Ptah refuses only exact near-miss spellings of the four section directives.
Prose that merely begins with one (`-- +goose up to date`) and unrecognized
names (`-- +goose Frobnicate`) stay comments, as they do in Atlas.
The pinned community binary does not register `migrate apply --dir-format`, and
Ptah rejects it on `migrate apply` too; the directory format is selected there
by the `?format=` query on `--dir`, as
[Apply a migration directory](#apply-a-migration-directory) describes.

Selecting a report with `--format` or `PTAH_FORMAT` keeps the pre-down
command, database dump, webhook and statement timeout. With `--env`,
Ptah merges the matching `ptah.yaml` settings with the Atlas project.
A failed preflight action stops the rollback before any down migration
runs. Hook output goes to stderr so stdout contains only the report.
A dry run skips the configured actions.

The direct `migrate down --format` path uses the same snapshot for rollback
planning, optional `--dev-url` shadow verification, target execution, and the
rendered report. `migrate status`, `migrate lint`, and `migrate set` also capture
their local directory before database work and do not reopen it later.

## Generate a migration with migrate diff

`ptah-compat migrate diff` accepts a local `--dir` migration directory, a
directly connectable `--dev-url`, and one desired schema source through
`--to`. The source can be one or more local schema files, one directly
connectable database URL, one local Atlas migration directory, or one `env://`
reference into the evaluated `atlas.hcl` environment. With `--env`, Ptah can
read `env.schema.src`, `env.dev`, `migration.dir`, `format.migrate.diff`, and
supported `diff` policy from `atlas.hcl`.

Without `--format`, each statement is written on one line, as the pinned
community binary writes it:
`CREATE TABLE "t" ("id" integer NOT NULL, "a" text NULL, PRIMARY KEY ("id"));`.
`{{ sql . }}` and `{{ sql . "" }}` write the same file, in the atlas and the
golang-migrate directory formats alike, and so does `schema diff` without
`--format`. A change's `.Cmd` holds the statement in that form. A view, a
routine, a trigger or a declared row is a statement only Ptah plans, and it
keeps the lines Ptah renders it on, since some engines store its body as it
is written.

The `sql` template helper reads an indent argument as the community binary
does: as the unit a statement's inner lines are indented by, not as a prefix.
Statements and the comments above them start at the first column, and the
columns of a `CREATE TABLE` sit one indent in, so `{{ sql . "  " }}`, which an
`atlas.hcl` `format.migrate.diff` often names, writes files laid out like the
ones Atlas writes with it. Another indent, such as `"\t"`, replaces each
two-space level of Ptah's layout.

Indentation never moves a line that starts inside a quoted token. Line breaks
and whitespace inside string literals, quoted identifiers, and dollar-quoted
routine bodies stay as they are, so formatting does not change stored values.
The helper reads the statements by the quoting rules of the dev database's
engine: a bracketed name is quoted on SQL Server and SQLite.

Ptah snapshots the desired schema first, cleans the dev database, and replays
the migration directory into it. It compares the replayed state to the
snapshot, cleans the dev database again, and only then writes Atlas-style
`.sql` migration files plus `atlas.sum` when changes exist. The final cleanup
also runs after replay, introspection, comparison, or context-cancellation
failures.

The dev database is where the migration directory is replayed: the current
state of a history exists only as what its files build, so `migrate diff`
always needs one. The desired schema is not built there for the comparison. A schema file, or the
SQL that a `data "external_schema"` program writes, is read by Ptah's own
reader, which stores a long PostgreSQL name the way the server would; see
[SQL schema files](../../schema/sql/). The dev database is only asked how its
server spells the declaration's CHECK, default and index expressions, so the
two sides compare like with like. A desired schema given as a database URL is
read from that database.

On MySQL and MariaDB, a `CHECK` the generated file adds is written as the
server reports it, as the pinned binary writes it: ``CHECK (`qty` > 0)`` for a
declared `CHECK (qty > 0)`. When the comparison finds that the file adds a
`CHECK`, Ptah resets the dev database, creates each table the file adds one to,
with its columns and keys only, adds each such `CHECK` there and reads it back.
It then resets the dev database and replays the directory again to write the
file. The comparison does not change, and a directory that is synced, or a file
that adds no `CHECK`, takes one replay.

If the replayed state does not establish whether a declared object exists,
Ptah reports the missing evidence and exits with an error. It does not report
the schemas as synchronized or publish migration files or a checksum.

Use a disposable dev database: one that holds a table is refused before
anything is dropped, as the pinned binary refuses it, and so is one holding
anything else the reset would drop
([Compatibility differences](../retained-divergences/#a-dev-database-holding-an-object-the-reset-drops)). Ptah only reads a database
used as `--to`; it never cleans or mutates that database. Ptah rejects a desired database that
identifies the same host, port, and database as `--dev-url`, even when
credentials, connection options, scheme aliases, or an explicit default port
differ. After reading it, Ptah also asks both servers which database each
session selected and refuses before the dev database is cleaned when the
answers match, which catches a connection pooler serving one database under
two names.

Repeated `--schema` values filter both sides of the comparison and the
generated output. The filter keeps sequences in the selected schemas. An
unqualified table reference uses the default schema. Selecting `other`
does not move an index or grant from `public.t` to `other.t`.

The filters do not narrow the [dev database
realm](../../concepts/database-urls-and-dev-databases/) replayed and cleaned
by Ptah.

If `atlas.sum` already exists, Ptah validates it before replaying migrations
and fails on checksum drift instead of silently rehashing edited files. Ptah
holds the migration-directory lock while it captures and verifies one
immutable directory snapshot, replays that exact snapshot, and publishes the
result.

It also holds an exclusive dev-database lock from desired-schema resolution
through final cleanup. PostgreSQL, YugabyteDB, MySQL, MariaDB, and SQL Server
use session advisory locks. SQLite, ClickHouse, and CockroachDB use an
operating-system lock keyed by normalized database identity. The latter
coordinates Ptah processes on one host; cross-host ClickHouse and CockroachDB
replay is unsupported.

A dialect without a safe locking mechanism fails before Ptah cleans the dev
database. Generated migration files are staged before publication, and
`atlas.sum` is atomically replaced last as the batch commit marker. An
OS-backed lock prevents cooperating processes from planning against the same
directory concurrently and is released by the operating system if a process
exits unexpectedly.

The generated versions and checksum are derived from the captured snapshot.
Ptah rejects a migration added after that capture instead of publishing above
an unreplayed file. `atlas.sum` is updated only after every migration file of
the run was written. A failed write rolls the generation back immediately.

If the process exits between publishing the SQL files and publishing
`atlas.sum`, the durable publication journal remains next to the migration
directory. The next `migrate diff` recovers the batch under the directory
lock before checking the checksum. Recovery keeps a batch that the current
`atlas.sum` covers, including a batch hashed and extended by a later command.
If only part of the batch appears in the checksum, recovery stops without
deleting the files. If none appears, it removes only files the interrupted
batch owns.

```bash
ptah-compat migrate diff add_users \
  --dir file://migrations \
  --to file://schema.sql \
  --dev-url "sqlite://dev.db"
```

Expected output includes:

```text
Created migration file: .../migrations/20260721120001_add_users.sql
Updated migration checksum: .../migrations/atlas.sum
```

The name goes into the file name as you wrote it, without white space around it,
in every directory layout. When a plan takes several files, each file adds its
own suffix, such as `_concurrent_indexes`. Without a name, an Atlas-layout file
has the version alone, `20260721120001.sql`, and a file of another layout is
named `migration`. Some names are refused; see
[A migration name cannot contain a path separator](#a-migration-name-cannot-contain-a-path-separator).

Use a live database as the desired schema:

```bash
ptah-compat migrate diff mirror_schema \
  --dir file://migrations \
  --to "$DESIRED_DATABASE_URL" \
  --dev-url "$DEV_DATABASE_URL"
```

Use an evaluated project attribute as the desired schema:

```bash
ptah-compat migrate diff mirror_schema \
  --config file://atlas.hcl \
  --env local \
  --to env://url
```

`env://src` and `env://schema.src` resolve the selected environment's schema
sources. `env://url` and `env://dev` resolve database URLs, while
`env://migration.dir` resolves the configured migration directory, in the layout
its `migration.format` declares. When `--to` is omitted, `migrate diff` resolves the selected environment's
`schema.src` through the same typed path, including database-valued defaults.
In `src` or `schema.src`, `sqlite:file:C:/project/src.db` is a database
URL, as on `--to`. A plain path or a `file://` URL still names a
local schema source.
An `env://` reference must be the only `--to` value. Mixed source kinds,
multiple database or migration-directory sources, nested `env://` references,
dialect mismatches, and source/dev aliases fail before Ptah connects to the
dev database.

The selected environment's `exclude` patterns and `schema.mode` limits apply
to both sides of the authoring comparison. Every migration still replays in
full. An excluded table is outside this comparison, so verify its definition
with a separate live comparison when another workflow owns its changes.

`migrate diff` has no `--exclude` flag, as in Atlas; the environment's
`exclude` list is the Atlas spelling of the selection. In full compatibility
mode, `PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE` supplies the same selectors,
comma-separated, and replaces that list when it names at least one selector:

```bash
PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE='*[type=policy]' ptah-compat migrate diff add_orders \
  --dir file://migrations \
  --to file://schema.sql \
  --dev-url "$DEV_DATABASE_URL"
```

Strict mode refuses the variable; the `exclude` list works in both profiles.

`PTAH_ATLAS_MIGRATE_DIFF_INCLUDE` is the positive selection, with the meaning
`schema apply --include` gives it: the migration keeps only the objects it
selects on both sides, so it neither creates nor drops anything else. Use it
when the migration history created objects that another workflow owns and the
desired schema does not declare. A selected table carries its indexes,
constraints, triggers and policies; to leave one of them alone too, exclude it,
because the exclusion applies first:

```bash
PTAH_ATLAS_MIGRATE_DIFF_INCLUDE='public.tasks,public.tasks_v' \
PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE='public.tasks.tasks_user[type=policy]' \
ptah-compat migrate diff add_tasks_view \
  --dir file://migrations \
  --to file://schema.sql \
  --dev-url "$DEV_DATABASE_URL"
```

Selectors that select nothing on either side are refused, because an empty
comparison would write nothing and read as synced. The selected env's
[`include`](../project-config/#envinclude) list is the default, and a variable
that names a selector replaces it. Strict mode refuses both.

The dev URL decides how a selector is counted, as the URL does on `schema
apply`. A PostgreSQL dev URL without `search_path` describes the whole realm,
so `public.notes.search_vector` names the `search_vector` column of
`public.notes`. A dev URL with `search_path=public` fills the schema slot, so
the same column is `notes.search_vector` and the three-part spelling is
refused. One selector list therefore serves `migrate diff` and `schema apply`
when both commands get URLs of the same kind.

Use an Atlas migration directory as the desired state:

```bash
ptah-compat migrate diff import_history \
  --dir file://migrations \
  --to file://desired-migrations \
  --dev-url "$DEV_DATABASE_URL"
```

The desired directory is checksummed and replayed on the dev database to
capture a schema snapshot. Ptah cleans the dev database before it evaluates
the output directory. A source loading failure therefore does not create the
output migration directory, and a successful source replay does not leave its
objects behind.

Atlas OSS registers `migrate diff --dry-run` as a hidden flag. Ptah accepts the
same hidden flag and prints the generated SQL instead of writing a migration
file or updating `atlas.sum`:

```bash
ptah-compat migrate diff add_users \
  --dir file://migrations \
  --to file://schema.sql \
  --dev-url "sqlite://dev.db" \
  --dry-run
```

A dry run needs no write access. A `--dir` that does not exist is read as an
empty history, and the directory stays missing. A `--dir` that is a symbolic link
to nothing is refused, as a writing run refuses it. The run waits for the
migration-directory lock as a writing run does. Where it may not create the lock
file it goes on without the lock, and refuses a directory that changes while it
plans.

In the full compatibility profile, combine `--dry-run` with
`--format '{{ json . }}'` to receive the planned migration files and directory.
The report has a `Files` array whose entries contain `Name` and `Content`, plus
a `Dir` field. Directory contents and `atlas.sum` change only on a publishing
run. The default call to Atlas's Go client `atlasexec.MigrateDiff` reads the
text preview as synced, so pass `Format: "{{ json . }}"` to that call.

Use `--lock-timeout` to bound waiting for both the migration-directory lock and
the exclusive dev-database lock. It defaults to `10s`, and zero or a negative
value tries each lock once without waiting, as on Atlas. The migration-directory
lock is a file beside the directory, such as `.migrations.ptah-migrate-diff.lock`
next to `migrations/`, and the run removes it when it releases the lock. The default migration-file format is
Atlas's `{{ sql . }}`, one line per statement. Use `--format` to render the generated migration
SQL through Atlas-style Go templates with `sql` and `.MarshalSQL`, for example
to indent the columns of a `CREATE TABLE` with a tab:

```bash
ptah-compat migrate diff add_users \
  --dir file://migrations \
  --to file://schema.sql \
  --dev-url "sqlite://dev.db" \
  --format '{{ sql . "\t" }}'
```

With `--edit`, the generated migration files open in `$VISUAL` or `$EDITOR`
before `atlas.sum` is finalized, so hand-tuned SQL still validates; `--edit`
cannot be combined with the hidden `--dry-run` flag because dry runs write no
migration file to edit.

The dev URL decides whether a migration names schemas. A URL that names one
schema, such as `postgres://…/dev?search_path=public`, one MySQL database, or an
SQLite file, limits the run to that schema, and the files leave its name out. The
same files then run in any schema: `migrate apply` creates the objects in the one
its `--url` names. A `--url` that names none runs them in the default schema of
the session, so files planned with `?search_path=app` need a target URL with that
parameter to reach `app`. This holds for every source, also for an HCL file, which has to
name a schema, and for SQL that says `CREATE TABLE public.items`. On a URL that
covers a whole PostgreSQL database, every name includes its schema.

```bash
ptah-compat migrate diff add_items \
  --dir file://migrations \
  --to file://schema.hcl \
  --dev-url "postgres://user:pass@localhost:5432/dev?search_path=public"
# generates: CREATE TABLE "items" (...)
```

A statement about the schema itself, such as its comment or a grant on it, keeps
the name, and so does SQL text that you wrote, such as the body of a view. A type
that has the name of a built-in type, such as an enum `money`, keeps its schema
too, because without one the name means the built-in type.

On MySQL, MariaDB, and SQLite the source can call that schema by another name than
the dev database has, as the HCL block `schema "app"` does with a dev database
`dev`. The files leave out this name when every object of the source is in the
schema. SQL that also creates objects elsewhere names two databases, and the files
keep the name: `CREATE TABLE audit.log` beside `CREATE TABLE orders` gives
`` `audit`.`log` `` and `` `orders` ``. A selector of `exclude`, `include`, or
`--schema` can use either name of the schema, so `app.users` and `dev.users` are
the same table.

`--qualifier` matches Atlas's single-schema semantics: every object named by
the generated statements is prefixed with the custom schema qualifier, so the
file can be applied to a schema other than the one it was planned against:

```bash
ptah-compat migrate diff add_items \
  --dir file://migrations \
  --to file://schema.sql \
  --dev-url "postgres://user:pass@localhost:5432/dev" \
  --qualifier tenant
# generates: CREATE TABLE "tenant"."items" (...)
```

The qualifier is supported on PostgreSQL, CockroachDB, YugabyteDB, MySQL, and MariaDB dev
databases and applies to tables, columns' foreign-key references, table-level
constraints, indexes, and drops. Invalid values (control characters, `.`,
quotes), unsupported dialects, plans spanning several schemas, and statement
kinds Ptah cannot re-qualify yet (for example enum types) fail explicitly
before any migration file or checksum is written. As with Atlas, replaying a
directory that contains qualified migrations requires the qualifier schema to
exist on the dev database.

`--schema` accepts repeated or comma-separated schema names and narrows the
replayed dev database state plus the resolved desired state before the diff is
planned. With `diff.concurrent_index.create = true` in the selected
`atlas.hcl` env, newly added indexes are planned as PostgreSQL `CREATE INDEX
CONCURRENTLY` statements.

Files carrying such statements start with the Atlas `-- atlas:txmode none`
file directive, which both Atlas and Ptah honor by executing the file outside
a transaction.

Because those statements must not silently strip transaction safety from
ordinary DDL, a mixed plan is split the same way Ptah's native generator
splits it: a `<name>_transactional` file with the transactional statements
followed by a `<name>_concurrent_indexes` file tagged `-- atlas:txmode none`;
a plan that validates constraints the database holds `NOT VALID` writes them
last, in a `<name>_constraint_validations` file with the same tag, so the scan
commits apart from every other statement. An `ALTER TABLE` that adds a
constraint `NOT VALID` and validates it in one statement list is refused, as
are other mixes that cannot be split automatically.

golang-migrate has no file directive and runs a migration outside a transaction
only when it holds one statement. In that layout each statement of such a group
is written as a migration of its own, at consecutive versions, in the order the
group listed them. Each rollback must also fit in a single statement.
Ptah refuses a rollback that would run several statements in one file.

On MySQL and MariaDB, a file `migrate apply` would refuse to run inside a
transaction is tagged the same way: one that defines a trigger, view or
routine, takes `LOCK TABLES`, or changes a table a trigger fires on. The check
is the one `migrate apply` runs, against the replayed directory on the dev
database. The community binary plans no triggers and writes no such tag;
`PTAH_ATLAS_STRICT_COMPAT=1` leaves the tag out.

The rollback is planned through the same dialect and capability set. Each
reverse index operation selects concurrency independently. A concurrent create
becomes the exact table-qualified concurrent drop when supported and a blocking
drop otherwise; the same rule applies to the reverse create after a concurrent
drop. An explicitly requested unsupported forward operation still fails before
a migration or `atlas.sum` is published. On MySQL and MariaDB, the rollback
also removes a backing index the forward foreign-key addition caused the server
to create. It preserves any prior or same-run covering index, even under a
different name, and refuses a plan that later removes every such index.

All five foreign directory layouts carry the ordinary rollback. Goose can also
represent a no-transaction requirement from either direction with its
whole-file `-- +goose NO TRANSACTION` directive. That directive makes both
sections non-transactional, including when only one direction requires it. Flyway writes
`executeInTransaction=false` in the affected file's `.sql.conf`. dbmate
uses `transaction:false` on the section and Liquibase uses
`runInTransaction:false` on the changeset. golang-migrate needs one
statement per file in each direction. The native Atlas layout remains forward-only and carries `--
atlas:txmode none` on its own file when required.

A `docker://` or `docker+<driver>://` dev database is provisioned on the verbs
that take one: the container is started, used and removed by the command. A
`docker+<driver>://` URL names the image to start; see
[a dev database from a named image](#a-dev-database-from-a-named-image). Because the whole server
is the run's own, replay on it also runs a `DO` block, a routine definition, a
role and a privilege on a schema or database, which a server URL refuses; see
[a server Ptah provisions](../../concepts/database-urls-and-dev-databases/#a-server-ptah-provisions).
`PTAH_DEV_SERVER_DISPOSABLE=1` gives a server started some other way, such as
a CI service container, the same treatment; see
[a server declared disposable](../../concepts/database-urls-and-dev-databases/#a-server-declared-disposable).
`PTAH_TRUST_REPLAY_SQL=1` runs the same statements on a dev server the run
does not own, for SQL you trust, and leaves on the server a role that SQL
creates; see
[SQL you trust](../../concepts/database-urls-and-dev-databases/#sql-you-trust).

Desired SQL uses a separate, non-executing reader. It supports
[bounded conditional role-bootstrap blocks](../../schema/postgres-role-bootstrap/)
and includes their selected roles in the diff. This does not relax the
server-level authorization required to replay migration history.

### The statements of a generated file

Each statement of a file `migrate diff` writes sits under a comment that names
its change, in the words the pinned community binary writes. On a
PostgreSQL dev URL that pins no `search_path`, the statement names the schema
and the comment keeps the bare name, as the community binary writes them:

```sql
-- create "owners" table
CREATE TABLE "public"."owners" (
  "id" bigint NOT NULL,
  "name" character varying NULL,
  PRIMARY KEY ("id")
);
-- create index "owners_name_idx" to table: "owners"
CREATE INDEX "owners_name_idx" ON "public"."owners" ("name");
```

A rollback writes `reverse: ` and the forward change each statement undoes:
`-- reverse: create "owners" table` above `DROP TABLE "public"."owners";`. That is the
`.down.sql` file of golang-migrate and flyway and the down section of goose
and dbmate. Ptah plans the rollback on its own rather than by reversing the
forward plan, so each of these comments is read off the statement it heads.
The exception is an object the forward plan changes in place and the rollback
drops and creates again, such as a view the forward plan changes with
`CREATE OR REPLACE VIEW`: both rollback statements carry
`-- reverse: modify "v" view`.

The words follow the engine, as the binary's do. On MySQL and MariaDB a schema
reads `add new schema named "s"` and `drop schema named "s"`, in lower case.
An alteration reads `modify "t" table` even when it changes only a comment
or renames a column or index. A table rename has its own heading.
On SQLite an added column reads `add column "c" to table: "t"`, and a table rebuild
names each step: `disable the enforcement of foreign-keys constraints`,
`create "new_t" table`, `copy rows from old table "t" to new temporary table
"new_t"`, `drop "t" table after copying rows`, `rename temporary table "new_t"
to "t"` and `enable back the enforcement of foreign-keys constraints`. A rollback
that rebuilds a table writes the same words under `reverse: `. The binary has no
driver for SQL Server, ClickHouse or Oracle, so those engines take the PostgreSQL
words.

A statement can leave out a declaration the engine has no clause for, such as a
MySQL table option on SQLite. `migrate diff` prints one warning on standard
error for each, as the native commands do:
`warning: sqlite: table t: table option ENGINE=InnoDB was skipped (unsupported)`.
The file carries no comment for it; the warning is the only report.

In a native Atlas directory the `sql` template helper writes the comment with
its first letter in upper case, `-- Create "owners" table`, as the community
binary's helper does. A `--format` template reads the comment as `.Comment`,
beside the statement in `.Cmd`. A Liquibase changeset carries the comments
above its statements as SQL comments and none on its rollback lines. The
community binary writes one changeset per statement, with the comment on a
`--comment:` line; Ptah writes one changeset per migration, so the comments
stay above the statements they name.

A comment that reports what the plan left out or cannot do is a statement of
its own, with no change comment above it, so it never reads as part of the
change after it. It ends its line, so a `--format` template that writes the
statements on one line, such as `{{ range .Changes }}{{ .Cmd }}; {{ end }}`,
does not turn the statement after it into part of the comment.

A comment that explains the statement after it goes under that statement's
change comment and stays part of the statement. On ClickHouse the comment above
an `ADD CONSTRAINT` of a `CHECK`, which says which rows the constraint checks,
is one. `schema diff` and `schema apply` place it the same way. The first statement
of such a plan, which checks that the user reads every row, is left out here:

```sql
SELECT throwIf(count() > 0, 't_held is broken by rows t holds') FROM `t` WHERE NOT ifNull((v > 0), 0) SETTINGS read_overflow_mode = 'throw', read_overflow_mode_leaf = 'throw', timeout_overflow_mode = 'throw';
-- Modify "t" table
-- CLICKHOUSE: ADD CONSTRAINT t_held checks only the rows written after it; a SELECT ahead of it and one after it scan t for held rows the CHECK refuses
ALTER TABLE `t` ADD CONSTRAINT `t_held` CHECK (v > 0);
SELECT throwIf(count() > 0, 't_held is broken by rows t holds') FROM `t` WHERE NOT ifNull((v > 0), 0) SETTINGS read_overflow_mode = 'throw', read_overflow_mode_leaf = 'throw', timeout_overflow_mode = 'throw';
```

Views, routines, triggers, sequences, roles and the objects of a feature owner,
which the community binary does not plan, follow the same pattern: `create "v"
view`, `modify "v" view` for `CREATE OR REPLACE VIEW`, `drop "v" view`, `create
"hstore" extension`, `drop "p" policy`, `create "posint" domain`, `modify "wrap"
composite type` and `set comment to domain: "posint"`. The comments that only
describe Ptah's plan, such as `-- Add/modify columns for table: owners`, the
warnings above a drop and the `Rollback of` lines of a rollback, are left out. A
comment that reports what the plan left out or cannot do stays, such as a change
a `diff` policy skips, a step a person has to take, or a `Recovery limit` line
that says what a rollback cannot undo.

A statement an executable provider plans is named from the object the
provider plans it for and from what the provider says the step does to that
object. A step that creates the table `orders` writes `create "orders" table`,
a step that drops it writes `drop "orders" table`, and a step that only adds or
drops one index of it writes `create index "orders_total_ix" to table: "orders"`
or `drop index "orders_total_ix" from table: "orders"`. Any other change to it,
a new column or changefeed included, writes `modify "orders" table`. Tables,
views, materialized views and indexes are named this way. A statement
for an object of a kind the provider defines itself, a YDB topic for example,
has no change comment, because the community binary has no words for it.

A table rebuild a provider plans names the new table's creation, each change
to the table it replaces and the old table's drop. The copy of the rows and
the two renames that swap the tables carry no comment of their own:

```sql
-- Create "__ptah_rebuild_t" table
CREATE TABLE `app/__ptah_rebuild_t` (...);
INSERT INTO `app/__ptah_rebuild_t` (`id`, `v`) SELECT ... FROM `app/t`;
-- Modify "t" table
ALTER TABLE `app/t` DROP CHANGEFEED `feed`;
ALTER TABLE `app/t` RENAME TO `app/__ptah_replaced_t`;
ALTER TABLE `app/__ptah_rebuild_t` RENAME TO `app/t`;
-- Modify "t" table
ALTER TABLE `app/t` ADD CHANGEFEED `feed` WITH (MODE = 'UPDATES', FORMAT = 'JSON');
-- Drop "__ptah_replaced_t" table
DROP TABLE `app/__ptah_replaced_t`;
```

By default, on a PostgreSQL-family dev database the statements carry no
`IF EXISTS` or `IF NOT EXISTS`, and a drop carries `CASCADE` only where the
plan relies on it. Use [statement options](../../reference/configuration/#diff-statement-options)
to request guards, cascading table drops or empty materialized views.
A file run against a database in another state than the one it was planned
against then stops, where a guard would make a statement do nothing. A column
whose type changes under a view is the common case: the plan drops the view,
changes the column and creates the view again, all without `CASCADE`. A
materialized view whose body changes is the other: the plan drops the views
and materialized views that read it, then the materialized view, and creates
them again in the reverse order.

When a view in a schema the run leaves out reads a dropped view, the migration
stops at the drop, where `CASCADE` would drop the reader in silence. A plan
that would drop a view a row-level security policy reads is refused and names
the policy, as it is in the annotated style, unless the plan removes the policy
too.

The plan drops the views, materialized views and triggers the declaration
removes before the columns and tables they read, and a generated column before
the columns it reads.

A routine the plan removes that takes or returns the row type of a removed view
or table, such as `RETURNS SETOF v`, or reads it or a dropped column in a
SQL-standard body, `BEGIN ATOMIC ... END` or `RETURN ...`, is dropped right ahead
of the first of them. CockroachDB also records what a body in quotes reads, so
there such a routine goes ahead of the table too. What calls such a routine goes
before it: another routine the plan removes, and a removed view, table or column
whose definition calls it.

A partition and a table that
inherits another go ahead of their parent. In the exact style, the plan also
drops a removed table's policies before views and columns they read. A removed
table a policy of
another removed table reads is dropped after the table that holds the policy,
and two removed tables whose policies read each other are dropped in one
`DROP TABLE`.

A removed domain, composite type or range type that names the row type of a
removed table, such as `CREATE TYPE wrap AS (r t, n int)`, is dropped before
the tables, and a removed table or routine that uses the type goes before it. Any
other removed domain, composite type or range type, a removed extension and a
removed default privilege hold no drop back. The plan relies on `CASCADE` only for
an object a feature owner removes and cannot describe, which holds back every column
and table drop.

Such a `CASCADE` also drops a reader the declaration does not hold, such as a
view in a schema the run leaves out, and the file applies without an error.

A plan is refused before the server changes when something that calls such a
routine cannot leave before what the routine depends on, and the error names
all three: a removed table whose default, `CHECK` or index calls a routine that
reads the same table or a removed view, and a removed domain that calls a
routine that reads a removed table, since types leave after the tables. Change
the caller in one migration and remove the rest in the next.

A guard stays where an earlier statement of the same file may already have
removed the object: a view a `CASCADE` above it may have taken, or an index on a
view the file drops before it. A constraint of a kept table is dropped before the
columns, so it needs none. `CREATE SCHEMA IF NOT EXISTS` stays for a schema the
read of the dev database did not find, whether an added object names it or the
desired state declares it, because a read limited to the connection's
schema cannot say that one is absent. A schema the read found gets no statement,
and neither does the schema the connection resolves unqualified names to, usually
`public`: it exists, so `public.users` gets no more of a precondition than `users`
does, and a role that may create tables in it does not need `CREATE` on the
database.

In the exact style, the PostgreSQL type and extension owners omit `IF EXISTS`
from drops, and type drops omit `CASCADE`. PostgreSQL refuses a domain or
composite type drop while an undeclared column still uses the type. A provider
that cannot honor the exact statement style is refused before an executable
plan is returned, on the native commands too. A drop after another owner
operation may keep its guard when that operation can remove objects the common
planner cannot name.

The MySQL-family, SQLite, SQL Server, Oracle and ClickHouse planners settle their
guards the same way: `DROP TABLE`, `DROP VIEW` and `DROP INDEX` carry no `IF
EXISTS` unless an earlier statement of the file may have removed the object, and
SQLite's `CREATE INDEX` carries no `IF NOT EXISTS`. Those engines have no
`CASCADE` to settle. Every planner leaves out its descriptive comments.

Every other Ptah command that plans a change uses the same statement style: `schema
apply`, `schema plan` and `schema diff` here, and native `ptah migrations generate`
and `ptah schema apply`. The three `schema` verbs here write the same change comments,
with the first letter in upper case as the community binary writes them on `schema
diff` and `schema apply`: `-- Create "owners" table`. Native verbs write none. The
community binary does not have `schema plan`.

On `migrate diff`, `schema diff` and `schema apply`, a plan on PostgreSQL, MySQL,
MariaDB or SQLite is spelled the way a read of the catalog prints a schema, as the
community binary writes it. Native verbs keep the planner's statements.

```sql
-- create "items" table
CREATE TABLE "public"."items" (
  "id" bigint NOT NULL,
  "owner_id" bigint NOT NULL,
  "note" character varying NULL DEFAULT 'a',
  PRIMARY KEY ("id"),
  CONSTRAINT "items_owner_id_fkey" FOREIGN KEY ("owner_id") REFERENCES "public"."owners" ("id") ON UPDATE NO ACTION ON DELETE CASCADE,
  CONSTRAINT "items_note_len" CHECK (length(note) < 100)
);
```

A type takes the name the catalog reports, such as `integer` for `int` and
`character varying` for `varchar`, and a nullable column says `NULL`. The primary
key, the unique constraints, the foreign keys and the checks of a new table sit
inside its `CREATE TABLE`, in that order. A foreign key stays in a statement of its
own when tables reference each other, or when what it needs comes after the table.

Where the order cannot change the result, the statements read in the community
binary's order:

1. The tables the plan changes, by name, a table after the one whose change it needs.
   Each is its index drops, its `ALTER TABLE` and its new indexes. On PostgreSQL its
   comments follow: the table's own, then its columns' in the order the table holds
   them, then those of the indexes it keeps, then those of its new indexes, each
   group by index name.
2. The new tables with their indexes. A table comes after the new tables its foreign
   keys need, and by name among the ones that need the same number. On PostgreSQL a
   table's comments follow its indexes: the table's own and its columns', as on a
   changed table, then its indexes' in the order the plan creates them. An index that
   waits for a view or a routine takes the comments with it.
3. The foreign keys that wait for a new table.
4. The tables the plan drops.

The comments take that place in the up file of `migrate diff` and in the plan
`schema diff` and `schema apply` print and run. A down file that recreates a table
the up file drops writes each comment right after the statement it describes, and so
do `schema plan` and the native verbs.

On PostgreSQL, MySQL and MariaDB one `ALTER TABLE` holds the changes to a table: a
dropped primary key, the checks, the columns by position, an added primary key, the
unique constraints and the foreign keys. That order holds only inside one statement. So
where a change needs another statement beside it, such as the `UPDATE` that fills a
column gaining `NOT NULL`, each change of that table is a statement of its own, in the
order the plan gives them. A `COMMENT ON` does not split the statement, since it follows
all of the table's column changes. SQLite takes one change in each `ALTER
TABLE`, so its statements stay apart. A rollback reads as the forward file backwards.

A file that runs comes first. The pass moves a statement or merges one into another
only where it can show that nothing depends on their order:

- Two statements keep the order the plan gave them when they touch the same column,
  key, index or name, on one table or across a foreign key. So a foreign key follows
  the column and the key it references, whatever the tables are called, and on MySQL
  and MariaDB an index follows the foreign key that stands on it. A rollback keeps its
  own plan's order on the same terms, but frees a name before it takes it back, since
  forward ran those two the other way round.
- The drop of an index comes ahead of a change to its columns. It does not depend on
  them, and a column that goes first takes the index with it, which leaves the drop
  nothing to find.
- A statement whose dependencies the plan does not say, and a statement of another
  kind, such as a view or a routine, stays where the plan puts it, and the tables are
  ordered on each side of it. An expression that calls a routine the schema declares
  counts as one, because the pass does not read the routine's body.
- Added columns keep the order the declaration gives them, since that is the order the
  table holds them in, as a table created from the declaration does.
- Two changes the server refuses in one statement stay in two, on MySQL and MariaDB:
  a foreign key dropped and added under one name, which MySQL 8.4 and 26.10 refuse
  with `ERROR 1826` and MariaDB 10.11 to 11.8 with `errno: 121`, and a foreign key of a
  table to itself and the change it references. MariaDB 12.3 takes the first pair in
  one statement, and the file is written for every release line, so it keeps two.
  The drop of such a key is a statement of its own, ahead of the table's other
  changes, which go together with the key added back.

Some differences stay, on purpose:

- The community binary writes a rollback as the forward file backwards in every case.
  Where a forward file adds a check and the column it reads, PostgreSQL refuses that
  rollback with `constraint "ck" of relation "t" does not exist`. This binary drops the
  check first.
- The community binary drops a column on PostgreSQL without naming the foreign key on
  it, and its rollback adds the column back without the key. This binary drops the key
  and puts it back.
- An expression keeps the text the author wrote, such as `WHERE b > 0`, where the
  binary writes what the server prints, `WHERE (b > 0)`.
- On MySQL and MariaDB the file names no `CHARSET` or `COLLATE` the author did not
  declare, because the binary's are the dev server's defaults: on MariaDB 11.8 it
  writes `COLLATE utf8mb4_uca1400_ai_ci`, which MySQL refuses.
- On SQLite a `varchar(200)` keeps its length, which the binary writes as `varchar`,
  and new tables keep the planner's order, where the binary keeps the order the
  catalog read lists them in.
- A check over a column that changes type stays in place, where the binary drops it
  and adds it again.
- A foreign key dropped and added under one name, whose referenced column changes
  type, is dropped before that column changes. The binary changes the referenced
  column first, which MySQL 8.4 refuses with `ERROR 3780` while the key stands; see
  [A foreign key taken back under its name over a retyped column](../retained-divergences/#a-foreign-key-taken-back-under-its-name-over-a-retyped-column).
- A comment above an `ALTER TABLE` with `SET NOT NULL`, or with an `ADD COLUMN` for
  a `NOT NULL` column with no default, says which rows would stop the statement. The
  binary writes no comment there. Strict mode writes it too.

A file names no dev database. On MySQL, MariaDB and ClickHouse a read of one
database records that database on its views, routines and sequences, and the
server prints a view's body with it in front of every relation. `migrate diff`
takes the name off, so `DROP VIEW` and the `CREATE VIEW` of a rollback run on the
database the file is for.

### A dev database from a named image

`docker://<engine>/<tag>[/<database>]` starts an engine's own image:
`postgres`, `postgis` (`postgis/postgis`), `pgvector` (`pgvector/pgvector`),
`mysql`, `maria` or `mariadb`. The engine is matched as written, as Atlas
matches it, so `POSTGRES` is refused. A `postgis` dev database is created empty;
the image's extensions are created by a migration that needs them.

The default profile also accepts these short names. Strict CE mode refuses
each short name with `unsupported docker image`.

| Example | Container image | Connection |
| --- | --- | --- |
| `docker://crdb/v25.1.1/dev` | `cockroachdb/cockroach` | Local Docker only, no password |
| `docker://ysql/latest/dev` | `yugabytedb/yugabyte` | Local Docker only, no password |
| `docker://clickhouse/24.8/dev` | `clickhouse/clickhouse-server` | Generated password |
| `docker://sqlserver/2022-latest/dev` | `mcr.microsoft.com/mssql/server` | Generated password |

The SQL Server image starts in Developer edition with `ACCEPT_EULA=Y`.
Use it only if you accept Microsoft's terms for that edition. For a remote
runtime, pass a directly connectable URL for CockroachDB or YugabyteDB.
Their preset containers accept connections without a password.

`docker://ydb` asks the YDB provider to start a YDB server for the run (see
[YDB](../../extend/providers/ydb/usage/#dev-shadow-and-scratch-databases)). It is a Ptah
extension here, and strict compatibility refuses it as Atlas CE does, with
`unsupported docker image "ydb"`.

For a dev database that includes routines, Ptah identifies each overload by
its schema, name, kind and argument signature. A migration can add an overload
without taking ownership of the one the image provides.

A `docker+<driver>://` URL starts the image it names instead, such as an image
with an extension installed, or one that carries a provider's roles and
schemas:

```bash
ptah-compat migrate diff --dev-url "docker+postgres://_/pgvector/pgvector:pg18/dev" ...
```

The form is `docker+<driver>://[<host>/]<image>[:<tag>][/<database>]`, read as
Atlas reads it, and native `ptah` verbs take it too:

- The drivers are `postgres`, `mysql`, `maria`, `mariadb`, `clickhouse` and
  `sqlserver`. An explicit image must accept the same startup environment
  as the engine's default image.
- `_` stands for no host. A host names a registry and leads the image:
  `docker+postgres://ghcr.io/acme/pg:17/dev` starts `ghcr.io/acme/pg:17`.
- The last path segment is the database when it holds no colon. Without one, a
  PostgreSQL URL connects to `postgres` and a MySQL or MariaDB URL to the whole
  server.
- A PostgreSQL image gets `POSTGRES_PASSWORD` and `POSTGRES_DB`, as Atlas
  passes them, and keeps its own `POSTGRES_USER`: the Supabase image runs its
  init scripts as `supabase_admin`.
- An image may ignore `POSTGRES_DB` or `MYSQL_DATABASE`, the variables that
  name its database. Ptah creates the database once the server answers when
  the image did not. Atlas exits 1 on such a PostgreSQL image.
- A container that exits before its server answers ends the wait at once, with
  its exit code and the end of its log, where Atlas waits out its timeout.

### A whole dev server

A `--dev-url` that names no MySQL or MariaDB database is a whole dev server.
`migrate diff`, `migrate lint` and `migrate validate` replay the directory on
it as Atlas does, with every name qualified by its database, and leave it
empty. The replay may create, change and drop databases and write in any of
them. A user, a role, a privilege or a stored body outlives the cleanup, which
drops databases, and is refused, as it is on a dev database, unless the dev
server is the run's own; see
[a server declared disposable](../../concepts/database-urls-and-dev-databases/#a-server-declared-disposable).

The server must hold no user database, and the refusal names the first one in
byte order, in Atlas's words for each verb:
`connected database is not clean: found schema "app"`. The cleanup drops the
foreign keys from one database into another before the databases. Atlas drops
the databases alone and stops when a referenced one comes first, with error
3730 on MySQL and 1451 on MariaDB, leaving the dev server holding the rest.

Ptah refuses two pairs before the replay that Atlas runs:

- a dev server that is the server `--to` reads, which Atlas replays onto when
  it holds no database. The servers are compared by UUID on MySQL and by host
  name, port and data directory on MariaDB, so another account or another
  spelling of the address is the same server;
- a `--to` naming one database beside a dev server, refused with
  `cannot diff a schema "app" with a database connection`.

`schema inspect` takes a dev server the same way. It creates the databases
that a schema file declares, or that a migration directory creates, reads them
back and leaves the server empty. A MySQL-family `CREATE DATABASE` in a SQL
schema file declares a database, as `CREATE SCHEMA` does, because the two are
synonyms there.

`schema diff` takes one too. Beside a dev server, a schema file and a migration
directory are whole servers, compared database by database with a server URL,
and the plan creates and drops databases. A URL naming one database keeps its
scope, and Atlas's rules for pairing it apply:

- beside a SQL file or a migration directory it is refused, with
  `cannot diff a database connection with a schema "app"` or its reverse;
- beside an HCL document declaring one database, the two are compared as one
  database;
- beside an HCL document declaring several, it is refused with
  `cannot use HCL with more than 1 schema when --from is limited to schema "app"`,
  where Atlas plans; see
  [a realm beside one database](../retained-divergences/#a-realm-beside-one-database-on-a-dev-server).

`schema apply` takes one as well. It plans as Atlas does, and rehearses the
plan on the dev server before it touches the target, which Atlas does not.
Beside a whole server the plan runs as written, and a user, a role, a
privilege or a stored body in it is refused, as it is in a replay, unless the
dev server is the run's own: one a `docker+<driver>://` URL naming no database
starts, such as `docker+mysql://_/mysql:8.4`, or one declared with
`PTAH_DEV_SERVER_DISPOSABLE=1`. There the rehearsal runs what a replay on such
a server runs; see
[a server Ptah provisions](../../concepts/database-urls-and-dev-databases/#a-server-ptah-provisions).
The refusal names both ways, and `PTAH_TRUST_REPLAY_SQL=1`, which runs those
statements without making the server the run's; see
[SQL you trust](../../concepts/database-urls-and-dev-databases/#sql-you-trust).

Beside a URL naming one database the plan runs in a database of that name,
created on the dev server and dropped after the rehearsal, and it is held to
that database's realm the same way; see
[the baseline a rehearsal writes](../../concepts/database-urls-and-dev-databases/#the-baseline-a-rehearsal-writes). The pairs Atlas refuses are
refused in its words:

- a SQL file or a migration directory beside a URL naming one database:
  `cannot diff a database connection with a schema "app"`;
- the target server as the dev server, which is not clean:
  `connected database is not clean: found schema "app"`.

A dev database beside a whole server is refused, because the plan creates and
drops databases and the rehearsal needs a whole dev server; see
[a dev database beside a whole server](../retained-divergences/#a-dev-database-beside-a-whole-server).

### The publication boundary

`migrate diff` opens the migration directory and its parent once, before
anything is staged, and keeps both handles for the rest of the run. The parent
is held as well because the publication journal and the commit marker sit
beside the directory, so an interrupted run stays recoverable even when the
directory itself was left half-built.

Every later step names a direct child of one of those two handles: the staged
files, the published migrations, `atlas.sum`, the journal, the commit marker,
the rollback quarantine, and orphan cleanup. Recovery runs through the same
handles, so an interrupted batch is withdrawn from the objects the run opened.
The directory pathname survives only in reported paths and error text, and no
write step resolves it a second time.

This draws the boundary against a directory replaced after the run validated
it. Replacing the pathname, or re-pointing a symlink on the way to it, no
longer selects where the run writes: a migration or an `atlas.sum` can land
only in the directory that was captured and verified. When the directory came
from `atlas.hcl`, both handles are opened through the project root, so a
replacement cannot move the write outside that root either.

The lock file and the `--edit` callback stay keyed to the pathname on purpose.
The cross-process lock file is created beside the directory before any handle exists, because it is
cooperative mutual exclusion between Ptah processes rather than a boundary
against a hostile writer, and every verb has to agree on its identity. The
`--edit` callback also receives absolute staged paths, because an external
editor cannot take a handle; the files it returns are re-validated through the
retained handle before anything is published.

## Validate integrity

`ptah-compat migrate validate` verifies the migration directory against
`atlas.sum`. When `--dev-url` is set, Ptah first checks integrity and then
replays the migration directory on the dev database to validate SQL execution
semantics, emptying it before and after. A dev database that already holds a
table is refused before anything is dropped, as the pinned binary refuses it:
`Error: replaying the migration directory: sql/migrate: taking database
snapshot: sql/migrate: connected database is not clean: found table "t"`. If
integrity drift is found, Ptah reports the drift and does not connect to the dev
database.

A statement the dev database refuses ends the replay with exit `1` and the line
[`migrate apply`](#a-statement-the-database-refuses) prints, behind the
replay's prefix:

```text
Error: replaying the migration directory: sql/migrate: read migration directory state: sql/migrate: executing statement "INSERT INTO nosuch VALUES (1);" from version "2": SQL logic error: no such table: nosuch (1)
```

A successful validation is silent, including a successful `--dev-url` replay.
Checksum mismatches exit `1`, print Atlas-compatible recovery guidance to
stdout, and print `Error: checksum mismatch` to stderr. If `atlas.sum` is
missing, the command prints the same recovery guidance and writes
`Error: checksum file not found` to stderr. For added, edited, or removed
migration files, the stdout guidance includes the first mismatched `atlas.sum`
line, file name, and reason.

An **empty** migration directory is the one shape where a missing `atlas.sum`
is not drift: there is nothing for it to cover, so `ptah-compat migrate validate`
exits `0` with no output, matching the pinned Atlas community binary and
matching what `ptah-compat migrate apply` already does on the same directory
(`No migration files to execute`). The moment the directory holds a migration
file the refusal returns, byte-identically. `ptah-compat migrate lint --latest`
follows the same rule: an empty directory selects nothing and exits `0`, which
is what a repository linting its migrations in CI does before the first
migration exists. The scope selector is what makes that `0` legitimate — an
empty directory exits `0` only when `--latest` or `--git-base` was given. With
neither, the run is refused before the directory is read (see
[Lint migrations](#lint-migrations) below).

This compatibility behavior is scoped to the `ptah-compat` binary.
Native `ptah migrations validate` keeps Ptah's success banner and native error
output; missing or malformed sum files remain exit-`2` usage failures, and
native `ptah migrations lint` still refuses an empty directory with
`no *.sql migration files found`.

```bash
ptah-compat migrate validate \
  --dir file://migrations \
  --dir-format atlas \
  --dev-url "sqlite://dev.db"
```

## Lint migrations

```bash
ptah-compat migrate lint \
  --dir file://migrations \
  --dev-url "sqlite://dev.db" \
  --latest 1
```

### Rule names and Atlas codes

`ptah-compat` names each finding the way the community binary does. A rule that
reports an Atlas check prints that check's code in the binary's own line shape,
`L1: Dropping table "users" https://atlasgo.io/lint/analyzers#DS102`, and a
`--format` template reads the same code in `Code` and `Findings[].rule`. Where
Ptah has not measured Atlas's sentence for a check, the line carries Ptah's own
message with the same link. The generated
[Lint rules](../../reference/lint-rules/#atlas-check-codes) page lists the
mapping.

A rule Atlas has no check for has no code to print, so it keeps its Ptah rule
name: `L1 [destructive/truncate-table]: TRUNCATE deletes all rows from the
table; ...`, with no analyzer link, and the name in `Code`. The default surface
runs every rule, so these findings are reported too.
`PTAH_ATLAS_STRICT_COMPAT=1` runs only the rules the Atlas table maps, and
prints each finding it reports the same way.

Some drops are decided per finding rather than per rule. `DROP SCHEMA` reports
`destructive/drop-object`, and a dropped schema prints `DS101`; the rule's
other drops, such as a role or a function, print under the rule's own name. A
`DROP CONSTRAINT` names no kind, so the kind comes from the dev database, read
before the statement runs: a foreign key prints `CD101`, and any other kind
keeps the name `integrity/drop-untyped-constraint`. Under
`PTAH_ATLAS_STRICT_COMPAT=1` these follow the community binary's report. A
dropped foreign key is a `CD101` warning that leaves the exit code at 0. A
dropped schema is a `DS101` error. A dropped check, primary key or unique
constraint prints nothing, as the community binary prints nothing for it. A
constraint the dev database cannot type stays an error under the Ptah rule
name, so the run fails rather than passing a drop it could not judge.

A `DO` block, a `CALL`, an `EXECUTE` of a prepared statement and a `SELECT` of a
function do not say in their words what they run. The default surface reads the
statements in the text of a block, so a `DROP TABLE` of a table the dev database
holds prints `DS102` in a branch that did not run there: a target may run it. Under
`PTAH_ATLAS_STRICT_COMPAT=1` the replay reads the dev database before and after
such a statement, and the difference is what the rules judge, as the community
binary does it. A drop that a condition kept from running prints nothing, and a
drop in a text that the block built names the object that is gone. SQL Server,
which the community binary does not support, keeps the reading of the text.

Under `PTAH_ATLAS_STRICT_COMPAT=1`, these data-dependent and locking findings
also follow the community binary's report:

- On PostgreSQL, `ALTER COLUMN c SET NOT NULL` prints as an `MF104` warning in the community
  binary's wording, because the community binary has no `PG303`. The default
  surface keeps `PG303` and Ptah's message, which names the table scan and the
  lock.
- A unique index prints `MF101` in the community binary's wording, which names
  the index, its table and its key columns. The default surface keeps Ptah's
  message, which names the query that finds the duplicates.
- On PostgreSQL, an index built without `CONCURRENTLY`, and the lock an added
  unique constraint takes, print nothing, because the community binary prints no
  `PG101` or `PG105`. The default surface reports both.

One statement that sets several columns `NOT NULL` prints one `MF104` warning
per column, in the order of the table's columns, as the community binary does;
the default surface reports the statement once. A unique constraint or a unique
index added without a name prints the name the server gives it, `t_d_key` for
`ADD UNIQUE (d)` and `t_d_idx` for `CREATE UNIQUE INDEX ON t (d)`, numbered past
an index or a table that holds the name before the version runs. Where one
statement adds several unique keys, the community binary prints them in the
order of their names, and Ptah in the order the statement writes them. `MF101`
and `MF104` are warnings on both surfaces, and `data_depend { error = true }`
and `-- atlas:nolint data_depend` reach both.

Both flags in that example are required, and they are **two separate
requirements** with two separate refusals, each matching the pinned Atlas
community binary byte for byte:

| invocation | exit | message |
| --- | --- | --- |
| no `--dev-url` | 1 | `required flag(s) "dev-url" not set` |
| no usable selector, including `--latest 0` without `--git-base` | 1 | `--latest or --git-base is required` |

An argv missing both answers the `--dev-url` sentence, because that is the one
the pinned binary answers on the same argv.

A **scope** may come from the selected `atlas.hcl` environment instead of the
command line: a `lint { latest = 1 }` or a `lint { git { base = … } }` satisfies
the requirement with nothing spelled on the command line. An explicit
`--latest 0` clears configured `lint.latest` but leaves an explicit or
configured Git selector eligible. With `--git-base`, zero follows Git selection
instead of conflicting with it. Positive `--latest N` remains exclusive with
Git, and an N larger than the directory analyzes every migration. The scope
refusal comes before the migration directory is read and before `--dev-url` is
contacted, which is the part that matters: `--dev-url` is scratch space and the
run **cleans** it, so an unscoped invocation that answered would drop tables in
a database the pinned binary never connects to.

In default mode `--git-base` warns when a new migration sorts before the
latest version on the base branch, or a versioned file was edited or deleted.
Repeatable migrations are exempt. In `atlas.hcl`, use this policy to fail on
out-of-order versions and warn on edits or deletions.

```hcl
lint {
  non_linear {
    error   = true
    on_edit = WARN
  }
}
```

`on_edit` also accepts `ERROR` and `IGNORE`. Strict compatibility leaves
the block unrecognized and skips these history checks.

Two environment variables relax these requirements. They relax **different**
ones, and neither implies the other:

- `PTAH_ATLAS_LINT_WITHOUT_DEV_URL=1` drops the dev-database requirement.
  Ptah's analyzers reach a verdict from the migration files alone, and `coverage/unparsed-statement`
  names each statement the SQL parser could not read; the run still needs a scope.
- `PTAH_ATLAS_LINT_ALL_VERSIONS=1` drops the scope requirement and lints the
  whole directory. The run still needs a dev database unless the variable above
  is also set.

Both default to off so a pipeline written against the community CLI gets the
same refusal here that it gets there, and both are environment variables rather
than flags because the conformance `cli-surface` tier asserts flag parity with
the pinned binary. Native `ptah migrations lint` needs neither a dev database
nor a scope and is unaffected by both.

`migrate lint --dev-url` replays the migration directory on the dev database,
emptying it before and after, and then runs static lint reporting. A dev
database that already holds a table is refused first, as the pinned binary
refuses it, and so is one holding a view, a function, a sequence or anything
else the reset drops. A `docker://` value is provisioned first: the container
is started, replayed on, and removed when the command ends.

With no `--format` and no project template, `ptah-compat migrate lint` prints a
compatibility report: an `Analyzing changes …` header, a per-version block
listing each analyzer group's diagnostics and mapped rule IDs, a `-- ok (…)`
line per version, and a summary of version statuses, semantic schema changes,
and diagnostics. For mapped Atlas diagnostics, the compatibility renderer
reproduces the measured wording, analyzer documentation links, wrapping, and
suggested-fix layout. Ptah-only diagnostics remain visibly labeled and do not
link to unproven Atlas analyzer codes. Native `ptah migrations lint` keeps
Ptah's more detailed diagnostic prose and remediation guidance.

On MySQL, `MY101` reports the implicit fill for a required column without a
default, such as zero for an integer or the first label of an enum. A full
backfill in the same file clears this warning. Date, datetime and spatial
types keep `MF103`. Text, JSON and auto-increment columns get neither warning.

On PostgreSQL and SQLite an added `NOT NULL` column prints `MF103` with its type spelled as the
community binary spells it. On PostgreSQL that is the name the engine reports:
`int` prints `integer`, `varchar(20)` prints `character varying(20)` and
`int[]` prints `integer[]`. On SQLite it is the declared name without its
arguments: `VARCHAR(255)` prints `varchar`. A type whose spelling was not
measured, such as `float(24)` or `bigserial`, keeps the diagnostic in Ptah's
labeled wording rather than a guess.

A statement affecting several objects reports per object, and the two
destructive shapes are not the same:

- A `DROP TABLE` naming several tables produces one diagnostic and one suggested
  fix per dropped table, ordered by table name compared byte-wise, so the
  suggested-fix header pluralizes and the diagnostic count rises with the number
  of tables.
- One `ALTER TABLE` dropping several columns produces one diagnostic naming
  every dropped column in clause order, under a single suggested fix.
- One `ALTER TABLE` adding several non-nullable columns without a default
  produces one diagnostic per column, in clause order.

Native `ptah migrations lint` splits its findings the same way, so the two
surfaces never disagree about how many objects a statement affects. Each
per-object finding names its object in the native message, which is also what
keeps each SARIF result's fingerprint distinct when several of them share a
rule, a file, and a line.

### A statement the dev database refuses

The replay stops at the first statement the dev database refuses, and
`ptah-compat migrate lint` reports the file that holds it the way the pinned
binary reports a replay error: exit `1`, nothing on stderr, and a report about
that file alone. The files after it were never replayed, so none of them is
analyzed and no diagnostic or schema change is counted.

```text
Analyzing changes from version 1 to 2 (1 migration in total):

  Error: executing statement: ALTER TABLE users RENAME COLUMN nope TO x;: SQL logic error: no such column: "nope" (1)

  -------------------------
  -- 41.25µs
  -- 1 version with errors
```

A template sees the same failure. `.Files` holds one entry, the failing file,
whose `.Error` is the text after `Error:`, and the `Replay Migration Files` step
fails with `Failed loading changes on dev database`. A statement in a file the
run selected is quoted as the file spells it, terminator included, and without
a delimiter the file declared, such as `$$` after `-- atlas:delimiter $$`. A
statement in the base, the files before the selection, is not quoted, as on the
pinned binary. A statement the replay refuses before it reaches the database,
such as an `ATTACH`, carries Ptah's reason in place of a database answer.

Only a replay that stops inside a file is report content. Any other error, such
as a `--git-base` the repository does not hold or a dev database that does not
answer, goes to stderr with exit `1` and leaves stdout empty, with or without
`--format`, as on the pinned binary.

The database's answer at the end of the error is the driver's message, so it
differs from the pinned binary's wherever the two drivers word an error
differently. On SQLite, Ptah's driver writes
`SQL logic error: no such column: "nope" (1)` where the pinned binary's writes
`no such column: "nope"`.

On SQLite the dev database is the SQLite Ptah bundles, and a newer SQLite
refuses some statements an older one accepts. SQLite 3.54 refuses to rename a
column to `oid`, `rowid` or `_rowid_`; the SQLite in the pinned binary, 3.49.1,
renames it. A directory holding such a rename lints on that binary, and here it
fails the replay at the file with the rename. Ptah keeps the refusal rather
than emulating the older engine: `ptah-compat migrate apply` runs on the same
SQLite and refuses the same statement, so a lint that accepted it would pass a
directory the apply cannot run. See
[a statement the bundled SQLite refuses](../retained-divergences/#a-statement-the-bundled-sqlite-refuses).

Native `ptah migrations lint` reports a replay failure as an error on stderr
and exits `2`, with Ptah's own context around the driver's message.

### Transaction blocks in a golang-migrate directory

`TX201` reports a statement that controls transaction state, such as `BEGIN`,
`START TRANSACTION`, `COMMIT` or `SAVEPOINT`, in a migration that a migrator
wraps in a transaction of its own, which the block cannot nest in. Atlas runs
files that way, and so does Ptah's own migrator, which refuses such a statement
before it runs the file. The fix the rule names is to remove the transaction
control: the migrator already runs the file in one transaction. Marking the
file `-- atlas:txmode none` is no fix, because apply refuses transaction
control in a file that runs without a transaction too, and `TX201` reports it
there as well, on every engine and in a down file as in an up file
([A `txmode none` file that controls its own transaction](../retained-divergences/#a-txmode-none-file-that-controls-its-own-transaction)).

golang-migrate opens no transaction around a file. On PostgreSQL,
`migrate apply` runs an up file of its layout with the transactions the file
opens itself, as golang-migrate does, and `TX201` reads the file with the same
reading:

- A block the file opens and closes, a `COMMIT` outside every block and a
  savepoint inside a block are not reported.
- A form the migrator refuses before any migration runs is reported:
  `ROLLBACK` or `ABORT`, `COMMIT AND CHAIN`, `PREPARE TRANSACTION`, a savepoint
  outside a block, a block the file leaves open, and a block in a file whose
  `-- atlas:txmode file` asks for a transaction around it.
- A `BEGIN` inside a block the file has not closed draws a warning, since
  PostgreSQL ignores it with a warning.

A down file is read the same way, since native `ptah migrations down --runner
golang-migrate` rolls it back with the transactions it opens itself. On every
other engine the migrator keeps its transaction around each file, so there
`TX201` reports a block as it does in any other layout.
`migrate apply --tx-mode all` refuses every file that
opens its own transaction, which lint cannot see. This holds for each way of
selecting the layout:
`?format=golang-migrate`, `--dir-format golang-migrate`, or
`format = golang-migrate` in `atlas.hcl`. Measured with golang-migrate v4.20.1
on PostgreSQL 15.19, through the `postgres://` and `pgx5://` drivers alike:

| golang-migrate mode | without `BEGIN`/`COMMIT` | with `BEGIN`/`COMMIT` |
| --- | --- | --- |
| default | The file is sent as one query, and PostgreSQL runs it as one implicit transaction. A file that fails midway keeps none of its changes, and golang-migrate marks the version dirty. | The same outcome. The block changes nothing. |
| `x-multi-statement=true` | Each statement is sent on its own. A file that fails midway keeps the statements before the failure. | The file is atomic. The block is what makes it so. |

A second `BEGIN` inside an open block draws `there is already a transaction in
progress` in both modes, and the first `COMMIT` ends both blocks.
golang-migrate has no marker for a migration that must run outside a
transaction. Its PostgreSQL driver documentation tells users upgrading from v1
to wrap existing migrations of several statements in `BEGIN`/`COMMIT`.

A golang-migrate file of one statement is judged as one that runs without a
transaction, so a file whose only statement is `CREATE INDEX CONCURRENTLY` gets
no `PG103`: golang-migrate sends it on its own, and PostgreSQL runs it outside a
transaction. `ptah-compat migrate apply` runs it the same way, and
`migrate validate` and `migrate diff` replay it without a transaction; see
[Transactions in a golang-migrate directory](#transactions-in-a-golang-migrate-directory).
A file that asks for a transaction with `-- atlas:txmode file` keeps `PG103`.

Goose, dbmate, Flyway and Liquibase directories keep `TX201` and `PG103`. The
rules assume that their tools wrap each file, and each of them can mark a
migration that must run outside a transaction. `TX101`, a concurrent index
beside another statement, is reported in every layout, golang-migrate
included. It holds for golang-migrate's default mode, whose implicit
transaction refuses the mix as a migrator's transaction does; with
`x-multi-statement=true` the statements are sent one by one and the mix
applies.

Native `ptah migrations lint --runner golang-migrate`, or `migration.runner:
golang-migrate` in `ptah.yaml`, judges the directory the same way.

### Which objects are under review

The dev database is what a lint run compares against, so it also decides which
objects the run analyzes. A PostgreSQL-family `--dev-url` carrying
`?search_path=<schema>` puts exactly that one schema under review:

- an object in a different schema raises no diagnostic and counts as no schema
  change, because it was never part of the state the run compares against;
- an unqualified reference resolves into the reviewed schema, so it stays under
  review, and so does a reference written out with the reviewed schema's own
  name;
- one statement is measured per object: `DROP TABLE users, other.audit_log;`
  under `search_path=public` reports `users` and counts one schema change;
- an index is measured by the schema of the table it is on whenever the
  statement names a table, because the index name is bare there:
  `CREATE INDEX idx ON app.users (id);` under `search_path=public` counts no
  schema change and raises no diagnostic, while the same statement on a
  `public` table counts one and raises `PG101`. `DROP INDEX idx ON app.t;` —
  MySQL's, MariaDB's and SQL Server's spelling — is measured the same way;
- a `DROP INDEX` that names no table is measured by the qualifier on the index
  itself, which is the only one the statement has: `DROP INDEX app.idx;` under
  `search_path=public` counts no schema change and raises no diagnostic, while
  `DROP INDEX public.idx;` and the unqualified `DROP INDEX idx;` each count one
  and raise `PG102`.

A `--dev-url` that names no schema puts the whole connected database under
review and filters nothing, which is also what every non-PostgreSQL dev URL
does. A `search_path` naming more than one schema is not a scope: it is read as
a single schema name, so it scopes nothing and every object stays under review.

An `ALTER TABLE`'s schema changes belong to its table's schema, never to the
column or constraint it names, and a `CREATE SCHEMA` is measured against the
reviewed schema by its own name.

The scope decision is made once per statement and drives both outputs, so a
statement the scope removed contributes neither a schema change nor a
diagnostic, and one it kept can contribute either. A diagnostic that names no
object at all — the rules that report a statement rather than the objects in
it — follows the decision already taken for the statement it belongs to: dropped
when the scope removed that statement, and otherwise reported, since there is
nothing to measure a scope against and a hazard must not be silenced on an
unestablished boundary. `ALTER TABLE app.users ADD CONSTRAINT …` under
`search_path=public` therefore reports nothing, where it used to raise `PG105`
about a change it had already counted as zero.

A statement is removed only when **every** table it names is out of review, not
only the one it alters. `ALTER TABLE app.child ADD CONSTRAINT c FOREIGN KEY
(pid) REFERENCES public.parent (id);` under `search_path=public` names two, and
validating that key holds a `SHARE ROW EXCLUSIVE` lock on `public.parent` for
the duration, so `PG306` is reported: the hazard lands on a table the run is
responsible for. The same statement referencing `app.parent` reports nothing.
This is one place the two outputs deliberately describe different statements —
the constraint lands on `app.child`, so the reviewed schema still counts zero
changes for it. A count of zero is not a statement of safety.

Silence is not exclusion. A statement that gives Ptah's SQL grammar no object to
read is left under review whatever schema it names, because a boundary that could
not be read must not be able to drop a diagnostic. That grammar boundary is why
`TRUNCATE app.users;` and `DROP SCHEMA app;` are reported under
`search_path=public` while counting no schema change.

`DROP INDEX` is not an example of it, and neither are `DROP VIEW`,
`DROP FUNCTION` and the other drops the parser reads: it models the statement, so
`DROP INDEX public.idx;` counts one schema change,
matching the pinned community binary and `DROP INDEX app.idx;` is
scoped out whole — no schema change and no `PG102`, which is also what the
community binary reports. Raising `PG102` for the `app` form
([`stokaro/ptah#1296`](https://github.com/stokaro/ptah/issues/1296)) says
nothing extra about the reviewed schema: the `public` form raises it either
way.

Two `DROP INDEX` forms are still outside the grammar. Both are refused by the
parser rather than half-recorded, so each counts no schema change and keeps its
diagnostics under every scope:

- PostgreSQL's multi-index `DROP INDEX a, b;`, which one `DROP INDEX` node
  cannot hold;
- SQL Server's backward-compatible `DROP INDEX t.idx;`, where the qualifier
  names the table rather than a schema. Reading it the way every other dialect
  spells the same text would scope the drop to a schema nobody wrote. Ptah
  renders SQL Server index drops as `DROP INDEX idx ON t`, which is read
  exactly.

Two constructs are still measured by a name that carries no schema, because
Ptah's parser records none for them. Measured on PostgreSQL 17.10 under
`search_path=public`, `CREATE TRIGGER trg … ON app.t;` counts one schema change
and raises `PG308`, and `CREATE POLICY p ON app.t;` counts one, where the pinned
community binary v1.3.0 counts no schema change and raises no diagnostic for
either. They over-report rather than under-report, and each is a warning at
exit 0, so a scoped run is never told less than the truth about its database.
They are listed here rather than left to be discovered. A sequence is measured
by its schema: `CREATE SEQUENCE app.s;` counts no schema change there.

The boundary applies to `ptah-compat migrate lint` only. Native
`ptah migrations lint` keeps every object under review, whatever the dev URL
selects, so the two surfaces deliberately disagree about scope.

The reason the boundary exists on the compatibility surface is that the tool it
replaces reviews only what the dev URL covers, and matching that is the whole
point of the surface. The reason it does not exist natively is that the
justification for it — an object outside the dev URL's reach was never in the
before-state the run compares against — describes a diff-based analyzer, and
Ptah's linter reads SQL text. That is why it reports `TRUNCATE` and
`DROP SCHEMA`, neither of which produces a diff. Scoped natively,
`DROP TABLE app."Users", app.audit_log;` under `search_path=public` reports
nothing and exits 0, on the one surface where no other tool can be consulted
about whether that is right.

### The schema-change count

The summary's schema-change count is recovered from Ptah's dialect-aware parse
of the DDL, the parser the replay and planner use, and is not a count of
statements or files. One statement can contribute:

- zero changes: an operational `INSERT`/`SELECT`, or a construct outside the
  DDL grammar;
- exactly one: a single `CREATE`, or an `ALTER TABLE` however many actions it
  holds, because they all change one table;
- several: a `DROP TABLE` naming several tables.

A table rename counts as two changes, because the old name stops naming an
object and the new one starts, while a column rename counts as one, because the
table it modifies stays the same object. An `ALTER TABLE` that renames its
table and adds a column counts two as well: the column is part of the table the
new name brings in. On SQLite, a table replacement through a `new_<table>` copy
counts as one change, as the community binary's SQLite analyzer counts it.

A statement the dev database shows to change nothing counts no change:

- an `IF EXISTS` drop of a table, an index or a column that is not there, or an
  `IF NOT EXISTS` creation of one that is;
- an `IF EXISTS` drop of a view or a trigger that is not there, and on
  PostgreSQL also of a type, a materialized view or a sequence;
- an enum label added `IF NOT EXISTS` that the type already has.

A drop of a kind the dev database read does not list in full, such as a
routine, a policy or an extension, is counted. The first version starts from
the empty dev database, so the same holds there.

The state a file starts from answers only until something changes it, so such a
statement is counted where an earlier statement of the same file names the
object or its table, drops or alters a schema, or cascades. It is counted too
where the state cannot be matched against the qualifier the statement writes,
such as an attached database on SQLite or another database on MySQL. SQLite's
`main.` names the schema the run reads, and so does the schema a PostgreSQL dev
URL's `search_path` reviews.

A directory's first file counts differently when it holds more than ten
statements. It counts one change per table, or other object that stands on its
own, that it leaves behind: twelve statements that create the tables `t1` to
`t10`, then create and drop `tmp`, are 10 schema changes, where the same twelve
in a later file are 12. An index, a column or a comment in that file counts
with its table, and an object it creates and drops again counts nothing, under
the bare name or one qualified by the schema the run reads: `CREATE TABLE
public.a` followed by `DROP TABLE a` leaves nothing behind. This is the count
the pinned community binary prints, whatever `--latest` selects.

The default surface counts a change to every kind of object Ptah models, so a
view, a trigger, a routine, a sequence, a policy or a privilege counts as one.
The community binary counts only what it reads off the dev database: tables
with their columns, constraints, indexes and comments, schemas, and enum types.
The drop of a type the dev database holds as a composite or a range type counts
nothing there. Under `PTAH_ATLAS_STRICT_COMPAT=1` the count is that one.
Native `ptah migrations lint` prints no count.

On PostgreSQL, `DROP SEQUENCE ... CASCADE` also removes every column default
that calls `nextval` on the sequence, a `SERIAL` column's default among them.
Each table that loses a default counts as one change on both surfaces, however
many of its columns the cascade reaches, so under strict mode the drop counts
the tables and not the sequence. A sequence outside the reviewed schema counts
nothing itself, and the tables inside it still count.

The defaults are read from the state the dev database holds before the file.
The count leaves a table out where the file may have changed its defaults
before the drop, or where that state cannot be matched against the drop, and
the community binary counts the table in each of these cases:

- an earlier statement of the file names the table;
- an earlier statement of the file names the sequence;
- an earlier statement hides its effect, such as a `DO` block or a `CASCADE`
  other than a sequence's;
- the drop qualifies the sequence by its schema and the dev URL sets no
  `search_path`: the read returns the sequence a default calls unqualified,
  and the run cannot tell which schema that is.

### Renames

A rename retires one logical name and introduces another. The two surfaces
describe that single event at different altitudes:

- `ptah-compat migrate lint` reports it as a destructive change to the retired
  name — `DS102` for `ALTER TABLE … RENAME TO`, `RENAME TABLE …` and MySQL's
  bare `ALTER TABLE … RENAME new_name`; `DS103` for `RENAME COLUMN` and its form
  without the `COLUMN` keyword. The diagnostic names the old name rather than the
  new one, carries the matching pre-migration-check suggested fix, is
  error-severity, and exits 1.
- Native `ptah migrations lint` reports `rollout/rename`, which explains the operational
  hazard and prescribes add-new/backfill/drop-old across releases. It stays a
  warning there.

Exactly one of the two is emitted per rename, so neither surface reports one
statement twice.

A statement renaming several objects follows the same two shapes the destructive
drops do. One `ALTER TABLE` renaming several columns — the MySQL multi-clause
form — produces one diagnostic naming every renamed column in clause order,
under a single suggested fix. One `RENAME TABLE` naming several pairs produces
one diagnostic and one suggested fix per renamed table, ordered by table name
compared byte-wise. Ordering is per statement: consecutive `ALTER TABLE … RENAME
TO` statements report in the order they are written.

Renaming an object the same migration file created reports nothing on either
surface: no deployed application version ever saw a name this migration itself
introduced.

Because the retired name is a destructive change, `-- atlas:nolint destructive`
suppresses a rename on the compatibility surface and `-- atlas:nolint
incompatible` does not.

Index, key and constraint renames are not reported at all: deployed application
code does not name them.

On the compatibility surface a rename also reports the column it **introduces**.
Renaming a `NOT NULL` column with no `DEFAULT` produces a second diagnostic —
`MF103`, "adding a non-nullable column will fail in case the table is not
empty" — naming the new column and the retired column's type. A `RENAME COLUMN`
statement carries neither that type nor its nullability, so this one is not read
from the migration text: `ptah-compat migrate lint` reads the schema state the
version starts from off the `--dev-url` database during the replay it already
performs, before the version runs and while the retired column still exists. A
run without `--dev-url` reports the retirement alone.

Three consequences follow from where the facts come from:

- The type is spelled the way the database canonicalizes it, not the way the
  migration writes it: `int` reports as `integer` and `varchar(20)` as
  `character varying(20)`.
- A retired column that is nullable, or that carries a `DEFAULT`, has no such
  diagnostic — the introduced column cannot fail on existing rows.
- A type whose diagnostic spelling Ptah has not measured keeps the diagnostic but
  prints Ptah's own labeled wording for it rather than a guess at the other
  tool's.

The two halves belong to different analyzers, so `-- atlas:nolint destructive`
silences the retirement and leaves the addition, and `-- atlas:nolint
data_depend` does the reverse.

Native `ptah migrations lint` reports no addition. It models a rename as a
rename, and a rename does not fail on a populated table, so `rollout/rename` stays its
single finding.

The report is written to stdout even when findings fail, and error-severity
findings still exit with code 1. The native `ptah migrations lint` output is
unchanged. Custom output is selected by `--format`, by `format.migrate.lint`,
or by Atlas's `lint { log = "…" }` template; an explicit CLI `--format` wins
over a project template, and a selected `--env` `lint.log` overrides a global
one.

The command captures the migration directory once before checking `atlas.sum`,
selecting `--latest` versions, replaying migrations, and rendering reports.
Checksum status, findings, statement metadata, and formatted output therefore
describe the same immutable inputs.

The `Replay Migration Files` step reports how many selected migration files
the dev database replayed, as the community binary does:
`Loaded 2 changes on dev database` names two files, whatever they contain.
Each `Analyze <file>` step counts that file's reports, one per analyzer that
raised anything: two destructive drops in one file are `1 reports were found
in analysis`, as on the community binary.

Ptah also validates and fully loads the migration provider, including Atlas
templates, before dropping any objects from the dev database. A malformed
migration directory therefore leaves the existing dev database state intact;
cleanup starts only after the replay plan is valid.

For the code-by-code status of the analyzer checks Atlas marks as Pro against
Ptah's lint rules, see [Lint rules](../../reference/lint-rules/).

A statement-local `-- atlas:nolint <selector>` suppresses the statement
directly below it. A blank line between the directive and the statement
detaches the two: the directive then suppresses nothing, exactly as the
community binary treats it.

The whole-file header form — a first nonempty `-- atlas:nolint <selector>`
line followed by a blank line — is enabled only under the `ptah-compat migrate
lint` compatibility profile. A bare file header ignores the file completely, so
it is absent from `.Files` and per-file analysis steps.

Supported analyzer selectors are `destructive`, `data_depend`,
`concurrent_index`, `incompatible`, and `nestedtx`. They name groups of rules,
and `ptah-compat` is the only command that reads `atlas:nolint`: native
`ptah migrations lint` refuses the directive and reads `ptah:nolint` with a
rule name or category, such as `-- ptah:nolint destructive/drop-column`.

A code selector names an Atlas check code. `DS102` silences
`destructive/drop-table`, `DS103` silences `destructive/drop-column`, and
`DS101` silences `destructive/drop-object`, the rule that reports the dropped
schema Atlas reports under that code. `CD101` silences
`integrity/drop-foreign-key` and `integrity/drop-untyped-constraint`. A code
silences the whole rule, including its findings that print under the rule's own
name. A rule Atlas has no check for is not reached by a code.

A code selector matches one code exactly and never widens into a family:
`-- atlas:nolint DS` and `-- atlas:nolint D` suppress nothing, while the native
`-- ptah:nolint destructive` silences the whole category. An unrecognized
selector is accepted and suppresses nothing, without a warning — the pinned
community binary behaves the same way, and matching it was chosen over
diagnosing the typo. Ptah's own `.ptah-lint.yaml` `disabled-rules` remains
strict and rejects a selector matching no registered rule.

Migrate-up safety keeps its native directive semantics: the whole-file Atlas
header never reopens the apply-time destructive gate.

## A migration directory held in a registry

Omit the selector to read `latest`. If you supply `tag` or `version`, give it
once and provide a nonempty value. Ptah refuses malformed queries before
it contacts the registry.

`--dir atlas://<repository>` reads the directory from an OCI registry instead of
from disk. The reference carries no registry host, so it resolves against the
namespace `PTAH_ATLAS_REGISTRY` names — the same resolution an `atlas.hcl`
`migration.dir` uses:

```bash
export PTAH_ATLAS_REGISTRY=ghcr.io/acme

ptah-compat migrate status --dir "atlas://app?tag=prod" --url "$DATABASE_URL"
ptah-compat migrate apply  --dir "atlas://app?tag=prod" --url "$DATABASE_URL"
ptah-compat migrate validate --dir "atlas://app?tag=prod"
ptah-compat migrate lint --dir "atlas://app?tag=prod" --dev-url "$DEV_URL" --latest 1
```

`tag` selects a moving tag and defaults to `latest`; `version` selects an
immutable one. Naming both is refused, because a tag moves and a version does
not.

**The directory is read-only.** `migrate hash`, `migrate new` and `migrate diff`
refuse against it and name the reference you typed:

```text
Error: atlas migrate hash writes to the migration directory, and atlas://app?tag=prod came from a
registry, which Ptah reads and does not write back to; write to a local directory and publish it
with `ptah migrations push`
```

That refusal does not need a reachable registry, and neither does the one for a
missing namespace — nothing is fetched until a verb reads the directory.

Publish the directory with `ptah migrations push`; the artifact is an ordinary
OCI one, pulled with ordinary registry credentials, and no hosted service is in
the path.

## Metadata commands and directory formats

Atlas-compatible migration metadata commands default to Atlas directory
format. `ptah-compat migrate hash`, `lint`, `new`, `set`, `status`, and
`validate` register `--dir-format` with Atlas's default value `atlas`.

All six accept every Atlas source layout — `golang-migrate`, `goose`, `flyway`,
`liquibase`, and `dbmate` — under either spelling Atlas accepts, and produce the
same `atlas.sum` from both:

```bash
ptah-compat migrate hash --dir "file://migrations?format=goose"
ptah-compat migrate hash --dir file://migrations --dir-format goose
```

Each layout covers a different set of source files, matching Atlas; see
[the compat command reference](../../reference/atlas-commands/) for the
per-layout rules and for the inputs that stay refused.

When both spellings are given, the `?format=` query wins, which is what Atlas
does. Values are matched verbatim on every CE-comparable path that resolves a
layout — the six above plus `diff` and `import`: `--dir-format ATLAS` and
`--dir-format " atlas "` are refused rather than normalized, and an empty value
selects the Atlas layout. A source-format resolver of its own on `migrate
import` would accept `FLYWAY` and `" flyway "` and read `?format=` with an empty
value as no selection, all three of which Atlas refuses
([#1235](https://github.com/stokaro/ptah/issues/1235) cell 9.8).

A rejected value is refused with the measured CE wording — `unknown dir format
"bogus"` — on all nine CE-comparable paths, `apply` included through its
`?format=` query. Fuller-surface commands such as `checkpoint`, `test`, `edit`,
`rebase`, and `rm` keep Ptah's longer diagnostic, which names the accepted
layouts.

`format` is the only `--dir` query key that selects anything. On the eight verbs
that accept a `--dir` query — `apply`, `diff`, `hash`, `lint`, `new`, `set`,
`status` and `validate` — any other key is ignored, as Atlas ignores it, and
named on standard error so a misspelled `?fromat=goose` does not quietly read
the directory in the Atlas layout. The exit code and standard output are
unchanged. Set `PTAH_STRICT_DIR_QUERY=1` to refuse an unrecognized key instead.
`migrate checkpoint`, `down`, `edit`, `rebase`, `rm` and `test` register `--dir`
as well and refuse any query on it, so the note never appears there; see
[the compat command reference](../../reference/atlas-commands/) for that split.

`migrate new` writes the selected layout rather than only reading it. The
created file names and their contents follow the source tool's own convention,
and `atlas.sum` is rewritten over the set that layout covers:

| `--dir-format` | files created | covered by `atlas.sum` |
| --- | --- | --- |
| `atlas` | `<version>_<name>.sql`, empty | the file |
| `golang-migrate` | `<version>_<name>.up.sql` and `.down.sql`, both empty | the `.up.sql` only |
| `flyway` | `V<version>__<name>.sql` and `U<version>__<name>.sql`, both empty | the `V` file only |
| `goose` | `<version>_<name>.sql` holding `-- +goose Up` / `-- +goose Down` | the file |
| `dbmate` | `<version>_<name>.sql` holding `-- migrate:up` / `-- migrate:down` | the file |
| `liquibase` | `<version>_<name>.sql` holding `--liquibase formatted sql` | the file |

Two inputs are refused on a non-`atlas` layout. A migration name is required,
because golang-migrate and Goose read no version from a file named by the version
alone. `--edit` is refused, which is what
Atlas does for a non-Atlas directory as well.

The `<version>` in every row of that table is the UTC `yyyyMMddHHmmss` second the
command ran in, and it is the same value `migrate diff` stamps. In an Atlas
directory, `migrate new` and `migrate diff` step forward only to get past a
version the directory already holds, never to get past the newest one. A directory
whose newest migration is dated in the future therefore receives today's version,
sorting below that migration, which is what Atlas was measured to do
([#938](https://github.com/stokaro/ptah/issues/938)).

In a directory of another tool, the new version has to run last for that tool,
which compares numbers, and for `migrate apply`, which reads file names in order.
The second the command ran in does so in a directory of timestamps. Behind
`1_a.sql` and `2_b.sql` it does not, because `2026` sorts in front of `2_`, so the
version is then the next number, `3`, with as many digits as the highest one has.
Behind `9_i.sql` the next number does not fit either, because `10_` sorts in front
of `9_`. Both commands then refuse and write nothing:

```text
no version for a new migration comes after 9_i.sql both as a number and in the order of the file names (tried 20261225180000 and 10); give every version the same number of digits, or convert the directory with `migrate import`, which does so
```

Atlas writes the timestamp in each of these directories. The next `migrate apply`
then refuses the file as added out of order, or runs it in the wrong place on a new
database.

The rule covers versioned files only. In a Flyway directory whose `R__` file is
applied, `migrate apply` refuses every versioned file added later as out of order,
whatever its version, as Atlas does. Run such a file with
`--exec-order non-linear`.

Two verbs bump past the newest migration instead, and each has a reason it must.
`migrate checkpoint`'s version has to outrank every migration it squashes, or a
fresh database bootstraps from the checkpoint and then applies a migration whose
SQL that checkpoint body already contains. `migrate rebase` moves a migration to
the END of history, so a version sorting below the newest one would not move it
at all. Into a directory holding `20200101000000_users.sql` and
`29991231235959_archived.sql`, checkpoint wrote `30000101000000_squash.sql`;
`migrate apply` against an empty database then ran that one migration and
produced both tables; and `migrate new` into that same directory took today's
second, sorting below the 2999 migration. One binary, two rules, on the one
directory shape that separates them.

Whichever rule applies, the step lands on a second that exists. `29991231235959`
plus one as an integer is `29991231235960` — sixty seconds past the minute,
which `time.Parse` refuses under the very layout the rest of the name uses — and
that is what the bump used to write, `29991231235961` on the run after it. Every
Atlas-layout version `migrate new`, `migrate diff`, `migrate checkpoint` and
`migrate rebase` write now reads back as the UTC second it looks like, so the
bump beside a `29991231235959` neighbor lands on `30000101000000` and then on
`30000101000001`, and two migrations created inside the same `:59` second land on
the next minute rather than on a sixtieth one.

`migrate rebase` was the last of those four to stamp that shape. It took a Unix
epoch for every layout, so moving a migration to the end of an Atlas directory
numbered `1_init.sql`, `2_second.sql` wrote a ten-digit `1786268355_init.sql`
beside fourteen-digit neighbors, and beside a `29991231235959` migration it wrote
`29991231235960` and then `29991231235961`. It now reads the same UTC clock the
other three do for an Atlas directory, and keeps the epoch for the paired ptah
layout described next, whose names cannot carry a fourteen-digit version at all.
`atlas migrate rebase --help` on the community binary prints `'atlas migrate
rebase' is not supported by the community version.` and exits 0, so there is no
measured stamping behavior to match here — the same position `migrate
checkpoint` is in.

Native `ptah migrations create --dir-format ptah` keeps the paired layout's own
rule, the clock or newest + 1, whichever is greater: nothing outside Ptah reads
that layout, so no compatibility argument moves it, and a version that only goes
forwards is the safer of the two. Its versions are ten digits, so they never
look like a timestamp and the calendar rule above does not apply to them. What
it will not do is walk past `9999999999`, the largest version its fixed-width
`NNNNNNNNNN` name can hold. It refuses instead, because the eleven-digit name it
used to write was one the reader silently skipped.

`migrate diff` writes every selected layout under both spellings. It writes the
forward and rollback pair for `golang-migrate` and `flyway`, one file with both
directive sections for `goose` and `dbmate`, and a Liquibase changeset with
`--rollback` lines. The refreshed `atlas.sum` covers the selected layout's file
set. `migrate apply` registers no `--dir-format` at all, matching Atlas, and
selects a converted source directory through `?format=` on `--dir`.

A Liquibase rollback line is written as `--rollback <SQL>`, the form Liquibase
runs. Atlas CE writes `--rollback: <SQL>`, which Liquibase reads as a comment,
so a changeset it writes has no rollback. Strict mode writes the same form as
the default; see
[Compatibility differences](../retained-divergences/#a-liquibase-rollback-written-by-migrate-diff).

Goose writes `-- +goose NO TRANSACTION` when either direction requires
no-transaction execution; its directive governs the whole file and therefore
both directions. Flyway uses a `.sql.conf` file, dbmate a `transaction:false`
section and Liquibase a `runInTransaction:false` changeset. With
golang-migrate each file must hold one statement, including the rollback.

`ptah-compat migrate set [version]` moves Atlas revision history to the
selected boundary without executing migration SQL. It preserves existing clean
rows through the target, inserts missing rows as manually set, keeps dirty-row
diagnostics with the combined applied and manually-set type, and removes rows
above the target. The version is one the directory holds, spelled as its file
names spell it: in an Atlas-format directory that includes a version that is
not a number, so `migrate set R` sets the history through `R__view.sql` by
default. With `PTAH_ATLAS_REPEATABLE_MIGRATIONS=1`, a target that would
record the file as version `R` is refused. A lower target removes any
existing `R` row. A version no file holds, `0` included, is refused as the pinned binary refuses
it, with `migration with version "0" not found`.

If revisions exist, omit the version to sync to the last file. With an
empty directory, omitting the version clears the recorded revisions. A
database without revisions needs an explicit version. Ptah verifies
`atlas.sum` before reading the history in either case.

In an Atlas-format directory both binaries order the versions as text, byte for
byte, so "through the target" and "above the target" follow that order. With
`1_a.sql`, `2_b.sql`, `10_c.sql` and `v1_x.sql`, `migrate set v1` lists the rows
it sets as `1`, `10`, `2`, `v1`, and `migrate set 2` then keeps `10` and removes
`v1` alone. The native `ptah migrations set` keeps the numeric order.

### Which verbs enforce `atlas.sum`

`apply`, `status`, `set`, `validate`, `new` and `diff` all verify the
directory's integrity file before doing anything else, with the same output on
all six ([#974](https://github.com/stokaro/ptah/issues/974),
[#1086](https://github.com/stokaro/ptah/issues/1086)). The refusal precedes the
database connection, so an unreachable `--url` or `--dev-url` does not hide it;
on `set` it precedes the positional-version check too, and on `diff` it precedes
`--to` and `--dev-url` being required at all. The empty-directory and
non-SQL-directory exemptions described under
[Apply a migration directory](#apply-a-migration-directory) apply identically,
so a CI bootstrap that creates an empty `migrations/` keeps working.

`new` and `diff` are the two that WRITE, so for them the gate is a preflight
rather than a check alongside the work: nothing is created, and no `atlas.sum`
is rewritten, on a directory the gate refuses. A `--dir` naming a directory that
does not exist yet is not a checksum error on either tool — both verbs create
it, which is how the first migration of a project gets written.

`apply`, `set`, `hash`, `validate`, `status`, `lint`, `new` and `diff` require
their command-line `--dir` to name a scheme:

```bash
ptah-compat migrate new add_users --dir migrations
# Error: missing scheme for dir url. Did you mean "file://migrations"?
```

The stderr line ends with the bytes `20 0a`: one ASCII space followed by the
line feed. Nothing is created, and no database is opened. The requirement applies
to `PTAH_DIR` as well as the flag.

For `migration.dir` in `atlas.hcl`, use `file://migrations`. The project
loader [also accepts a bare path](../retained-divergences/#a-directory-without-a-scheme-in-a-project-file).
The native
`PTAH_MIGRATIONS_DIR` is not read here; see
[Native environment variables](#native-environment-variables).

### A migration name cannot contain a path separator

The name becomes part of the file name, so a `/` in it selects a directory that
is not there. Both writing verbs refuse it and write nothing
([#1231](https://github.com/stokaro/ptah/issues/1231)):

```bash
ptah-compat migrate new "sub/dir_name" --dir file://migrations
# Error: atlas migrate new "sub/dir_name": migration name must be a single file
# name element, without a path separator
```

The community CLI refuses the same input, with the raw `open …: no such file or
directory` of the write it did not expect to fail; Ptah names the rule instead,
in the same words the foreign-layout path has always used. A space, a backslash
and `..` are accepted on an Atlas-layout directory, because they are accepted
there. Ptah also refuses a name that ends in `.down`, which it could not read
back as a new migration, and a name with a control character, such as a tab. A
listing of the directory does not show that character as it is, and a line break
also makes the directory fail its own checksum.

The refusal lands where the file would be written, which matters on
`migrate diff`: a diff that finds no changes writes nothing and never reaches
the name, so it still exits 0 — the same as the community CLI.

`lint` deliberately does not enforce it, but only for a *missing* integrity
file: linting a directory that has never been hashed is how you inspect one
before adopting it. It does not tolerate drift. On a hashed directory whose
migration was edited, added to, or removed from, both `lint` implementations
exit 1 on the checksum mismatch, so this is not a route for inspecting a
directory that has already drifted.

`down` enforces it too, and did not always. It reads a native Atlas directory
and executes rollback SQL from it, so a hashed directory whose migration was
edited is now refused there exactly as it is on `status`. Before that, `status`
exited 1 on such a directory while `down` reported normally and exited 0 —
integrity verification guarding the constructive direction and not the
destructive one, which is backwards, because `down` is the direction where the
result cannot be inspected afterwards.

The refusal is not a parity claim. The community binary refuses `migrate down`
outright, so there is no behavior to match: gating it cannot exit 0 where that
binary exits 1, and "matching is the floor, not the ceiling" is what leaves room
for the refusal. The two paths through the verb refuse with different text for
that reason. The default forward inherits the native refusal from
`ptah migrations down` and prints ptah's own drift report; `--format` runs the
shared optional-hash gate and renders the Atlas-format rollback report. An
unhashed directory remains usable, a drifted hashed directory is refused, and
`PTAH_ALLOW_UNVERIFIED_MIGRATION_DIR=1` permits the same explicit recovery as
native `down`, with a warning. Strict CE policy rejects that extension variable
and retains the CE refusal surface.

`checkpoint` also enforces it now, on the native verb the compat surface
forwards to. It was the worst of the ungated set: it replays the whole history
onto a shadow database and writes what it observed there into a new migration
under a fresh checksum, so drift was not merely executed but laundered into a
directory that verifies clean afterwards. The command now verifies and replays
one immutable snapshot, then its rooted writer refuses publication if the
directory no longer matches that snapshot before adding the checkpoint and
refreshing `atlas.sum`.

`rm`, `rebase` and `edit` remain divergent — they write an `atlas.sum` over a
directory whose previous contents were never verified, turning drift into
apparent cleanliness. All three are verbs the community binary refuses outright,
so like `down` they have no behavior to match; they are listed because the
hazard is the same one, not because a comparison exists. No issue tracks closing
that gap yet. `new` and `diff` used to be on this list and were
gated by [#1086](https://github.com/stokaro/ptah/issues/1086); the predicate
they now share is the one described above, so the remaining four need a decision
about the missing-`atlas.sum` case rather than new machinery.

With `--env`, it reads `env.url`, `migration.dir`, and
`migration.revisions_schema` from `atlas.hcl`; explicit `--url`, `--dir`, and
`--revisions-schema` flags keep CLI precedence. `ptah-compat migrate status`
also accepts `--revisions-schema` and runs against Atlas revision-table
metadata. It only reads, as Atlas does: against a database with no revision
table it reports every file pending and creates neither the table nor the
schema or database that would hold it.

A pre-apply check sequence for CI looks like:

```bash
ptah-compat migrate hash --dir file://migrations
ptah-compat migrate new add_users --dir file://migrations
ptah-compat migrate validate --dir file://migrations --dev-url "sqlite://dev.db"
ptah-compat migrate status --url "$DATABASE_URL" --dir file://migrations
```

## Import from other tools

`ptah-compat migrate import` converts a local `file://` migration directory from
an Atlas-supported format into a separate Atlas single-file directory and
writes `atlas.sum`:

```bash
ptah-compat migrate import \
  --from "file://flyway?format=flyway" \
  --to "file://migrations"
```

A successful compatibility import writes nothing to stdout. Inspect the
destination directory and its `atlas.sum` to see what was written, rather than
reading a progress message. Rejections, and warnings about what the import left
out, go to stderr.

The command is intentionally fail-closed: use a destination directory different
from the source directory, and start with a destination that does not already
contain `.sql` migration files or `atlas.sum`.

### Versions of the imported files

An Atlas directory runs in file-name order, and `migrate new` and `migrate diff`
name a file after the current time. The import therefore picks names that sort in
the order the source tool runs its files, and in front of any file you add later.
Their versions are also smaller numbers than the current time, so that a file you
add later is pending after a `--baseline`:

| Source | Imported files | Why |
| --- | --- | --- |
| `000001_a.up.sql`, `000002_b.up.sql` | `000001_a.sql`, `000002_b.sql` | The versions already sort in order, so they are kept. |
| `V1__a.sql`, `V2__b.sql` | `01_a.sql`, `02_b.sql` | `2_` sorts behind `2026...`, so the numbers get a zero in front. |
| `1_a.sql`, `2_b.sql`, `10_c.sql` for Goose | `01_a.sql`, `02_b.sql`, `10_c.sql` | Goose runs 2 before 10. |
| `V1.5__a.sql`, `V1.7__b.sql` | `1.5_a.sql`, `1.7_b.sql` | The versions already sort in order. |
| `V1.9__a.sql`, `V1.10__b.sql` | `01_v1_9_a.sql`, `02_v1_10_b.sql` | No padding orders these, so the files are numbered, and the name keeps the version. |
| `20240101120000123_a.sql`, `20240201120000456_b.sql` | `01_v20240101120000123_a.sql`, `02_v20240201120000456_b.sql` | Timestamps with milliseconds are larger numbers than the current second. |
| `V1__a.sql`, `R__views.sql` | `01_a.sql`, `02_views.sql` | A repeatable has no version, so it takes the next number. |

Where the import spells a version in another way, a warning on stderr names the
file and both spellings. `migrate apply` takes either `--baseline 02` or
`--baseline 2` for the second directory. Atlas takes `--baseline 02` alone.

A database whose revision table already records the source versions, because
`migrate apply` ran the source directory, holds `2` where the imported directory
holds `02`. `migrate apply` refuses that history and prints the `UPDATE` that
respells it.

Import gives each repeatable a distinct version after the versioned files,
in description order. Each runs once in the imported directory. Editing a
repeatable in that directory does not make it run again.

A warning on stderr names every SQL file the import leaves behind, with the reason:
a file whose name the source tool does not take for a migration, a version that a
Flyway baseline replaces, and a rollback. A file the source tool does run
[refuses the import](#a-file-the-source-tool-runs-and-atlassum-does-not-cover).

### Liquibase changelogs

For Liquibase formatted SQL, a directory containing only numbered SQL names
keeps the one-source-file-to-one-Atlas-file conversion. If any covered SQL file
has a conventional name such as `changelog.sql`, the importer parses the entire
covered SQL set as formatted SQL, orders files lexically and changesets by
appearance, and writes global versions `1..N` with the changeset author and ID
in each file name. The numbers are padded with zeros as in the table above, so
an 11-changeset stream is named `01_...` through `11_...` and `atlas.sum` keeps
the same order as Liquibase. A headerless or malformed member refuses the whole
import before the destination is created. The resulting numeric Atlas directory
and its `atlas.sum` validate and apply under both Ptah and Atlas CE.

Liquibase XML, YAML and JSON changelogs are read through the same changeset
parser as the native `ptah migrations import`, with the same refusals; Atlas CE
reports `nothing to import` for them. The numbered-only conversion copies each
file whole, and reads it first, on import and on `migrate apply`, which reads
the directory the same way. Both conversions read a changeset as Liquibase
does, where Atlas CE copies it and runs all of it:

- A changeset Liquibase runs on one database only, or runs again after its first
  run (`dbms`, `runAlways`, `runOnChange`), refuses the conversion by name.
- A changeset with `runInTransaction:false` becomes a no-transaction Atlas
  migration, which Atlas CE runs in a transaction instead.
- A changeset with `ignore:true` is left out of a conventional import and named
  in a warning on stderr; a numbered file holding one is refused, since a copy
  cannot leave it out.
- An `--ignoreLines` directive and the lines it skips are left out.
- A changeset's rollback is left out, since an Atlas migration is up-only, and
  the warning about dropped rollbacks names the changeset and its file. This
  holds for `--rollback` lines, for a `/* liquibase rollback` block and for the
  `rollback` of an XML, YAML or JSON changeset. A rollback of `empty` or
  `not required` runs nothing, and is not named. The block ends at the first
  line that ends in `*/`, as Liquibase ends it, which is not always where a SQL
  comment ends.
- A property reference such as `${tbl}` refuses the conversion, since Liquibase
  fills it in from the environment it ran in.

### Checksum of the source directory

**The source directory's `atlas.sum` is verified first.** If the source carries
one, it must cover the source before anything is converted, and the source
checksum is checked ahead of the destination rules above — a tampered source is
refused whatever the destination looks like, and no destination directory is
created. If the source carries no `atlas.sum` at all, the import proceeds: a
directory another tool wrote has never been hashed, and importing it is what
this verb is for. See
[Integrity and safety](../../versioned/integrity-and-safety/).

The native `ptah migrations import` converts the same source formats into
Ptah-native migrations instead; see
[Import from another tool](../../versioned/import/).

## Format template fields

A verb refuses a template helper the pinned community binary does not define on
it, with that binary's error, such as `function "upper" not defined`.
`migrate apply` has the shared set: `json`, `json_merge`, `add`, `indent_ln`,
`upper` and the color helpers. `migrate lint` has no `indent_ln`, `json_merge`
or `upper`, `migrate status` has no `add`, `indent_ln` or `upper`, and `migrate
diff` has `sql` alone.
[`PTAH_ATLAS_TEMPLATE_EXTENSIONS=1`](../../reference/extension-variables/#ptah_atlas_template_extensions)
gives every verb the shared set. The color helpers `cyan`, `green`, `red`
and `yellow` accept a format string and arguments, such as `{{ yellow "%d" 3 }}`.
With no arguments they keep literal percent signs. `redBgWhiteFg` joins its
arguments as plain text. On `migrate lint`, use `lower`, `join`, `maxWidth`,
`repeat`, `sub` and `underline` to lay out diagnostics. On `migrate status`,
`{{ default . }}` prints the standard text report.

**`ptah-compat migrate apply --format`**

- Top level: `.Driver`, `.URL`, `.Dir`, `.Env`, `.Pending`, `.Applied`,
  `.Current`, `.Target`, `.Start`, `.End`, `.Error`, and JSON `.Message` for
  successful or no-op reports.
- Each `.Pending` and `.Applied` entry: `.Name`, `.Version`, `.Description`.
  Applied entries also expose `.Applied`, `.Skipped`, `.Checks`, and statement
  `.Error`.
- In a Flyway directory `.Name` is the file name the directory holds, such as
  `V1.5__b.sql` or `sub/V2__c.sql`, `.Version` is the exact Flyway token, and
  `.Description` is the text after the first `__` as the file name spells it.
- `.Applied` on an applied entry lists each statement the file sent, as the
  file spells it: a comment above the statement is left out, a comment inside
  it is kept, and the terminating `;` is kept where the file wrote one. A
  delimiter the file declared with `-- atlas:delimiter` or `DELIMITER` is left
  out. A file that failed lists the statement the database refused last, and
  that entry is the same text as the file's `.Error.Stmt`.

**`ptah-compat migrate diff --format`**

- `.Changes`, plus the `sql` helper for generated migration SQL, as on the
  pinned community binary. `.MarshalSQL` and the shared helpers need
  [`PTAH_ATLAS_TEMPLATE_EXTENSIONS=1`](../../reference/extension-variables/#ptah_atlas_template_extensions).
- Each change: `.Cmd`, the statement, and `.Comment`, the change comment
  written above it.

**`ptah-compat migrate lint --format`**

- Top level: `.Env.Driver`, `.Env.URL`, `.Env.Dir`, `.URL`, `.Schema`,
  `.Steps`, `.Files`, `.TotalFiles`, `.TotalChanges`, and `.DiagnosticsCount`.
- `.Env.Dir` is the directory as `--dir` or `atlas.hcl` gives it, cleaned.
  `file://migrations` and `file://./migrations` both give `migrations`; an
  absolute path stays absolute.
- `.URL` is the address of a published report. Ptah publishes none, so it is
  empty.
- `.Schema.Current` and `.Schema.Desired` are the dev database's schema in HCL
  before and after the analyzed versions. Both are empty, and `{{ json .Schema }}`
  prints `{}`, when the run stops at `atlas.sum` or in the replay.
- `.TotalFiles` counts the migration files in `.Files`, so it is `0` after an
  `atlas.sum` failure. `.TotalChanges` is the schema-change count of the text
  report's summary. `.DiagnosticsCount` counts the diagnostics in
  every report.
- Each step entry: `.Name`, `.Text`, `.Error`, and `.Result`.
- Each file entry: `.Name`, `.Text`, `.Reports`, `.Error`, `.Findings`,
  `.Line`, and `.SuggestedFixes`. In a directory of another layout a file
  entry is the source file the directory holds: `.Name` is its name, such as
  `V1.5__b.sql` or `2_b.up.sql`, `.Text` is the file as written, and each
  diagnostic's `.Pos` is an offset into that text. The text report's
  `-- L<n>:` is the line of that file too. In a goose or dbmate file this
  differs from the pinned binary; see
  [A finding in a goose or dbmate file](../retained-divergences/#a-finding-in-a-goose-or-dbmate-file).
- A file's `.Error` is the replay error, or the headline of each report that
  holds an error, joined with `; `. A `DROP TABLE` gives
  `destructive changes detected`.
- `.Line N` is the line of `.Text` that byte offset `N` falls on, so
  `{{ $file.Line .Pos }}` turns a diagnostic's position into a line number. An
  offset outside `.Text` fails the template and the run exits `1`.
- `.SuggestedFixes` lists the fixes of every diagnostic in the file, each with
  `.Message` and `.TextEdit`. No fix Ptah suggests carries a text edit, so
  `.TextEdit` is empty.
- Each report: `.Text` and `.Diagnostics`. Each diagnostic: `.Pos`, `.Text`,
  `.Code`, and `.SuggestedFixes`.
- `.Findings` is Ptah's own record of each finding. The pinned binary has no
  such field.

**`ptah-compat migrate status --format`**

- Top level: `.Env.Driver`, `.Env.URL`, `.Env.Dir`, `.Available`, `.Applied`,
  `.Pending`, `.Current`, `.Next`, and `.Status`.
- `.Env.Dir` is the directory URL. When the URL has no `format`, it carries the
  layout of `--dir-format` or of `migration.format`.
- Each available and pending migration file entry: `.Name`, `.Version`, and
  `.Description`. In an Atlas-format directory, files are listed by name, byte
  for byte, which is the order they run in: `10_b.sql` comes before `1_a.sql`,
  and `R__view.sql` after the numbered files. A Flyway directory lists them in
  the numeric order it runs them in. `.Description` is the text after the first
  underscore of the name, verbatim, so `R__view.sql` is `_view` and `1.sql` has
  none.
- Each applied revision entry: `.Version`, `.Description`, `.Type`, `.Applied`,
  `.Total`, `.ExecutedAt`, `.ExecutionTime`, `.Error`, `.ErrorStmt`, and
  `.OperatorVersion`. Revisions are listed by version string, so `10` comes
  before `2`, and `.Description` is the one the revision table holds. A row
  keeps the description it was written with: a row that records `view` for
  `R__view.sql`, as an earlier ptah-compat or the native
  `ptah migrations up --revision-format atlas` writes it, is not rewritten,
  and a fresh `ptah-compat migrate apply` writes `_view`. On SQLite
  `.ExecutedAt` is the writer's local time with its offset, as the pinned
  binary writes it, and reads back with that offset under any `TZ`.

**`ptah-compat migrate down --format`**

- `.Env`, `.Planned`, `.Reverted`, `.Current`, `.Target`, `.Total`, `.Start`,
  `.End`, and `.Error`.

The version strings in `.Current`, `.Target`, `.Planned` and `.Reverted`
keep leading zeros from the migration files.

After an interrupted rollback, `.Reverted` lists committed reversals
followed by the failed migration and its error. If Ptah cannot read the
remaining history, the report includes that error.

The shared report shape and URL redaction rules are in
[Atlas-compatible output and redaction](../output-and-redaction/).

## Next steps

- Inspecting, diffing, or applying schemas instead of migrations:
  [Atlas schema commands](../schema-commands/).
- Deciding whether the native lifecycle fits better:
  [Versioned migrations](../../versioned/overview/).
- Checking what this surface does and does not prove:
  [Conformance](../conformance/).
