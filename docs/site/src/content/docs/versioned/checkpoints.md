---
title: Checkpoints
description: Squash migration history into a cumulative-schema checkpoint that fresh databases bootstrap from.
type: how-to
audience:
  - "database-engineer"
  - "ci-operator"
readerQuestion: "How do I squash migration history into a cumulative-schema checkpoint that fresh databases bootstrap from?"
goal: "Create a checkpoint and verify fresh-database bootstrap."
sourceOfTruth:
  - "internal/cli/migrations"
  - "migration"
generated: false
overlaps: []
disposition: keep
owns:
  - cli-ptah-migrations-checkpoint
---

As a migration directory grows, every fresh database — a CI job, a new
developer machine, a throwaway shadow database — replays the whole history,
including long-dead intermediate DDL for columns and tables that were later
dropped or renamed. A **checkpoint** captures the cumulative schema at a version
so a fresh database can bootstrap from that snapshot and skip the squashed
history, while an already-migrated database ignores the checkpoint and keeps
applying only genuinely pending migrations.

Atlas keeps `migrate checkpoint` in its proprietary Pro build (an Atlas account
and the closed-source binary). Ptah provides checkpoints as an MIT, local,
no-account, embeddable capability.

## Create a checkpoint

`ptah migrations checkpoint` replays the whole directory on an ephemeral
**shadow database**, introspects the resulting schema, and writes a checkpoint
migration whose up body is the full cumulative schema:

The shadow connection's live capabilities and server-resolved identifier
equivalence snapshot are retained through checkpoint planning, including SQL
Server locale, accent, case, kana, and width semantics.

```bash
ptah migrations checkpoint \
  --migrations-dir ./migrations \
  --shadow-db postgres://user:pass@localhost/shadow
```

The project settings `migration.dir`, `schemas`, `migration.connect_timeout`
and `migration.migration_lock_timeout` supply defaults for the directory,
schema selection, connection timeout and shadow lock timeout. Explicit flags
take precedence. A shadow database without advisory locks reports a note
and continues the replay.

When replay fails, the error identifies the migration and failed statement.
For example, dropping a missing PostgreSQL column reports the failed SQL and
the database error. A schema mismatch means replay finished and the resulting
schema differed from the desired one.

The shadow database is dropped and replayed from scratch, so it must be an
ephemeral, disposable database — never a real environment. Ptah refuses one
that holds anything the reset would drop, and empties it again when the command
finishes. The dialect is
inferred from the shadow database URL; pass `--dialect` only to assert it
explicitly. Use `--dry-run` to print the checkpoint SQL without writing files:

```bash
ptah migrations checkpoint --migrations-dir ./migrations \
  --shadow-db "sqlite://$(mktemp -u).db" --dry-run
```

A checkpoint writes the read of the shadow database as the schema the history
leaves, so a read that could not establish part of it is refused rather than
written as a checkpoint that leaves the part out. The error names each part
and the reason, and, where the server refused the read, the grant that lets
the connection's user read it. The parts differ by engine:

- On ClickHouse the check covers skipping indexes, refresh schedules,
  workload entities, settings profiles, named collections, access catalogs,
  materialized view storage, the
  security clause of views, and unmodeled objects. A replay confined to the
  shadow database can withhold the access catalog as described in
  [Managed ClickHouse](#managed-clickhouse).
- On an engine a provider serves, a part is one the provider did not describe
  for any reason but the read's scope: one it did not inspect, cannot read or
  could not resolve, such as the YDB roles and memberships of a server that
  refuses to list its principals, and a table the provider found and does not
  describe. A kind the provider did not inspect or could not resolve is a part
  whatever its provenance, `derived-from-target` included, because the
  provider did not look at a kind the engine can hold.
- The provider's own storage is not a part: the revision tables and the lock
  object the replay writes on the shadow database. The provider's read reports
  their names as reserved storage, on each object kind the name could hold,
  and the checkpoint leaves them out of the file.
- A kind the provider cannot read, recorded with reason `unsupported` and
  provenance `derived-from-target`, is not a part. The record says the engine
  can hold such objects, not that the database holds one, as the Spanner
  provider records every change stream on every read. The checkpoint is
  written, and it says what it leaves out: a note on stderr names the kind and
  says that an object of that kind the history creates is not in the file,
  and the file opens with the line a document made from the read carries, so
  a later reader of the file does not take the absence for a removal:

  ```text
  -- ptah:not-described change_stream reason=unsupported provenance=derived-from-target
  ```

An object that belongs to the server rather than to the database, such as a
ClickHouse workload entity or a role, survives the reset of the shadow
database. The checkpoint reads the shadow database once before the replay,
leaves out of the file what that read found, and names it on stderr.

In PostgreSQL the checkpoint compares schema privileges granted to `PUBLIC`
before and after replay. If the history leaves `USAGE` on schema `public`
unchanged, neither file changes it. A history that revokes `USAGE` writes the
revoke in the up file and the matching grant in the down file.

A role the server held stays in the file when the history's SQL names it, in
any letter case and inside a string or a comment too, or when something the
replay created refers to it: a grant on a table or a view the replay created,
the owner of an object it created, or a row-level security policy. So a history
that runs `CREATE ROLE IF NOT EXISTS` writes the same file on a server an
earlier run left the role on, and two checkpoints of one history on one shadow
server write the same file. The grants and memberships of a role the
checkpoint leaves out are left out with it. A role the history creates under a
name its SQL does not spell, such as one built by dynamic SQL, is left out by a
second run unless something the replay created refers to it.

On MySQL and MariaDB, a read of the shadow database names the object of each
grant with the shadow database's name. The checkpoint writes the table, the
column or the routine alone, as it writes the tables themselves, and a grant on
the database itself as `GRANT ... ON *`, which names the database the replay
selects. So it replays into a database of any name. A role's `EXECUTE` and
`ALTER ROUTINE` on a function or a procedure are carried as
``GRANT EXECUTE ON FUNCTION `f1` TO `r` ``. A grant the read does not describe
is not carried: a grant to a login rather than a role, a grant on every database
(`ON *.*`) or on a database name pattern, and MariaDB's `SHOW CREATE ROUTINE` on
a routine, which the server does not record in `mysql.procs_priv`.

| Flag | Purpose |
| --- | --- |
| `--shadow-db` | Ephemeral database the directory is replayed into (required). |
| `--migrations-dir` | Directory to checkpoint (default `./migrations`). |
| `--version` | Checkpoint version; defaults to one above the newest migration (`ptah` format) or a UTC timestamp raised to that bound when the bound is higher (`atlas` format). Must be positive and above every existing version; at most ten digits under `ptah`, and never exactly ten rendered digits under `atlas`. |
| `--description` | Description used in the file name (default `checkpoint`). |
| `--tag` | Tag stored after the directive of an Atlas-format checkpoint, such as `v1.0`. |
| `--dialect` | Asserted dialect; inferred from the shadow database when omitted. |
| `--schemas` | Comma-separated schemas to introspect. |
| `--dir-format` | Checkpoint convention: `ptah` (default) or `atlas`. `auto` is refused. |
| `--data-table` | Reference table whose rows the checkpoint carries, as `table` or `schema.table`. Repeatable. |
| `--retain-clickhouse-profile-setting` | Keep supported settings from the ClickHouse shadow user's settings profile. Comma-separated, repeatable; `auto` keeps every supported one. |
| `--dry-run` | Print the checkpoint SQL instead of writing files. |

## Managed ClickHouse

If the provider fixes the shadow user's settings profile, name each supported
setting that the checkpoint may keep at its effective value, or pass `auto`:

```bash
ptah migrations checkpoint --migrations-dir ./migrations \
  --shadow-db "$SHADOW_DB_URL" \
  --retain-clickhouse-profile-setting http_send_timeout,http_receive_timeout \
  --dry-run
```

Every command that replays a history takes the flag. For its rules, see
[A settings profile you cannot change](../../databases/clickhouse/#a-settings-profile-you-cannot-change).

If the shadow account cannot read roles, grants, role memberships, or row
policies, the checkpoint writes `ptah:not-described` directives for the
inaccessible kinds and names them on stderr. Those directives preserve the
distinction between an inaccessible catalog and an empty catalog. If row
policies are inaccessible, `--data-table` refuses because they can filter the
reference rows. A replay trusted to change server-wide objects requires a
readable access catalog.

## Reference rows a fresh database needs

A schema-only checkpoint is enough until a migration after it reads a row an
earlier migration inserted. A fresh database bootstrapped from the checkpoint
never ran that earlier migration, so the row is not there, and the later
migration updates nothing while reporting success.

`--data-table` puts those rows in the checkpoint:

```bash
ptah migrations checkpoint \
  --migrations-dir ./migrations \
  --shadow-db "sqlite://$(mktemp -u).db" \
  --data-table regions \
  --data-table reference.currencies
```

The rows are read from the shadow database **after the replay**, so they are the
rows this history produces at the checkpoint's own version. This matters more
than it sounds: a migration after the checkpoint may read a column later
renamed, or a reference value later retired, and a checkpoint that carried
today's declarations would hand a fresh database values that no migration after
it was written against.

A bare table name selects the shadow connection's default schema. If only
another schema has that table, name it as `schema.table`. Ptah uses the
same table for the columns, primary key, sequence counters and rows.
Generated columns stay out of the inserts so the database recomputes them.
Ptah refuses a generated column in the primary key.

SQLite checkpoints keep a stored BLOB as a hexadecimal SQL literal, including
when the column is declared as `JSONB`, `UUID`, or another type.

Each `-- ptah:checkpoint-data <table> rows=<n>` marker introduces
`INSERT` statements after the schema. Ptah creates triggers afterward
so they cannot duplicate rows or cause key conflicts during replay.

Include every parent table that a carried row references. For example,
if a row in `cty` references `reg`, Ptah requires `--data-table reg`.
An empty table or a foreign key containing SQL `NULL` needs no parent.

Ptah inserts parents first regardless of flag order. Within a table,
it sorts the rows and follows self-references, including implicit
references to the primary key. A cycle among listed tables or between
distinct rows stops checkpoint generation.

A binary column is written as a hexadecimal literal in the engine's own
spelling: `'\x5cff41'::bytea` on PostgreSQL and CockroachDB,
`X'5cff41'` on MySQL, MariaDB and SQLite, and `0x5cff41` on SQL Server. A fresh
database receives the bytes the history wrote, including bytes that are not
valid text. On MySQL and MariaDB this includes a spatial value's SRID
and geometry. Ptah writes `BIT` as an unsigned integer. On SQL Server
it writes a `uniqueidentifier` as a lowercase GUID. Declared rows use
the same forms for comparison.

On YDB the provider writes every value in its column's type as the replayed
table has it, `Decimal('1.5', 22, 9)` or `Timestamp('2026-01-02T03:04:05Z')`, because YQL
does not convert a literal to the column's type. The shadow database is a dev
realm in the database the URL names; see
[YDB](../../extend/providers/ydb/usage/#dev-shadow-and-scratch-databases).

The rows keep the ids the history gave them. On PostgreSQL, CockroachDB and
YugabyteDB an explicit id leaves the sequence of a serial or identity column
where it starts, so after a table's rows the checkpoint moves each such
sequence past the largest id:

```sql
SELECT setval(pg_get_serial_sequence('"regions"', 'id'), max("id")) FROM "regions" HAVING max("id") >= 1;
```

The next row a fresh database inserts without an id takes the one after it. An
identity that starts elsewhere is compared with its own first value, and one
that counts down is moved past its smallest id with `min` and `<=`. The schema
declares each identity with its sequence's options (start, increment, bounds,
cache and `CYCLE`), so the fresh database numbers rows the way the history's
does. On CockroachDB the cache of every sequence is read from
`pg_sequences.cache_size`, because `pg_sequence.seqcache` reads 1 there.
CockroachDB keeps a cache per node, which `CACHE n` sets, and one per session,
which `PER SESSION CACHE n` sets. The checkpoint writes each cache in its
scope, for a sequence of its own and for an identity, so the fresh sequence
caches the way the history's does.

A sequence that more than one carried column draws from, or that a column
draws from through a `nextval` default without owning it, is moved once, after
the rows of every table, past the largest id of all of them, two columns of one
table included:

```sql
SELECT setval('"shared_seq"', max(seed.value)) FROM (SELECT "id" FROM "orders" UNION ALL SELECT "id" FROM "refunds") AS seed (value) HAVING max(seed.value) >= 1;
```

The sequence is the one the shadow database's catalog links the default to,
not the name the default's text prints: PostgreSQL prints a sequence on the
reading session's `search_path` without its schema. A sequence in a schema the
checkpoint does not read is refused, since the checkpoint cannot create it;
name its schema in `--schemas`. A table that draws from the sequence another
table's column creates is created after that table.

MySQL, MariaDB and SQLite move their counter past an explicit value
themselves, and take no statement.

A table that does not exist at the checkpoint's version is refused, and so is a
table with no primary key: rows with no identity are not rows this mechanism can
promise to reproduce. A table with a column that refuses an explicit value is
refused as well, because a fresh database could not take its rows: an identity
`GENERATED ALWAYS` on PostgreSQL, CockroachDB, YugabyteDB and Oracle, and an
`IDENTITY` column on SQL Server.

A checkpoint written without `--data-table` is schema-only, exactly as before.

## File format

A checkpoint is an ordinary Ptah migration pair carrying a `.checkpoint` marker
between the description and the direction:

```text
0000000042_squash.checkpoint.up.sql
0000000042_squash.checkpoint.down.sql
```

The description (`squash` here) comes from `--description` and defaults to
`checkpoint`.

The up body is the full cumulative `CREATE` schema in dependency order; the down
body drops it in reverse. The marker is recognized by discovery and parsing
without changing how ordinary `up`/`down` files are read, so a checkpoint and
the historical migrations it squashes coexist in one directory.

On MySQL and MariaDB, `ptah migrations up` refuses a view, trigger, routine or
event definition in its default transaction mode, `file`. A checkpoint whose up
body holds one begins both bodies with `-- +ptah no_transaction`, so it applies
without `--tx-mode none`. DDL commits on its own there, so the file gives up
nothing a transaction would have kept.

`--dir-format atlas` writes the Atlas convention instead: a single up-only file
named `<version>_<description>.sql` whose **first line** is the
`-- atlas:checkpoint` directive, with `atlas.sum` refreshed rather than
`ptah.sum`. The version is a UTC timestamp (`20060102150405`), as Atlas writes
it. Ptah raises the timestamp to exceed the largest version number and
sort after the last file by name. For example, a timestamp starting with
`2` sorts before `3_b.sql`. An explicit `--version` must also sort after the
files the checkpoint covers. If no numeric version can follow the last name,
Ptah refuses to write the checkpoint.

A `.sql` file in a subdirectory is not part of an Atlas-format directory: the
checkpoint leaves it out and names it on standard error. A checkpoint the
migrator would refuse in transaction mode `file` carries
`-- atlas:txmode none` on the line after the checkpoint directive. There is no
down body — the Atlas format is up-only, so an Atlas-format checkpoint is not
reversible. See
[Atlas-compatible surface](#atlas-compatible-surface) below.

## How a checkpoint applies

The behavior depends entirely on whether the target database has any applied
migrations, so the same directory does the right thing everywhere.

- **Fresh database** (empty revision table): `ptah migrations up` runs the
  newest checkpoint's up body, then applies only migrations at or after the
  checkpoint version. The squashed pre-checkpoint migrations are never run
  individually — the checkpoint's own revision row records that history as
  satisfied, so no per-migration rows are written for them.
- **Already-migrated database** (non-empty revision table): the checkpoint is
  ignored entirely and history is applied unchanged. A checkpoint never runs on
  a database that already has migrations applied.

`ptah migrations status` reflects the same decision, so a fresh database lists
the checkpoint plus post-checkpoint migrations as pending, and an already-migrated
database does not list the checkpoint as pending.

Because selection is driven by the checkpoint's own applied state rather than a
separately written baseline, the model is crash-safe: an interrupted bootstrap
resumes to the same end state on the next `up`.

## Integrity

Checkpoint files are covered by the directory's integrity file exactly like
ordinary migrations, so `ptah migrations checkpoint` rewrites it after writing
the checkpoint and a tampered checkpoint fails `ptah migrations validate`. That
is `ptah.sum` for the Ptah convention and `atlas.sum` for `--dir-format atlas`.
Commit the checkpoint files and the updated sum together.

The command captures the directory once before the shadow replay, verifies that
snapshot, and executes the same bytes. The rooted checkpoint writer compares
the directory it holds with the authorized snapshot before it creates the
checkpoint, then compares the expected snapshot-plus-checkpoint before it
publishes the sum. The sum is computed from that expected state. If prior
history changed during the run, the write is refused so a new checksum cannot
launder unverified bytes.

With `--edit`, the command binds the migration directory before opening the
editor. After the editor exits, it accepts changed bytes only in the checkpoint
files created by this run. Every preexisting migration and metadata file must still
match the snapshot that produced the checkpoint; otherwise the command refuses
instead of refreshing the checksum over unrelated concurrent changes. The
edited checkpoint bytes and the replacement checksum are read and published
through that same bound directory.

A directory must carry only one integrity file. Checkpointing a `ptah.sum`
directory under `--dir-format atlas` (or an `atlas.sum` directory under
`--dir-format ptah`) would leave both behind, which `--dir-format auto` refuses
to read, so the command rejects it before writing anything.

An **unhashed** Ptah directory has no sum file to detect, so the same refusal is
also made on file shape: `--dir-format atlas` is rejected whenever the directory
holds Ptah-convention migrations at all. Otherwise the checkpoint would be
written and then stay permanently invisible — discovery reads the Ptah pair and
never sees it, while `validate` finds the `atlas.sum` and reports the directory
as sound.

## Rollback boundary

A checkpoint's down body is meaningful only for a database that bootstrapped
from it. History below the checkpoint boundary no longer has individually
applied migrations to reverse, so `ptah migrations down` to a version between
the checkpoint and the squashed history fails with a clear error rather than
silently doing nothing. You can roll back to the checkpoint boundary, or all the
way to `0` to drop everything (which runs the checkpoint's down body); to land on
an intermediate pre-checkpoint version, restore from a backup or rebuild.

## Checkpoint versus baseline

Both let a database skip running historical migrations, but they solve opposite
problems:

- `ptah migrations baseline` records existing migrations as already applied
  **without executing their SQL** — for adopting Ptah on a database whose schema
  already exists.
- `ptah migrations checkpoint` **executes** a cumulative snapshot on a fresh
  database and then continues with post-checkpoint migrations — for shrinking
  replay time as history grows.

They compose: baseline onto an existing database, checkpoint to keep fresh-setup
fast.

## Atlas-compatible surface

The `ptah-compat` binary's `migrate checkpoint [tag]` forwards to the native
command for drop-in Atlas familiarity: `--dir` maps to the migrations directory, `--dev-url`
to the shadow database, and the optional positional tag to `--tag`.

On the compat surface `--dir-format` defaults to `atlas`, matching the default
Atlas registers, so an unflagged Atlas pipeline gets an Atlas-format checkpoint
back. The native command keeps `ptah` as its default. Pass `--dir-format ptah`
on compat, or `--dir-format atlas` natively, to select the other convention.

Ptah reads Atlas-format checkpoints: a migration with the
`-- atlas:checkpoint` file directive (as written by Atlas's own
`migrate checkpoint`) gets the same semantics from both
`ptah-compat migrate apply` and `ptah migrations up` — a fresh database
bootstraps from the latest checkpoint, and a database that already applied
pre-checkpoint history skips the checkpoint silently, matching measured Atlas
behavior.

The directive may sit on any line of the comment block that starts on line 1,
so another directive or a comment may stand above it. A blank line ends the
block, and a directive below it has no effect. One word may follow the directive
as a tag. A line with more words is an ordinary comment, and the run warns about
one that begins with the directive.
