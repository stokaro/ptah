---
title: Maintain migration history
description: Edit, reorder, and delete unapplied migrations with the integrity file kept true, and repair a dirty revision state after a partial failure.
type: how-to
audience:
  - "database-engineer"
  - "ci-operator"
readerQuestion: "How do I edit, reorder, and delete unapplied migrations with the integrity file kept true, and repair a dirty revision state after a partial failure?"
goal: "Safely maintain unapplied migrations and repair dirty state."
sourceOfTruth:
  - "internal/cli/migrations"
  - "migration"
generated: false
overlaps: []
disposition: keep
owns:
  - cli-ptah-migrations-rebase
  - cli-ptah-migrations-rm
  - cli-ptah-migrations-set
---

Review feedback, a merge race, or a failed deploy means a migration has to
change after it was written. This page shows the four maintenance verbs —
`edit`, `rebase`, `rm`, and `repair` — that modify history while keeping
`ptah.sum` true and applied history protected.

The rule all four enforce: **applied history is immutable**. With `--db-url`
set, each verb checks the revision table and refuses to touch a migration
the database has already run, unless you override with `--force`. The check
reads the table and creates none: a database with no history has nothing
applied.

A failed migration still needs its files for recovery. With a database URL,
`rm` and `rebase` also refuse dirty revisions, even if the revision records
zero completed statements or the last statement's outcome is unknown.
Inspect the database and use `ptah migrations repair`. You can still use
`edit` to correct the SQL of a dirty migration.

In an Atlas directory, give `show`, `edit`, `rm` and `rebase` the version
as it appears in the file name. For example, `--version 01` selects
`01_b.sql` even beside `1_a.sql`. A numeric shorthand must match only one
spelling. You can also name a version such as `v1`. The corresponding
`ptah-compat migrate` commands accept the version or the file name.

Prerequisites: a migration directory sealed with `ptah migrations hash`. The
examples use a directory where version `1` is applied and versions `2` and
`3` are not:

```text
0000000001_init.up.sql        (applied)
0000000001_init.down.sql
0000000002_add_posts.up.sql   (pending)
0000000002_add_posts.down.sql
0000000003_add_tags.up.sql    (pending)
0000000003_add_tags.down.sql
ptah.sum
```

## Edit a migration

`ptah migrations edit` opens a version's up/down pair and rewrites `ptah.sum`
afterward, so the edit and the re-hash cannot drift apart. Interactively it
uses `$VISUAL`, then `$EDITOR` (or `--editor`); in scripts, `--up-file` and
`--down-file` replace a half non-interactively:

```bash
ptah migrations edit \
  --version 2 \
  --up-file ./reviewed_up.sql \
  --migrations-dir ./migrations \
  --db-url "$DATABASE_URL"
```

Expected output includes:

```text
Edited migration 2
Wrote ./migrations/ptah.sum
```

Editing an applied version is refused (exit `2`):

```text
error: migration version 1 is already applied; refusing to modify applied history (use --force to override)
```

:::caution
When `--db-url` is omitted, the applied-state check is skipped entirely.
Pass the database URL whenever one exists, and treat `--force` as a
deliberate decision to make the directory disagree with deployed databases.
:::

## Move a migration to the end (rebase)

Two branches each added a migration; the merge landed yours below a version
that is already applied elsewhere. Instead of hand-renaming files,
`ptah migrations rebase` re-timestamps a pending migration to the end of
history and rewrites `ptah.sum`:

```bash
ptah migrations rebase \
  --version 2 \
  --migrations-dir ./migrations \
  --db-url "$DATABASE_URL"
```

Expected output includes:

```text
Rebased migration 2 to 1785255952
  ./migrations/1785255952_add_posts.down.sql
  ./migrations/1785255952_add_posts.up.sql
Wrote ./migrations/ptah.sum
```

A checkpoint captures the schema at its position. To move it, remove it
and create a fresh checkpoint. If you move an ordinary migration past a
checkpoint, check that the snapshot does not already contain the change.
Otherwise a fresh database will apply it twice.

In an Atlas directory, the new version must sort after the last file and
exceed the largest version number. If no suitable timestamp exists,
`rebase` refuses the move before renaming any file.

The pair keeps its description and content; only the version changes, so the
migration now applies after everything else. A migration that is already
last is refused (exit `2`):

```text
error: migration version 1785255952 is already last; rebase would not move it
```

Rebase complements the `--exec-order` policies on
[Apply migrations](../apply/): rebase fixes the directory once, execution
policy decides how an unfixed out-of-order migration is treated at run time.

### Applied is not the same as published

Rebase refuses a migration that the target database has already applied. That
check reads one database, and it is the only one Ptah can make: nothing in the
directory records where else the migration has been.

A migration that has been pushed to a registry is one of those places. The
[OCI artifact](../../operate/oci-registry/) is immutable, so renumbering the
local files does not rewrite it -- it produces a directory whose migration
identities disagree with an artifact someone may already be deploying.
Re-hashing afterwards and passing `--verify-sum` does not catch this either:
both prove the directory agrees with its own integrity file, which the
renumbered directory does.

So rebase only what is still local. No single command answers "has this
version been published": `ptah oci tags` lists the tags a repository carries,
and which versions each one contains takes pulling that reference with
`ptah migrations pull` and reading the directory. In practice the pipeline
knows -- a version is published once its branch has merged and the publish job
has run -- and that is the line to rebase behind.

There is no mechanism that refuses a rebase because a version was published.
[Deliver a schema change](../../operate/deliver/) states the same boundary from
the delivery side: regeneration belongs before the publication step, and
promotion reuses a reviewed artifact rather than rebuilding one.

## Delete a migration (rm)

`ptah migrations rm` deletes a version's pair and rewrites `ptah.sum`:

```bash
ptah migrations rm \
  --version 3 \
  --migrations-dir ./migrations \
  --db-url "$DATABASE_URL"
```

Expected output includes:

```text
Removed ./migrations/0000000003_add_tags.down.sql
Removed ./migrations/0000000003_add_tags.up.sql
Wrote ./migrations/ptah.sum
```

Like the other verbs, it refuses an applied version without `--force`.
Deleting applied history strands the databases that ran it — roll the
migration back first (see [Roll back migrations](../rollback/)) if the
change itself must be undone.

## Repair a dirty revision state

A migration that fails partway — typically under `--tx-mode none`, where
earlier statements are already committed — leaves a **dirty** revision row.
Every later `up` refuses until the state is resolved. The failure looks like
this (exit `2`):

```text
error: error running migrations: failed to apply migration 5: failed to execute migration SQL: sqlite: SQL execution failed: SQL logic error: no such table: missing_table (1)
SQL: INSERT INTO missing_table (id) VALUES (1)
```

`ptah migrations status` names the dirty version, how far it got, and the
failing statement:

```text
Status: ❌ Dirty migration state detected
Dirty Migration: version=5 state=failed direction=up applied=1/2
Error Statement: INSERT INTO missing_table (id) VALUES (1)

This migration stopped after 1 of 2 statements. Run 'ptah migrations repair --version 5 --resume-from 2' to run the rest, or repair with --force once you have run them yourself.
```

The row keeps the first 32 KiB of a longer statement or error and says how many
bytes it leaves out. A resume reads its statements from the file.

**The hint reads the row, because each shape wants a different verb.**
`applied=1/2` is the one above: the migration changed the database and the rest
of it has to run or be run by hand. `applied=0/N` means no statement reached the
database, which a transaction that rolled back and a run that never got its lock
both leave, and there the answer is `ptah migrations up --allow-dirty` rather
than a repair. Repair refuses that row instead of recording a migration that
never ran, and `--force` is how an operator who applied it themselves overrides
the refusal.

That reading of `applied=0/N` holds on every engine. On ClickHouse, Oracle and
YDB a statement stays from the moment it ran, so Ptah marks each one before it
runs, and that mark counts the ones before it. On MySQL and MariaDB a rollback keeps the DDL and
undoes the DML, so there too the row counts statement by statement.

A run that died while a statement was executing, or before the next record, can
read `applied=0/N` too, and the hint reads the recorded failure to tell it apart. The row does not say
whether that statement took effect, and nothing after it ran. A rerun could
repeat it, so `ptah migrations up --allow-dirty` refuses the row, and
`ptah migrations repair --resume-from` needs `--force`. Inspect the database,
then run the command that fits what you find in it:

| The statement | Command |
| --- | --- |
| kept nothing | `ptah migrations repair --version <version> --resume-from <n> --force`, where `<n>` is that statement |
| did its work, or you finished it by hand | the same with the number of the next statement |
| did its work, and you ran the rest of the file too | `ptah migrations repair --version <version> --force` |

A transaction whose rollback kept a schema statement and undid the data ahead of
it, as on YugabyteDB, has no statement to resume from, and only the last row
applies; see
[What a failed migration leaves](../../databases/distributed/#what-a-failed-migration-leaves).
A rollback that you finished by hand is recorded with
`ptah migrations set --version <previous>`, which is version 0 where the
migration is the oldest one in the directory.

**One statement can commit a part of its work and then fail.** Outside a
transaction these can: a `CALL` or an `EXEC` of a procedure, a `BEGIN ... END`
or `TRY` block on SQL Server, two T-SQL statements with no semicolon between
them, an Oracle block that calls a routine or runs a schema statement, an
`INSERT` on ClickHouse, and `INSERT OR FAIL` on SQLite. Where the server refused the statement before it ran
any of it, because of a syntax error, a missing procedure or wrong arguments,
the row says that the database kept nothing. Correct the file, and
`ptah migrations up --allow-dirty` runs the statement again. Otherwise the row
says that a part may have been committed, `up --allow-dirty` refuses it in every
transaction mode, and the commands of the table end it, here without `--force`
beside `--resume-from`.

A row that another tool wrote, such as the community `atlas` binary, says
neither, so Ptah reads the statement and the recorded error and asks the same
question. Such a row counts no statement when one transaction held the file, so
Ptah cannot say which one failed. The command it names then runs the file from
the first statement that the row does not count.

**On SQL Server a procedure or a trigger can end the transaction of the file.**
What it committed, or wrote after its own `ROLLBACK`, stays when the file fails.
Ptah puts a mark into the transaction and looks for it after a failure. Where
the transaction ended while such code ran, the outcome of the file is unknown,
because Ptah cannot tell whether the code wrote after that. The code needs no
`COMMIT` or `ROLLBACK` for this. These failures count too:

- an error in a trigger, or in a procedure that runs `SET XACT_ABORT ON`, unless
  `RAISERROR` raised it;
- a value that a procedure or a trigger cannot convert (error 245);
- a procedure that only rolled back and passed the error on;
- a value that cannot be converted, in a batch with a `CATCH` block;
- an interrupted run, such as Ctrl-C, while an `EXEC` runs.

Ptah also looks for the mark after each `EXEC` that succeeds, so a procedure that
finished with the transaction still open does not count. The question changes
`@@ROWCOUNT` and `@@ERROR`. Ptah does not ask where a later statement of the file
reads one of them, and there the `EXEC` counts. Between two `EXEC` in a row it
does not ask either, because the second procedure can read them. The question
after the second one covers both.

`direction` says which body left the row dirty, and repair follows it. Every
example on this page is `direction=up`; for `direction=down` see
[Finishing an interrupted rollback](../rollback/#finishing-an-interrupted-rollback),
where `--resume-from` runs the remaining *down* statements and a finished
rollback removes the revision instead of marking it applied.

Where the file that left the row opens and closes its own transactions, as a
file written for golang-migrate does on PostgreSQL, every command the hint
names carries `--runner golang-migrate`, and none of them is a `--resume-from`;
see
[A directory written for golang-migrate](../rollback/#a-directory-written-for-golang-migrate).

A repeatable migration keeps its state in a record of its own rather than in a
revision row, and `--allow-dirty` retries one that did not finish. Repair takes
`--repeatable <identity>` in place of `--version` to remove such a row, which is
the way out when the file is gone; see
[Remove or rename one](../repeatable/#remove-or-rename-one).

The statement is recorded as it was written. Where one carries bytes that are
not valid UTF-8, such as a binary value written as a text literal, each of those
bytes is recorded as a `\xFF` escape. The revision table stores this text as
UTF-8, and MySQL and MariaDB refuse a value that is not, so the escape keeps the
server the only thing that decides whether a statement runs. The rest of the
statement is unchanged.

On MySQL and MariaDB, Ptah creates its revision table with `utf8mb4`, even
when the database defaults to `latin1` or `utf8mb3`. A migration statement can
therefore contain Unicode that the database's default character set cannot
store. Existing revision tables keep their own character sets; Ptah does not
change their columns during a run.

An interruption during a `no_transaction` statement is more ambiguous. Before
each SQL-backed statement, Ptah durably records the last known completed
statement and marks the next statement's outcome as unknown. A process exit,
context cancellation, or deadline while `ExecContext` is in flight preserves
that marker instead of replacing it with an ordinary failure. A server error that
[does not say whether the statement took effect](../apply/#failure-modes)
is recorded in its place, and the outcome stays unknown.

If the process exits between two of those writes, the statement may or may not
have committed. Inspect the database before you change the revision row. Ptah refuses
`--resume-from` without `--force` while the unknown-outcome marker is present,
because a replay could repeat committed SQL.

Fix the migration file (it is unapplied, so `edit` applies), re-hash, and
repair. On a `direction=up` row, `--resume-from` executes the remaining up
statements — here starting at the second — before marking the migration
applied. Before any resume skips committed statements, Ptah verifies their
source prefix. Editing the unapplied suffix is allowed, and a changed prefix is
refused. Where the row has no hash of the prefix and the file changed, compare the
statements that the row counts with the ones that ran, and add `--force`. Resumed SQL marks and counts each
statement as the original `no_transaction` run does, so a second failure records its absolute progress instead
of replaying statements that already committed.

The resumed SQL runs on one fresh pinned database session. Ptah replays
recognized session-control statements such as `SET search_path` from the
verified committed prefix before it runs the unapplied suffix; recognized
durable DDL and DML remain skipped. It refuses a resume when the prefix created a temporary object, or when a
statement of it may have set session state that Ptah cannot restore, as a `CALL`
can. A `CALL` that failed and that you resume after is not one of them: its work
is done, and only a statement whose own text sets session state is refused. After
such a refusal, run the rest of the file yourself and record it with `--force`.

Repair also refuses a migration whose selected recovery body contains
top-level transaction-control statements. Recovery executes resumed SQL as
independent autocommit statements, so accepting a nested `BEGIN`, `COMMIT`,
`ROLLBACK`, savepoint, autocommit toggle, or implicit-transaction toggle would
make its durable progress counters untrustworthy.

`--runner golang-migrate` is the exception, on PostgreSQL, for a body that
opens and closes its own transactions. `PTAH_RUNNER` and `migration.runner` in
`ptah.yaml` select it too, in that order below the flag. Repair then reads the
body with its transactions, as `ptah migrations up` and `ptah migrations down`
run it under that runner. A repair that runs none of its SQL records the
revision the way a run that reached the end of the body does, and
`--resume-from` is refused, because the rest of the body would run outside the
transactions it opens. An up body that stopped partway is finished by
`ptah migrations up --allow-dirty --runner golang-migrate`, which resumes after
the transactions that committed.

`RepairMigration` acquires the same session advisory lock as migration up and
down. It holds the lock across revision inspection, resumed SQL, safety checks,
and the final metadata write. The native repair command waits indefinitely and
takes the lock under `ptah_migrate`, or under the name `--migration-lock-name`
selects. Use the name the history's other commands use, or repair does not wait
for them; see [Choose the lock name](../apply/#choose-the-lock-name).

```bash
ptah migrations repair \
  --version 5 \
  --resume-from 2 \
  --migrations-dir ./migrations \
  --db-url "$DATABASE_URL"
```

Expected output includes:

```text
Repaired migration 5
```

Status then reports the version as applied and the directory continues
normally. Plain `repair` refuses to mark an incomplete up migration applied
without running its remaining SQL. Use `--resume-from` to run a verified
suffix, or use `--force` only after you have run or reconciled the missing SQL
yourself. A metadata-only repair reports that no migration SQL ran.

Repairing a version that is not dirty is refused (exit `2`):

```text
error: migration 1 is not dirty; rerun with --force to rewrite it
```

`--force` rewrites (or creates) the revision row anyway. For an up migration,
it records the migration applied without running SQL. Use it only to reconcile
revision metadata with database work you have verified yourself.

### Repair over a half-built concurrent index

On PostgreSQL, a `CREATE INDEX CONCURRENTLY` that fails partway leaves an
**invalid** index behind. The leftover keeps the name, so running the generated
statement again stops with `relation ... already exists`. Ptah then reads what
holds the name and adds it to the error:

```text
error: error running migrations: failed to apply migration 5: failed to execute migration SQL: SQL execution failed: ERROR: relation "idx_members_email" already exists (SQLSTATE 42P07)
SQL: CREATE UNIQUE INDEX CONCURRENTLY "idx_members_email" ON "members" ("email")
PostgreSQL reports index "public"."idx_members_email" (indisvalid=false, indisready=false) unusable, as a failed concurrent build leaves it, and it holds the name; drop the index and run the migration again, or run REINDEX INDEX CONCURRENTLY "public"."idx_members_email" and repair with --force once the rest of the migration has run
```

An `IF NOT EXISTS` form of the statement is skipped rather than retried and
reports no error. Repair refuses to record such a migration (exit `2`):

```text
error: migration 5 cannot be repaired: PostgreSQL reports index "public"."idx_members_email" (indisvalid=false, indisready=false) unusable, so recording the migration applied would report a constraint that is not enforced; run REINDEX INDEX CONCURRENTLY "public"."idx_members_email", or drop the index and rerun the migration, then repair again
```

Refusing leaves a dirty state you can still see, rather than a green one that
is wrong: an invalid unique index enforces nothing, so duplicate rows keep
being accepted while `status` reports the database up to date. Rebuild the
index with the `REINDEX INDEX CONCURRENTLY` the message names — or drop it and
rerun the migration — and repair again.

`--force` does not bypass this. It relaxes a precondition about the revision
row; the index being unusable is a fact about the database, and the fix for it
is `REINDEX`. Only the indexes the selected direction creates are checked, so an
unrelated invalid index elsewhere never blocks a repair. A conditional create
needs a usable index under its name. A `CREATE INDEX CONCURRENTLY` without the
guard, which is what `generate` writes, blocks only while an unusable index
holds the name, and any other unconditional create keeps PostgreSQL's normal
error semantics.

The same applies to YugabyteDB, where a plain `CREATE INDEX` outside a
transaction can leave one too. That server has no `REINDEX`: drop the index and
run the migration again. Other dialects are unaffected.

When the migration attaches the index with
`ALTER TABLE ... ADD CONSTRAINT name UNIQUE USING INDEX index` or
`PRIMARY KEY USING INDEX index`, PostgreSQL renames it to the constraint name.
Repair reconstructs that attachment and checks the resulting index on the
original target table. A missing index still blocks repair.

`ptah migrations up` refuses on the same grounds, so `--allow-dirty` cannot be
used to walk past it either. Ordinary rollback also checks conditional creates
in its down body before deleting the revision. A failed transactional check
rolls the body back; a failed `none` check keeps a dirty down-direction row with
its completed progress. See [Apply migrations](../apply/#failure-modes).

## Set the revision boundary (set)

`repair` fixes one dirty row and `baseline` only records existing history as
applied. `ptah migrations set` moves the whole revision boundary to an
arbitrary version, in both directions, without executing any SQL: every
migration through `--version` is recorded as applied (dirty rows are marked
applied, missing rows are inserted), and revision rows above `--version` are
removed. The next `ptah migrations up` goes on after `--version`.

```bash
ptah migrations set \
  --version 5 \
  --migrations-dir ./migrations \
  --db-url "$DATABASE_URL"
```

Expected output includes:

```text
Current version is 5 (2 set, 1 removed):

  + 4 (add_orders)
  + 5 (add_index)
  - 6 (drop_legacy)
```

Each line names the row by the identity the revision table holds, which is the
string that finds it: an Atlas repeatable is `R` or `3R`, not the number beside
it. The removals are listed in ascending order.

`--version 0` names the state where no migration is applied. It removes every
revision row and records none, and it says so instead of naming a version the
migration directory has no file for:

```text
No migration is recorded as applied (2 removed):

  - 1 (create_users)
  - 2 (add_orders)
```

That is what clears the row a rollback finished by hand leaves behind when the
migration it reverted was the oldest one in the directory: `--force` would
record that migration applied, which is the opposite outcome. A negative
version is refused.

This is a metadata-only operation for databases whose schema was changed
outside the migration flow. It never runs or reverts migration SQL — the
database schema itself is untouched. `--revision-format atlas` targets Atlas
revision bookkeeping (`atlas_schema_revisions`) instead of Ptah's native
table, and `--dry-run` validates the inputs without changing anything.

Rows that Ptah writes in Atlas revision mode preserve Atlas's filename
description, empty successful error fields, checksum hash, and operator
metadata. Missing rows created by this metadata-only operation store the write
timestamp with zero duration; existing rows keep their timing metadata. A row
that a failed migration left keeps its counts and its error as well. Its type
says that it was set by hand, and Ptah reads such a row as applied.

When Ptah executes migration SQL, it instead stores the migration lifecycle
start and full elapsed duration in nanoseconds. Atlas CE can read both forms,
but exact dynamic timing equality is not claimed: Atlas CE v1.2.0 can persist
a near-final timestamp and write-order-dependent duration. PostgreSQL-family
revision tables use `TIMESTAMPTZ` for `executed_at`, matching Atlas-created
tables.

## Who owns the metadata tables

Ptah creates the revision table and the operation log with `CREATE TABLE IF
NOT EXISTS`, so a table already standing under that name would be adopted
whatever put it there. A run refuses a metadata table the connecting role does
not own, before anything reads or writes it:

```text
refusing to use metadata table schema_migrations: it is owned by "someone_else"
and this connection runs as "app", so it is not the table Ptah would have
created.
```

The owner has to be the connecting role itself. A group role the application
merely belongs to is not an answer: every other member of that role can change
the table, which is the arrangement the refusal exists to catch. Where a table
has to stay owned by another role, `PTAH_ALLOW_FOREIGN_METADATA_TABLE=1`
accepts it as it stands.

On Oracle a table belongs to the account whose schema holds it, whoever
creates it. So a metadata table that does not exist yet in a schema another
account owns is refused too, before Ptah creates it, with the same variable as
the remedy:

```text
refusing to create metadata table "OWNER"."schema_migrations": its schema
belongs to "OWNER" and this connection runs as "APP", so the table would be
"OWNER"'s.
```

A command that creates no table is not refused for one that does not exist
yet: `migrations status` and a dry run report the history as empty, and the
run that would create the table is refused.

A table kept that way needs no privilege to create it. PostgreSQL,
CockroachDB, YugabyteDB, MySQL, MariaDB and Oracle check the privilege to
create a table, or its schema, before they check the name, so a guarded
`CREATE` of a table that is already there is refused to a role that may not
create one. On those engines Ptah sends no `CREATE` for a metadata table the
catalog shows. SQL Server guards its `CREATE` with `OBJECT_ID`, which an
account without that privilege passes. A role with `SELECT`, `INSERT`,
`UPDATE` and `DELETE` on tables a DBA created then records there, and on the
PostgreSQL family it needs `USAGE` on their schema too. Oracle's migration lock
keeps a table of its own;
[the Oracle page](../../databases/oracle/#the-migration-lock) says what it
needs.

The refusal does not tell you to transfer the table. `ALTER TABLE ... OWNER TO`
keeps the triggers, defaults and policies it carries, and the check would then
accept it because the owner matches, so the remedy would be the last step of
what it refused. Move any rows worth keeping and let Ptah create the table.

The refusal is ownership rather than a list of what a table may carry: on the
PostgreSQL family a trigger, a rule, a default expression on a column Ptah does
not write and a row-level policy each run somebody else's SQL under the
migration role, and provenance covers the next one too.

Engines whose catalog cannot answer are outside it: the MySQL family, SQL
Server, SQLite and ClickHouse. On MySQL and MariaDB a trigger runs as
its definer rather than as the connected account, so the same table gains its
author a hook on every migration and not the migration role's privileges. SQL
Server records no creator for an ordinary object -- the catalog reports the
schema's owner -- so the answer there would say nothing about who made the
table.

The check covers a dry run too, because a dry run reads the table, and it runs
again after the create, so a table placed between the two statements is caught
rather than adopted.

A name the target would truncate is refused, because the DDL and the writes
would address one table while every catalog lookup named another. An overlong
revision table or schema stops the run; an overlong derived log name only turns
the log off for it, since the work itself is still recordable.

Reading the log is refused the same way: a policy or an expression the server
evaluates during a `SELECT` runs the other role's SQL with the reader's
privileges, so a read is not safe by being a read.

A foreign **log** table warns and the migration runs. Ptah cannot record what
it did without a revision table, so that refusal is terminal; the log is a
record beside the work, and failing the run would hand anyone who can create a
table in the metadata schema a way to stop every migration.

## Atlas-compatible surface

In the `ptah-compat` drop-in binary, `migrate edit`, `migrate rebase`, and
`migrate rm` forward to these native commands for drop-in Atlas familiarity,
with `--dir` mapping to the migrations directory. Given a database through
`PTAH_DB_URL`, each checks the history its `migrate apply` writes, Atlas's
`atlas_schema_revisions`, and refuses an applied version. Its `migrate set` is the
Atlas spelling of `ptah migrations set` with Atlas revision bookkeeping
preselected. Squashing history is its own verb pair — see
[Checkpoints](../checkpoints/).

## Next steps

- History too long rather than wrong? [Checkpoints](../checkpoints/).
- Undoing an applied migration instead of editing a pending one?
  [Roll back migrations](../rollback/).
- Keeping edits honest in CI? [Integrity and safety](../integrity-and-safety/).
