---
title: CockroachDB and YugabyteDB
description: The PostgreSQL-compatible distributed engines in Ptah - what each capability preset excludes, the coverage behind each one, and CockroachDB row-level TTL.
type: reference
audience:
  - "database-engineer"
readerQuestion: "How do capability and DDL support differ between CockroachDB and YugabyteDB?"
goal: "Compare capability and DDL support between CockroachDB and YugabyteDB."
sourceOfTruth:
  - "internal/capabilityprobe/cells.go"
  - "internal/dbschema"
generated: false
overlaps: []
disposition: keep
---

CockroachDB and YugabyteDB accept PostgreSQL-like syntax while missing
PostgreSQL capabilities, so Ptah routes each one as a distinct dialect through
the PostgreSQL implementation family with its own capability preset instead of
treating the server as a drop-in PostgreSQL server. A live connection reads the
server banner and selects the matching preset automatically.

Spanner's PostgreSQL interface is not one of these dialects. Ptah serves it
only through the optional [Spanner provider](../../extend/providers/spanner/),
which states its own capabilities. A `postgres://` connection whose server
banner names Spanner is refused with `provider_engine_identified` before
anything is read, and is never inspected or planned as PostgreSQL.

- **CockroachDB**: the preset excludes concurrent index creation and drops,
  `XML` columns, and advisory locks. Live CockroachDB v26.2.5 accepts role
  management, row-level security, standalone sequences, and `SERIAL` columns.
  A CockroachDB role has no `SUPERUSER` and no `INHERIT` option, and
  CockroachDB refuses both words, so `CREATE ROLE` leaves them out. A role
  declared as a superuser, or with `inherit` set to false, is refused by name
  before any statement runs: a CockroachDB role is a superuser only as a
  member of `admin`, and every role inherits.
  It is also the one target that ADDS to PostgreSQL's surface rather than
  subtracting from it: see [CockroachDB row-level TTL](#cockroachdb-row-level-ttl).
  A column declared `INT` or `INTEGER` without a width is compared at the
  width CockroachDB builds for it, which the session's `default_int_size`
  sets: `INT8` by default, `INT4` when the session sets 4. A declared width
  such as `INT4` or `BIGINT` is compared as written. A column declared in
  CockroachDB's own names, `STRING`, `BYTES` or `STRING[]`, is compared as the
  `text`, `bytea` or `text[]` the catalog reports, and `BLOB` and `JSON` as the
  `bytea` and `jsonb` it builds from them. A sized `STRING(10)` is a
  `text` column with a width rather than a `VARCHAR(10)`, and it is read and
  inspected as `STRING(10)`, so a width change is still a change.
  An index is compared by its uniqueness, its keys (column or expression, and
  direction), its `STORING` columns and its access method, and a change
  rebuilds it. Its NULLS ordering, operator class and storage parameters are
  not compared: CockroachDB has no NULLS clause in an index key, reports no
  operator class, and stores no index storage parameter. A unique `gin` or
  `gist` index is refused before anything is rendered, as CockroachDB refuses
  it with `inverted indexes can't be unique`.
  A generated column is built with the kind it declares, and `STORED` when it
  declares none, although CockroachDB itself builds `AS (expr)` with no kind
  as `VIRTUAL`. A `VIRTUAL` column is read and printed `VIRTUAL`, and a plan
  that would change a column's kind stops, as on PostgreSQL; see
  [The kind of a generated column](../postgresql/#the-kind-of-a-generated-column).
  CockroachDB offers no temporary table by default, so it cannot spell a
  declared default or generated expression the way it stores one, and a run
  does not warn about that. The comparison reads the forms it stores instead:
  a negative number in parentheses, as `(-1)`, `CURRENT_DATE` written as
  `current_date()`, and an array literal such as `'{a,b}'` stored as
  `ARRAY['a', 'b']`. An array default whose elements are numbers, strings or
  `NULL` is compared as the text PostgreSQL prints for it, `{a,b}`; any other
  array default is compared as written. A call to a function in a default is
  stored qualified by the function's schema, so `DEFAULT g()` reads
  `public.g()`, and the comparison reads a call qualified by the table's own
  schema as the call without it.
  An identity column reports no default: v25.4 reports its identity sequence's
  `nextval` as the column default, where v26.4 and PostgreSQL report none. A
  sequence `OWNED BY` an identity column is read as the sequence the file
  declares, although CockroachDB records it with the dependency it gives the
  identity sequence.
  An unnamed CHECK takes the name CockroachDB gives it: `check`, then `_` and
  each column its condition references, in the order they appear, numbered from
  1 past a name the table already holds. The table's own CHECKs are named before
  the CHECKs written on a column, so `a int8 CHECK (a > 0), CHECK (a > 1)`
  builds `check_a` for `a > 1` and `check_a1` for `a > 0`. Measured on v25.4.21
  and v26.4.1.
  A CHECK is spelled by the server: its probe turns on
  `experimental_enable_temp_tables` for its own transaction, and the rollback
  that ends the probe turns it off again. So a CHECK that CockroachDB stores
  as `(code != 'C:x'::text)` matches the declared `code <> 'C:x'`. The probe
  needs the `TEMPORARY` privilege on the database; without it the CHECK is
  compared as written, and the run prints a warning that names it.
- **YugabyteDB**: the preset includes concurrent index creation, role
  management, row-level security, standalone sequences, `XML` columns, and
  advisory locks on the measured 2026.1 line. `DROP INDEX CONCURRENTLY`
  remains excluded because that server line rejects it. A generated concurrent
  create therefore rolls back with ordinary `DROP INDEX`; only the forward
  migration requires no-transaction execution.
  A failed build leaves an invalid index that holds the name, with or without
  `CONCURRENTLY`. `migrations up` and `migrations repair` refuse to record a
  migration over one, and `schema apply` builds the index again. The server has
  no `REINDEX`.
  An index is compared by its uniqueness, its keys (column or expression,
  direction, NULLS ordering and operator class), its `INCLUDE` columns and its
  access method, and a change rebuilds it. YugabyteDB builds `btree` and
  `hash` as `lsm`, and `gin` as `ybgin`, so the comparison reads them as one.
  A unique `hash` index is built as a unique `lsm` index. A unique `gin` or
  `ybgin` index is refused before anything is rendered, as YugabyteDB refuses
  it.
  Its storage parameters are not compared, because YugabyteDB refuses every
  one Ptah writes for an index.
  YugabyteDB hashes the first key of an index that names no direction. In a SQL
  file a key may say `ASC`, `DESC` or `HASH`, and several leading columns may
  share one hash: `((a, b) HASH, c)`. Ptah writes the word and rebuilds an index
  that the server split another way. A key that says
  nothing matches what the server builds by itself: a hash, or a range in a
  colocated table or where `yb_use_hash_splitting_by_default` is off. HCL
  holds the word in `expr`; Go annotations and YAML cannot, and leave a live
  index as it is.
  `ASC` or `DESC` on the first column of a primary key is refused.
  An ascending key with a NULLS ordering is written with `ASC`: YugabyteDB
  ignores the ordering on a hash key.
  On a table key, `PRIMARY KEY ((id) HASH, b ASC)` from `ysql_dump`
  and `PRIMARY KEY (id HASH, b)` both read as `PRIMARY KEY (id, b)`.
  This relies on the default split. Ptah refuses a hash over several
  columns and a different split on a table key. Only a separate index
  can keep these choices.
  A column of a serial type or one declared `GENERATED ... AS IDENTITY` is
  `NOT NULL` whether or not the file says so, as the server builds it.
  YugabyteDB 2026.1 answers `syntax error at or near "VIRTUAL"`, so a
  declared `VIRTUAL` generated column is refused before anything is sent. A
  generated column that declares no kind is built `STORED`.
  A date or time default of `'now'`, `'today'`, `'tomorrow'` or `'yesterday'`
  is refused as it is on PostgreSQL: YugabyteDB 2026.1 also stores the moment
  the table is created. CockroachDB keeps the string, so it is accepted
  there.
  An unnamed `CHECK`, `UNIQUE` or foreign key takes the name PostgreSQL gives
  it, numbered and cut the same way, so a SQL file read for YugabyteDB names
  it as the server does and pairs with the constraint the server named; see
  [Unnamed constraints in a SQL file](../postgresql/#unnamed-constraints-in-a-sql-file).
  A `NOT NULL` takes no name, as on PostgreSQL 17 and earlier. Measured on
  2025.2.9.1 and 2026.1.2.

CockroachDB and YugabyteDB open a transaction around a migration body, and a
schema statement does not wait for it to end. See
[What a failed migration leaves](#what-a-failed-migration-leaves) for what
each keeps, and [Apply migrations](../../versioned/apply/) for what each target
records.

## Coverage in continuous integration

CockroachDB and YugabyteDB run in integration coverage against live
open-source containers. Their reader coverage seeds a table, index, view,
materialized view, sequence, and row-level security policy, then verifies both
`ptah db read` and `ptah-compat schema inspect`.

PostgreSQL and YugabyteDB keep the database-scoped publications,
subscriptions, logical replication slots, event triggers, and non-extension
foreign-data objects a dev database held when the command started, and reject
one the run created before dev-database cleanup. PostgreSQL drops a
publication the run created instead, since Ptah manages publications there and
not on YugabyteDB. PostgreSQL additionally
removes database large objects inside the cleanup transaction; YugabyteDB does
not support that catalog write path.

On YugabyteDB the dev-database cleanup runs on one session with no transaction
around it. The server commits each schema statement on its own, so a
transaction would roll none of the drops back. It would still hold a catalog
snapshot, and the next catalog read after another session changes the catalog,
such as a role created anywhere on the server, fails with SQLSTATE 40001
(`MISMATCHED_SCHEMA`). A cleanup that fails with 40001 starts again from its
first catalog read, up to five attempts, and plans only what is left.

A statement can commit although its client sees 40001, so a later attempt can
find a kept schema dropped, created without its grants, or already created
again. Either way the schema comes back with the owner, grants and comment it
had when the cleanup began. After it creates a kept schema, the cleanup reads
the catalog, and an attempt that does not find the schema there is made again.
When no attempt brings the schema back, the cleanup fails rather than
finishing without it.

## What a failed migration leaves

CockroachDB and YugabyteDB open the transaction PostgreSQL does around a migration
file, and a `ROLLBACK` there does not take the schema statements back. They differ
in what happens to the rest:

- CockroachDB 25 and later, with `autocommit_before_ddl` on, its default: a schema
  statement commits the transaction first and the session then has none. Data
  ahead of it and data after it both stay.
- YugabyteDB, with `yb_ddl_transaction_block_enabled` off, its default: a schema
  statement commits on its own and the transaction stays open. Data ahead of it and
  data after it both roll back.

`CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `COMMENT` and `GRANT` all behave this way,
measured on CockroachDB v26.3.5 and YugabyteDB 2025.2.5 and 2026.1.2.
`migrations up --json` reports what stays. Each cell is the outcome, the
statements the row records as applied, and what the database holds afterward:

| Body | PostgreSQL | CockroachDB | YugabyteDB | MySQL, MariaDB |
| --- | --- | --- | --- | --- |
| `CREATE TABLE`, then a failure | `failed`, 0 of 2, no table | `partial`, 1 of 2, the table | `partial`, 1 of 2, the table | `partial`, 1 of 2, the table |
| `CREATE TABLE`, `INSERT` into it, then a failure | `failed`, 0 of 3, no table | `partial`, 2 of 3, the table and its row | `partial`, 1 of 3, the table and no row | `partial`, 2 of 3, the table and its row |
| `INSERT`, `CREATE TABLE`, then a failure | `failed`, 0 of 3, nothing | `partial`, 2 of 3, the row and the table | `unknown`, 0 of 3, the table and no row | `partial`, 2 of 3, the row and the table |
| `INSERT`, then a `CREATE TABLE` the server refuses | `failed`, 0 of 2, no row | `partial`, 1 of 2, the row | `failed`, 0 of 2, no row | `partial`, 1 of 2, the row |
| `INSERT`, then a failure | `failed`, 0 of 2, no row | `failed`, 0 of 2, no row | `failed`, 0 of 2, no row | `failed`, 0 of 2, no row |

A `partial` row is resumed with `ptah migrations up --allow-dirty`, which skips the
statements the row counts. An `unknown` row has no statement to resume from. Inspect
the database and finish the migration by hand, then record it with
`ptah migrations repair --version <version> --force`.

A server can turn this off. CockroachDB 24.3 keeps `autocommit_before_ddl` off, and
a YugabyteDB server started with `ysql_yb_ddl_transaction_block_enabled` rolls schema
statements back. Ptah reads the answer from the server in both cases, so a failure
there reports `failed`, 0 of 2, with no table. `schema apply` reports `failed`
after a confirmed rollback and `unknown` when the rollback cannot prove that it
undid the plan. See [The apply document](../../direct/apply/#the-apply-document).

## Scoped schema clean

`ptah-compat schema clean` with `--include` or `--exclude` drops only the
selected objects, with `RESTRICT`, and drops a refused object again once the
selected objects that depend on it are gone.

CockroachDB 25 and later commit each schema statement as it runs:
`autocommit_before_ddl` is on by default, so a `DROP` inside a transaction
commits the transaction first. The scoped plan therefore opens no transaction
there. Each drop runs on its own and takes no relation lock. A plan that an
unselected dependency stops keeps the drops that ran before it, and the error
names them, as in this run measured on v26.3.2:

```text
Error: drop schema object enum "mood": SQL execution failed: ERROR: cannot drop type "mood" because other objects ([ref_fix.public.keep_t]) still depend on it (SQLSTATE 2BP01)
SQL: DROP TYPE IF EXISTS "mood" RESTRICT
the server commits each drop as it runs; dropped before the failure: table "free_t"
```

YugabyteDB runs each selected drop separately because its default setting does
not roll schema changes back with the transaction. A refused plan leaves the
earlier drops in place, and the error names them.

## Dev and shadow database cleanup

Ptah empties a schema with `RESTRICT` drops: a dev or shadow database after
the drift check replays the applied migrations, and a user's database under
`ptah db drop-all` and `ptah-compat schema clean`. CockroachDB records the
tables, views, sequences and functions a routine body names, and refuses to
drop one while the routine exists, but its catalog does not report these
dependencies. No fixed order of the drops works: a function that a table
default calls goes after that table, and before a table the function reads.
So Ptah tries a refused drop again after the others, and stops only when a
round drops nothing.

The retry relies on `autocommit_before_ddl`, which is on by default from v25:
each drop then commits in a transaction of its own, and a refused one fails
alone. Nothing rolls back, so before the first drop Ptah refuses the cleanup
when an object outside it depends on one it drops, and names each
dependency:

- a view that reads a table, view or sequence;
- a foreign key that references a table;
- a function that calls a function, or a trigger that runs one;
- a column, or a routine's arguments or result, of a type or of a table's
  row type;
- a column default, a computed column, an `ON UPDATE` expression, a check
  constraint, a view or materialized view definition, a policy's `USING` or
  `WITH CHECK` expression, an index expression or partial-index predicate, or a
  trigger's `WHEN` condition that names a sequence, function or type;
- a routine body that names a table, view, sequence or type;
- an object the server records as using a type, function or procedure the
  cleanup drops.

CockroachDB shows the expressions and bodies only as text, so Ptah matches the
names in that text. It refuses a body that names an object even inside a
string, and says that it matched the body's text. On v25.4, where
`information_schema.columns` has no `column_on_update`, Ptah reads each
`ON UPDATE` expression from `SHOW CREATE ALL TABLES`.

The text can lose a type: the server keeps `NULL::public.e[]` in a view as
`NULL` and still refuses to drop the type. So Ptah also asks the server, with
`EXPLAIN (DDL)` of each drop of a type, function or procedure, which objects
use it. The server plans the drop without running it and lists every
dependent. It gives no such list for a table, a view or a sequence. The
question also finds a view that calls one overload of a function, which
CockroachDB stores without its schema, and the error names that overload by
its arguments.

In a session with `use_declarative_schema_changer` off, CockroachDB plans no
drop of an object nothing depends on, so the cleanup of a schema that holds a
type, function or procedure refuses and names the setting. Leave the setting on for the cleanup;
setting it inside the cleanup's transaction does not change the answer.

A row-level TTL expression is not among these holders, because CockroachDB
records no dependency for it. A sequence `OWNED BY` a column of a table the
cleanup drops is dropped with the table, as on PostgreSQL. A dependency none of
these shows still stops the cleanup partway, and the error then lists every
object a statement dropped before the failure.

Ptah reads the setting from the session. Where it is off, as on v24.3 by
default, or where the server has no such setting, as on v23.2, the drops share
one transaction: Ptah makes one pass, the first refused drop rolls the cleanup
back, and the error names the setting when the session has it.

## CockroachDB row-level TTL

CockroachDB expires rows on a schedule the server runs, declared as table
storage parameters. Ptah manages that policy through the render, plan, apply,
introspect, and diff cycle: a declared TTL is applied, read back from
`pg_class.reloptions`, and compared to zero difference on the next run.

Declare it as `platform.cockroachdb` properties on the table, named exactly for
the storage parameters they become. A property whose name begins with `ttl` but
is not one of them, misspelled or in upper case, is refused by name rather than
ignored:

```go
//ptah:schema:table name="sessions" platform.cockroachdb.ttl_expiration_expression="expires_at" platform.cockroachdb.ttl_job_cron="@daily"
type Sessions struct {
	//ptah:schema:field name="id" type="BIGINT" primary="true"
	ID int64
	//ptah:schema:field name="expires_at" type="TIMESTAMPTZ"
	ExpiresAt time.Time
}
```

A YAML schema puts the same names in the table's `cockroachdb` platform group:

```yaml
tables:
  sessions:
    platform:
      cockroachdb:
        ttl_expiration_expression: expires_at
        ttl_job_cron: "@daily"
```

`ptah schema render --dialect cockroachdb` emits that as:

```sql
CREATE TABLE "sessions" (
  "id" BIGINT PRIMARY KEY NOT NULL,
  "expires_at" TIMESTAMPTZ
) WITH (ttl_expiration_expression = 'expires_at', ttl_job_cron = '@daily');
```

A SQL schema file declares the same policy in that `WITH (...)` list. A quoted
value is read by its content, so `ttl_expire_after = '3 days'` declares
`3 days`, as the YAML form does.

Changing the policy emits `ALTER TABLE ... SET (...)`, and removing it emits
`ALTER TABLE ... RESET (ttl)`, which drops the whole configuration in one
statement and leaves the table alone. A table in a Go or YAML schema that names
no TTL property declares no TTL, so a policy on the live table is removed.
`ptah introspect` writes a read policy back as the same properties.

A plan rates a policy change by what it does to the rows the table already
holds. Which rows have expired is decided by `ttl_expiration_expression` when
the policy names one, and otherwise by the hidden `crdb_internal_expiration`
column that `ttl_expire_after` fills.

- **Destructive**: setting or changing `ttl_expiration_expression`, and
  removing it while `ttl_expire_after` stays. The next run of the TTL job
  deletes every row the new rule puts in the past, and restoring the old
  policy does not recover them.
- **Warning**: setting or changing `ttl_expire_after`. CockroachDB gives every
  row the table holds the full interval from the statement, and a changed
  interval leaves the times it already stored alone, so no row is past its
  time.
- **Warning**: a change to the job's schedule, batch sizes, rate limits or
  `ttl_pause`, which set when and how fast the job deletes rather than which
  rows have expired. Resuming a paused job is in this group, although its next
  run deletes the rows that expired while it was paused.
- **Warning**: removing the policy, which keeps every row.

### What Ptah manages

Eleven parameters. One of the two enablers is required; the rest are refused
without one. Nine read back from the catalog exactly as written on both declared
lines. `ttl_expire_after` and `ttl_row_stats_poll_interval` are compared by the
interval and the duration they denote rather than by their text, because the
server rewrites the value it stores:

| Property | What it sets |
| --- | --- |
| `ttl_expiration_expression` | The SQL expression whose value is when a row expires. |
| `ttl_expire_after` | The interval after a row is written at which it expires, such as `3 days`. |
| `ttl_row_stats_poll_interval` | How often the job refreshes its row-count estimate, such as `10m`. |
| `ttl_job_cron` | The schedule the deletion job runs on. |
| `ttl_select_batch_size` | Rows selected per batch; at least 1. |
| `ttl_delete_batch_size` | Rows deleted per batch; at least 1. |
| `ttl_select_rate_limit` | Rows selected per second; at least 1. |
| `ttl_delete_rate_limit` | Rows deleted per second; at least 1. |
| `ttl_pause` | Pauses the deletion job without removing the policy. |
| `ttl_label_metrics` | Labels the job's metrics with the table name. |
| `ttl_disable_changefeed_replication` | Omits the job's deletes from changefeeds. |

### What Ptah refuses, and why

- **An interval Ptah cannot read is refused.** `ttl_expire_after` accepts a
  sequence of quantity-and-unit pairs (`3 days`, `2 years 3 months`,
  `1 day 2 hours`), an optional trailing `HH:MM:SS`, and the ISO-8601 form
  (`P1Y2M3D`, `PT1H30M`). A spelling outside that surface is refused rather than
  sent, because the server would normalize it into a form Ptah could not predict
  and the plan would re-issue the change forever. Ambiguous abbreviations such as
  a bare `m` are refused for the same reason: minutes and months are two
  different retention policies.
- **A poll interval the server would not keep is refused.** The server
  truncates `ttl_row_stats_poll_interval` to whole seconds and stores nothing
  at all for a value below one second.
- **`ttl` cannot be declared.** It is derived from the other parameters, and
  the server refuses it when it arrives alone.
- **A knob without `ttl_expiration_expression` or `ttl_expire_after` is
  refused**, because the server refuses it too: every other `ttl_` parameter
  needs an expiry configured.
- **Zero and negative knob values are refused.** The server rejects a negative
  value and accepts zero while storing the parameter nowhere at all, so neither
  can ever read back as declared. Omit the property to keep the engine default.
- **A boolean parameter takes exactly `true` or `false`.** `TRUE`, `1` or a
  value with a space around it is refused rather than read as true.
- **A `false` boolean normalizes to "not declared"**, because on the server
  those are the same state: `ttl_pause = false` is stored nowhere, and setting
  it erases an existing `true` exactly as a reset does.

### Two server behaviors Ptah works around

**The interval is rewritten on the way in.** Measured on both declared lines,
`ttl_expire_after = '72 hours'` is stored as `'72:00:00'`, `'5 minutes'` as
`'00:05:00'`, `'1 week'` as `'7 days'`, and `'P1Y2M3D'` as
`'1 year 2 mons 3 days'`. Ptah sends what you wrote and compares what the
interval *denotes*, so a declaration converges whichever spelling it uses. The
three fields of a PostgreSQL interval stay apart in that comparison: a month is
not thirty days and a day is not twenty-four hours, and the server keeps them
apart too.

**Hidden columns are left out of the description.** `ttl_expire_after` adds a
`crdb_internal_expiration` column that CockroachDB marks hidden, and a table
declaring no primary key gets a hidden `rowid` the same way. Neither is a column
anybody declared, and describing them made a read unreplayable — applying it
back asked for a column the engine owns. Both are now excluded from a
CockroachDB read. PostgreSQL and YugabyteDB have no such notion and their reads
are unchanged.

**A declared primary key that leaves becomes the hidden `rowid`.** Every
CockroachDB table holds a primary key, and the server refuses a key's drop with
no key added in the same statement. So a plan adds the hidden column, then drops
the key and adds one over that column in one statement, which leaves the table
as one declared without a key. A table that holds a column named `rowid` stops
at the first statement, before anything changes.

### On other engines

The `platform.cockroachdb` properties apply to CockroachDB only, as every
platform property applies to its own target, so the same schema renders for
PostgreSQL without the policy. A policy attached to a table in Go code without
that binding is refused on every other target before anything is applied.
PostgreSQL answers `unrecognized parameter "ttl_expiration_expression"` on its
own, but YugabyteDB first answers `WARNING: storage parameter
ttl_expiration_expression is unsupported, ignoring`. An engine that ignores a
retention policy is worse than one that refuses it, so Ptah does not leave that
decision to the server.

A schema format that cannot declare the policy, such as HCL or SQL, leaves a
live policy alone instead of removing it, and HCL export reports the policy it
cannot write.

A CockroachDB dev database is required for dev-database workflows on a
CockroachDB target. A dev database of another engine is refused before
anything runs. `ptah schema apply` answers
`--dev-url dialect "postgres" does not match --db-url dialect "cockroachdb"`,
and `ptah-compat` names the target `--url`, as the Atlas CLI does. A dev URL
read from `ptah.yaml` is named as the dev database named in the project file.

## Invisible indexes

CockroachDB maintains hidden indexes but excludes them from query plans.
Place `NOT VISIBLE` last, after `WHERE`. The reverse order is a syntax error.

```sql
CREATE INDEX k_a ON ic (a) WHERE a > 0 NOT VISIBLE;
```

Ptah reads the clause from `pg_get_indexdef`, which prints it the same way,
and from a schema file, where MySQL's `INVISIBLE` is taken as a synonym. It
writes `NOT VISIBLE` and changes a visibility in place with
`ALTER INDEX ic@k_a VISIBLE`. The server refuses to hide a primary key.

Ptah refuses partial visibility such as `VISIBILITY 0.5` in files and live
reads. Rounding would change the index. It reads `0.0` as hidden and `1.0`
as visible. These cases were measured on CockroachDB 26.3.2. The capability
probe covers 25.4 and 26.2. PostgreSQL and YugabyteDB lack invisible indexes,
so Ptah refuses them.

## Trigger conditions

CockroachDB supports triggers from 24.3. On 24.3 and 25, Ptah drops a changed
trigger and creates it again. The 26 preset supports `CREATE OR REPLACE
TRIGGER`. A policy comment alone does not change a row-level security
policy on a server that lacks `COMMENT ON POLICY`.

A trigger's `WHEN` condition is read through `pg_get_triggerdef`, which
CockroachDB 25.4 does not have. On that line Ptah reads each trigger without
its condition and does not compare one, so a declared condition is neither
reported as missing nor planned again.

A 25.4 read used as the desired schema, such as `--to` on `schema diff` or
`schema apply`, carries the same mark. Its condition is not compared, so a
trigger the other side holds with a condition is not replaced by one without
it. A plan that would create or replace such a trigger, because the other side
lacks it or another clause differs, is refused: the statement could not state
the condition, and a trigger without `WHEN` fires on every row. Read the
desired schema from a line that has the function, or state the trigger in a
schema file. A rollback generated against a 25.4 database is held to the same
rule.

CockroachDB 26.2 and 26.3 have the function and print the condition without
the outer parentheses and with each constant annotated, `(new).a > 0:::INT8`;
the comparison drops the annotation.
Every YugabyteDB line prints the condition as PostgreSQL does.

CockroachDB takes a condition on a row value written as `(NEW).a`, and refuses
`NEW.a` with `no data source matches prefix: new`. It also refuses `UPDATE OF`
column lists, statement-level triggers and so `TRUNCATE` triggers. YugabyteDB
refuses `REFERENCING` transition tables. Measured on CockroachDB 25.4.16,
26.2.7 and 26.3.1 and on YugabyteDB 2024.2, 2025.2 and 2026.1.

## Routine bodies

CockroachDB rewrites a routine body, and the query of a view, when it stores
it. Each relation the body names is qualified with the database, so `INSERT
INTO p VALUES (1)` is stored as `INSERT INTO db.public.p VALUES (1);`. A
relation cast to `REGCLASS` is stored as its OID, so `nextval('s')` becomes
`nextval(2675:::REGCLASS)`. An enum constant is stored as its bytes annotated
with the type's OID, so `'sad'::mood` becomes `b'@':::@100212`. Measured on
v26.4.1.

Ptah reads a body without the qualifier of the database it reads, writes each
such relation OID as a cast of the relation's name,
`nextval('public.s'::REGCLASS)`, and each enum constant as its label cast to
the type, `'sad'::public.mood`. A routine or a view then reads the same in
every database that holds it. The drift check
finds no change between the target and the replay of its history, and a
statement written from a read names the relations of the database it runs on.
A qualifier that names another database stays. PostgreSQL and YugabyteDB store
a body as it is written.

A comparison asks the server how it stores a declared body only on a
connection to the side the plan changes. `schema diff --from <database> --to
schema.sql` and `schema apply` ask the database and need no dev database.
`schema diff --from schema.sql --to <database>` has no database on the
`--from` side, so without `--dev-url` it compares the file's body as written
with the read's rewrite, and plans `CREATE OR REPLACE FUNCTION` for a routine
both hold. With `--dev-url` the file is replayed on the dev database, both
bodies are the server's, and the diff reports the schemas synced.

## Schema public

A schema file is read as the database the server builds from it, schema
`public` included. Every CockroachDB database holds `public` with `CREATE` and
`USAGE` for `PUBLIC` and no comment. A YugabyteDB 2025.2 or 2026.1 database
holds it as PostgreSQL 15 does, with `USAGE` for `PUBLIC` and the comment
`standard public schema`. A file that leaves these to the server compares
equal to a database that holds them, so a diff from the file plans no `GRANT`
or `COMMENT ON SCHEMA` for them. Measured on CockroachDB v25.4 and v26.4.2 and
on YugabyteDB 2025.2.9.1 and 2026.1.2.

YugabyteDB 2024.2, whose engine is PostgreSQL 11, holds `public` with `CREATE`
and `USAGE` for `PUBLIC` and no comment. Ptah reads the newer lines' state for
every YugabyteDB release, as it reads PostgreSQL 15's for PostgreSQL 14 and
earlier, so a diff from a file to a 2024.2 database plans
`GRANT CREATE ON SCHEMA "public" TO PUBLIC` for a privilege both hold.
Measured on 2024.2.9.1.

## YugabyteDB's own extensions

Every YugabyteDB database starts with extensions the server installs into
`pg_catalog`: `pg_stat_statements` on 2024.2, 2025.2 and 2026.1, and
`postgres_fdw` as well on 2026.1. On 2026.1 the server's global views depend
on both, and YugabyteDB refuses `DROP EXTENSION` for either one.

A comparison never plans the removal of these extensions, whatever the ignore
list holds, so a declaration that does not name them applies. Only the removal
is withheld: a declaration that names `postgres_fdw` creates it on a line that
does not install it. A schema file diffed to a database, as the `--from` side,
is read with them, in `pg_catalog` at the version and with the comment the
server gives, so the diff plans no `CREATE EXTENSION` for them. Measured on
2024.2.9.1 and 2026.1.2.

## A column's size

`decimal` and `numeric` hold any number where a column declares no precision, on all
three engines, so `numeric` declared `numeric(10,2)` is a change rated destructive and
`numeric(10,2)` declared `numeric` is a change rated safe. See
[how a column change is rated](../../direct/plan-and-approve/#how-a-column-change-is-rated).

A lower scale between two decimals that both state a size, a decimal under an integer,
and a lower fractional-second precision of a `timestamp`, `timestamptz`, `time` or
`interval` are converted with each value rounded, on CockroachDB 26.4 as on
PostgreSQL: `1234.567` under `DECIMAL(8,1)` reads `1234.6` and under `INT` reads
`1235`. An unsized `DECIMAL` declared with a size is refused by the server itself while
a value would change, with SQLSTATE `23514` from the check it validates. While a row
holds a value the change would alter, `ptah schema plan`, `ptah schema apply`,
`ptah migrations plan` and `ptah migrations generate` refuse the change first, and a
generated migration file reads the rows again where it runs; see
[A change that rounds stored values](../../direct/plan-and-approve/#a-change-that-rounds-stored-values).

A lower capacity is rated destructive here as elsewhere: `string(100)` declared
`string(5)` on CockroachDB, `double precision` declared `real` on all three, and a fraction
under an integer. CockroachDB keeps the eight bytes of a row it has already written under
`FLOAT4`, so its value reads back whole, and the rating follows the type.

## Next steps

- Which release lines are declared and at what support level: [Database support matrix](../support-matrix/).
- What PostgreSQL itself manages: [PostgreSQL](../postgresql/).
- Capability keys per dialect: [Capabilities](../../reference/capabilities/).
- Spanner's PostgreSQL interface, through its provider: [Configure the Spanner provider](../../extend/providers/spanner/).
