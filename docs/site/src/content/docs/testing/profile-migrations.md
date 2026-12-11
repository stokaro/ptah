---
title: Profile a migration
description: Run a migration against rows you prepare, read what it locked, rewrote and grew, compare a less disruptive version, and fail CI on a limit.
type: tutorial
audience:
  - "database-engineer"
  - "ci-operator"
readerQuestion: "What does this migration do to a table that holds rows, and how do I keep a worse one out of CI?"
goal: "Measure the locks, rewrites and size growth of a migration on prepared data, and fail a CI run that exceeds a limit."
sourceOfTruth:
  - "migration/dbtest"
  - "internal/cli/migrationstest"
  - "integration/dbtest"
generated: false
searchAliases:
  - "migration profiling"
  - "lock duration"
  - "table rewrite"
overlaps:
  - /testing/migrations-and-schema/
  - /operate/zero-downtime-changes/
disposition: keep
sourceMode: command-specific
---

A migration test says whether a change is correct. A profile says what the
change does to a table that holds rows: which locks it holds and for how long,
whether the server rewrites the table, and how much the stored size grows. This
page profiles one migration on a million rows, profiles a less disruptive
version of it, and turns the difference into a CI check.

Profiling measures PostgreSQL 13 and later, and is tested on 13, 14, 15, 16,
17, 18 and 19; an older server is refused before the first case. The run takes
three inputs: a migrations directory, a test file whose steps prepare rows and
mark the step to measure, and a PostgreSQL server where your role has
`CREATEDB`; a run without it is refused before it starts. You need a `ptah` binary
([install Ptah](../../start/install/)). The rewrite evidence needs a superuser;
the [last section](#what-a-profile-cannot-tell-you) says what changes without
one.

## Prepare the data

Start with a migrations directory that creates the table:

```sql
-- migrations/0000000001_orders.up.sql
CREATE TABLE orders (
    id          bigint PRIMARY KEY,
    customer_id integer NOT NULL,
    amount      integer NOT NULL,
    note        text
);
```

Add `0000000001_orders.down.sql` with `DROP TABLE orders;`. The test file
brings the database to that version, fills the table, and marks the step to
measure with `profile: true`:

```yaml
# tests/profile.yaml
cases:
  - name: order token on a million orders
    steps:
      - name: baseline
        migrate_to: 1
      - name: orders
        exec: |
          INSERT INTO orders
          SELECT g, g % 5000, (g * 37) % 10000, repeat('x', g % 200)
          FROM generate_series(1, 1000000) AS g
      - name: add the token
        migrate_to: 2
        profile: true
      - name: every order has a token
        assert:
          query: SELECT count(*) FROM orders WHERE token IS NULL
          scalar: "0"
```

The steps before the marked one prepare the data, and the profile does not
measure them. It records them instead: the version the baseline reached, the
digest and affected row count of each `exec` step, and the environment and file
checksums of each `seed` step. Before the marked step runs, it records each
table's row count and a fingerprint of its rows. A generator that produces the
same rows produces the same fingerprint on every run, so two profiles can be
compared knowing they measured the same data. The fingerprint leaves out the
revision history the baseline wrote, whose rows record when it ran, and the
report lists those tables.

The fingerprint covers every other stored value. The generator above writes
every column, so it repeats. A column the server fills from the clock or from
`gen_random_uuid()` differs on every run, and so does the fingerprint: write
such values in the preparation step when you need to compare runs. Seed steps
can prepare the rows instead of `exec`; see
[Database test commands](../../reference/test-cases/).

### Prepare the data from a masked sample

Generated rows have the shape you wrote, not the shape your data has. A
`dataset` step loads rows you exported instead. It selects them with a seed, so
every run loads the same rows, and masks them before they reach the database.
Export the table to CSV from the database that holds your data:

```bash
mkdir -p datasets
psql "$PRODUCTION_URL" -c "\copy (SELECT id, customer_id, amount, note FROM orders) TO 'datasets/orders.csv' WITH (FORMAT csv, HEADER)"
```

To follow this page without such a database, write a stand-in export of 400,000
orders from the server you test against. Every fourth order carries a phone
number in its note. The digests further down are the ones this file gives:

```bash
mkdir -p datasets
psql "postgres://postgres:secret@localhost:5432/postgres?sslmode=disable" -c "\copy (SELECT g AS id, g % 5000 AS customer_id, (g * 37) % 10000 AS amount, CASE WHEN g % 4 = 0 THEN 'call +4915' || (10000000 + g) END AS note FROM generate_series(1, 400000) AS g) TO 'datasets/orders.csv' WITH (FORMAT csv, HEADER)"
```

Write a manifest beside the file. This one keeps 100,000 rows and replaces the
phone numbers customers write into their notes. Its digest covers every byte,
the comment line included:

```yaml
# datasets/orders.yaml
seed: 7
tables:
  - table: orders
    csv: orders.csv
    sample: {rows: 100000}
    masks:
      - {columns: [note], method: REPLACE, match: '\+?[0-9]{6,}', with: '<phone>'}
```

Then load it in place of the `orders` step of the test file, and run the test
from the directory that holds `datasets`, `migrations` and `tests`, with the
`ptah migrations test` command of the [next section](#profile-a-problematic-migration):

```yaml
      - name: orders
        dataset:
          manifest: datasets/orders.yaml
```

The profile names the dataset by its digests, never by its rows. On the
stand-in export, trimmed to the preparation:

```text
      preparation: 2 step(s), baseline migrate_to 1
        step 1 "baseline" migrate_to
        step 2 "orders" dataset
          manifest datasets/orders.yaml sha256:98ee7872cac90d50, seed 7
          public.orders from csv orders.csv sha256:21c72b2b4ee0872e: 400000 read, sample rows 100000, 100000 loaded, REPLACE(note)
        table public.orders: 100000 row(s), fingerprint 05dba280fe417300
```

The same export, manifest and seed load the same rows, so the fingerprint
repeats; another seed selects other rows. Before it writes a row, the step
refuses a dataset that sampling or masking would break, such as a mask that
could give two rows one key. [Datasets](../../reference/test-cases/#datasets)
lists those rules, the size limits, and the generators that fill a table
without an export.

## Profile a problematic migration

The change adds a column whose default is a new random UUID for every row:

```sql
-- migrations/0000000002_order_token.up.sql
ALTER TABLE orders ADD COLUMN token uuid NOT NULL DEFAULT gen_random_uuid();
```

Add `0000000002_order_token.down.sql` with
`ALTER TABLE orders DROP COLUMN token;`. The runner refuses a directory where a
version has no down file.

Run the test with `--profile`. `--db-url` names the server; the run creates a
database for the case there and drops it afterward, so the database the URL
names is never instrumented:

```bash
ptah migrations test --dir tests --migrations-dir migrations \
  --db-url "postgres://postgres:secret@localhost:5432/postgres?sslmode=disable" \
  --profile
```

The report keeps the ordinary test result and adds a profile for the case.
This run is on PostgreSQL 18.7. The output is trimmed: the step results, the
settings line, three of the six lock spans and the per-table sizes are left
out.

```text
PASS  case "order token on a million orders"
    PROFILE  postgres 18.7, sampled every 10ms; locks are sampled: times are observed bounds, not acquire or release times, and a lock held for less than the interval can be missed
      installed in the case database: schema ptah_profile, event trigger ptah_profile_table_rewrite
      preparation: 2 step(s), baseline migrate_to 1
        step 1 "baseline" migrate_to
        step 2 "orders" exec sha256:dfe76f6ec97d6ca7, 1000000 row(s) affected
        table public.orders: 1000000 row(s), fingerprint ea154e8b8fcb8d1e
        not fingerprinted, revision history: public.schema_migrations, public.schema_migrations_log
    PROFILE  step 3 "add the token" (migrate_to) passed in 1.0015s
      statement 0000000002_order_token.up.sql#1 692.1ms
      locks: measured, 102 sample(s)
        AccessExclusiveLock on public.orders held by pid 766, 70 sample(s), at least 684.3ms, at most 715.9ms, blocks writes, preexisting relation, held after its statement completed, seen during 0000000002_order_token.up.sql#1; after 0000000002_order_token.up.sql#1
        ShareLock on public.orders held by pid 766, 10 sample(s), at least 85.6ms, at most 115.5ms, blocks writes, preexisting relation, held after its statement completed, seen during 0000000002_order_token.up.sql#1; after 0000000002_order_token.up.sql#1
        AccessExclusiveLock on public.orders_pkey held by pid 766, 10 sample(s), at least 85.6ms, at most 115.5ms, blocks writes, preexisting relation, held after its statement completed, seen during 0000000002_order_token.up.sql#1; after 0000000002_order_token.up.sql#1
      rewrites: measured, 1
        rewrote public.orders (column default)
      storage: measured, new storage for public.orders_pkey (index), public.orders, public.orders (TOAST)
      sizes: measured, 164.8 MiB before, 181.5 MiB after, stored growth +16.8 MiB (not peak)
```

The test passed, and the change is still a problem. The server rewrote the
whole table because the default is volatile, so every existing row needs its
own value. For the whole rewrite it held `AccessExclusiveLock` on `orders`,
which blocks reads as well as writes: at least 684.3 ms and at most 715.9 ms
on a million rows, and longer on a larger table. The primary key index was
rebuilt for the new table, under `ShareLock` and `AccessExclusiveLock` for
about 100 ms more. The table, its TOAST relation and its index got new
storage, and the stored size grew by 16.8 MiB.

The lock times are bounds, not measurements of the acquire and release. A
second connection samples `pg_locks` every `--profile-interval` (10 ms by
default), and a lock is reported between the samples that first and last saw
it. A lock shorter than the interval can fall between two samples, so a profile
never states that a lock did not happen. `held after its statement completed`
marks a lock that was still held after the statement that took it ended: a
migration file runs in one transaction, so each lock lasts until the whole file
commits.

## Profile a less disruptive version

Split the change. Add the column without a default, then set the default for
new rows. Neither statement touches the existing rows:

```sql
-- migrations/0000000002_order_token.up.sql
ALTER TABLE orders ADD COLUMN token uuid;
ALTER TABLE orders ALTER COLUMN token SET DEFAULT gen_random_uuid();
```

Existing orders keep a `NULL` token until a batched backfill fills them,
outside the migration, so the last test step asserts that instead:

```yaml
      - name: existing orders wait for the backfill
        assert:
          query: SELECT count(*) FROM orders WHERE token IS NULL
          scalar: "1000000"
```

The same run now reports, trimmed to the profiled step without the per-table
sizes:

```text
    PROFILE  step 3 "add the token" (migrate_to) passed in 315.2ms
      statement 0000000002_order_token.up.sql#1 5.7ms
      statement 0000000002_order_token.up.sql#2 5.5ms
      locks: measured, 33 sample(s)
        AccessExclusiveLock on public.orders held by pid 790, 2 sample(s), at least 1ms, at most 32.8ms, blocks writes, preexisting relation, held after its statement completed, seen during 0000000002_order_token.up.sql#2 .. after 0000000002_order_token.up.sql#2; after 0000000002_order_token.up.sql#2
        RowExclusiveLock on public.schema_migrations held by pid 790, 1 sample(s), at least 0s, at most 22.9ms, preexisting relation, held after its statement completed, seen during after 0000000002_order_token.up.sql#2
        RowExclusiveLock on public.schema_migrations_pkey held by pid 790, 1 sample(s), at least 0s, at most 22.9ms, preexisting relation, held after its statement completed, seen during after 0000000002_order_token.up.sql#2
      rewrites: measured, 0
      storage: measured, no table, TOAST relation or index got new storage
      sizes: measured, 164.8 MiB before, 164.8 MiB after, stored growth 0 B (not peak)
```

The lock is the same mode, held for milliseconds rather than for the length of
a table scan, no relation gets new storage, and the size does not change. The
`RowExclusiveLock` spans are the revision history row the migrator writes after
the file's last statement. The backfill is where the rows get
written. Profile it the same way, as an `exec` step or a migration of its own,
in batches small enough that each holds its row locks briefly.

## Fail CI on a limit

Limits turn the profile into a check. Each one fails the case, and the report
keeps the whole profile, so a CI job can keep the report as an artifact and
fail on the exit status:

```bash
ptah migrations test --dir tests --migrations-dir migrations \
  --db-url "$PTAH_PROFILE_SERVER_URL" \
  --profile --profile-fail-on-rewrite --profile-max-blocking 100ms
```

Against the first migration the run exits `1` and the report names each limit
it exceeded. Trimmed to the case line and the limits:

```text
FAIL  case "order token on a million orders"
    LIMIT    step 3 "add the token": max blocking 100ms -- AccessExclusiveLock on public.orders was observed held for at least 634.5ms
    LIMIT    step 3 "add the token": fail on rewrite -- 1 table rewrite(s): public.orders
```

The index rebuild holds its locks for close to 100 ms on this data, so some
runs also report those spans under `max blocking`, one `LIMIT` line each. Add
`--report json` to write the same profile as JSON for an artifact.

Against the split migration it exits `0`. Each limit catches something
different:

- `--profile-max-blocking` compares the lower bound of a lock of `SHARE` mode
  or stronger on a relation that existed before the step, so a sampling gap
  can let a lock through and cannot fail one that was shorter than the limit.
  A lock the step waited for counts as well as one it held: PostgreSQL queues
  later writers behind a waiting request, so they wait too.
- `--profile-fail-on-rewrite` fails on a rewrite the server announces through
  its `table_rewrite` event, which `ALTER TABLE` raises for a column type
  change, a column added with a volatile default, or a change of persistence
  or access method.
- `--profile-fail-on-storage-change` fails when a table, its TOAST relation or
  an index that existed before the step gets new storage. That covers every
  rewrite and the copies that raise no event: `CLUSTER`, `VACUUM FULL`,
  `TRUNCATE`, `REINDEX` and `SET TABLESPACE`. It needs no superuser.
- `--profile-max-growth` limits the stored-size growth, such as
  `--profile-max-growth 64MiB`.
- `--profile-require` fails a case whose metric could not be fully measured.

A limit makes its metric required. If the run cannot measure rewrites, for
example because the account is not a superuser, `--profile-fail-on-rewrite`
fails the case for that reason rather than passing it with no rewrites seen.

## Overhead and dataset size

Profiling adds work around the marked step, and a little during it:

- Each case gets a database of its own, and the cases run one at a time.
- Before the first marked step, the profile reads every row of every user table
  to fingerprint it.
- During the step, the observer runs one `pg_locks` query per interval on its
  own connection.
- Before and after the step, it reads the relation sizes.

Measured on PostgreSQL 18.7 in Docker on a remote host, three runs each of the
first migration above on 1,000,000 rows (164.8 MiB):

| Run | Whole run | Profiled step |
| --- | --- | --- |
| Without `--profile` | 2.10 to 2.20 s | Not measured |
| `--profile --profile-interval 1s` | 2.91 to 2.93 s | 907 to 934 ms |
| `--profile` (10 ms interval) | 2.95 to 3.07 s | 912 to 987 ms |

Most of the added time is the fingerprint read, which grows with the rows you
prepare. The sampling adds a few percent to the step. A shorter interval
narrows the bounds and adds queries; a longer one misses more short locks.

Prepare enough rows that the durations you care about are several intervals
long. A table that takes 5 ms to rewrite reads the same as a catalog change at a
10 ms interval. The numbers scale with the data, so a profile of a million rows
tells you the shape of a change, not the duration on a production table with
more rows, other traffic and other settings. The profile records the server
version and the settings that change those durations, such as
`maintenance_work_mem` and `max_wal_size`, so two profiles can be compared.

## What a profile cannot tell you

- **Short locks.** A lock shorter than the interval can be missed. The report
  never says a lock was absent.
- **Peak size.** The growth is the stored size after the step minus before it.
  The space a rewrite needs while both copies exist is not measured.
- **Rewrites without a superuser.** The rewrite evidence comes from a
  `table_rewrite` event trigger, which only a superuser can create. Without
  one, rewrites are reported as `unavailable` and the storage changes are still
  listed. A rewrite in a transaction that rolled back is counted but not named,
  and the metric is `partial`.
- **Copies without a rewrite event.** `CLUSTER`, `VACUUM FULL`, `TRUNCATE`,
  `REINDEX` and `SET TABLESPACE` give a relation new storage and raise no
  `table_rewrite` event, so `--profile-fail-on-rewrite` passes them. They show
  under storage, and `--profile-fail-on-storage-change` fails on them.
- **Other engines.** Profiling a run on any other engine is refused before
  anything connects.
- **Other sessions.** The profile measures the step alone. It does not run your
  application's traffic beside the migration, so it shows what would block that
  traffic, not how long the traffic would wait.

Every metric reports a state: `measured`, `partial`, `unavailable`,
`unsupported`, or `failed`. A metric that was not measured is never shown as a
zero. For the zero-downtime shape of common changes, see
[Change a schema without downtime](../../operate/zero-downtime-changes/).
