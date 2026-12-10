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

Profiling measures PostgreSQL 11 and later. The run takes three inputs: a
migrations directory, a test file whose steps prepare rows and mark the step to
measure, and a PostgreSQL server where your role has `CREATEDB`; a run without
it is refused before it starts. You need a `ptah` binary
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

## Profile a problematic migration

The change adds a column whose default is a new random UUID for every row:

```sql
-- migrations/0000000002_order_token.up.sql
ALTER TABLE orders ADD COLUMN token uuid NOT NULL DEFAULT gen_random_uuid();
```

Run the test with `--profile`. `--db-url` names the server; the run creates a
database for the case there and drops it afterward, so the database the URL
names is never instrumented:

```bash
ptah migrations test --dir tests --migrations-dir migrations \
  --db-url "postgres://postgres:secret@localhost:5432/postgres?sslmode=disable" \
  --profile
```

The report keeps the ordinary test result and adds a profile for the case.
This run is on PostgreSQL 18.7, trimmed to the lines discussed below:

```text
PASS  case "order token on a million orders"
    PROFILE  postgres 18.7, sampled every 10ms; locks are sampled: times are observed bounds, not acquire or release times, and a lock held for less than the interval can be missed
      preparation: 2 step(s), baseline migrate_to 1
        step 2 "orders" exec sha256:dfe76f6ec97d6ca7, 1000000 row(s) affected
        table public.orders: 1000000 row(s), fingerprint ab7ef8070e1db562
    PROFILE  step 3 "add the token" (migrate_to) passed in 967.6ms
      statement 0000000002_order_token.up.sql#1 679.3ms
      locks: measured, 98 sample(s)
        AccessExclusiveLock on public.orders held by pid 496, 69 sample(s), at least 673.5ms, at most 704.9ms, blocks writes, preexisting relation, ...
      rewrites: measured, 1
        rewrote public.orders (column default)
      storage changed: public.orders_pkey, public.orders, public.orders (TOAST)
      sizes: measured, 164.8 MiB before, 181.3 MiB after, stored growth +16.6 MiB (not peak)
```

The test passed, and the change is still a problem. The server rewrote the
whole table because the default is volatile, so every existing row needs its
own value. For the whole rewrite it held `AccessExclusiveLock` on `orders`,
which blocks reads as well as writes: at least 673.5 ms and at most 704.9 ms
on a million rows, and longer on a larger table. The table and its index got
new storage, and the stored size grew by 16.6 MiB.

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

The same run now reports:

```text
    PROFILE  step 3 "add the token" (migrate_to) passed in 283.9ms
      statement 0000000002_order_token.up.sql#1 4.3ms
      statement 0000000002_order_token.up.sql#2 4.5ms
      locks: measured, 30 sample(s)
        AccessExclusiveLock on public.orders held by pid 506, 2 sample(s), at least 4.4ms, at most 35.4ms, blocks writes, preexisting relation, held after its statement completed, ...
      rewrites: measured, 0
      sizes: measured, 164.8 MiB before, 164.8 MiB after, stored growth 0 B (not peak)
```

The lock is the same mode, held for milliseconds rather than for the length of
a table scan, and the size does not change. The backfill is where the rows get
written. Profile it the same way, as an `exec` step or a migration of its own,
in batches small enough that each holds its row locks briefly.

## Fail CI on a limit

Limits turn the profile into a check. Each one fails the case, and the report
keeps the whole profile, so a CI job can keep the report as an artifact and
fail on the exit status:

```bash
ptah migrations test --dir tests --migrations-dir migrations \
  --db-url "$PTAH_PROFILE_SERVER_URL" \
  --profile --profile-fail-on-rewrite --profile-max-blocking 100ms \
  --report json > profile.json
```

Against the first migration the run exits `1` and the report names each limit
it exceeded:

```text
FAIL  case "order token on a million orders"
    LIMIT    step 3 "add the token": max blocking 100ms -- AccessExclusiveLock on public.orders was observed for at least 673.5ms
    LIMIT    step 3 "add the token": fail on rewrite -- 1 table rewrite(s): public.orders
```

Against the split migration it exits `0`. `--profile-max-blocking` compares the
lower bound of a lock that blocks writes on a table that existed before the
step, so a sampling gap can let a lock through and cannot fail one that was
shorter than the limit. `--profile-max-growth` limits the stored-size growth,
such as `--profile-max-growth 64MiB`. `--profile-require` fails a case whose
metric could not be fully measured.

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
- **Other engines.** Profiling a run on any other engine is refused before
  anything connects.
- **Other sessions.** The profile measures the step alone. It does not run your
  application's traffic beside the migration, so it shows what would block that
  traffic, not how long the traffic would wait.

Every metric reports a state: `measured`, `partial`, `unavailable`,
`unsupported`, or `failed`. A metric that was not measured is never shown as a
zero. For the zero-downtime shape of common changes, see
[Change a schema without downtime](../../operate/zero-downtime-changes/).
