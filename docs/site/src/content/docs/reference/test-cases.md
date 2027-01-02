---
title: Database test commands
description: Exact flags, steps, assertions, reports, and isolation behavior for migration and schema tests.
type: reference
audience:
  - "all-users"
readerQuestion: "Which flags, assertions, and isolation rules do database test commands use?"
goal: "Look up the flags, assertions, and isolation rules for database test commands."
sourceOfTruth:
  - "cmd"
  - "core"
  - "migration"
generated: false
overlaps: []
disposition: keep
sourceMode: command-specific
---

Ptah has two native declarative test commands:

```bash
ptah migrations test [flags]
ptah schema test [flags]
```

Both run the `*.yaml`, `*.yml` and Atlas-format `*.test.hcl` files in `--dir`, and
return a non-zero status when a case fails.

## Command flags

| Flag | Migrations test | Schema test | Default |
| --- | --- | --- | --- |
| `--dir` | Yes | Yes | `./tests` |
| `--migrations-dir` | Yes | No | `./migrations` |
| `--migrations-schema` | Schema of the migration tracking table | No | Connection default schema |
| `--root-dir` | Go annotation directory used by `apply_schema` | Go annotation directory that declares the desired schema | `./models` |
| `--schema-file` | No | Repeatable desired-schema file: `.sql`, `.yaml`, `.yml`, `.hcl` or `.dbml` | No default |
| `--source-db-url` | No | Database whose live schema is the desired schema | No default |
| `--plain-http` | No | Allows an unencrypted connection to a trusted local OCI registry | Off |
| `--seeds-dir` | Default for seed steps | Default for seed steps | No default |
| `--dir-format` | `auto`, `ptah`, or `atlas` | No | `ptah` |
| `--db-url` | Optional explicit throwaway database | Optional explicit throwaway database | Ephemeral SQLite |
| `--schema` | No | Repeatable desired-schema allow-list; an unqualified object belongs to the schema the URL names, as described under [Isolation](#isolation); database-wide extensions remain regardless of installation placement | All schemas |
| `--var` | Repeatable `name=value` input to `.test.hcl` variables | Repeatable `name=value` value for a `variable` block of an HCL desired-schema file or a `.test.hcl` document | No overrides |
| `--run` | Go regular expression matched against case names | Go regular expression matched against case names | All cases |
| `--format` | `text`, `json`, or `html` | `text`, `json`, or `html` | `text` |

### Profiling flags

Both commands take these flags, with the same meaning. [Profiling](#profiling)
describes what they measure.

| Flag | Effect | Default |
| --- | --- | --- |
| `--profile` | Measure the steps marked `profile: true` | Off |
| `--profile-interval` | Time between two lock samples | `10ms` |
| `--profile-max-blocking` | Fail a case whose profiled step held or waited for a lock of `SHARE` mode or stronger on a relation that existed before the step, for longer than this; `0` fails on any | No limit |
| `--profile-fail-on-rewrite` | Fail a case whose profiled step made the server announce a table rewrite | Off |
| `--profile-fail-on-storage-change` | Fail a case whose profiled step gave a table, its TOAST relation or an index that existed before the step new storage | Off |
| `--profile-max-growth` | Fail a case whose profiled step grew stored size by more than this, such as `64MiB` or `500MB` | No limit |
| `--profile-require` | Repeatable metric name or `all`. Fail a case whose profiled step could not fully measure the metric | Nothing required |
| `--profile-baseline` | Prior JSON test report with matching profiled cases | — |

The profiling flags read no environment variable. A `--profile-*` flag without
`--profile` is refused. `ptah-compat migrate test` and `schema test` refuse
`--profile` and every `--profile-*` flag and name the native command that
takes it.

## YAML model

Each file contains `cases`. A case takes these keys:

| Key | Value |
| --- | --- |
| `name` | Required, and unique across the files of a run |
| `steps` | Required list of steps, run in order until one fails |
| `cleanup` | Steps that run after the case, in reverse order, whatever its result; see [what an interrupt leaves](#what-an-interrupt-leaves) |
| `skip` | `true` skips the case |
| `parallel` | `true` lets the case run beside other parallel cases, each in its own database |

Each step may have a `name` and sets exactly one action:

| Action | Value | Scope |
| --- | --- | --- |
| `migrate_to` | The version of a migration in the directory, `latest`, or `0` | Migration tests |
| `apply_schema` | `true` | Additively converge the selected desired schema using the live target |
| `seed` | Mapping with required `env`; optional `dir` overrides `--seeds-dir` | Both |
| `exec` | SQL string | Both |
| `dataset` | Mapping with required `manifest`, a path relative to the working directory; see [Datasets for tests](../test-datasets/) | Both, on PostgreSQL |
| `assert` | Mapping with `query` and one condition | Both |
| `script` | Mapping with `kind`, `file`; optional `run`, `vars`, and `output`, `match` or `error` | Both |
| `log` | Message for the report | Both |
| `external` | Mapping with `program`, a list; optional `working_dir`, `output` or `match`. Needs `--allow-config-exec` | Both |

A cleanup step takes the same actions. It uses `--migrations-dir`,
`--root-dir` and `--seeds-dir` as a step of the case does. A step that needs one
of them is refused before the first case runs when the directory is missing.

An assertion sets exactly one condition:

| Condition | Passes when the query |
| --- | --- |
| `row_count` | returns this number of rows |
| `scalar` | returns this text in the first column of the first row |
| `match` | returns a first value this regular expression matches; with `result_layout`, a whole result |
| `true` | returns one true value; `message` explains a failure |
| `result_set` | returns this whole result, as `result_layout` `csv` (default) or `table` |
| `error_contains` | fails with this text in the error |
| `error_matches` | fails with an error this regular expression matches |
| `expect_any_error` | fails |

Unknown fields and steps with zero or multiple actions are errors.

A step may also set `profile: true`, which marks the change `--profile`
measures. A `log` step and a cleanup step cannot carry it. Every seed step must either set `dir`
or receive a run-level `--seeds-dir`.

A step can carry limits of its own in `profile_limits`:

| Key | Fails the case when the step |
| --- | --- |
| `max_blocking` | blocked writers for longer than this duration, such as `250ms` |
| `fail_on_rewrite` | made the server announce a table rewrite |
| `fail_on_storage_change` | gave an existing relation new storage |
| `max_growth_bytes` | grew stored size by more bytes than this |

They mean what the [profiling flags](#profiling-flags) of the same name mean.
Ptah checks them on every run, with or without `--profile`, so the run needs a
server that can be profiled. Where a flag sets the same limit, the lower one
decides. A case with such a step runs in a [database of its own](#isolation), so it
has to prepare its tables itself.

Beside a [workload](#run-application-queries-beside-a-step), `max_blocking` counts
the locks of the step and not those of the workload, which the report marks.
`max_growth_bytes` includes the traffic: a server does not say which session wrote
a byte, so leave room for the rows the workload writes while the step runs.

### Run application queries beside a step

A `migrate_to` or `exec` step can carry a `workload`: statements that run on
connections of their own while the step does. They show the queries a change breaks
and how long a query waits for its locks:

```yaml
cases:
  - name: orders stay usable while the amount is renamed
    steps:
      - migrate_to: 1
      - name: change
        migrate_to: 2
        workload:
          connections: 4
          rate: 50
          before: 500ms
          after: 1s
          statements:
            - SELECT id, amount FROM orders WHERE id = 1
            - UPDATE orders SET amount = amount + 1 WHERE id = 2
          limits:
            max_errors: 0
            max_wait: 100ms
```

| Key | Value |
| --- | --- |
| `connections` | Required, 1 to 100 |
| `rate` | Required, statements a second over all connections together, 0.001 to 10,000. A connection that waits for an answer sends nothing |
| `statements` | Required list, sent in turn. Repeat an entry to send it more often |
| `before`, `after` | How long the workload runs before the step and after it; default `500ms` each |
| `limits.max_errors` | The step fails when more statements than this fail |
| `limits.max_wait` | The step fails when one statement takes longer than this, from sending it to its result or error |

The limits count the whole workload, `before` and `after` included. Without limits
the workload only reports. Keep a time in `after`: a statement that reads a dropped
column fails once the change is committed.

The report shows the number of errors and the longest wait beside the step, in
total and for the time before, during and after it. In JSON they are in the
`workload` object of the step, with the first ten distinct errors. A statement the
step blocked counts as `during`, also when it was sent before the step.

An entry can hold several SQL statements, such as a transaction, and counts as one.
Ptah sends each with its comments, so an optimizer hint reaches the server, and
without a prepared statement. It rolls back a transaction the entry leaves open.
A connection the server closes is one error, and another connection takes its
place.

After the workload Ptah waits up to 10 seconds for the last answers. A statement
without one counts as an error, and Ptah ends it on the server, so it holds no lock
while the next step runs. It does the same when you interrupt the run. A statement
that it cannot end is a warning, which names the session on the server.

A workload runs on PostgreSQL and MySQL. Ptah refuses the run on any other engine
before the first case, and names the engine.

## HCL model

A `*.test.hcl` file holds `test` blocks. `ptah migrations test` runs the kind
`migrate` and `ptah schema test` runs `schema`:

```hcl
test "schema" "users_insert_select" {
  exec {
    sql = "INSERT INTO users (id, name) VALUES (1, 'ada')"
  }
  exec {
    sql    = "SELECT name FROM users WHERE id = 1"
    output = "ada"
  }
}
```

| Step block | Attributes |
| --- | --- |
| `exec` | `sql`, `output` or `match`, `format`, `profile` |
| `catch` | `sql` that must fail, `error`, `profile` |
| `assert` | `sql` that returns true, `error_message` |
| `script "<kind>"` | `file`, `run`, `vars`, and `output`, `match` or `error` |
| `log` | `message` |
| `cleanup` | `sql` |
| `external` | `program`, `working_dir`, `output` or `match` |
| `migrate` | `to`, `profile` |
| `dataset` | `use`, a `dataset` block of the file; see [Datasets in an Atlas test file](../test-datasets/#datasets-in-an-atlas-test-file) |

A `test` block takes `for_each`, `skip` and `parallel`.

### Profile a step in HCL

`profile = true` has an `exec`, `catch` or `migrate` step measured on every run,
without `--profile`. An `expect "profile"` block sets limits for its step. A
top-level block holds a set that several steps use:

```hcl
expect "profile" "online" {
  metric "db.table.rewrites" {
    eq = 0
  }
  metric "db.lock.time" {
    le = "5s"
  }
}

test "migrate" "widen amount" {
  migrate {
    to = "1"
  }
  migrate {
    to = "2"
    expect "profile" {
      use = [expect.profile.online]
    }
  }
}
```

| Metric | Bound | Limit it sets |
| --- | --- | --- |
| `db.table.rewrites` | `eq = 0`, for no rewrite | `fail_on_rewrite` |
| `db.lock.time` | `le` with a duration, or `eq = 0`; the label `blocks = WRITES` is accepted | `max_blocking` |

Ptah refuses every other metric, operator and label by name. A step with
`profile = false` cannot have an `expect` block. `test "plan"` and
`test "script"` cases take neither. A step without `profile` or `expect` is not
measured: with `--profile` it is recorded as preparation.

## Isolation

Without `--db-url`, every case gets a separate ephemeral SQLite database.
Parallel cases and the cases of a run with `--profile` also use isolated databases.
So does a case with a step that has `profile_limits`, or in HCL `profile = true` or
an `expect "profile"` block. The cases beside it keep sharing the database that
`--db-url` names, and neither side sees the tables of the other. In a step,
`self.dev_url` names the database provisioned for that case, including in
cleanup steps. Other native runs with `--db-url` share the explicit
caller-owned database and the caller
must isolate and clean it: the objects the run provisions stay there after it. The explicit target must be disposable because test
steps mutate schema and data. Reusing it is supported for idempotent cases, but
concurrent runners are not serialized and arbitrary SQL is not rolled back.

The compatibility test commands require an empty `--dev-url` and reset it
after the run, including on failure. A failed reset prints a warning.

A case keeps one session for its SQL steps and assertions through cleanup.
This lets `BEGIN`, a write and `ROLLBACK` run in separate steps. On PostgreSQL
and SQLite, a transaction left open after cleanup fails the case and Ptah
rolls it back. Close the transaction before `migrate_to`, `seed` or
`apply_schema`. These steps can run on a different session. PostgreSQL
refuses them while a case transaction is open. On SQLite, `migrate_to`
shares the SQL session so it sees databases you attach in an `exec` step.

A SQL step can run several statements on one connection. The first error
stops the step. Result checks apply to the last statement.

`apply_schema` preserves unrelated objects, including schemas and stored
procedures. It applies supported table comment and collation changes
under the live database's identifier rules and capabilities. Roles and grants are
rejected because their effects can escape the database-local test lifecycle.
On MySQL and MariaDB the step runs its plan on a strict session, as
`schema apply` does, so a change that a row a test stored does not fit fails
the step rather than rewriting the row; see
[A session without a strict SQL mode](../../databases/mysql/#a-session-without-a-strict-sql-mode).

`--schema` counts an object the desired schema leaves unqualified in the schema
the throwaway database creates it in, and `--db-url` names that schema:

| Throwaway database | Schema of an unqualified object |
| --- | --- |
| SQLite, and the ephemeral default | `main` |
| PostgreSQL family | the one schema the URL's `search_path` sets, otherwise `public` |
| SQL Server | `dbo` |
| MySQL and MariaDB | the database the URL names |

So `CREATE TABLE users` with `--db-url 'postgres://localhost/dev?search_path=app'`
is kept by `--schema app`, and `--schema public` keeps nothing and is refused.
The URL sets `search_path` through the `search_path` parameter or through
`options`, as in `options=-c%20search_path%3Dapp`, and the parameter wins when
both are set. A name written without double quotes is folded to lower case, as
the server folds it, so `search_path=App` names `app` and
`search_path=%22App%22` names `App`.

A `search_path` that lists more than one schema, such as `app,public`, is
refused when the selection depends on it: the server creates the object in the
first of those schemas that exists, which is not known before the run. A
`--source-db-url` source is paired the same way, through the schema its own
session reads: the introspection leaves that schema's objects unqualified. The
selection then names the source's schema, and the object lands in the schema
`--db-url` puts unqualified objects in: with a source whose `search_path` is
`app`, `--schema app` keeps `app.users`, and the run creates it as
`public.users` on a `--db-url` that sets no `search_path`.

`schema test` names its desired schema with one selector: `--root-dir`,
`--schema-file` or `--source-db-url`. Naming two is refused before the throwaway
database is provisioned. So is a `--root-dir` that names a file or a database URL,
and the error names the selector to use. `--var` values reach HCL schema files and
the `variable` blocks of a `.test.hcl` document. A supplied value wins over a
`default`, and a block with neither is refused by name.

### What an interrupt leaves

When you interrupt a run, Ptah starts no further case. It runs the cleanup steps of
the current case that can still act on what the case made, for up to 30 seconds in
all.

An `exec`, `assert` or `script` step needs the session of the case. An interrupt
usually ends that session, because the driver closes the connection under a statement
that is still running. Ptah then runs none of these steps: another session has neither
the `search_path`, role and database nor the temporary tables that the case had set,
and `DROP TABLE orders` could reach another table. The error names the steps that did
not run, and you clean up by hand. The other steps run.

Without `--db-url`, and for a case in a database of its own, nothing stays behind: the
run drops the whole database. If that fails, the error names it.

## Profiling

`--profile` measures the steps marked `profile: true` on PostgreSQL, MySQL,
MariaDB and SQL Server. Not every engine measures every metric, and a limit on a
metric the engine does not measure fails the case; see
[the coverage per engine](../../testing/profile-migrations/#engine-coverage). A
PostgreSQL server older than 13 is refused before the first case, and the message
names its version. The PostgreSQL collector is tested on 13, 14, 15, 16, 17, 18
and 19. [Profile a migration](../../testing/profile-migrations/) walks through a
run. These rules decide what a run does and what it reports:

- **Target.** `--db-url` names a server with a profile collector, and the run creates a
  database for each case on it, runs the cases one at a time, and drops each
  database afterward, including after a failure or an interruption. The drop
  ends any other session still connected to the case's database. When it
  fails, for example because a superuser's session is connected, the database
  stays on the server and the report and standard error carry a warning naming
  it; the case keeps its result. A run that ends in an error, such as an
  interruption, carries the warnings of the cases that ran in its error
  message. The database `--db-url` names is never
  instrumented. A run without `--db-url`, a
  URL for an engine without a collector, and a run where no selected case marks a step are refused
  before anything connects. A role with neither `CREATEDB` nor `SUPERUSER` is
  refused before the first case's database is created, and the message names
  the role.
- **Preparation.** Steps that are not marked are preparation and are not
  measured. The report records each one: the SQL digest and the row count of an
  `exec` step, the environment and file checksums of a `seed` step, the
  version a `migrate_to` step reached, and the identity of a `dataset` step
  that [Datasets for tests](../test-datasets/) describes. Before the first marked step, the report
  records each user table's row count and a fingerprint of its rows. A case
  that stops before its first marked step has no fingerprint, and the report
  says the marked step did not run.
- **Fingerprint.** The fingerprint does not depend on the order rows were
  inserted in or on the session's time zone and output formats. It leaves out
  the revision history tables a `migrate_to` step writes, wherever
  `--migrations-schema` puts them, because their rows record when each
  migration was applied; the report lists the tables it left out. Every other
  stored value counts, so a column the server fills from the clock or a random
  generator makes the fingerprint differ between runs. Write those values in
  the preparation steps when the fingerprint has to repeat.
- **Elapsed time.** Each marked step and each statement of a migration file is
  timed on the client.
- **Locks.** A second connection samples `pg_locks` every `--profile-interval`
  while the step runs and once before and after it. A lock seen in a sample is
  reported with a lower bound of how long it was held and, when samples without
  it were taken on both sides, an upper bound. A lock shorter than the interval
  can be missed, so the report never states that a lock was absent. A lock
  still held after the statement that took it ends is flagged, because a
  migration file's transaction holds it until the file commits.
  `--profile-max-blocking` reads the lower bound of a lock of `SHARE` mode or
  stronger on a relation that existed before the step. It counts a lock the
  step waited for as well as one it held, because PostgreSQL queues every later
  conflicting request behind a waiting one, so ordinary writes wait too.
- **Rewrites.** A `table_rewrite` event trigger records each table the server
  rewrites and the reason. The server raises the event from `ALTER TABLE`: a
  column type change, a column added with a volatile default, and a change of
  persistence or access method. Installing it needs a superuser; without one
  the metric is `unavailable`. `--profile-fail-on-rewrite` reads this metric
  only.
- **Storage.** Every table, TOAST relation and index that existed before the
  step and has a new `relfilenode` after it. This covers every rewrite and the
  storage copies that raise no `table_rewrite` event: `CLUSTER`, `VACUUM FULL`,
  `TRUNCATE`, `REINDEX` including `REINDEX CONCURRENTLY`, and `SET TABLESPACE`.
  A TOAST relation and an index are matched by the table they belong to, not
  by its name, so a table renamed away or dropped and created again under the
  same name copies nothing; an index rebuilt under its own name is matched by
  that name within its table. `--profile-fail-on-storage-change` reads this metric, which needs no
  superuser.
- **Sizes.** Heap, index and TOAST bytes of every user table, before and after
  the step. The growth is the stored-size difference, not the peak during the
  step.

PostgreSQL also reports sampled peak database and temporary space. PostgreSQL
18 can report WAL volume for tracked statements when the server preloads
`pg_stat_statements`. See [engine coverage](../../testing/profile-migrations/#engine-coverage)
for the scope of MySQL, MariaDB and SQL Server observations.

Every metric reports one of the states `measured`, `partial`, `unavailable`,
`unsupported`, or `failed`, with a reason when it is not `measured`. A metric
that was not measured is never reported as zero: in the JSON report its counts,
byte totals and lists are absent. A measured metric that found nothing writes
an empty list. `--profile-require` and every
limit turn a metric that is not `measured` into a case failure. A case that
exceeds a limit fails with its whole profile in the report, in every `--format`
format. Without `--profile`, a run and its report are byte for byte the same
whether or not a step is marked.

## Exit contract

| Exit | Meaning |
| --- | --- |
| `0` | Every case passed. |
| `1` | The runner completed and at least one case failed, including a case that exceeded a profiling limit. |
| `2` | Usage, input, connection, interruption, setup, or report failure. |

For examples and CI guidance, see
[Test migrations and schemas](../../testing/migrations-and-schema/). For the
embeddable runner contract, see [Public Go API](../../extend/public-api/).
