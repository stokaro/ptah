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

Both load `*.yaml` and `*.yml` files from `--dir`, execute cases in file order,
render a report, and return a non-zero status when any case fails.

## Command flags

| Flag | Migrations test | Schema test | Default |
| --- | --- | --- | --- |
| `--dir` | Yes | Yes | `./tests` |
| `--migrations-dir` | Yes | No | `./migrations` |
| `--root-dir` | Go annotation directory used by `apply_schema` | Desired-schema source: a SQL, YAML, HCL, or DBML file, a Go annotation directory, or a live database URL | `./models` |
| `--seed-dir` | Default for seed steps | Default for seed steps | No default |
| `--dir-format` | `auto`, `ptah`, or `atlas` | No | `ptah` |
| `--db-url` | Optional explicit throwaway database | Optional explicit throwaway database | Ephemeral SQLite |
| `--schema` | No | Repeatable desired-schema allow-list; an unqualified object belongs to the schema the URL names, as described under [Isolation](#isolation); database-wide extensions remain regardless of installation placement | All schemas |
| `--var` | No | Repeatable `name=value` value for a `variable` block of an HCL desired-schema file or a `.test.hcl` document | No overrides |
| `--run` | Go regular expression matched against case names | Go regular expression matched against case names | All cases |
| `--report` | `text`, `json`, or `html` | `text`, `json`, or `html` | `text` |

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
| `--profile-require` | Repeatable `locks`, `rewrites`, `storage`, `sizes` or `all`: fail a case whose profiled step could not fully measure the metric | Nothing required |

The profiling flags read no environment variable. A `--profile-*` flag without
`--profile` is refused. `ptah-compat migrate test` and `schema test` refuse
`--profile` and every `--profile-*` flag and name the native command that
takes it.

## YAML model

Each file contains `cases`, each case contains `name` and `steps`, and each step
sets exactly one action:

| Action | Value | Scope |
| --- | --- | --- |
| `migrate_to` | Non-negative integer version, `latest`, or `0` | Migration tests |
| `apply_schema` | `true` | Additively converge the selected desired schema using the live target |
| `seed` | Mapping with required `env`; optional `dir` overrides `--seed-dir` | Both |
| `exec` | SQL string | Both |
| `assert` | Mapping with `query` and one condition | Both |

Assertion conditions are `row_count` (a non-negative integer), `scalar`, and
`error_contains`. Unknown fields, unnamed cases, empty step lists, and steps
with zero or multiple actions are errors.

A step may also set `profile: true`, which marks the change `--profile`
measures. Without `--profile` the marker changes nothing. A `log` step and a
cleanup step cannot carry it. Every seed step must either set `dir`
or receive a run-level `--seed-dir`.

## Isolation

Without `--db-url`, every case gets a separate ephemeral SQLite database. With
`--db-url`, all cases share the explicit caller-owned database and the caller
must isolate and clean it: the objects the run provisions stay there after it. The explicit target must be disposable because test
steps mutate schema and data. Reusing it is supported for idempotent cases, but
concurrent runners are not serialized and arbitrary SQL is not rolled back.

`apply_schema` preserves unrelated objects, uses live dialect capabilities and
identifier semantics, and can repair supported drift. Roles and grants are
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

`schema test` names its desired schema with one selector: `--root-dir` for a
directory of Go annotations, `--schema-file` for a `.sql`, `.yaml`, `.yml`,
`.hcl`, or `.dbml` file, and `--source-db-url` for a database whose live schema
is introspected. Naming two is refused before the throwaway database is
provisioned. `--root-dir` also accepts a file or a database URL, which is what
it did before the other two selectors existed; such a run reports on standard
error which selector names that source exactly. HCL files also accept repeatable
`--var name=value` values. The same values reach a `.test.hcl` document's own
`variable` blocks: a supplied value wins over a `default` and satisfies a block
that has none, and a block with neither is refused by name.

## Profiling

`--profile` measures the steps marked `profile: true` on PostgreSQL 13 and
later; a server older than 13 is refused before the first case, and the message
names its version. The profiler is tested on PostgreSQL 13, 14, 15, 16, 17, 18
and 19. [Profile a migration](../../testing/profile-migrations/) walks through a
run. These rules decide what a run does and what it reports:

- **Target.** `--db-url` names a PostgreSQL server, and the run creates a
  database for each case on it, runs the cases one at a time, and drops each
  database afterward, including after a failure or an interruption. The drop
  ends any other session still connected to the case's database. When it
  fails, for example because a superuser's session is connected, the database
  stays on the server and the report and standard error carry a warning naming
  it; the case keeps its result. A run that ends in an error, such as an
  interruption, carries the warnings of the cases that ran in its error
  message. The database `--db-url` names is never
  instrumented. A run without `--db-url`, a
  non-PostgreSQL URL, and a run where no selected case marks a step are refused
  before anything connects. A role with neither `CREATEDB` nor `SUPERUSER` is
  refused before the first case's database is created, and the message names
  the role.
- **Preparation.** Steps that are not marked are preparation and are not
  measured. The report records each one: the SQL digest and the row count of an
  `exec` step, the environment and file checksums of a `seed` step, and the
  version a `migrate_to` step reached. Before the first marked step, the report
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

Every metric reports one of the states `measured`, `partial`, `unavailable`,
`unsupported`, or `failed`, with a reason when it is not `measured`. A metric
that was not measured is never reported as zero: in the JSON report its counts,
byte totals and lists are absent. A measured metric that found nothing writes
an empty list. `--profile-require` and every
limit turn a metric that is not `measured` into a case failure. A case that
exceeds a limit fails with its whole profile in the report, in every `--report`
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
