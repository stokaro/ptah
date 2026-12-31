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

Both load `*.yaml`, `*.yml` and Atlas-format `*.test.hcl` files from `--dir`,
execute cases in file order, render a report, and return a non-zero status when
any case fails.

## Command flags

| Flag | Migrations test | Schema test | Default |
| --- | --- | --- | --- |
| `--dir` | Yes | Yes | `./tests` |
| `--migrations-dir` | Yes | No | `./migrations` |
| `--migrations-schema` | Schema of the migration tracking table | No | Connection default schema |
| `--root-dir` | Go annotation directory used by `apply_schema` | Desired-schema source: a SQL, YAML, HCL, or DBML file, a Go annotation directory, or a live database URL | `./models` |
| `--schema-file` | No | Repeatable desired-schema file: `.sql`, `.yaml`, `.yml`, `.hcl` or `.dbml` | No default |
| `--source-db-url` | No | Database whose live schema is the desired schema | No default |
| `--plain-http` | No | Allows an unencrypted connection to a trusted local OCI registry | Off |
| `--seed-dir` | Default for seed steps | Default for seed steps | No default |
| `--dir-format` | `auto`, `ptah`, or `atlas` | No | `ptah` |
| `--db-url` | Optional explicit throwaway database | Optional explicit throwaway database | Ephemeral SQLite |
| `--schema` | No | Repeatable desired-schema allow-list; an unqualified object belongs to the schema the URL names, as described under [Isolation](#isolation); database-wide extensions remain regardless of installation placement | All schemas |
| `--var` | Repeatable `name=value` input to `.test.hcl` variables | Repeatable `name=value` value for a `variable` block of an HCL desired-schema file or a `.test.hcl` document | No overrides |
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
| `cleanup` | List of steps that run after the case, in reverse order, whatever its result |
| `skip` | `true` reports the case as skipped and runs none of its steps |
| `parallel` | `true` lets the case run beside other parallel cases, each case of the run in a database of its own |

Each step may have a `name` and sets exactly one action:

| Action | Value | Scope |
| --- | --- | --- |
| `migrate_to` | The version of a migration in the directory, `latest`, or `0` | Migration tests |
| `apply_schema` | `true` | Additively converge the selected desired schema using the live target |
| `seed` | Mapping with required `env`; optional `dir` overrides `--seed-dir` | Both |
| `exec` | SQL string | Both |
| `dataset` | Mapping with required `manifest`, a path relative to the working directory; see [Datasets](#datasets) | Both, on PostgreSQL |
| `assert` | Mapping with `query` and one condition | Both |
| `log` | Message for the report. It reaches no database and cannot fail | Both |
| `external` | Mapping with `program`, a list of arguments; optional `working_dir`, and one of `output` or `match`. Refused without `--allow-config-exec` | Both |

A cleanup step takes the same actions. It uses `--migrations-dir`,
`--root-dir` and `--seed-dir` as a step of the case does. A step that needs one
of them is refused before the first case runs when the directory is missing.

An assertion sets exactly one condition:

| Condition | Passes when |
| --- | --- |
| `row_count` | The query returns this non-negative number of rows |
| `scalar` | The first column of the first row equals this text |
| `match` | This unanchored regular expression matches the first value, or the whole result when `result_layout` is set |
| `true` | The query returns one value that is true. `message` is added to the failure |
| `result_set` | The whole result equals this text, in the layout `result_layout` names: `csv`, the default, or `table` |
| `error_contains` | The query fails with an error that contains this text |
| `error_matches` | The query fails with an error this unanchored regular expression matches |
| `expect_any_error` | The query fails |

Unknown fields, unnamed cases, empty step lists, and steps with zero or multiple
actions are errors.

A step may also set `profile: true`, which marks the change `--profile`
measures. Without `--profile` the marker changes nothing. A `log` step and a
cleanup step cannot carry it. Every seed step must either set `dir`
or receive a run-level `--seed-dir`.

## HCL model

A `*.test.hcl` file holds `test` blocks, each with a kind and a name. `ptah
migrations test` runs `test "migrate"` cases and `ptah schema test` runs `test
"schema"` cases:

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

| Step block | Attributes | Behavior |
| --- | --- | --- |
| `exec` | `sql`; optional `output` or `match`, and `format` | Runs the statements and compares the result of the last one |
| `catch` | `sql`; optional `error`, a regular expression | Expects the statement to fail |
| `assert` | `sql`; optional `error_message` | Expects one true value |
| `log` | `message` | Writes the message to the report |
| `cleanup` | `sql` | Runs after the case, in reverse order |
| `external` | `program`; optional `working_dir`, `output` or `match` | Runs a program. Refused without `--allow-config-exec` |
| `migrate` | `to` | Migrates to that version, in `test "migrate"` cases |

A `test` block also takes `for_each`, `skip` and `parallel`. `for_each` runs the
case once per element, with `each.key` and `each.value`. A `variable` block takes
its value from `--var` or from its `default`, and `file("payload.sql")` reads a
file from the directory of the test.

## Isolation

Without `--db-url`, every case gets a separate ephemeral SQLite database.
Parallel cases and profiling runs also use isolated databases. In a step,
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

## Datasets

A `dataset` step loads rows from local files into the test database. Its
manifest names each table, the CSV file or the generator that fills it, the
rows to keep, and the masks to apply before a row is written:

```yaml
# datasets/shop.yaml
seed: 7
tables:
  - table: customers
    csv: customers.csv
    sample: {rows: 50}
    masks:
      - {columns: [email], method: HASH, salt_env: SHOP_MASK_SALT}
      - {columns: [name], method: REDACT}
      - {columns: [phone], method: PARTIAL, keep_right: 2}
  - table: orders
    csv: orders.csv
  - table: events
    generate:
      rows: 300
      columns:
        - {column: order_id, reference: {distribution: zipf, s: 1.2}}
        - {column: kind, choice: {values: [view, buy], weights: [4, 1]}}
```

| Key | Meaning |
| --- | --- |
| `seed` | Integer that keys row selection and generation; default `0` |
| `limits.max_rows` | Lowers the row ceiling of every table in this manifest; `0` keeps the fixed ceiling |
| `limits.max_file_bytes` | Lowers the size ceiling of every file in this manifest; `0` keeps the fixed ceiling |
| `table` | Table name, schema-qualified or found through the session's `search_path` |
| `csv` | A CSV file with a header row, relative to the manifest's directory; a path that leaves the directory is refused, and a UTF-8 byte order mark before the header is skipped |
| `sha256` | Optional digest the file must have |
| `null` | Field text read as `NULL`; default the empty field, which also reads a quoted empty field `""` as `NULL`, so set a marker such as `\N` when the two differ |
| `sample` | `rows: N` keeps N rows, `fraction: F` keeps about F of them and `fraction: 1` every one; default every row |
| `masks` | Masks applied to the columns of a file, described below |
| `generate` | `rows` and a generator per column, described below; a table sets one of `csv` and `generate` |

The step loads every table in one transaction, parents before children. After
the last row it checks the deferred constraints, so a deferred constraint
trigger refuses a row before the commit. A step that fails leaves no row
behind, and the report says whether the dataset was refused or the server
refused a row. The step needs a PostgreSQL `--db-url`: the loader reads keys
and types from the catalog. Without `--db-url`, or with another engine, the run
is refused before the first case.

A value the server refuses is reported by its SQLSTATE, the table, column,
constraint and type the server names, and its line or generated row. The
server's own message is left out, because it quotes the value.

A table's rows are written in statements of up to 1,000 rows under one
savepoint. When a statement fails on a value, the step rolls the table back to
the savepoint, writes the statements before it again, and retries the failed
statement on its first rows, then on fewer, each try in a savepoint it rolls
back. A try counts only when it fails the same way: the same SQLSTATE, and the
same table, column, constraint and type where the server names them. A
statement with a value its type cannot read and a value a `CHECK` refuses fails
on the unreadable value wherever the two stand, so the step names that line.

Then the step runs the prefix it found once more and names its last row. If
that run fails another way, the step searches that prefix for the row of the
new failure and reports it with its own SQLSTATE. It searches at most three
times: once for the statement's failure and once for each other failure a
confirming run meets. Two rows that fail only together are reported at the
later one.

The second run makes a failure that comes and goes, such as one a trigger
decides by a sequence or the clock, less likely to be named at a row that did
not cause it, but it can still be. A failure that happens to repeat at another
row is reported there, and a failure whose SQLSTATE changes from run to run can
be named at a later row than the one that raised it. When the failure does not
repeat, or a third search ends without a row, the report names the lines of the
prefix searched last as a row between them: the statement's lines after the
first search, and a shorter range, such as lines 2 and 980, after a later one. A
failure no value causes, such as a lock timeout, a cancellation or a missing
privilege, is reported at the lines of the statement that met it, with no retry.

The retries run only after a failure, and they roll back nothing outside the
transaction: a trigger that draws `nextval` or writes through `dblink` does so
again for every row written again.

The transaction reads values under fixed settings, so a file reads the same on
every server: `TimeZone` is `UTC`, `DateStyle` is `ISO, MDY`, `IntervalStyle`
is `postgres` and `lc_monetary` is `C`. A `timestamptz` written without an
offset names that time in UTC, and one written with an offset names the instant
it states. `01/02/2024` is the second of January.

**Values.** A value is parsed as the column's type without its length,
precision or scale, and the column applies them as an insert does, so a value
too long for `char(n)`, `varchar(n)` or `bit(n)`, or for an array or a domain
of one, fails rather than being cut. A value the type cannot read, such as
`2.5e1 seconds` for an `interval`, fails with the server's SQLSTATE at its line
before any check below reads it.

Before the first row is written, the server checks every column that has a
length, precision or scale, and the step refuses a value the column would store
differently: rounded to a `numeric` scale or a time precision, padded to a
`bit(n)` length, or with trailing spaces cut from a `varchar(n)`. A `char(n)`
value shorter than its column is padded and loads, because the type ignores
trailing spaces. Generated numbers are written at the column's scale.

Some types change a value whatever their modifier. The step refuses these
values too, element by element in an array:

| Type | Value refused |
| --- | --- |
| `money` | A nonzero digit past the second decimal |
| `real`, `double precision` | A number the stored value does not give back at the same number of significant digits, such as `1.00000001` in `real` |
| `timestamp`, `timestamptz`, `time`, `timetz` | A nonzero digit past the sixth decimal of a second |
| `interval` | A fraction that is not a whole number of microseconds, such as `0.123456789 days`, or of months for a year, decade, century or millennium, such as `1.01 years` |
| `timestamp`, `time` | A time zone, which the type drops |
| `date` | A time of day, which the type drops; past the year 294276, any form other than `YYYY-MM-DD` |
| `date`, `timestamp`, `timestamptz`, `time`, `timetz` | `now`, `today`, `tomorrow` or `yesterday`, which the clock decides |
| `name` | More than 63 bytes |
| `"char"` | More than one byte |

A refusal names the line, the column and the reason. A float value loads when
the stored number, written with as many significant digits as the value has,
gives the value back, so `0.10000000000000001` loads into `double precision`
and `0.100000001` into `real`. An interval fraction loads when it comes to a
whole number of microseconds, so `0.12345678 days` loads, and a fraction with no
unit after it counts as seconds. A date past the year 294276, where `timestamp`
ends, cannot have its time of day read, so only its plain form loads there.

Ptah refuses a CSV file with an empty record line, a CRLF inside a quoted
field, or a trailing carriage return without a line feed. The error names
the line. A CRLF between records is valid.

With these checks, a value of a built-in scalar type is written as the file
holds it, or the step is refused. Some values are not checked and load as the
type reads them: geometric types, ranges and composite types; a `jsonb` object
that repeats a key, which keeps the last; and `tsvector`, which sorts and merges
its lexemes.

A computed column takes no value from a file or a generator: leave it out and
the server fills it. An identity column `GENERATED ALWAYS` that a file or a
generator writes is written with `OVERRIDING SYSTEM VALUE`, as `pg_dump` writes
it. An empty value in a `NOT NULL` column with a default, an identity column
among them, is refused before the first row is written: the insert would write
`NULL`, not the default. Leave the column out of the file so the server writes
its default, or numbers the rows of an identity column or a sequence default,
or fill it. The column counts as `NOT NULL` when it is, or when its domain or
any domain below that one is, and its default is its own or its domain's. A default that is `NULL`, such
as a column's `DEFAULT NULL` over a domain with a default, is no default: leaving
the column out would fail too, so the server refuses the empty value at its
line.

**Sequences.** After the last row and the deferred constraints, each sequence
that numbers a loaded integer column moves past the largest value loaded, so an
insert that takes the default does not collide with a loaded row. The step
reads the sequences from the catalog's dependencies: the one a `serial` or an
identity column owns, and any sequence the column's default draws from,
including a default the column takes from its domain. A sequence two columns
share moves past the largest value of both, and a sequence already past that
value stays where it is. A default that records no dependency is not read: one
that names its sequence as text, such as `nextval('s'::text)`, or reaches it
through a function, leaves that sequence where it is, so move it after the load
with `setval`. A sequence does not roll back, so a load that fails as it
commits can leave one moved.

A value past the end of such a sequence, such as `3000000000` in a `bigint`
column numbered by an `integer` sequence, is refused before the first row is
written. The refusal names the sequence and its type.

**Bounded input.** A manifest is refused above 1 MiB. A file is refused above
64 MiB or 1,000,000 rows, and a manifest whose tables read or generate more
than 2,000,000 rows together is refused. Every file is checksummed as it is
read; a `sha256` pin that does not match is refused.

Before the first case the run reads every manifest and file a `dataset` step
names, checks them, keeps their digests and lets the rows go. Each step reads
its manifest and files again, refuses one that is gone or whose digest differs
from the one checked before it writes a row, and holds the rows only while it plans and
loads them. A run therefore holds the rows of one dataset at a time, however
many manifests it names, and reading a dataset again costs each step one to
two seconds for 2,000,000 rows. The peak depends on the shape. Loading 2,000,000
rows from two 57.1 MiB files, each with a `UNIQUE` email masked with `HASH` and
a note masked with `REPLACE`, peaked at 929 MiB of resident memory. Two 62.9
MiB files with only a note, masked with `REPLACE` in one and `HASH` in the
other, peaked at 876 MiB, and at 873 MiB for three such manifests in one run.

**Selection.** Each row gets a rank from the seed, the table name and the row's
key: the primary key, otherwise a unique key whose columns are `NOT NULL`,
otherwise the whole row. `rows: N` keeps the N lowest ranks, and `fraction: F`
keeps each row whose rank falls in the lowest share F. The same file, seed and
manifest select the same rows whatever order the file holds them in, and rows
are written in key order.

Keys are compared as the server compares them, by type and by the collation
the unique index uses for each column: `1` and `01` in an integer key are one
key, so two rows holding them in a unique key are refused, and a child that
writes `01` keeps its parent `1`. A row whose
foreign key names a parent row the dataset does not load is dropped, so
sampling a parent table also drops the children of the rows it left out; the
report counts them. A foreign key to a table outside the manifest is left to
the server, and a mask on its columns is refused, because a masked value names
no row the table holds.

**Masks.** A mask rewrites the values of the columns it names, in memory,
before the insert. A `NULL` is not masked.

| Method | Value written |
| --- | --- |
| `REDACT` | `token`, default `***` |
| `PARTIAL` | `token` followed by the last `keep_right` characters; a value no longer than `keep_right` is redacted whole |
| `HASH` | Hex HMAC-SHA256 of the value, keyed by the environment variable `salt_env` names |
| `REPLACE` | The value with every match of the regular expression `match` replaced by `with` |

A `HASH` mask needs `salt_env`, and the variable must hold at least 16 bytes,
at least 3 different byte values, and no byte value in more than three quarters
of it. The rules refuse a constant or near-constant salt and pass a random one:
a salt of 16 random decimal digits fails them with probability 7.07e-10. A salt
written into the manifest is refused, because every copy of the manifest would
carry it.

A variable the system or a CI service sets is refused too, and the refusal
says which reason applies. A job token, such as `CI_JOB_TOKEN`,
`CI_REGISTRY_PASSWORD` or `GITHUB_TOKEN`, is secret but changes with every job
or run, so the digests would change with it. A variable the system sets, such
as `PATH`, `HOME` or a name that starts with `LC_`, is known to anyone who
knows the host. Any other variable a CI service sets is known to anyone who
can read the build log: for GitHub Actions, names that start with `GITHUB_`,
`RUNNER_` or `ACTIONS_`; for GitLab, names that start with `GITLAB_` and the
`CI_` variables GitLab predefines, such as `CI_COMMIT_SHA`; and for Buildkite,
names that start with `BUILDKITE_`. A variable of your own, such as
`CI_MASK_SALT`, is accepted.

Masks apply to `text`, `varchar` and `char` columns only; a `char` value is
masked without its trailing spaces, which the type ignores. A column in a
primary key, a unique key or a foreign key takes only `HASH`, which gives two
values two digests; its type must hold 64 characters, and its collation and the
collation of every unique index on it must be deterministic, because a
nondeterministic one holds strings equal that differ in bytes and would mask
them apart. A foreign key between two files of the
dataset must be masked alike on both sides, with the same salt, so a child
still names its parent. A table masked with a unique index that has a predicate
or an expression is refused, because the loader cannot check the masked rows
against it.

**Generators.** A generated table writes `rows` rows. Each column the table
fills names one generator, and may add `null_rate`, the share of `NULL` values,
on a nullable column. A column left out takes its default.

| Generator | Writes | Column types |
| --- | --- | --- |
| `sequence` | `start`, then every `step`; `prefix` makes text | Integer, text |
| `uniform` | A value between `min` and `max`, both within ±2^53, and for an integer, date or timestamp fewer than 2^53 values apart | Integer, numeric, date, timestamp |
| `normal` | A value around `mean` with deviation `stddev` | Integer, numeric |
| `choice` | One of `values`, by `weights` when set | Integer, numeric, text, boolean, date, timestamp, UUID |
| `text` | Random letters, `length` characters | Text |
| `uuid` | A random version 4 UUID | UUID |
| `reference` | A value the parent table holds, `uniform` or `zipf` with skew `s`; `zipf` ranks the parent values by value, or by the bytes of their text for a type with a collation, whatever the server's locale | The column of a single-column foreign key |

For a PostgreSQL `real` column, `uniform` and `normal` round each draw to
single precision and write a decimal that reads back as that value. A file
value that the column would round to a different number is refused.

Generated values come from the seed and the table and column names, so a
manifest generates the same rows on every run. A key needs a `sequence` or
`uuid` column, or an identity column left to the server. A foreign key column
takes `reference`, which reads the parent's loaded values, so a parent written
by the same step comes first. A drawn value is checked against the child column
like a value from a file: a parent value the child would store as another
parent's, such as `1.2345` drawn into a `numeric(10,2)` column, is refused at
the generated row that drew it. A table read from a file cannot reference a
generated parent, a table cannot reference itself, and a cycle of foreign keys
is refused.

Every refusal comes before the first row is written, except a refused drawn
value, which is known only once its parent is written; the transaction rolls
back either way. No message quotes a value from a file. A profiled run records the step in its preparation: the
manifest's SHA-256 digest, the seed, and for each table the source, the file
digest, the rows read, dropped and loaded, the sample rule and the masks. The
record carries no value and no salt.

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
  that [Datasets](#datasets) describes. Before the first marked step, the report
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
