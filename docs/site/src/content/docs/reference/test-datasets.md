---
title: Datasets for tests
description: The manifest of a dataset step, the dataset blocks of an Atlas test file, the values they accept, masks, generators, and the limits of a load.
type: reference
audience:
  - "all-users"
readerQuestion: "What does a dataset manifest accept, and what does the loader refuse?"
goal: "Look up the manifest keys, value rules, masks and generators of a dataset step."
sourceOfTruth:
  - "migration/dbtest"
  - "migration/internal/dataset"
generated: false
overlaps: []
disposition: keep
sourceMode: command-specific
---

A `dataset` step of a [database test](../test-cases/) loads rows into the test
database. It accepts a YAML manifest beside its CSV files, or a ZIP snapshot of
both. A `.test.hcl` file
[declares its datasets itself](#datasets-in-an-atlas-test-file). The manifest names each table, the CSV file or the generator that fills
it, the rows to keep, and the masks to apply before a row is written:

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
| `csv` | A CSV file with a header row, relative to the manifest's directory, which the path cannot leave; a UTF-8 byte order mark before the header is skipped |
| `sha256` | Optional digest the file must have |
| `null` | Field text read as `NULL`; default the empty field, quoted `""` included, so set a marker such as `\N` when the two differ |
| `sample` | `rows: N` keeps N rows, `fraction: F` keeps about F of them and `fraction: 1` every one; default every row |
| `masks` | Masks applied to the columns of a file, described below |
| `generate` | `rows` and a generator per column, described below; a table sets one of `csv` and `generate` |

The step loads every table in one transaction, parents before children. After
the last row it checks the deferred constraints, so a deferred constraint
trigger refuses a row before the commit. A step that fails leaves no row
behind, and the report says whether the dataset or a row was refused. The step
counts the rows the server reports as inserted, and says how many it did not, as
when a `BEFORE` trigger returns `NULL`. Without a PostgreSQL `--db-url` the run is
refused before the first case.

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

A failure that comes and goes, such as one a trigger decides by the clock, can still
be named at a row that did not cause it. A failure that happens to repeat at another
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
64 MiB, 1,000,000 rows or 4,096 fields in a line, and a manifest whose tables
read or generate more than 2,000,000 rows together is refused. So is one whose
tables read more than 128 MiB of uncompressed files together. Every file is
checksummed as it is read; a `sha256` pin that does not match is refused.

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
| `sequence` | `start`, then every `step`, all within 64 bits; `prefix` makes text | Integer, text |
| `uniform` | A value between `min` and `max`, both within ±2^53, and for an integer, date or timestamp fewer than 2^53 values apart | Integer, numeric, date, timestamp |
| `normal` | A value around `mean` with deviation `stddev`; one outside 64 bits is refused for an integer column | Integer, numeric |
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
digest, the rows read, dropped, loaded and not stored, the sample rule and the
masks. The record carries no value and no salt.

## Datasets in an Atlas test file

A `*.test.hcl` file declares datasets in top-level blocks. A `dataset` step of a
`test "migrate"` or `test "schema"` case names the one to load:

```hcl
dataset "synthetic" "shop" {
  seed = 7
  table "customers" {
    rows = 50
  }
  table "orders" {
    rows = 2000
    column "amount" {
      value = random::int(1, 500)
    }
    column "note" {
      value = row.amount > 400 ? "large" : null
    }
  }
}

dataset "csv" "fixtures" {
  src     = "fixtures"
  exclude = ["audit_*"]
}

test "migrate" "orders keep their amount" {
  migrate {
    to = "1"
  }
  dataset {
    use = dataset.synthetic.shop
  }
  migrate {
    to = "2"
  }
}
```

The rules above hold for these datasets too: one transaction, the value checks,
the row and file limits, and PostgreSQL only.

A `synthetic` dataset generates `rows` rows for each `table`. Write a `column`
block where the value matters. Every other column gets a value from its
definition in the database:

| Column | Value |
| --- | --- |
| Computed, or with a default | Left to the server |
| A foreign key of one column whose parent table the dataset generates | A value of the parent |
| A primary or unique key of an integer, text or UUID type | A different value in every row |
| Integer, numeric, text, boolean, date, timestamp, UUID or enum | A random value of the type |
| Any other nullable column | `NULL` |

Ptah refuses the load when a `NOT NULL` column has none of these, and names the
column. It does not read `CHECK` constraints, so set a value that meets them. The
server checks the values that an expression writes into a key or a foreign key.

An expression can read `row.index`, which counts from 0, `row.<column>` for
another column of the row that the dataset writes, and `var`. It cannot read a
foreign key column that Ptah fills from the parent. These functions draw random
values from the `seed`, so two runs give the same rows:

| Function | Value |
| --- | --- |
| `random::int(min, max)` | A whole number, both bounds included |
| `random::float(min, max)` | A number below `max` |
| `random::string(length)` | Letters and digits, up to 1,000 |
| `random::time(from, to)` | A date and time in UTC; a `date` column keeps the date |
| `random::uuid()` | A version 4 UUID |
| `random::bool()` | `true` or `false` |
| `random::element(list)` | One element of the list |

A number that an expression writes keeps up to 150 digits. In a column with a scale
it is rounded to that scale as the server rounds it, and a `real` or
`double precision` column gets the nearest number of its type. The load is refused
when the number is outside the range of the type. A value in a CSV file is not
rounded: the step refuses one that the column would change.

A `csv` dataset loads every `*.csv` file under `src`, a path relative to the test
file. As for `file()`, the directory has to lie inside the one that holds the test
file: Ptah refuses an absolute path, a path that leaves through `..`, and a link that
points outside. A missing directory is refused when a case that runs loads it. A file
is named `<table>.csv`, `<schema>.<table>.csv` or
`<database>.<schema>.<table>.csv`, and the database part is not used. `include` and
`exclude` are patterns matched against `<table>` and `<schema>.<table>`. `\N` is
`NULL`. An empty field is `NULL` too, except in a text, enum or JSON column.

A directory can serve several versions of a schema, so Ptah leaves out what the
database does not have: a file without a table, and a column that its table does
not have. The step names both, which also shows a misspelled column. A column that
the table computes is left out without a word. The load is refused when no file has
a table.

`batch` is accepted and changes nothing, because Ptah picks the size of its
statements. Ptah refuses `dataset "rds_snapshot"`, `total`, `sampler` and `masks`
by name. To sample or mask exported rows, use a manifest in a YAML test file.
