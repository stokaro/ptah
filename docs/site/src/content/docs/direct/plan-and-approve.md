---
title: Plan and approve changes
description: Save a schema change as a plan file, sign it with an SSH key, and refuse an apply whose plan carries no matching approval.
type: how-to
audience:
  - "database-engineer"
  - "ci-operator"
readerQuestion: "How do I save a schema change as a plan file, sign it with an SSH key, and refuse an apply whose plan carries no matching approval?"
goal: "Apply only the reviewed and signed schema plan."
sourceOfTruth:
  - "internal/cli/schema"
  - "migration/schemadiff"
  - "migration/planner"
generated: false
overlaps: []
disposition: keep
sourceMode: source-neutral
owns:
  - cli-ptah-schema-approve
  - cli-ptah-schema-plan
  - cli-ptah-schema-verify-approval
---

`ptah schema apply` computes the SQL and runs it in one command, so the person
who reviews the change is the person who runs it. Four commands split that in
two. `ptah schema plan` writes the SQL to a plan file, `ptah schema approve`
signs that file with an SSH key, `ptah schema verify-approval` checks the
signature against a list of approvers, and `ptah schema apply --require-approval`
refuses a plan file that carries no signature from that list.

The signature covers the plan file byte for byte, so an edited plan stops
verifying. The SQL that runs is the SQL that was signed.

## Before you start

- A `ptah` binary ([Install Ptah](../../start/install/)).
- `ssh-keygen` on your `PATH`. Ptah runs it for both signing and verification
  and never reads a private key itself.
- A database to change and a desired schema as local files. The examples use
  SQLite and two SQL files, so they run without a database server.

## Starting state

The database starts with a `users` table that has two columns. `schema.sql`,
the desired schema, adds a third:

```bash
cat > baseline.sql <<'SQL'
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    email TEXT NOT NULL
);
SQL

cat > schema.sql <<'SQL'
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    email TEXT NOT NULL,
    created_at TIMESTAMP
);
SQL

ptah schema apply --db-url "sqlite://$PWD/app.db" --schema-file baseline.sql --auto-approve
```

Expected output includes:

```text
Planned schema changes:
CREATE TABLE "users" (
  "id" INTEGER PRIMARY KEY,
  "email" TEXT NOT NULL
);
Auto-approval enabled; applying schema changes.
Schema apply completed successfully.
```

## Plan from a file or published artifact

To review changes without connecting to the target, build the starting
schema on an empty dev database for the same dialect.

```bash
ptah schema plan --from baseline.sql --dev-url "sqlite://dev?mode=memory" \
  --schema-file schema.sql --output reviewed.plan.json
```

`--from` also accepts an `oci://` schema artifact. Supply either `--from`
or `--db-url`. Ptah reads the catalog after building the starting schema.
The target must match that fingerprint at apply time. Use a disposable
database for `--dev-url`. Ptah checks that it is empty and restores it
after planning.

A program can supply the desired schema with `--schema-cmd` and
`--schema-format`. Running a configured `external_schema` needs
[`--allow-config-exec`](../../reference/configuration/#external-desired-schema).

## Save the plan

`ptah schema plan --save` compares the desired schema with the database and
writes the ordered statements to a file instead of running them:

```bash
ptah schema plan \
  --db-url "sqlite://$PWD/app.db" \
  --schema-file schema.sql \
  --save --name add_created_at
```

Expected output includes:

```text
Planned schema changes:
ALTER TABLE "users" ADD COLUMN "created_at" TIMESTAMP;
Plan saved to file://add_created_at.plan.json
```

`--save` writes `<name>.plan.json` in the working directory. `--output <path>`
names the file instead and saves it without `--save`, and the directory it
names has to exist already. `--dry-run` prints the same document to stdout and
writes nothing.

A saved plan contains one JSON object. Ptah accepts a leading UTF-8 byte order
mark. Use the exact field names at every level. Duplicate names, different
capitalization and trailing content cause an error before execution.

The file is what a reviewer reads:

```json
{
  "format_version": 1,
  "name": "add_created_at",
  "dialect": "sqlite",
  "from_fingerprint": "sha256:2259264fba37b68659268236f28164880e7618466b0ba779af09e68ce7f9a390",
  "to_fingerprint": "sha256:33a61bf8700833003ab4c1cfe185a96283ae5f009acc6830b47e303baeb9af58",
  "scope": {
    "kind": "schema",
    "name": "main"
  },
  "destructive": false,
  "statements": [
    {
      "sql": "ALTER TABLE \"users\" ADD COLUMN \"created_at\" TIMESTAMP",
      "severity": "safe",
      "reason": "nothing Ptah reads in the statement removes data or tightens a constraint"
    }
  ]
}
```

The plan and the confirmation prompt rate a removed uniqueness guarantee as
destructive. On MySQL and MariaDB the SQL can say `DROP INDEX` for both a
unique key and an ordinary index. The plan uses the key from the comparison.

A statement that a feature owner's operation renders is marked `owned` and
records the owner's verdict when it is higher than what the SQL text says,
because the text of such a statement says little about its effect. The text of
each of these ClickHouse statements reads as safe:

- A sorting key that loses an expression on an engine that merges rows by it,
  such as `ReplacingMergeTree`, is saved as destructive.
- A column TTL that the plan sets or changes is saved as destructive, and so is
  a table TTL unless its rules only move or recompress rows: the statement
  deletes, aggregates or resets the data already past its time.
- A removed TTL, a codec change and a skipping-index addition are saved as a
  warning.

When the owner assesses what the statement does to access, the statement also
carries `access` -- `widens`, `narrows`, `unchanged` or `unknown` -- and
`access_reason`. A widening or unknown access effect makes the statement
destructive. Each owner operation is planned on its own, so its verdict reaches
the statements it rendered and no others.

A statement Ptah can describe also records `effects`: the value of each
property it reports before and after the statement, such as a view's
`security_invoker`. See [Statement effects](../../reference/statement-effects/).

A target served by an [executable provider](../../extend/executable-providers/)
can plan native operations that have no SQL. The file then records such a
statement with a `native` object in place of `sql`: the operation kind, its
subject, and the provider's own encoding of the operation. The plan binds the
provider release, and `ptah schema apply --plan` runs the operation only
through that release of the provider.

A provider can also declare sensitive inputs for a SQL or native operation.
The statement's `inputs` array records each input's `source` (`environment`)
and variable `name`. Review these names with the operation: the plan signature
covers both, and apply refuses a provider that requests different inputs.
Values are read from the applying process's environment immediately before
dispatch. They are absent from plans, previews, and provider process
environments. A missing variable refuses the batch; an explicitly empty
variable supplies an empty value. A dry run validates references without
reading values. Editing or projecting such a plan to Atlas HCL is refused
because it would discard its input approvals.

A JSON plan can also carry `annotations`: ordered notes with `text` and a
zero-based `before` position in the statement list. A position equal to the
statement count places a note after the last operation. Notes alone can be
saved and previewed without creating executable statements. Apply preserves
them in its report and runs only the statements. Notes do not affect schema
fingerprints, but changing them changes the saved document's digest and its
approval. The Atlas `.plan.hcl` format refuses positioned notes because it
cannot preserve this distinction.

A JSON plan also records `omissions`: each declaration its statements leave out
because the database has no clause for it. Each entry names the `dialect`, a
stable `reason` token to branch on, and the owning object's `kind` and `name`;
`property`, `detail`, `remedy` and `commented` appear only when they apply.
`ptah schema approve` prints them on
standard error as it signs, and `ptah schema apply --plan` prints them again,
so the approver and the run that applies the file read what the database will
not carry. A plan that leaves nothing out has no such field. An older `ptah`
binary refuses a plan that carries `omissions`, because it rejects fields it
does not know.

The Atlas `.plan.hcl` format has no field for them. `ptah-compat schema apply
--plan` compares the database with `--to` for such a plan, and prints the same
warnings from that comparison.

An `--edit` that leaves the statements as they were, comments and whitespace
aside, keeps every recorded verdict and effect. After any other edit, a
statement whose text the plan recorded keeps the strongest verdict recorded for
that text, so a copy of a destructive statement is destructive too. When the
plan has an `owned` statement, every `owned` statement and every statement the
edit introduced becomes destructive with an unknown access effect: SQL text
cannot say what they do, and an owner judged each statement beside the others,
which the edit changed. A known widening stays a widening, and the reason each
statement had stays beside the new one. Plan again to get fresh verdicts. The
Atlas `.plan.hcl` format stores only the SQL, so a plan read back from it
carries the text's verdict alone.

Owner transaction requirements are stored in each JSON statement's
`transactions` array. Apply and dev rehearsal reject a mode that contradicts a
recorded requirement before executing the plan. A changed statement sequence
needs a fresh owner assessment when the plan carries these requirements. Atlas
HCL output refuses such a plan because it cannot preserve the requirements.

`from_fingerprint` describes the schemas the database URL covers. A URL that
names no schema covers every schema in the database; one pinned with
`search_path` covers that schema alone. When the desired schema names a schema
outside a pinned URL, the plan also records `schemas_beyond_url`, and applying
the plan reads those schemas as well. A change in any schema the plan writes
then makes the plan stale.

On a PostgreSQL-family URL that pins no `search_path`, the plan places every
name the desired schema writes without a schema in one schema, and records it
as `placed_schema`. Applying the plan places the names there again, so its
rehearsal and the check after it compare with the names the plan was computed
with, whatever dev database the apply names; see
[PostgreSQL](../../databases/postgresql/).

`ptah schema plan --include orders` selects the same objects as
`ptah schema apply --include orders`. A selection that matches nothing on
either side fails. The JSON plan records `include`. Applying it checks
that selection, so changes to other tables do not make the plan stale.
The plan also records the schemas that selected objects need in
`support_schemas`. If a plan creates `app.orders` in an empty `app` schema,
dropping `app` makes the plan stale. A plan that drops the last selected
table can verify an empty result.
Omit `--include` and the environment's `include` when applying a saved plan.

`--schemas`, or `schemas` in `ptah.yaml`, names the schemas to plan for, as it
does for `ptah schema apply`, and takes precedence over the URL. `--schemas`
outranks the file. The plan records the selection as `schemas`, and
`from_fingerprint` then describes those schemas alone. Applying the plan reads
the same schemas, so a change in another schema does not make the plan stale,
and `ptah schema apply --plan` refuses a `--schemas` of its own. Without a
selection, a URL that pins no `search_path` reads every schema, and the plan
drops the tables of each schema the desired schema declares nothing in. The
command then prints the warning `ptah schema apply` prints, once for each such
schema:

```text
warning: the desired schema declares nothing in schema "crm", so its 2 tables are planned for removal; to keep them, pin search_path in the URL or pass --schemas
```

On MySQL and MariaDB, a URL that names no database is the whole server, as it
is for `schema apply`. `from_fingerprint` then describes every user database
the URL's account can see, or the databases `--schemas` names, and `schema
apply --plan` applies the plan through the same URL. Through a URL naming one
of those databases the plan is stale,
and so is a plan for one database applied to the whole server. A `--dev-url`
naming a database beside a whole server is refused, as `schema apply` refuses
it.

`from_fingerprint` describes structure, not rows, with one exception where the
database reports row statistics, as PostgreSQL does: it records whether each
table holds any rows, which decides whether an index is built concurrently.
Writing rows to a table that already holds some keeps the plan valid; the first
row in an empty table makes it stale.

`ptah schema plan` reads the target before comparison and checks it again
before saving. It also checks the declared row values it compared. If either
fingerprint changed, the command refuses to save a stale plan. Run it again
and review the new statements.

When the desired schema declares reference rows and the plan reads a table that
holds them, the plan also records `managed_rows` -- each table, its key columns
and the managed columns it read -- and `rows_fingerprint`, a digest of the rows
those columns held. Applying the plan reads the same columns again, so a
declared row that changed after the plan was computed makes the plan stale too,
and a column the declaration does not manage does not. The row values
themselves are not written into the plan file. A plan that declares no rows
carries neither field, and the Atlas `.plan.hcl` format, which has no place for
them, refuses a plan that does.

For PostgreSQL `timestamptz` values, Ptah uses UTC for both the row key
and the stored value in the digest. A different local time zone on the
machine applying the plan leaves the fingerprint unchanged.

A plan with a type change that rounds or cuts stored values records `roundings`, each
column with the type the database held and the type the plan converts it to.
Applying the plan reads those columns again and refuses while a row holds a value
the change would round; see
[A change that rounds stored values](#a-change-that-rounds-stored-values). That read
runs before the confirmation prompt and on `--dry-run`. Reading the file refuses a
record whose types are not type names, whose conversion changes no value, or whose
table, column and declared type disagree with the parsed `ALTER TABLE`. A plan saved
with `--allow-value-rounding` records `"value_rounding_allowed": true` in place of the
records, and only that field lets the plan convert the values unread.

Case and whitespace in type keywords do not matter; precision, scale, signedness
and time-zone arguments must agree. A mismatch names both types and refuses before
the scan. Generate and review a new plan to correct it.
Generation records the type as the rendered `ALTER` spells it, including an alias
such as `INT` whose width depends on the database session.

The `.plan.hcl` format has no field for these records. Applying such a file reads
the changes from the desired schema that `--to` names and checks them against the
plan's SQL before allowing the saved statements to run. It also reads the plan's
own statements, as the next section describes, including in a plan another tool
wrote, so a plan whose statements narrow a column and widen it back is read as it
narrows the column, though `--to` shows no change.

`from_fingerprint` also covers the role memberships the plan depends on, and no
others. A membership counts when it connects to one of these roles, directly or
through a chain of groups:

- a role the read names: a privilege holder or grantor, object owner, routine
  definer, policy target, or another role a referenced-scope read ties to the
  inspected schema;
- the role the connection runs as;
- a role a statement in the plan names, such as the role it grants to or
  creates. A table with the same name as a role counts too.

The fingerprint follows what a relevant role holds and who holds it. A new
member of a role the plan grants to, or a new group of the applying role, makes
the plan stale. Another member of a group the applying role already belongs to
does not. A credential rotation outside those paths leaves the plan valid.
For example, on SQL Server, a plan that grants access to `readers` stays
valid when a new user joins an unrelated role. Adding the user to `readers`
or a role that belongs to it makes the plan stale. YDB compares every
membership, so its plans cover the whole graph.

MySQL and MariaDB list every role on the server, but a plan covers only roles
it names or reaches through privileges, ownership, or memberships. Creating an
unrelated role leaves it valid. PostgreSQL 16 and later capture each
membership's `INHERIT` and `SET` options; changing a relevant option makes the
plan stale. An `ADMIN`-only edge with both options false leaves an unrelated
plan valid.

A plan that drops a PostgreSQL view or routine and creates it again also writes
back what the database held on it. For such a plan `from_fingerprint` covers what
is on the objects the plan drops: the column defaults and comments of a view, the
indexes, triggers, rules and statistics on it, the grants an `--exclude`
selector leaves out, and the owner of a routine. It also covers the default
privileges of the role that runs the plan. A change to one of them makes the
plan stale, and a change on any other view does not.

If a selection protects a column or another part of a table, applying a saved
plan checks every name in a `DROP TABLE` list. A protected table or an
unreadable list stops the apply.

`from_fingerprint` leaves out the storage Ptah keeps for itself. On a built-in
engine that is the tables Ptah keeps its own records in (the native revision
table and its log, migration tags, the schema apply log and the seed ledger)
and the table the Oracle lock keeps. On an executable provider it is every name
the provider's read reserves for its own storage, such as the coordination node
the YDB provider's lock creates. An apply takes its lock before it checks the
plan, so on a database that never held the lock the first apply creates that
object first, and the plan still matches. A desired schema cannot declare an
object under a reserved name, so no plan statement reads or changes that
storage.

When an embedding application selects an executable provider, the native JSON
plan also records `provider`: the provider ID, its release version and the
major version of the provider contract, plus a digest of the server version,
schema scope, capabilities, and identifier rules used during planning. Apply
checks that binding before reading the target.

The binding names a release, not an executable. The same release of the
provider applies the plan after it is installed again or on another platform,
where the executable has another digest. Another provider, another release or
another major contract version refuses the plan, and the message names the
version the plan was computed with and the version selected now. Changed target
facts and a missing binding refuse it too. Each refusal requires a new plan and
approval, even if the schema has not changed. The digest of the installed
executable is still checked each time the provider starts.

Addresses and credentials are excluded. The Atlas `.plan.hcl` format cannot
preserve this binding and refuses such plans. Use the same explicit
[provider configuration](../../extend/executable-providers/) for planning and
application.

When the database already matches the desired schema, the command prints
`Schema is synced, no changes to be made.` and writes no file at all. A script
around this workflow has to treat a missing plan file as a normal outcome.
With `--format json` the command says so in a document rather than a sentence:
`outcome` is `no-changes`. The same document carries the plan, its digest and
a typed refusal code when planning refuses, and `ptah schema apply --format json`
reports the apply the same way; see
[Read the result in a script](../apply/#read-the-result-in-a-script). The
document carries the plan's content, not the file's bytes, so the file is what
gets approved and applied.

### How a column change is rated

A column change is rated by the rendered type and what the comparison knows
about the column, because its SQL cannot say. `ALTER COLUMN c TYPE timestamp(0)`
reads the same over a
`timestamp(6)` as over a `date`, and MySQL's `MODIFY COLUMN c bigint` reads the
same whether it gives up a `NOT NULL`, a default or nothing.

| Rating | Change | What happens to a row or a writer |
| --- | --- | --- |
| destructive | The new type cannot hold every value of the old one: a shorter string, a smaller text or blob type, fewer bytes or bits, a smaller integer, decimal or float, a lower temporal precision or range, fewer interval fields, or fewer enum members | The reason reads `column type narrows from X to Y`. `timestamp(6)` under `timestamp(0)` loses `.123456`, and a `double precision` under `real` reads `1.2345679` where `1.23456789012` was |
| destructive | `DROP NOT NULL`, also where a restated column gives it up | A writer can store `NULL` |
| destructive | `DROP IDENTITY` | The server drops the sequence with it, as `DROP SEQUENCE` does, and an insert that leaves the column out fails |
| warning | `DROP DEFAULT`, also where a restated column gives it up | No row changes. An insert that leaves the column out fails on `NOT NULL` or writes `NULL` |
| warning | `ADD COLUMN ... NOT NULL` without a non-null default or a generated value | The server needs a value for every existing row. A `CHECK` expression or an `ON DELETE SET DEFAULT` action supplies none |
| warning | `SET GENERATED`, and `ADD GENERATED ALWAYS` | No row changes. `ALWAYS` refuses an insert that names the column, and `BY DEFAULT` accepts one whose value can collide with a later one |
| safe | A wider type, a higher precision, or a type that holds every value of the old one | Every value survives. `ptah migrations plan` reports it as a warning, because the column's type still changes. One type in two spellings plans nothing, so nothing is rated |

A change between families asks the same question. A fraction under an integer is lost, a
number with more digits than a float keeps loses the low ones (`bigint` under `double
precision`), and text under a number, a date or an enum may hold what the new type cannot.
Some servers convert without a word and others refuse the value. The rating is the same,
since the rating does not read the rows. A temporal type under text is not rated.

A temporal type that declares no precision holds what its engine says, so
`timestamp(3)` under `timestamp` loses digits on MySQL and gains them on
PostgreSQL:

| Engine | Types | Digits when none are declared |
| --- | --- | --- |
| PostgreSQL, CockroachDB, YugabyteDB | `timestamp`, `timestamptz`, `time`, `timetz`, `interval` | 6 |
| MySQL, MariaDB | `timestamp`, `datetime`, `time` | 0 |
| SQL Server | `datetime2`, `datetimeoffset`, `time` | 7 |
| ClickHouse | `DateTime` holds none, and a bare `DateTime64` is `DateTime64(3)` | 0 or 3 |

SQLite stores the declaration without reading it, so a
precision alone plans nothing there. A change of type on these engines is rated as above.

A type that declares no size holds what its engine says as well. The plan compares
what the two sides hold, so `numeric` declared `numeric(10,2)` is a change and
`decimal(10,0)` declared `decimal` on MySQL is not:

| Engine | `decimal`, `numeric`, `NUMBER` | `varchar`, `nvarchar` | `float` | `real` |
| --- | --- | --- | --- | --- |
| PostgreSQL, CockroachDB, YugabyteDB | Any number | No limit | 8 bytes | 4 bytes |
| MySQL, MariaDB | `decimal(10,0)` | The server refuses it | 4 bytes | 8 bytes |
| SQL Server | `decimal(18,0)` | One character, and `(max)` has no limit | 8 bytes | 4 bytes |
| Oracle | Any number, and `NUMBER(*,0)` no fraction | `VARCHAR2(4000)` for `VARCHAR` | `FLOAT(126)` | `BINARY_FLOAT` |

A bare `char`, `nchar`, `binary` or `bit` holds one on every engine. `float(p)` is the
4-byte type up to a `p` of 24 and the 8-byte type above it, except on Oracle, where
it keeps `p`. MySQL and MariaDB size `text` and `blob` in
[four tiers](../../databases/mysql/#a-columns-size). Elsewhere `text`, `bytea`, `CLOB`,
`BLOB`, `ntext`, `image` and `String` have no limit. SQLite stores the declaration without
reading it.

PostgreSQL and YugabyteDB read `nchar(n)` as `character(n)`. MySQL and MariaDB
read it as `char(n)` in the national character set. Other character sets still
plan a change. SQL Server and Oracle keep `nchar` distinct.

Oracle lowers a size only on a column with no row. `TIMESTAMP(6)` declared
`TIMESTAMP(0)` and `NUMBER` declared `NUMBER(10,2)` plan a `MODIFY` rated
destructive, and while a row exists `ptah schema apply` stops with the server's
`ORA-30082` or `ORA-01440`. No value is lost and the plan does not run: empty the
column, or rebuild it by hand, and plan again. Raising a size runs with the rows in
place. Oracle's `TIMESTAMP(0)` under `DATE` keeps every second and is rated destructive
all the same, since the rating reads the two as a time of day going away.

### A change that rounds stored values

Some type changes keep fewer digits after the point: a decimal with a lower scale,
such as `DECIMAL(8,3)` declared `DECIMAL(8,1)`, a decimal declared as an integer, and
a temporal type of the same kind with a lower fractional-second precision, such as
`DATETIME(6)` declared `DATETIME`. An `interval` declared with a coarser last field,
such as `interval hour`, is one too. Most servers convert such a column without an
error and store each value rounded or cut to the new digits:

| Engine | `1234.567` under a scale of 1 | `1234.567` under an integer | `10:00:00.987654` under a precision of 0 |
| --- | --- | --- | --- |
| PostgreSQL, YugabyteDB | `1234.6` | `1235` | `10:00:01`, also for `interval` |
| CockroachDB | `1234.6` | `1235` | `10:00:01`, also for `interval` |
| MySQL | `1234.6` | `1235` | `10:00:01` |
| MariaDB | `1234.6` | `1235` | `10:00:00` |
| SQL Server | `1234.6` | `1234` | `10:00:01`; `smalldatetime` rounds to the minute and `datetime` to 1/300 of a second |
| ClickHouse | `1234.5` | `1234` | `10:00:00` |

MySQL and MariaDB convert this way under a strict `sql_mode` too. CockroachDB rounds
between two decimals that both state a size; it refuses an unsized `DECIMAL` declared
with a size while a value would change (SQLSTATE `23514`). PostgreSQL's `money` keeps
the digits `lc_monetary` gives it, two in the usual locales. Oracle refuses the change
itself while a row exists, and SQLite stores the declaration without reading it, as
the section above says.

A floating-point column declared as a decimal or an integer is converted the same
way. The float states no digits after the point, so the change lowers no scale, and
the declared type keeps only its own. A float holding `2.75` reads `2.8` under
`numeric(8,1)`, and `1.5` reads `2` under an integer. SQL Server and ClickHouse cut
instead: `1.5` reads `1` on both, and `2.75` reads `2.7` on ClickHouse. PostgreSQL and
YugabyteDB keep 15 significant digits of a `double precision` declared `numeric` with
no size, so `0.12345678901234568` reads `0.123456789012346`; CockroachDB keeps every
digit.

Two more kinds of change keep the digits after the point and still change values.
A number declared as a floating-point type keeps the significant digits the float
has room for: about 15 in `double precision`, 6 in `real`, so a decimal or a
`bigint` can lose digits. A timestamp declared as a date keeps only its date. With
`1234567890.123456789` held in a decimal and `2024-01-01 23:59:59.5` in a
timestamp:

| Engine | Under a double-precision float | Under a date |
| --- | --- | --- |
| PostgreSQL, YugabyteDB, CockroachDB | `1234567890.1234567` | `2024-01-01` |
| MySQL | `1234567890.1234567` | `2024-01-02` |
| MariaDB | `1234567890.1234567` | `2024-01-01` |
| SQL Server | `1234567890.1234567` | `2024-01-01` |
| ClickHouse | `1234567890.1234567` | `2024-01-01`; a date before 1970 becomes `2149-06-06` |

MySQL rounds the fraction of a second before it drops the time of day. On
PostgreSQL, CockroachDB, YugabyteDB and ClickHouse an array is converted element by
element, so `numeric(8,3)[]` declared `numeric(8,1)[]` rounds each element,
`timestamp[]` declared `date[]` drops each element's time of day, and ClickHouse's
`Array(Decimal(8, 3))` declared `Array(Decimal(8, 1))` cuts each element, at any
depth of nested arrays.

A timestamp, a datetime or a date declared as a time of day loses its date on each
engine that converts it, so every non-NULL value counts. An integer declared as a type
of fewer values or of the other sign is stored as another value on ClickHouse, which
wraps it: `300` under `Int8` reads `44`, and `-5` under `UInt64` reads
`18446744073709551611`. SQL Server stores every number other than `0` under `bit` as
`1`. The other engines refuse an integer out of range with an error. ClickHouse wraps a
`Date32` or a `DateTime64` declared as `Date` or `DateTime` the same way: `1950-01-01`
under `Date` reads `2129-06-07`. MySQL and SQL Server refuse a date their narrower types
cannot hold.

A time or an interval declared as a number is stored as a number of the engine's own
reckoning, and what the number has no room for is rounded or cut. MySQL and MariaDB
store the digits of the date and time, so `2024-01-01 10:00:01.123456` under `DOUBLE`
reads `20240101100001.125`; ClickHouse stores the seconds since 1970, so
`2024-01-01 10:00:01` under `Float32` reads `1704103168`, 33 seconds early. YDB
rounds a `Datetime` under `Float` the same way. Whether a value survives depends on
the value, so the rows are read as for a float. PostgreSQL and SQL Server refuse
such a change themselves, and Oracle refuses it while a row exists.

A number declared as a time is read in the engine's own reckoning the same way, and
what the time does not keep is rounded or cut. MySQL and MariaDB read the digits of a
date and time, so `20240101100001.625` under `DATETIME` reads `10:00:02` on MySQL and
`10:00:01` on MariaDB, and both refuse a number that names no date. ClickHouse reads
the seconds since 1970 and cuts the fraction. SQL Server reads days since 1900 under
`datetime` and `smalldatetime`, so `1.0000001` under `datetime` reads back as
`1.0000001157407408`, and it refuses the change to `datetime2`, `date` and `time`.
The rows are read as for a time declared as a number. PostgreSQL refuses such a
change itself.

On SQL Server, `varchar`, `char` and `text` hold the characters of the code page of
their collation, where `nvarchar`, `nchar` and `ntext` hold any Unicode character.
An `nvarchar` column declared `varchar` replaces each character the code page lacks
without an error: `N'Привет Ω'` is stored as `'?????? O'`. The plan writes no
`COLLATE`, so the column takes the database's default collation, whatever
collation it held: a `Cyrillic_General_CI_AS` column holding `N'Привет'` is stored
as `'??????'` in a `SQL_Latin1_General_CP1_CI_AS` database. The rows are read in
that default collation, and a value counts where the bytes it reads back differ,
apart from trailing spaces.

So before the plan runs, `ptah schema plan` and `ptah schema apply` read each such
table in full and count, for each column, the rows whose value the server's own `CAST`
to the declared type changes. The `CAST` rounds or cuts as the server's `ALTER` does.
For a change to or from a floating-point type, to a date, to an integer of fewer
values, or of an array, the value is converted to the declared type and read back in
the type the column holds, and the row counts when that differs from the stored value.
ClickHouse reads an integer back as an `Int256`, which holds every value of the others,
so a wrapped value does not read as unchanged. The one change this cannot read is a
signed integer under `UInt256`, since a negative value reads back as itself, so that
change is refused unread.

So the count is the server's answer. PostgreSQL reads a `double precision` back as 15
significant digits and SQL Server at the scale the column held, so
`12345678.123456789` in a `numeric(20,9)` counts on PostgreSQL and not on SQL Server.
CockroachDB keeps a `FLOAT4` in eight bytes, so `16777217` keeps its value there.
Midnight keeps its date and does not count.

When any row would change, the command refuses with exit code `2`, names each column
with both types, the count and what the change takes from the values, and changes
nothing:

```text
error: refusing a type change that keeps fewer digits after the point while the
table holds values it would change: column "amount" of table "prices" from
decimal(8,3) to DECIMAL(8,1), where 1 row holds a value with more digits, which the
server rounds or cuts without an error. Nothing was changed; store values the new
type keeps, or ask for the change with --allow-value-rounding
```

A value the declared type cannot hold at all, such as `99.999` under `DECIMAL(3,1)`,
is refused the same way, with the server's error in place of the count. An empty
table, and a table whose values already fit, such as `1.500` under `DECIMAL(8,1)`,
plan as usual. Under `--format json` the refusal code is
[`rounded-values`](../apply/#refusal-codes).

A PostgreSQL or YugabyteDB domain is read as its base type, through a domain over a
domain: the base type the database holds for the type the column holds, and the one
the declared schema declares, or the database holds, for the declared type. A column
of `numeric(8,3)` declared with a domain over `numeric(8,1)` is read as `numeric(8,3)`
under `numeric(8,1)`, and the refusal names those two types. A built-in named through
its schema, such as `pg_catalog.numeric(8,1)`, is read as the built-in. CockroachDB
takes domains too, but Ptah does not read their base type there, so a conversion into
or out of a CockroachDB domain is refused unread.

A conversion from or to a type Ptah reads no values of, where the other type holds
numbers or times, counts every value that is not NULL, since no condition can say
which values the conversion keeps. A column that holds only NULL plans as usual, and
one that holds a value is refused with the count. On
PostgreSQL this covers any type whose name is neither one of PostgreSQL's own nor a
domain whose base type Ptah knows: a name such as `number` or `datetime` is not read as
Oracle's or MySQL's type of that name, and a quoted `"float"` names a type of the
user's, while `"numeric"` and `"float8"` are PostgreSQL's types. MySQL's `FLOAT(M,D)`,
`DOUBLE(M,D)` and `REAL(M,D)` round a value on every write, and no `CAST` reads them,
so a conversion to one counts the same way, unless it keeps every value. Declare a type
Ptah reads, or ask for the change with `--allow-value-rounding`.

A generated down file reads its direction the same way: `real` declared `text` converts
every value going up, and its down file, which casts the text back, carries the check.

Text or bytes declared as a number or a time counts the same way: the server parses
each value, and `'0.1234567891'` reads `0.123457` under MySQL's `FLOAT` and
`0.12345679` under ClickHouse's `Float32`, while no type of the column says how many
digits the text holds. Ask for the change with `--allow-value-rounding` to have the
server parse the values. PostgreSQL refuses such a change itself, since Ptah writes
no `USING` clause, and Oracle refuses a change of type while the column holds a value.

The same holds for text declared as MySQL's `YEAR`, where `'5'` reads `2005`, as SQL
Server's `bit`, where `'5'` reads `1`, and on ClickHouse for text inside a `Map`, a
`Tuple` or an `Array` whose element is declared as a number. A type the dialect spells
as another is read as the type the server stores: MySQL and MariaDB store `BOOLEAN` and
`BOOL` as `TINYINT`, so text declared `BOOLEAN` counts every value, and a decimal
declared `BOOLEAN` is read as a decimal under an integer, since `1.50` reads `2`.

ClickHouse's `JSON` keeps a document without its null values, so a column of another
type declared `JSON` counts every value too: the `String` `{"a":null,"b":1}` reads
`{"b":1}`. So does a `JSON` column whose new declaration skips a path or gives a path
another type, since the server drops or converts that path in every stored document.
See [JSON and Time columns](../../databases/clickhouse/#json-and-time-columns).

A domain whose base type neither the database nor the declared schema holds, such as
one in a schema the apply does not read, counts the same way. So does a domain named
without its schema where the search path cannot say which one the server finds: the
server converts into the first schema of the path that holds the name, and a schema
before it that the apply did not read may hold a type of that name.

`ptah schema apply` reads each such table in full twice: when it plans, or checks a
saved plan against the database, and again after the confirmation prompt, since a row
written in between can hold a value the change would round. The second read runs under
a table lock that keeps writers out until the statement that converts the column has
run, so no row the read did not see reaches the conversion:

| Engine | Lock | Held |
| --- | --- | --- |
| PostgreSQL | `LOCK TABLE ... IN SHARE ROW EXCLUSIVE MODE` | From the start of the apply transaction to its end. Readers are not blocked. |
| SQL Server | An exclusive application lock (`sp_getapplock`), then `SELECT TOP (1) 1 FROM ... WITH (TABLOCK, HOLDLOCK)` | From the start of the apply transaction to its end. Readers are not blocked. Another run that converts a column in the same database waits for the first to commit. |
| MySQL, MariaDB | `LOCK TABLES ... WRITE`, one statement for every table, since a second one releases the first | From right before the statement that converts the column to right after it. Readers wait too, and the session reaches no other table meanwhile. |
| CockroachDB, YugabyteDB, ClickHouse | None | The run warns. |

`LOCK TABLES` needs the `LOCK TABLES` privilege on the table's database, beside
`SELECT` on the table; without it the apply fails before the conversion runs.
On a large table the lock keeps writers waiting for one full read of the table, and
on MySQL and MariaDB readers wait for that read and the conversion as well.

With `--tx-mode none`, PostgreSQL and SQL Server run each converting statement in a
transaction of its own that takes the lock and reads the rows first. CockroachDB has no
`LOCK TABLE` and converts a column after its transaction commits; YugabyteDB keeps
writers out of a table only on a cluster that enables table-level locks; ClickHouse
has no table lock. On those engines the second read takes no lock, and the run warns
for each table that a value written between the read and the change is converted
without being read. A plan of provider operations warns the same way, since no lock
statement can stand between them. Stop writes to the table for the apply there when
every stored value has to be kept.

On MySQL and MariaDB, converting `FLOAT(M,D)` or `DOUBLE(M,D)` to
`DECIMAL` or an integer checks the stored values against the target precision.
For example, converting 12.5 to an integer would round it and stops the plan.

To round the values, pass `--allow-value-rounding` to `ptah schema plan` or
`ptah schema apply`. The command reads no rows, warns once for each column, and the
server rounds or cuts each value. The flag reads no environment variable;
`ptah-compat` reads `PTAH_ALLOW_VALUE_ROUNDING=1` instead. A saved plan reads the rows
again when it is applied, and `ptah schema apply --plan` refuses the flag: plan again
with it to save a plan that rounds the values.

`ptah migrations plan` and `ptah migrations generate` read the rows of the database
they compare with in the same way, refuse in the same words, and take the same flag.
A migration file runs later, often on another database, so each generated direction
whose conversion keeps fewer digits carries a check of kind `rounded-values`.
The apply or rollback evaluates it on the database the file runs on; see
[a check a generated file carries](../../versioned/integrity-and-safety/#a-check-a-generated-file-carries).

Removing a time zone or offset is also refused while the column holds a non-NULL
value, even when both types keep the same fractional digits. This covers
`timetz` or `timestamptz` becoming a zone-free temporal type, or an array of one
becoming an array of a zone-free type, on PostgreSQL, CockroachDB and YugabyteDB,
and SQL Server `datetimeoffset` becoming a zone-free temporal type. A
`timestamptz` declared `date` is refused this way too. Empty columns, columns
holding only NULL and arrays holding only NULL elements can be converted.
Adding a zone and retaining the same zoned type do not trigger this refusal.

A `timetz` or `datetimeoffset` conversion discards the stored offset. PostgreSQL
and YugabyteDB convert `timestamptz` in the session's time zone; distinct instants
can become the same local time when clocks move back. CockroachDB converts that
type in UTC. The refusal counts every non-NULL value because the target type
cannot retain its zone information. To permit this loss, explicitly pass
`--allow-value-rounding`, or set `PTAH_ALLOW_VALUE_ROUNDING=1` on the compatibility
surface. The warning names time-zone loss, even when no digits are rounded.
Generated migrations use `kind=time-zone-loss`, including in the down file when
the up file adds a zone. Saved plans carry the type pair and scan again on apply.

`ptah schema apply` shows this rating beside its confirmation prompt. With
`--auto-approve` there is no prompt and no rating, so read the plan to see one. Plan
with `ptah schema plan`, review the file, and run it with `ptah schema apply --plan`.

## List the approvers

Verification reads an OpenSSH `allowed_signers` file, one line per approver.
The examples use a throwaway key so that the whole page runs; in a repository
the public key belongs to the reviewer and the file is committed:

```bash
ssh-keygen -t ed25519 -N "" -C "reviewer@example.com" -f reviewer_key
mkdir -p .ptah
printf 'reviewer@example.com namespaces="ptah-plan" %s\n' \
  "$(cut -d' ' -f1,2 reviewer_key.pub)" > .ptah/allowed_signers
```

Each line is a principal, optional OpenSSH options, and the public key, with
the key material abbreviated here:

```text
reviewer@example.com namespaces="ptah-plan" ssh-ed25519 AAAAC3NzaC1lZDI1NTE5...
```

`namespaces="ptah-plan"` is optional and worth writing. Ptah signs plans in the
`ptah-plan` namespace, and the option restricts that key entry to the same
namespace. A signature the same key made over the same bytes for another
purpose does not verify as a plan approval.

Commit the file. It puts the set of approvers in the same review path as the
code, so changing who may approve is itself a reviewed change.

## Approve the plan

```bash
ptah schema approve --plan add_created_at.plan.json --key reviewer_key
```

Expected output includes:

```text
Approved add_created_at.plan.json
Signature: add_created_at.plan.json.sig
```

Both approval commands accept the `file://` location printed by
`ptah schema plan` or a local path. Each approval replaces the single
`.sig` file beside the plan. Ptah checks the new signature against the plan
before replacing the file. A failed signing attempt leaves the existing
signature in place. `ptah schema
approve` does not read `allowed_signers`: any key can sign a plan, and only a
key the list names verifies.

## Verify the approval

```bash
ptah schema verify-approval --plan add_created_at.plan.json
```

Expected output includes:

```text
Approved by reviewer@example.com
Plan digest: cb1dcc5b5bd0fed9ff9bf77587bdd45a1b0ff20d8de55c46b846dba86aa46117
```

The digest is the SHA-256 of the plan file, so `shasum -a 256
add_created_at.plan.json` prints the same value. With no `--signer`, the
command asks `ssh-keygen -Y find-principals` for a single name. OpenSSH
reads quoted names and resolves certificate principals under a
`cert-authority` entry. For a key that matches several names or a wildcard
pattern, pass `--signer <principal>` with a specific name. The command
verifies the signature for that name before recording it.

`--allowed-signers`, or `PTAH_ALLOWED_SIGNERS`, points at a list elsewhere. The
default path `./.ptah/allowed_signers` resolves against the working directory
rather than against the plan file, so a run started from a subdirectory needs
the flag.

In a pipeline, run this command as a step of its own before the apply step. It
exits `0` only when the approval verifies.

## A changed plan is refused

This is what the signature is for. Copy the approved plan and its signature,
change one statement in the copy, and hand the copy to `apply`:

```bash
cp add_created_at.plan.json tampered.plan.json
cp add_created_at.plan.json.sig tampered.plan.json.sig
python3 - <<'PY'
import json

plan = json.load(open('tampered.plan.json'))
plan['statements'][0]['sql'] += '; DROP TABLE "users"'
open('tampered.plan.json', 'w').write(json.dumps(plan, indent=2) + "\n")
PY

ptah schema apply \
  --db-url "sqlite://$PWD/app.db" \
  --plan tampered.plan.json \
  --require-approval --auto-approve
```

Expected output includes:

```text
error: --require-approval: approval does not verify against .ptah/allowed_signers: either the plan changed after it was approved, or it was signed by a key that file does not list (ssh-keygen: Signature verification failed: incorrect signature)
```

The command exits `2` and the database is untouched: the check runs before the
plan is executed. A whitespace-only edit is refused the same way, because the
signature covers the whole document rather than a set of fields chosen as the
ones that matter.

## Apply the approved plan

```bash
ptah schema apply \
  --db-url "sqlite://$PWD/app.db" \
  --plan add_created_at.plan.json \
  --require-approval --auto-approve
```

Expected output includes, on stdout:

```text
Planned schema changes:
ALTER TABLE "users" ADD COLUMN "created_at" TIMESTAMP;
Auto-approval enabled; applying schema changes.
Schema apply completed successfully.
```

The receipt naming the approver goes to stderr:

```text
Plan approved by reviewer@example.com
```

`--auto-approve` answers the interactive confirmation prompt. It has no effect
on the signature check. With `--require-approval` or `PTAH_REQUIRE_APPROVAL=true`,
you must supply `--plan`. The `--signer` and `--allowed-signers` options require
`--require-approval` even when you set them through the environment.

:::caution
`--plan` on its own executes an unapproved plan and exits `0` without
mentioning that nobody signed it. The gate is `--require-approval`.
:::

## Confirm the result

Planning again reports that nothing is left to change:

```bash
ptah schema plan \
  --db-url "sqlite://$PWD/app.db" \
  --schema-file schema.sql \
  --save --name recheck
```

Expected output:

```text
Schema is synced, no changes to be made.
```

No `recheck.plan.json` is written.

## Failure modes

Every refusal below exits `2`. [Exit codes](../../reference/exit-codes/) covers
the general contract, and `--help` on each verb lists its flags with the
`PTAH_*` environment variable that sets each one.

### Nobody approved the plan

`ptah schema apply --require-approval` names the plan and the command that
signs it:

```text
error: --require-approval: add_created_at.plan.json carries no approval; sign it with `ptah schema approve`
```

`ptah schema verify-approval` reports the missing file:

```text
error: plan has no approval signature: add_created_at.plan.json.sig
```

### The approval does not verify

One message covers both causes, and ends with what `ssh-keygen` printed:

```text
error: approval does not verify against .ptah/allowed_signers: either the plan changed after it was approved, or it was signed by a key that file does not list (ssh-keygen: No principal matched.)
```

The plan changed after it was approved. Or a key the list does not name signed
it — signing succeeds whatever the key is, because `approve` never reads
`allowed_signers`. `No principal matched.` points to the second cause and
`incorrect signature` to the first. OpenSSH chooses these words, and it also
names an unreadable line of `allowed_signers` there. For any other answer, check
that the installed OpenSSH supports `ssh-keygen -Y find-principals` and
`ssh-keygen -Y verify` before concluding that someone edited the plan.

A message that begins with `ssh-keygen` instead says that the check gave no
answer, for example because the program is not installed:

```text
error: ssh-keygen find-principals: exec: "ssh-keygen": executable file not found in $PATH
```

### The database moved since the plan was computed

The approval and the fingerprint are separate checks, and the approval runs
first. A plan whose signature verifies against a database that has changed
prints the receipt and then stops:

```text
Plan approved by reviewer@example.com
error: pre-planned migration is stale: the target database schema does not match the plan's source fingerprint (plan sha256:2259264f..., database sha256:b4c38243...); the database changed since the plan was computed, so re-run `schema plan` against the current database and review the fresh plan
```

Re-planning writes a different file, so the fresh plan needs a fresh approval.

The plan records what its URL covered as `scope`: every schema of the database
for a PostgreSQL URL without `search_path`, one schema for a URL that pins one,
and on MySQL and MariaDB one database or the whole server. Applied through a URL
that covers something else, the plan reads a different set of schemas, so the
fingerprint differs even though nothing changed. The refusal then names both
scopes instead:

```text
error: pre-planned migration is stale: the plan was computed for every schema of the database, and the target URL reaches schema "public" (plan sha256:c81456cf..., database sha256:dc76f43f...); apply the plan through a URL that reaches every schema of the database, or re-run `schema plan` through this one and review the fresh plan
```

A plan covers the memberships of the role that computed it, and the file does not
record that role. Applied as another role, the plan verifies only when neither
role holds a membership the rest of the plan does not cover. When the applying
role has memberships, the refusal says so, because the database may not have
changed:

```text
error: pre-planned migration is stale: the target database schema does not match the plan's source fingerprint (plan sha256:b522c397..., database sha256:6b0f19aa...); the database changed since the plan was computed, or the plan was computed as a role other than "migrator" and the fingerprint covers the memberships of the role that runs it, so re-run `schema plan` as "migrator" against the current database and review the fresh plan
```

ClickHouse settings profiles, named collections, resources and workloads belong to
the server. A plan covers such a kind only when one of its statements writes it, so
a collection another team creates does not make the plan of a table stale.

### The key file is missing or unreadable

Key handling belongs to OpenSSH, and its failures reach you unchanged:

```text
error: ssh-keygen sign: exit status 255: Couldn't load public key nope_key: No such file or directory
```

## What the approval proves

A verified approval proves what was signed, and by whom:

- The plan file holds exactly the bytes that a key listed in `allowed_signers`
  signed, in the `ptah-plan` namespace.
- The principal that key is listed under, which `verify-approval` prints.

`ptah schema apply --require-approval` reads the plan file once. The signature
is checked against those bytes, and the same bytes are decoded, digested and
executed, so a file replaced after the check does not run in place of the plan
that was approved.

It does not prove any of the following, and a process built on it has to cover
them some other way:

- **That the SQL is correct or safe to run.** The `severity` and `destructive`
  fields in the plan file are Ptah's classification of the statements, not a
  reviewer's judgment.
- **That a person read the plan.** A signature is the key's, and whatever holds
  the key can produce one.
- **That more than one person agreed.** One signature verifies or does not.
  There is no threshold, and a rejected plan leaves no record.
- **That the database still matches the plan.** The fingerprint check answers
  that, separately, at apply time.
- **Anything about direct database access.** The refusal happens inside
  `ptah schema apply`, so it constrains this command and not a client that
  connects on its own.

The set of approvers is a file in your repository. Whoever can change
`.ptah/allowed_signers` and the plan in the same change can approve their own
plan, so this control is worth what review of that file is worth.

## Limitations

- Signing and verification are `ssh-keygen -Y sign` and `ssh-keygen -Y verify`
  runs. To revoke a key, remove all its entries from the allowed-signers
  file. Ptah does not pass a key revocation list to OpenSSH. Key formats,
  passphrase prompts and validity windows
  behave as OpenSSH defines them.
- `ptah schema verify-approval` exits `0` when the approval verifies and `2`
  for every refusal, including a plan nobody signed. A pipeline that tells
  "nobody reviewed this" apart from "this plan changed" has to read the message
  text.
- A plan file carries the fingerprint of the database it was computed against.
  Applying it to a database in a different state refuses on that fingerprint,
  whether or not the approval verifies.
- The fingerprint omits PostgreSQL's reserved `pg_` roles and bootstrap
  superuser. PostgreSQL 16 and later report each membership's `INHERIT` and
  `SET` options, so a change to an option the plan depends on makes it stale.
- A role without superuser that creates another role on PostgreSQL 16 or later
  receives an `ADMIN` membership without `INHERIT` or `SET`. That edge alone
  leaves an unrelated plan valid. A plan that names the new role still covers it.
- MySQL and MariaDB list every role on the server, but a plan covers only roles
  it names or reaches. Creating an unrelated role leaves the plan valid.

### Rounding checks

A saved plan scans the type changes its own `ALTER TABLE` statements make, not the
columns its `roundings` records name: each statement's type is compared with the type
the database holds when the plan is applied. A plan whose records were removed or
edited is therefore scanned as the statements run. Only `value_rounding_allowed`
skips the scan. The statements are read under these rules:

- An `ALTER TABLE` is read one operation at a time, so an operation that changes no
  type, such as a ClickHouse TTL, codec or `AFTER` position, or a PostgreSQL
  identity, is not mistaken for one that does.
- A type is read as the server stores it. A type name in quotes or brackets is read
  without them, and a synonym as the type it names: MySQL's `DEC` and `FIXED` as
  `DECIMAL`, PostgreSQL's `dec` as `numeric`, ClickHouse's `DOUBLE PRECISION` as
  `Float64`. A PostgreSQL array written with `ARRAY` or a size is read as `[]`.
- An operation that changes a type in a form this build cannot read refuses the
  plan. A conversion from or to a type Ptah reads no values of, such as a boolean,
  ClickHouse's `Dynamic` or MySQL's `DOUBLE(10,2)`, where either type holds numbers
  or times, counts every value that is not NULL.
- A PostgreSQL domain is read as its base type: the one an earlier `CREATE DOMAIN`
  in the plan declares, or else the one the database holds. A domain whose base type
  neither declares refuses the plan.
- A SQL Server statement is read as the T-SQL batch the server runs: an `ALTER`
  after `SET NOCOUNT ON`, inside `IF`, `WHILE` or `BEGIN TRY`, or in an `EXEC` of a
  string literal is read, and a batch whose statements cannot be told apart
  refuses the plan.
- A MySQL or MariaDB executable comment is read as the SQL it holds, whatever
  server version it names, since the plan may run on a server that runs it. A
  `/*M!` comment is read on MariaDB only, as MySQL skips it.
- On ClickHouse, Ptah checks each operation even when parentheses surround it.
  An operation without a leading keyword stops the plan.
- A conversion of a column the database does not hold refuses the plan, unless an
  earlier statement creates the table or adds the column. A table or column created
  `IF NOT EXISTS` that the database already holds keeps its values, so a later
  conversion of it is read.
- A name matches each column whose name differs from it only in letter case, since
  engines fold a name written without quotes differently.
- SQL edited with `--edit` before it runs is read the same way, since the plan's own
  reading describes the statements before the edit.
- A conversion that only runs inside other SQL, such as a PostgreSQL `DO` block or a
  statement a function builds and executes, is not read. Do not edit one into a plan
  that must keep its values.

A provider-native operation without SQL cannot establish the target type for a
rounding record and is refused if paired with one. For an engine an executable
provider serves, the decision is made when the plan is computed, as the next
paragraph describes, since no statement of a native operation can be read.

On an engine an [executable provider](../../extend/executable-providers/) serves,
Ptah has no condition that reads the values. A type change the comparison recognizes
as one that rounds, removes a time zone or the date, or narrows a fixed-width integer
such as `Int64` to `Int32`, is refused without reading any row, even on an empty
table, with each column and both types named and the same refusal code;
`--allow-value-rounding` converts the values unread, with the same warning. Ptah recognizes the change from
the type names the provider answers with, such as `Decimal(22,9)` declared
`Decimal(22,2)`. A temporal type name of the provider's own that no built-in engine
uses, such as `Timestamp64(3)`, is not recognized.

The scan checks fractional digits, including a float under a decimal or an
integer, significant digits under a floating-point type, the time of day under a
date, the date under a time of day, time-zone removal, and a value outside the range
of the new type, and on the PostgreSQL family and ClickHouse each of them in an
array, and on ClickHouse in a `Map`, a `Tuple` or a `Nested`.

Two ClickHouse `Tuple` types that both name their elements and share a name are read
by name, as the server converts them, so reordered elements are paired by their names.
Any other two are read by position, as the server converts them. Two read by name whose
names differ, or two of another number of elements, are refused unread where either
holds numbers or times. MySQL's `FLOAT(M,D)`, `DOUBLE(M,D)` and `REAL(M,D)` have no
condition. A conversion out of one is read as a conversion of the float the server
stores it as, and a conversion to one is refused unread, except to one stored the same
way with no fewer digits on either side of the point. A change an engine states no condition for is refused rather than
converted unread, such as a change of a type a ClickHouse `Variant` holds, which the
server refuses to convert.

The final scan runs under the table lock the engine has, as
[A change that rounds stored values](#a-change-that-rounds-stored-values) describes.
Where the engine has none, or the plan holds provider operations, the run warns, and a
concurrent write after the final scan can still introduce a value the conversion
changes. Stop writes for the scan and apply there when preserving every stored value
is required.

## Next steps

- Apply a change without the plan-file split:
  [Apply directly](../apply/).
- Gate a pipeline on divergence instead of on review:
  [Compare and drift](../compare-and-drift/).
- Ship the reviewed change to shared environments as versioned files:
  [Generate migrations](../../versioned/generate/).
