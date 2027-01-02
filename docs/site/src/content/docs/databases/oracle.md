---
title: Oracle
description: Oracle in Ptah - what renders, plans and reads back on the 23, 21 and 19c release lines, bare identifiers, type mappings, object types, PL/SQL routines, and versioned migrations.
type: reference
audience:
  - "database-engineer"
readerQuestion: "Which Oracle objects and operations does Ptah support?"
goal: "Look up the Oracle objects and operations Ptah supports."
sourceOfTruth:
  - "internal/capabilityprobe/cells.go"
  - "internal/dbschema"
generated: false
sourceMode: live-database-only
overlaps: []
disposition: keep
---

Oracle renders, plans, connects to a live database and reads its catalog on
three release lines: 23, 21 and 19c. The
[support matrix](../support-matrix/) says which of them continuous integration
runs. A schema Ptah applies reads back as itself:

```bash
ptah schema inspect --db-url oracle://user:pass@host:1521/FREEPDB1 > live.hcl
ptah schema diff --from oracle://user:pass@host:1521/FREEPDB1 --to live.hcl
```

An Oracle URL accepts `mode=schema`, the default. Ptah removes it before
opening the driver. Ptah refuses `mode=database` because the Oracle reader
does not cover every schema in a database. Other values are invalid.

```text
Schemas are synced, no changes to be made.
```

A **declared file** converges too. Names fold across case, so a `CHECK`
declared on a column is named `orders_total_check`, stored as
`ORDERS_TOTAL_CHECK` and matched on the next run. Oracle names an unnamed
`CHECK` or `UNIQUE` itself, `SYS_C<n>`, so the comparison matches it to the
unnamed declaration by its condition, ignoring case and spacing, or by its
columns in order. That holds for a `CHECK` written on a column in a table
created outside Ptah, whose declaration takes the name `orders_total_check`
but whose constraint the server named. A changed condition is a drop and an
add. `schema inspect` writes such a constraint with no name.

A foreign key works the same way. Oracle names an unnamed one `SYS_C<n>`, and
the declaration is satisfied by it when the local columns and the referenced
table and columns are the same. A name written in the declaration is part of
what was declared, so a key under another name is replaced. Oracle holds one
foreign key for a list of columns and a reference (`ORA-02275`), so a plan that
replaces a key over the same columns drops the old key first, and the table has
no key between the two statements.

Oracle keeps tables, views, materialized views, sequences, functions and
procedures in one namespace per schema and answers `ORA-00955` to a second
object of a name. A file that gives two of them one name is refused before
anything runs. So is a plan that turns a table into a view of its name, or a
view into a table, since the plan creates the new object before it drops the
old one: make the change in two migrations, the first of which drops the old
object. A plan may replace a function or a procedure by a table or a view of
its name, because it drops a routine first.

Oracle has no `ON UPDATE` clause, and it takes only `CASCADE` and `SET NULL`
after `ON DELETE`. A foreign key that declares another action, such as
`ON UPDATE CASCADE` or `ON DELETE SET DEFAULT`, is refused before anything
runs, and the error names the clause. `NO ACTION` and `RESTRICT` are what a key
without a clause does, so Ptah accepts both and writes no clause for them.

Oracle holds a constraint name once per schema, so two `CHECK` constraints of
one name are refused before anything runs (`ORA-02264`). `ck` and `"CK"` are
one name.

## Identifiers and type mappings

Identifiers are written **bare**, which is Oracle-only among the engines here
and is forced by the engine rather than chosen. Oracle folds an unquoted name to
upper case and preserves a quoted one, so a name has two spellings, and a
declaration has to agree with every expression that references it. A `CHECK` or
a generated expression is author text Ptah does not rewrite, so the declaration
is what moves:

```sql
CREATE TABLE q ("view_count" NUMBER(10) CHECK (view_count >= 0))   -- refused
CREATE TABLE b (view_count NUMBER(10) CHECK (view_count >= 0))     -- accepted
```

A name Oracle refuses bare — a reserved word such as `size`, `comment` or
`user`, or a name carrying a character outside a plain identifier — is quoted on
both sides instead, so the two still agree.

A plain name is written bare. It starts with a letter, and after that it may
hold digits, the underscore, `$` and `#`, as Oracle allows, so `a$b` is
written bare and stored as `A$B`. A SQL schema file may write such a name bare
too: `CREATE TABLE a#b` declares the table stored as `A#B`. A name that starts
with any other character, such as `_a`, is written quoted, since Oracle refuses
it bare with ORA-00911.

Oracle folds every letter of an unquoted name, not only ASCII ones. In an
AL32UTF8 database `CREATE TABLE été` creates `ÉTÉ`, `σς` creates `ΣΣ`, and
`straße` creates `STRAßE`. A SQL schema file is read the same way: `été`
declares the table stored as `ÉTÉ`, which Ptah writes quoted as `"ÉTÉ"`, and
`"ÉTÉ"` names the same table. A file that declares a table `été` and a view
`"ÉTÉ"` is refused, as Oracle refuses the view with ORA-00955. Measured on
23.26.4, the fold of each letter is the upper case Unicode gives it.

A name holds at most 128 bytes, and Oracle refuses a longer one with
ORA-00972 rather than cutting it. A foreign key name the file declares must
fit. Ptah refuses duplicate foreign key names within a schema. Tables in
different schemas may reuse a name. A name Ptah makes up, such as a foreign key name or the `<table>_pkey` of
a primary key added to an existing table, is cut to fit and given a hash
suffix.

The case of a name declared bare carries no meaning. A declared `orders` means
the table Oracle stores as `ORDERS`, whether it comes from a Go annotation or
a SQL file. A reserved word is quoted, as above, and compared the same way. In
a SQL schema file a quoted name keeps the meaning Oracle gives it:
`CREATE TABLE "orders"` declares the table stored as `orders`. Go annotations
have no quoted form.

So a quoted name in lower or mixed case is not a spelling of the bare one. A
file that declares `CREATE TABLE "orders"` against an account holding `ORDERS`
plans a new table `"orders"` and drops `ORDERS`; write `orders` or `ORDERS`
bare to mean the existing table. The same file has to name the object the same
way everywhere: a table declared `"customers"` and referenced bare in a
foreign key or an index is refused, and the error names the quoted
declaration. A CHECK, a DEFAULT or a virtual column names a quoted column
quoted, as Oracle requires, such as `CHECK ("Status" IN ('a', 'b'))`; a bare
`status` there is refused before the server sees it. A string such as
`'status'` can share the column name. A date or timestamp literal and the
type after `AS` in a cast can use those words too.

A name read from the catalog is the stored spelling, and two spellings that
differ only in case are two objects. A table created as `"orders"` is stored
as `orders`, which is not what any bare name folds to, so Ptah keeps it apart
from `ORDERS` and writes it quoted wherever a statement names it. The rule
covers tables, columns, indexes, constraints, views, materialized views,
sequences, synonyms, functions and procedures. A procedure created as `"MixedCase"` is
inspected as `procedure "\"MixedCase\""`, and a plan replaces it with `CREATE
OR REPLACE PROCEDURE "MixedCase"` and drops it with `DROP PROCEDURE
"MixedCase"`. Triggers follow the rule too: a trigger created as `"t1"` is
dropped with `DROP TRIGGER "t1"`, and its folded namesake `T1` with `DROP
TRIGGER T1`. A catalog name that equals its upper-case fold is written bare:

```sql
DROP TABLE "orders" PURGE;
DROP TABLE IF EXISTS ORDERS PURGE;
```

A name that is never written bare, such as one with a space, a reserved word
or one that starts with an underscore, is stored as written and compared
exactly. `"a b"` and `"A B"`, `"Comment"` and `"COMMENT"`, and `"_a"` and
`"_A"` are two tables each, whether a file declares both or the account holds
both.

The second drop carries `IF EXISTS` because the plan's existence guard compares
names without case, so it cannot tell the two tables apart.

Oracle roles cannot declare `REPLICATION` or `NOINHERIT`. Ptah refuses
`replication="true"` and `inherit="false"`. It also refuses plans that
would need `ALTER ROLE` to set these attributes.

Role names follow the same rule. A declared `CREATE ROLE reader` is the role
Oracle stores as `READER`, so the next plan finds it and creates nothing, and
`GRANT SELECT ON orders TO reader` is held once `READER` holds `SELECT`.
`CREATE ROLE "reader"` is the role stored as `reader`, which is a different
role. A grant read for a role or on a table created quoted is revoked by the
quoted names, as in `REVOKE SELECT ON "orders" FROM "reader"`.

Two declared roles that Oracle stores under one name, such as `App` and `APP`,
or `app` and `"APP"`, are refused before anything runs, and the error names
both spellings. Planned as two roles, the second `CREATE ROLE` would answer
`ORA-01921` after the first had run. Measured on 21.3 and 23.26.3.

A database used as the desired side keeps the same spelling. `schema diff
--from` and `--to` on one account plan nothing, and `schema inspect --format
sql` and `db read` write `CREATE TABLE "orders"` and `CREATE ROLE "reader"`,
so the file creates the same objects when it is replayed.

A declaration that would replace such an object is refused. If the declaration
names `orders`, the catalog has no `ORDERS`, and it holds the case-sensitive
`"orders"`, the plan would drop `"orders"` and create an empty `ORDERS`. Ptah
stops before planning and names both spellings instead. Only a name declared
bare and not in upper case is refused this way: `ORDERS` and `"orders"` each
name one object exactly. Rename the declaration or the database object so that
the two names agree.

An `--exclude` or `--include` selector matches the stored spelling exactly,
without quotes: `orders` selects the table created as `"orders"`, and `ORDERS`
selects the one created unquoted. It matches the same way on both sides of a
plan, including a desired side read from a database or declared in a SQL
file, where a bare `orders` is the table stored as `ORDERS` and is selected by
`ORDERS`. A selector written with quotes matches nothing. A report names such
a table the same way a statement does, `"orders"`. A selector that names
nothing as written, where its upper-case spelling names a table, is reported
with that spelling: `"orders" (the stored name is "ORDERS")`.

Two type mappings are worth knowing because Oracle has no direct equivalent:
`BOOLEAN` becomes `NUMBER(1)`, with `true` and `false` written as `1` and `0`,
and an enum becomes `VARCHAR2(255)` with a `CHECK` listing its values.

A column's size is compared by what it holds. `INTEGER`, `SMALLINT` and `DECIMAL` render
as `NUMBER(10)`, `NUMBER(5)` and `NUMBER` here, and the server builds `NUMBER(*,0)` from
each, as it builds `FLOAT(126)` from `DOUBLE PRECISION` and `FLOAT(63)` from `REAL`.
`BOOLEAN` and `BOOL` render as `NUMBER(1)`, and Oracle 23 builds a `BOOLEAN` from each.
Either column matches the word, so declaring it over a column built by hand plans nothing.

`NUMBER` holds any number, `NUMBER(*,0)` holds no fraction, `FLOAT` is `FLOAT(126)`, `CHAR` and
`NCHAR` hold one character, and `TIMESTAMP` holds six digits. `INTERVAL DAY TO SECOND`
is `INTERVAL DAY(2) TO SECOND(6)` and `INTERVAL YEAR TO MONTH` is `INTERVAL YEAR(2) TO
MONTH`. A lower size on a column with a row is refused by the server with `ORA-30082`
for a date or an interval and `ORA-01440` for a number, so the plan rated destructive
stops there and every value stays. A change of type needs an empty column too
(`ORA-01439`), so `BINARY_DOUBLE` declared `BINARY_FLOAT` is rated destructive, and it
stops the same way with a row in place.

A `BINARY(n)` or `VARBINARY(n)` column up to 2000 bytes renders as `RAW(n)`
so it can hold a key. Longer or unsized declarations use `BLOB`. Ptah
refuses to change `BLOB` to `RAW` in place (`ORA-22859`). Declare `BLOB`
explicitly to keep the column, or copy its values into a new column.
`TINYINT` maps to `NUMBER(3)`. `SERIAL4` and `SERIAL8` follow `SERIAL`
and `BIGSERIAL`. `TIMESTAMP WITHOUT TIME ZONE` maps to `TIMESTAMP`.

`RAW`
is compared by its bytes, and a lower length runs if the row fits. See
[how a column change is rated](../../direct/plan-and-approve/#how-a-column-change-is-rated).

A change between `VARCHAR2` and `NVARCHAR2`, which holds the national character
set, or between `TIMESTAMP` and `TIMESTAMP WITH LOCAL TIME ZONE`, which holds an
instant, is a change of type too.

The column read uses `CHAR_USED` to keep `VARCHAR2(100)` and `VARCHAR2(100 CHAR)`
distinct. A change between byte and character length semantics is reported even
when the numeric length matches.

A SQL schema file read with `--dialect oracle` keeps `SYSDATE`,
`SYSTIMESTAMP`, `CURRENT_DATE`, `CURRENT_TIMESTAMP`, `LOCALTIMESTAMP`, `USER`,
`UID`, `SESSIONTIMEZONE`, `DBTIMEZONE`, `ORA_INVOKING_USER` and
`ORA_INVOKING_USERID` as a default expression, written bare. A quoted
`'SYSDATE'` stays a string. Oracle calls each without parentheses and answers
`ORA-03077`, `ORA-30088` or `ORA-04044` to an empty argument list, and
`ORA-00920` or `ORA-00907` to one inside a parenthesized default. A default
such as `SYSDATE()`, `SYSDATE ()` or `(SYSDATE() + 1)` is refused before
anything is planned, and the refusal writes the default with the bare
spelling, `(SYSDATE + 1)`. A precision, as in `SYSTIMESTAMP(3)`, is
kept, and so is `SESSIONTIMEZONE()`, which Oracle calls.

A default that reads a sequence, `seq.NEXTVAL` or `seq.CURRVAL`, is kept as an
expression too, with or without a schema and with the sequence name bare or
quoted, as in `app.seq.NEXTVAL` or `"Seq".NEXTVAL`; `'seq.NEXTVAL'` stays a
string. Oracle stores an unqualified reference qualified and quoted, as
`"APP"."SEQ"."NEXTVAL"`, and a qualified one as written. The comparison reads
each by the names Oracle stores, leaving out a schema that is the table's own,
so a second apply plans nothing, and `schema inspect` writes the stored form
back as an expression.

An auto-increment column is an identity column. A column declared `GENERATED
ALWAYS AS IDENTITY` is written `ALWAYS`, and Oracle refuses an insert that
names it with `ORA-32795`. Every other one, `GENERATED BY DEFAULT AS IDENTITY`,
a serial type or an auto-increment flag, is written `BY DEFAULT`. The declared
options follow in parentheses: an option list as written, such as
`(START WITH 50 INCREMENT BY 5 CACHE 10)`, or a declared start and step. Oracle
builds every identity column `NOT NULL`, so one declared without `NOT NULL`
compares equal to the column Oracle built.

An HCL `identity {}` block declares `ALWAYS`. Set `generated = BY_DEFAULT`
to allow explicit values. Ptah refuses `on_null` in HCL.

A plan compares the identity of a column that exists with the one the
declaration builds, and changes it in place:

- A changed generation is
  `ALTER TABLE t MODIFY (id NUMBER(10) GENERATED ALWAYS AS IDENTITY)`, or
  `BY DEFAULT`, with the declared options except the start, as in
  `(INCREMENT BY 5)`. The counter goes on from where it was.
- A declared `START WITH n` is left out of that `MODIFY`, because Oracle
  restarts the counter there: on a column holding 1 to 3, `START WITH 2` makes
  the next insert fail with `ORA-00001`. Ptah warns about each such column on
  standard error, and a generated migration file carries the warning as a
  comment. To set the start, declare `START WITH LIMIT VALUE`, which starts
  after the highest value held, or run the `MODIFY` with `START WITH n` by hand
  once the value is free.
- A column declared without an identity, over one that has it, takes
  `MODIFY (id NUMBER(10) DROP IDENTITY)`. Oracle leaves the column nullable,
  unless it is a key column, so a declared `NOT NULL` or default follows in a
  second `MODIFY`.
- An identity declared on a column that exists without one is refused before
  anything runs. Oracle has no statement for it and answers `ORA-30673`. Add
  the column as a new column, or create the table again. The refusal names the
  first such column and stops there.

A changed option of a column declared `GENERATED ... AS IDENTITY` is a `MODIFY`
that names the options that differ, as in
`MODIFY (id NUMBER(10) GENERATED BY DEFAULT AS IDENTITY (INCREMENT BY 1 CACHE 20))`.
Oracle keeps an option the statement leaves out, so one the schema no longer
declares is set back to its default by name. The comparison leaves `START WITH`
out, for the reason above, and `schema inspect` writes every option that
differs from the default, the start included.

Oracle keeps the counter where it stands and refuses bounds that leave it out,
with `ORA-04007` or `ORA-04009`. An identity that turns from counting up to
counting down gets such bounds, and so does one that turns back. Ptah refuses the
change before a statement runs. Declare bounds that hold the old and the new
values, or turn the column in a migration of your own that restarts the counter:
`MODIFY (id GENERATED BY DEFAULT AS IDENTITY (START WITH -1 INCREMENT BY -1 MINVALUE -1000 MAXVALUE -1))`.

A column Oracle reads as `BY DEFAULT ON NULL` compares equal to one declared
`BY DEFAULT`.

Oracle keeps no `START WITH` for a sequence. The read reports `LAST_NUMBER`,
the next value the sequence issues, rounded up to the end of its cached block,
and `schema inspect` writes it as the start. A declared start the counter has
reached compares equal, so a sequence that has issued values plans nothing. A
start changed in the declaration compares the same way: on a sequence whose
next value is 21, a start raised from 1 to 10 plans nothing and reports no
warning, since Oracle keeps no start to compare it with. The counter keeps its
place, and the new start takes effect only where the sequence is created. A
declared start it has not reached, above `LAST_NUMBER` for an ascending
sequence, is a change, and the plan refuses it rather than move the counter.

A sequence declared with a cache of 0 is written `NOCACHE`, and a SQL schema
file for Oracle may write `NOCACHE` itself. Oracle stores it as a
`CACHE_SIZE` of 0, which is how the read reports it and how `schema inspect`
writes it back. Oracle answers `CACHE 0` and `CACHE 1` with `ORA-04010`, so a
declared cache of 1 or below 0 is refused before anything runs: declare 0 for
`NOCACHE`, or 2 or more. Measured on 21.3 and 23.26.3.

A SQL schema file also takes `NOCYCLE` and `NOORDER`. Removing `CYCLE`
from a cycling sequence plans `ALTER SEQUENCE … NOCYCLE` so the sequence
stops at its bound.

## What the release lines do differently

The `IF [NOT] EXISTS` guards are a 23-line feature. On 21 and 19c they are
refused, and the capability preset for each line reflects it, so a plan for one
of those servers omits them.

**Domains are a 23-line feature too**, and the only object where the lines
differ rather than the spelling of a guard. Oracle 21 and 19c answer
`ORA-00901` to `CREATE DOMAIN` and have no `ALL_DOMAINS` view. So a declared
domain is planned, rendered, read back and compared on 23, and on 21 and 19c it
is refused before any SQL, since a column typed by it would name a type the
server cannot create.

The `VECTOR` column type is a 23-line type, and Oracle 19c has no `JSON`
column type, which 21 added. Ptah writes either type as declared, so such a
column fails on a server that lacks the type, and no capability key refuses it
before the statement runs. On 19c, store JSON in a `CLOB` or `VARCHAR2` column
with an `IS JSON` check.

**A `KEEP SEQUENCE` grant reads back only on 23.** Every line takes
`GRANT KEEP SEQUENCE ON s TO r`, but before 23 no `*_TAB_PRIVS` view reports
it, because `TABLE_PRIVILEGE_MAP` has no row for the privilege. A plan could
never see the grant and would grant it again on every run, so on 21 and 19c a
declared `KEEP SEQUENCE` grant is refused before any statement runs. Grant it
outside the declaration there. A plan never removes a grant the read cannot
see, so a `KEEP SEQUENCE` grant made by hand on those lines stays in place.

A Go annotation declares an Oracle domain or object type with
`dialects="oracle"`: a `domain` or `composite` declaration without a scope is
a PostgreSQL type, and an Oracle plan refuses it. An SQL file or an HCL
document read for an Oracle target keeps its `CREATE DOMAIN` statements and its
`domain` and `composite` blocks as Oracle's, and so does an HCL block whose
`dialect` attribute names `oracle`. The SQL reader takes the statements Ptah
writes, `CREATE DOMAIN IF NOT EXISTS` and `CREATE OR REPLACE TYPE ... AS
OBJECT`, so a rendered schema reads back. `schema inspect` writes the blocks of
an Oracle database without a `dialect` attribute, since the document is
written for Oracle.

A plan creates the domains, then the object types, each by name, with a type
another one names first, before the tables, and drops them after the tables,
each before the types it names.
A declared comment is written as a SQL comment line before the creation:
Oracle stores no comment on a domain or an object type.

A domain is compared by its base type and its `NOT NULL`. The base type is
compared in the spelling the catalog keeps, so `INTEGER` and `NUMBER(*,0)`,
`TIMESTAMP` and `TIMESTAMP(6)`, `FLOAT` and `FLOAT(126)`, or `VARCHAR(10)` and
`VARCHAR2(10)` are one type each. Its `CHECK` and default are written when the
domain is created and never compared, since the catalog stores its own
spelling of both. A plan that changes a domain's base
type or `NOT NULL` is refused, naming the domain. Oracle has no statement for
either change: `ALTER DOMAIN` changes a domain's `DISPLAY`, `ORDER` and
annotations only, `DROP DOMAIN` answers `ORA-11502` while a column uses the
domain, and `DROP DOMAIN ... FORCE` takes the domain off its columns. Declare a
domain under a new name and type the columns by it, or drop and create the
domain by hand.

Domain reads preserve numeric precision and scale, including `NUMBER(*,0)`.
National character types use their character count, so `NVARCHAR2(10)` remains
ten characters when the catalog reports twenty bytes. `ALL_DOMAIN_COLS` has no
`CHAR_USED`, so a `VARCHAR2` or `CHAR` length whose bytes exceed its characters
reads as a length in characters, `VARCHAR2(10 CHAR)`; where the two are equal
the unit cannot be told and the length reads bare. The view reports a
`BOOLEAN` domain as `UNDEFINED`, and Ptah reads it as `BOOLEAN`; a domain over
another type the view reports as `UNDEFINED` is recorded as one the read
cannot describe.

A domain with a `DISPLAY` or `ORDER` expression or with annotations is
recorded as found and not described, since the domain model has no place for
them: described without them, it would read back and replay as a domain that
has lost them. A declaration that names such a domain plans nothing for it,
and the comparison reports it as undecided.

Two of Oracle's catalog behaviors decide whether a domain converges. A domain declared `NOT NULL` grows a `CHECK` of its
own, named by the server and numbered per database, and Ptah reads the
nullability off the column instead so the plan does not carry that constraint
back and forth. And `DROP TABLE` is rendered with `PURGE`: a dropped table
keeps its dependencies in the recycle bin, and a plan that drops a table and
then the domain its column was typed by answers
`ORA-11538 ... has dependent objects in the recycle bin` halfway through. The
alternative, `DROP DOMAIN ... FORCE`, is worse — with a live dependent it
succeeds and silently untypes the column.

A column a domain types is read as the domain. The column catalog reports
such a column by its base type, `NOT NULL` where the domain is, with the
domain's default, and with a copy of each domain constraint on the table. Ptah
reads `DOMAIN_NAME` from `ALL_TAB_COLS` and `ALL_CONSTRAINTS` and leaves those
facts to the domain, so a table whose columns a domain types plans nothing once
it is applied, and `schema inspect` writes the column with the domain as its
type.

A `NOT NULL` the column states itself stays: Oracle keeps it as a
constraint of the column. A default the column states itself cannot be told
apart from the domain's, since Oracle refuses a different one (`ORA-11501`),
so it reads as the domain's. A declaration that states the domain's default on
the column again plans nothing, and a plan writes such a column without it. A
column typed by a domain of another schema, or by one the read cannot describe,
keeps its base type.

`ptah db drop-all` drops the account's domains after its tables and object
types. A domain made by `CREATE FLEXIBLE DOMAIN` names the domains it chooses
from, and `DROP DOMAIN` answers `ORA-11502` for one of those while it exists,
so each domain is dropped after the domains that reference it. The cleanup
writes `DROP DOMAIN` without `FORCE`, which would take the domain off any
column still using it.

The cleanup plan `ptah db drop-all` reports is the cleanup's own list: every
table, view, materialized view, sequence, synonym, trigger, type and domain
the account owns, Ptah's revision tables included, each with the statement the
cleanup runs, in the order it runs them.

Oracle keeps some objects in tables of their own and lists them beside yours:
the table a materialized view holds its rows in, a materialized view log
(`MLOG$_<table>`) and its temporary table (`RUPD$_<table>` on Oracle 19c),
the storage of a nested table column, the overflow segment
and the mapping table of an index-organized table, and the tables behind a
domain index or a vector index. Such a table comes and goes with its object. So
no plan, inspection or cleanup holds it, and a grant on it is left as it is. A
read lists it in the note on tables it does not describe.

A schema that declares such a table, such as `CREATE TABLE MLOG$_ORDERS`, plans
nothing for it where the database holds the table, and a warning says that the
statement can go. Where the database does not hold it, the plan is refused before
the first statement: create the object that has the table, for example with
`CREATE MATERIALIZED VIEW LOG ON orders`, and remove the statement. A
table a materialized view was made of with `ON PREBUILT TABLE` is yours: Oracle
keeps it when the view is dropped, and `db drop-all` drops it after the view.

## Column collations

A column declares its collation after its type, in every source: `COLLATE
BINARY_CI` in SQL, `collate: BINARY_CI` in YAML, `collate = "BINARY_CI"` in HCL,
and `platform.oracle.collate="BINARY_CI"` in a Go annotation.

```sql
CREATE TABLE customers (
  id NUMBER PRIMARY KEY,
  email VARCHAR2(200) COLLATE BINARY_CI
);
```

Oracle takes a column collation on `VARCHAR2`, `NVARCHAR2`, `CHAR` and `NCHAR`
columns only. A collation on `CLOB` answers `ORA-43912`, and one on a number,
`RAW`, date or `JSON` column answers `ORA-43911`; Ptah refuses both from the
declaration, before it writes a statement.

### The database has to run EXTENDED

Oracle accepts a column `COLLATE` only where the parameter `MAX_STRING_SIZE` is
`EXTENDED`. A database that runs `STANDARD` answers every `COLLATE` with
`ORA-43929`. Oracle Autonomous Database starts with `EXTENDED`; the
`gvenzl/oracle-free` image and a self-managed database start with `STANDARD`.

Ptah reads the setting from `DATABASE_PROPERTIES` when it connects. The
Oracle images grant that view to `PUBLIC`, and a database can revoke the grant.
When the account cannot read the view, Ptah still connects and every command
that declares no collation runs as before; the setting is then unknown, and a
declared collation reaches the server, which answers `ORA-43929` on a `STANDARD`
database after the statements before it have applied. On a `STANDARD` database
the account can read, a declared collation is refused by name before the first
statement runs:

```text
error: generate schema apply operations: render column c: unsupported feature: oracle: column "c" declares collation BINARY_CI, and this database runs with MAX_STRING_SIZE=STANDARD, which refuses a column collation (ORA-43929); convert the database to MAX_STRING_SIZE=EXTENDED, or remove the collation
```

Oracle commits each statement of a plan, so the refusal has to come first: the
server's own error would arrive after the statements before it had applied.
`ptah schema render` has no database to ask and writes the collation as
declared. For the same reason an offline render cannot check that a collation
name exists.

To convert a pluggable database that holds no data of value, run this as
`SYSDBA`. The change is one way, and Oracle documents no conversion back:

```sql
ALTER PLUGGABLE DATABASE FREEPDB1 CLOSE IMMEDIATE;
ALTER PLUGGABLE DATABASE FREEPDB1 OPEN UPGRADE;
ALTER SESSION SET CONTAINER=FREEPDB1;
ALTER SYSTEM SET MAX_STRING_SIZE=EXTENDED;
@?/rdbms/admin/utl32k.sql
ALTER SESSION SET CONTAINER=CDB$ROOT;
ALTER PLUGGABLE DATABASE FREEPDB1 CLOSE IMMEDIATE;
ALTER PLUGGABLE DATABASE FREEPDB1 OPEN;
```

### What a read reports

The read takes each column's `COLLATION` from `ALL_TAB_COLS` and the table's
`DEFAULT_COLLATION` from `ALL_TABLES`. A character column that names no
collation reads `USING_NLS_COMP`, and Ptah reports it as holding none. Names are
upper case, as the catalog stores them. A column in a table with a
`DEFAULT COLLATION` reads that collation as the one it compares with, and is not
reported as declaring it, because the catalog cannot say whether the column
named it. Ptah does not write `DEFAULT COLLATION`; it reads the table's value
only to tell the two cases apart. A declaration that restates the table's
default holds, and the plan is empty. Declaring `USING_NLS_COMP` on such a
column is a change: the column then names the collation itself.

An index over a column with a collation is a function-based index in the
catalog, and its key is listed under a hidden column, `SYS_NC00004$`, with the
expression `NLSSORT("C",'nls_sort=''BINARY_CI''')`. Ptah reads the key as the
column it names, so a declared index over the column matches and plans nothing.

### A collation name has to exist

A collation is a sort that `V$NLS_VALID_VALUES` lists for `PARAMETER='SORT'`
(`BINARY`, `FRENCH`, `GERMAN` and the rest), with `_CI` or `_AI` after it, or
`USING_NLS_COMP`. `BINARY_CI` and `BINARY_AI` follow from `BINARY`. Oracle
answers any other name with `ORA-12746`, including `USING_NLS_COMP_CI` and the
`_CS` forms. A YAML or HCL schema shared with MySQL that names `utf8mb4_bin`
therefore fails on Oracle, and without a check it fails after the tables
created before the column have committed.

A connected plan reads the list when it connects and refuses an unknown name
before the first statement, naming the column and the table. If the account
cannot read `V$NLS_VALID_VALUES`, the check is left to the server and Ptah
writes a warning that says so. `ptah schema render` has no database to ask and
cannot check the name.

### What a plan does

A declared collation is compared with the one the column holds, ignoring case.
A column that declares none is not compared, since it holds `USING_NLS_COMP` or
its table's default and a change would restate the column on every run. To
return a column to `USING_NLS_COMP`, declare `USING_NLS_COMP`.

A change is one statement, and the collation is the only thing it restates:

```sql
ALTER TABLE customers MODIFY (email VARCHAR2(200) COLLATE BINARY_AI);
```

The change is refused, naming the object, while the column belongs to an index,
a primary or unique key, a foreign key, a `CHECK`, or the expression of a
generated column. Oracle answers these with `ORA-43923` or `ORA-43922`, and a
plan that stopped there would leave the statements before it applied. A key
written on the column itself (`pk VARCHAR2(10) PRIMARY KEY`, `u VARCHAR2(10)
UNIQUE`) counts, although Oracle names it and Ptah reads it as a flag of the
column. Drop the object, apply the collation change, and declare the object
again in a later migration. A function-based index holds the column when an
expression of its key names it, such as `UPPER(email)`, quoted or not. The read
lists the key under a hidden column, `SYS_NC00006$`, and Ptah takes the
expression from `ALL_IND_EXPRESSIONS`.

A plan adds columns before it changes them, so a generated column or an inline
`CHECK` that the same plan adds over the column holds it as well, and the plan
is refused. Apply the collation change first and add the column in a later
migration. An index or a table-level `CHECK` the plan adds comes after the
change and holds nothing yet.

A key part with `DESC` over a collated column answers `ORA-54034` when an index
or key created before it holds the column in an ascending part: `(c)`, `(c, d)`,
`(d, c)`, a `UNIQUE` or a `PRIMARY KEY` on the column. It is accepted as the
first index over the column, and after indexes that hold the column only as
`DESC`, in any shape (`(c DESC)`, `(d, c DESC)`, `(c DESC, d)`). A function-based
index such as `UPPER(c)` holds nothing, and a `UNIQUE` constraint added after the
`DESC` index is accepted.

A plan creates the new indexes of a table in name order, byte order of the name
as declared, after the keys of a `CREATE TABLE` or an `ADD COLUMN` and before a
constraint it adds with `ALTER TABLE`. Ptah follows that order and refuses a new
index with a `DESC` part over a collated column when an ascending key holds the
column by then, naming the index that does. Indexes the database already holds
come first, and an index the database already holds is not created again. To get
the shape, name the `DESC` index so it sorts before the ascending one, drop
`DESC` from the part, or apply the ascending index in a later migration.

An index key the catalog lists as `NLSSORT("C",'nls_sort=''BINARY_CI''')` is the
column's own key only where `C` holds `BINARY_CI`. The same expression over a
column that holds another collation is an index you wrote, and Ptah reads it as
a function-based index.

## Object types

**A composite type is Oracle's object type**, and the spelling is the whole
difference. PostgreSQL's `CREATE TYPE t AS (a NUMBER)` is *accepted* here and
creates nothing usable — `USER_TYPES` reports `ATTRIBUTES 0` with
`INCOMPLETE YES`, `USER_OBJECTS` reports `INVALID`, and the driver returns no
error at all. Ptah writes `CREATE OR REPLACE TYPE t AS OBJECT (...)`, which is
the statement that creates one, and reads it back from `ALL_TYPES` and
`ALL_TYPE_ATTRS`.

Oracle folds bare names of domains, object types and attributes to uppercase.
An object type can declare `"id"` beside `ID`. Declaring `id` beside `ID`
repeats the same attribute and Ptah refuses it.

Ptah models the attributes of an object type and not its methods. A SQL schema
file whose attribute list holds a `MEMBER`, `STATIC`, `MAP`, `ORDER` or
`CONSTRUCTOR` method is refused at the method. A database read reports a type
with methods as one it cannot describe.

Oracle takes an attribute named `member`, `map`, `static`, `final`,
`constructor` or `order` only in double quotes. A bare one leaves the type
invalid, and Oracle reports no error. Write such a name in quotes. Ptah writes
it in quotes too.

Ptah compares attributes in order, by their stored names and the types
the catalog reports. So `NUMERIC(5,2)` and
`DECIMAL(5,2)`, `VARCHAR(10)` and `VARCHAR2(10)`, or `TIMESTAMP` and
`TIMESTAMP(6)` agree. One whose attributes changed is replaced with the same statement,
which Oracle refuses with `ORA-02303` while a column uses the type.

Columns and attributes keep a foreign type's schema, quoted mixed-case
names and `REF`. Types in the same schema and `XMLTYPE` read without an
owner. On a domain or attribute, `CHARACTER VARYING` agrees with `VARCHAR2`,
`DEC` with `NUMBER` at the same precision and scale, and `BOOL` with
`BOOLEAN`. A catalog `VECTOR` without dimensions agrees with `VECTOR(3)`.

Object attribute reads preserve `DECIMAL` precision and scale, including a
negative scale. An unconstrained `FLOAT` remains `FLOAT`. A `TIMESTAMP` keeps
its fractional precision, an `INTERVAL` its two precisions, and a `VARCHAR2` or
`CHAR` length its unit, which `ALL_TYPE_ATTRS` reports in `CHAR_USED`. The
catalog names the time zone forms `TIMESTAMP WITH TZ` and
`TIMESTAMP WITH LOCAL TZ`, which no statement accepts, and the read writes
them out as `TIMESTAMP(6) WITH TIME ZONE` and
`TIMESTAMP(6) WITH LOCAL TIME ZONE`. SQL schema files accept the full local
time zone spelling with or without an explicit fractional precision.

The read describes the subset the model can carry, and records the rest as
found and not described rather than flattening it:

- an object type with a method, a subtype, a `NOT FINAL` or `NOT INSTANTIABLE`
  type, a collection type (`VARRAY`, `TABLE OF`) and an incomplete shell;
- on 23, a domain of several columns, an enumeration domain (`AS ENUM`) and a
  domain made by `CREATE FLEXIBLE DOMAIN`.

Describing one by its attribute list or its first column alone would say a
replay produces the same type when it produces a different one. A declaration
that names such a type plans nothing for it: the comparison reports it as
undecided, because `CREATE OR REPLACE TYPE` would replace the type the schema
holds. `schema inspect --format sql` writes a comment for each one.

Replacing a type a column uses answers `ORA-02303` and changes nothing — the
server declining to leave that column naming a shape it no longer has, which
is kept rather than forced.

## Synonyms

A synonym is declared with `//ptah:schema:synonym` or the HCL `synonym` block,
as on SQL Server, and the same declaration renders on both targets. Ptah
writes `CREATE SYNONYM`, reads the schema's own synonyms back from
`ALL_SYNONYMS`, and changes the target in one statement with
`CREATE OR REPLACE SYNONYM`. SQL Server must drop and recreate the alias,
so only SQL Server leaves a gap between statements.

Oracle records the target's owner even when the statement left it out, so a declared
`orders` and a stored `APP.ORDERS` are one target for a connection whose schema
is `APP`. A synonym through a database link is left as it is: a declaration has
no place for the link. If a declaration names that synonym, comparison
reports why it cannot decide the change. Every schema source must name a
local object or `schema.object`. A quoted object name may contain `@`.
Public synonyms belong to `PUBLIC` and are outside the read.

The name and the target of a synonym follow the naming rule of tables. `CREATE
SYNONYM "aL" FOR "mixedCase"` declares the alias stored as `aL` for the object
stored as `mixedCase`, and `aL` without quotes is the alias `AL`. In HCL and in
a Go annotation the quotes are part of the value: `synonym "\"aL\""` with
`target = "\"mixedCase\""`.

A SQL schema file declares a synonym with `CREATE [OR REPLACE] SYNONYM name FOR
target`, the statement `schema inspect --format sql` writes, so an inspected
file applies to another account and plans nothing on the one it came from. Like
an HCL document, a SQL file describes every synonym of the schema: a synonym
the database holds and the file leaves out is dropped. The target is
`[schema.]object`, each part a plain or a double-quoted name, and text after it
is refused with its line and column, as Oracle refuses it. `CREATE PUBLIC
SYNONYM` and a target through a database link are refused.

A migration plan creates and retargets synonyms before the routines and tables,
and drops them after; `schema render` writes them before the routines too.
Oracle does not need the target to exist, while a routine whose signature names
a synonym does. Created without it, the routine is
`INVALID`, the server reports no error, and `ALL_ARGUMENTS` lists none of its
arguments, so every later plan would replace it.

A synonym created before the table it names reads `INVALID` in `USER_OBJECTS`
once the table exists. So the plan compiles each synonym it creates or
retargets after the tables, views and routines, with a block that runs `ALTER
SYNONYM ... COMPILE` only where `ALL_OBJECTS` holds the synonym `INVALID`:
compiling a valid synonym marks the routines that name it `INVALID`. `schema
render` writes no such block, so a synonym its output creates before its table
stays `INVALID` until its first use, when Oracle validates it again.

Go export preserves synonym names, schemas, targets, and declaration comments,
binds the alias to Oracle and SQL Server, and refuses incomplete coverage and a
target scope the annotation cannot preserve.

## Views that read other views

Oracle checks a view's query when it creates the view, so Ptah creates each
view after the views it reads and refuses views that read one another. The
[MySQL page](../mysql/#views-that-read-other-views) says what counts as a read.

## Virtual columns

Oracle stores a rewrite of a virtual column's expression: `price * qty` as
`"PRICE"*"QTY"`, and `CASE WHEN n BETWEEN 1 AND 9 THEN 1 END` with two
comparisons in place of `BETWEEN`. Two texts that differ only in spaces,
comments, the spelling of names and parentheses that group nothing are one
expression. For any other pair only the server can say whether the declared
expression is the one it holds.

`ptah schema compare` asks a dev database, given with `--dev-url` or as `dev` in
the project file: it creates a table there with the declared columns, reads the
stored expressions and drops the table. The probe keeps the column types
and expressions but omits constraints. It can run without the referenced
tables or alongside constraints of the same names. If Oracle refuses to
create the table, comparison stops and names the columns it could not
compare. Without a dev database the report names
the columns it could not compare, and `--exit-code` exits 1:

```text
No differences planned, but 1 expression could not be compared:
  generated column items.total
```

`schema apply`, `schema plan`, `schema diff`, `schema drift` and
`migrations generate` do not ask. They plan nothing for such a column, and a
warning on standard error names it. An expression declared as `ptah schema
inspect` prints it needs no dev database.

## Indexes

Ptah compares an index of one name by its uniqueness and by its keys, their
order and their direction. Oracle changes none of these in place, so a changed
index is a `DROP INDEX` and a `CREATE INDEX`. The two statements commit apart,
and the table has no such index until the second one ends.

A key can be an expression without parentheses, such as `UPPER(name) DESC`.
Oracle stores a rewrite of it, as it does for a [virtual column](#virtual-columns).
Ptah plans a new index where the two texts are two expressions: another column,
function, format, operator or value. Oracle writes some constructs in other
words, such as `IN (1, 2)` as two comparisons, a date literal as a call of
`TO_DATE`, and `CONCAT` as `||`. Where one of those may explain the difference, as
for `CASE WHEN status IN (1, 2) THEN id END`, Ptah plans nothing and names the
index as one with an expression it could not compare. Such an index does not make
`schema compare --exit-code` exit 1. To settle it, declare the expression as
`ptah schema inspect` prints it.

Oracle lists some keys by another name than the statement gave them. On 23 an
index over the expression of a virtual column is listed by that column, so
`ptah schema inspect` prints the column. Ptah reads both spellings as one key.

## Column names of a view

Oracle keeps the query of `CREATE VIEW v (x, y) AS SELECT id, b FROM t` and not
the list of names, which only the columns of the view show. Ptah reads the
names from there and writes them into the query, as
`SELECT id AS X, b AS Y FROM t`. A view whose names cannot be written into its
query is named as one with a property the read does not describe; see
[Properties the read names and does not describe](#properties-the-read-names-and-does-not-describe).

A schema file that states the query without the names declares a view with the
names of the query, and a plan for it replaces the view. A warning then names
the columns the view has and the ones it gets. A file that an earlier version of
Ptah wrote with `schema inspect` is one of these. Inspect the database again
after an upgrade, before you apply such a file.

Oracle creates no view with an expression that has no name, or with two columns
of one name. A plan that creates or replaces such a view is refused before its
first statement: state the column list, or give each expression an alias. In a
materialized view Oracle names such an expression itself, and Ptah leaves that
name out of the query.

## Views with a check option

`WITH CHECK OPTION` at the end of a view's query, or `with_check: true` in YAML,
makes Oracle refuse a row written through the view that the view does not show.
Oracle keeps the clause in the text of the view, and Ptah reads it back as the
view's check option, so a second plan is empty. A name given to the option,
`WITH CHECK OPTION CONSTRAINT name`, is not in that text: Ptah reads it from
`ALL_CONSTRAINTS` and keeps it. `WITH READ ONLY` is kept as part of the query.

## Foreign keys between accounts

Oracle reads a referenced table written without a schema in the schema of the
session, the connected user's, whichever account the referencing table is of.
Measured on 23.26 as `PTAH`, `REFERENCES users` in `CREATE TABLE app.orders`
is a key to `PTAH.USERS`, also beside an `APP.USERS`. Ptah reads the reference
the same way: a table declared without a schema is in that schema, so the key
goes to the declared `users` and not to `app.users`. On a connection, a table
declared as `ptah.users` is found too. Without one, as in `ptah schema render`,
Ptah does not know the account, and only a table declared without a schema is
known to be in it.

Where the session's schema declares no such table, the server answers
`ORA-00942`. Ptah then takes the table of the referencing table's own schema, or
the only declared table of that name, and the plan writes its schema, so it
names the same table whichever account runs it. Write the schema in the
reference, `REFERENCES app.users (id)`, to state it in the file. A reference that
leaves several tables of other schemas is refused, and the error names one.

The owner of the referencing table needs the `REFERENCES` privilege on a table
of another account, and Oracle answers `ORA-00942` without it. Declare it in the
file, `GRANT REFERENCES ON users TO app;`, and the plan runs the grant before it
adds the key. `PUBLIC` gives the privilege to every owner. Oracle takes no grant
from an account to itself (`ORA-01749`), so a key of the connected account to
`app.users` needs `GRANT REFERENCES ON app.users TO PUBLIC;` in the file, or a
grant another account ran before.

## Unique keys

A column gains its `UNIQUE` with `MODIFY (a ... UNIQUE)` and loses it with
`DROP UNIQUE (a)`, since Oracle names the key. A foreign key the plan drops
over that key goes first. A column of a key over several columns is not unique
by itself.

Oracle holds one primary or unique key per ordered column list of a table and
answers a second key over the same list with `ORA-02261`. `(a, b)` and `(b, a)`
are two lists. A file that declares two keys over one list is refused before
any statement runs, for example a column written `PRIMARY KEY UNIQUE` or a
`UNIQUE` over the primary key's columns. A plan that replaces a key with
another over the same list drops the old key first, including the key Oracle
named for a column alone. Oracle refuses to drop a key a foreign key
references (`ORA-02273`), so such a foreign key is dropped before the key and
added back over the new one. A primary key added to an existing table is
written with its declared name, or `<table>_pkey`, so a later file and a
rollback drop it by that name. When comparing files, Ptah matches
unquoted column references regardless of case, so `REFERENCES p (A)`
depends on a key over `a`.

## Primary keys on columns

A primary key written on a column is the table's key, and a `MODIFY` leaves it
as it is. A column that gains the key is planned as `ADD CONSTRAINT t_pkey
PRIMARY KEY (id)`. A column that loses a key Oracle named is planned as `DROP
PRIMARY KEY`, which finds the key without a name. A key a declaration names is
dropped by that name.

A plan that drops a column of the primary key drops the key first and the
column after it. Oracle refuses `DROP COLUMN` on a column of a key over several
columns with `ORA-12991`, and drops a key with its only column, so a `DROP
CONSTRAINT` after that drop answers `ORA-02443`.

A primary key makes its columns NOT NULL by itself, and a `NOT NULL` written
beside it is a second constraint: `id NUMBER(10) NOT NULL PRIMARY KEY` holds
the key and a server-named `"ID" IS NOT NULL` check. Ptah leaves a key
column's NOT NULL to the key. `CREATE TABLE` writes `id NUMBER(10) PRIMARY
KEY` whether the declaration says `NOT NULL` or not, and a plan that makes a
nullable column the key writes only `ADD CONSTRAINT t_pkey PRIMARY KEY (id)`.
The schema model does not tell the two declarations apart, and a table whose
key columns hold a check of their own compares clean against either.

The key's removal makes a column nullable that holds no NOT NULL of its own.
The read marks such a column, and a plan that drops its key and declares it
`NOT NULL` states `MODIFY (id NUMBER(10) NOT NULL)` before the drop. Stated
after it, the same clause answers `ORA-01442` on a column that holds its own.

A table holds one key, so a plan that replaces a key with one over other
columns drops the old key before it adds the new one. Oracle answers the other
order with `ORA-02260`. The rollback adds a dropped key back over the columns
it held, named `<table>_pkey` when Oracle named it. A column that was NOT NULL
only through that key gets no `MODIFY ... NOT NULL` from the rollback: the key
makes it NOT NULL again, and the `MODIFY` would leave a server-named
`"ID" IS NOT NULL` check the table did not hold before. A column that held a
NOT NULL of its own beside the key gets it back. The rollback of a plan that
made a nullable column the key drops the key, which makes the column nullable
again, and writes no `MODIFY (id NULL)`, which answers `ORA-01451` once the
key is gone.

A declared primary key name over the columns the live key holds is a rename:
the plan writes `ALTER TABLE t RENAME CONSTRAINT pk1 TO pk2`, and a foreign key
over the key stays. A key the schema leaves unnamed keeps the name it holds, and a
name declared over a key Oracle named itself is not compared, because the read
describes that key only on its columns.

A constraint name is unique in the account, so the rename waits for the statement
that frees the name: the rename of another key, a dropped constraint, or the
`DROP TABLE` of the table that holds it. It goes ahead of a statement that takes the
old name, such as the `CREATE TABLE` of a rollback. Oracle names the index of a key
after the key and leaves it at a rename. Where the plan needs the old name for
another index, it renames the key's index too, if the index has that name. A
later migration that gives the old name to another key or index meets the index
with `ORA-00955`: put `ALTER INDEX pk1 RENAME TO pk2` in front of it.

Ptah refuses a rename before a statement runs when no order works: two keys that
trade names, a name that another constraint of the account keeps, also one of a
table `--exclude` hides, and a plan that creates a table under the old name and drops
another under the new one. The refusal names the migration to make first.

A primary key over several columns that has no name in the schema has one that
Oracle chose. `schema inspect` writes it as `PRIMARY KEY (b, a)` with no name,
and a rollback adds a dropped one back over the same columns, both in key
order. The index behind the key begins with its first column, so the order
decides which queries it serves.

## Constraints that defer their check

A primary key, a `UNIQUE` and a table's `CHECK` can be `DEFERRABLE`, with
`INITIALLY DEFERRED` or `INITIALLY IMMEDIATE`, as a foreign key can. Ptah writes the clause and
reads it back from `ALL_CONSTRAINTS`, measured on Oracle Free 23. A primary
key Oracle named itself is compared through the table's column flags, which
cannot defer, so a deferrable one is compared as the table's key instead.
Name a deferrable `UNIQUE`: Oracle names an unnamed one `SYS_C<n>`, which
differs in every database. A change of deferral is a drop and an add. A key
that does not defer reads back with no deferral clause, so an inspected file
compares clean with its account.

A `CHECK` written on a column takes a deferral clause as a table's does, and
one that defers is compared as a table's `CHECK`. Oracle fixes a `CHECK`'s
deferrability when it creates it, so one whose deferral differs from the
declaration is replaced. The plan adds the new `CHECK` before it drops the old
one: a named one under a temporary name, renamed to the declared name after the
drop. Oracle commits each statement, so a row that refuses the new `CHECK`
stops the plan with the old one still in place. The temporary name is the same
on every run for one table and constraint, so the next plan drops a `CHECK` a
stopped run left under it before it adds the new one again.

No declaration disables a `CHECK` or a foreign key, or leaves its rows
unchecked, so the parser refuses `DISABLE` and `NOVALIDATE`. One the account
holds `DISABLE`d, or `ENABLE NOVALIDATE`d, whose definition is the one declared
is enabled in place with `ALTER TABLE ... ENABLE VALIDATE CONSTRAINT`. A row
the constraint refuses fails the statement, with `ORA-02293` for a `CHECK` and
`ORA-02298` for a foreign key, and the constraint stays as it was:

```text
error: apply schema changes: failed to execute SQL statement: oracle: SQL execution failed: ORA-02293: cannot validate (APP.CK_QTY) - check constraint violated
 error occur at position: 46
SQL: ALTER TABLE ORDERS ENABLE VALIDATE CONSTRAINT CK_QTY
```

Every later apply plans the same statement and fails the same way, because the
declaration says the rows are checked and the database says they are not.
There are two remedies. Fix the rows the constraint refuses, and the next apply
validates it. Or leave the constraint out of the comparison by its stored name,
`--exclude 'ORDERS.CK_QTY[type=check]'` for a `CHECK` or `[type=foreign_key]`
for a foreign key, and the apply leaves it unvalidated.

A generated rollback leaves enabled a constraint its migration enabled, since
no plan on Oracle disables a constraint.

## Functions and procedures

**Functions and procedures** are rendered, read back and planned on both lines.
Their body is PL/SQL, which is what the declaration says:

```go
//ptah:schema:function name="fn_double" params="p IN NUMBER" returns="NUMBER" language="plsql" body="BEGIN RETURN p * 2; END;"
```

A declaration that omits `language=` is in PL/SQL, the target's own language,
and one that omits `security=` runs as `AUTHID DEFINER`, the server's own
default.
One that declares another language, such as `plpgsql`, is named by the renderer,
which creates nothing rather than writing a body this server cannot run.
`volatility="STABLE"` is refused, because Oracle reports determinism as `YES` or
`NO` only: `IMMUTABLE` is the `DETERMINISTIC` clause and `VOLATILE` is its
absence, and there is no third cell that does not either lie to a function-based
index or diff forever.

A parameter may have a default value, written `DEFAULT 1` or `:= 1`.
`ALL_ARGUMENTS` reports whether a parameter has a default. Ptah reads the
value from the routine text in `ALL_SOURCE`. For wrapped routines or headers
with conditional compilation, Ptah reports the routine and omits the value.

A schema file that omits an existing default causes Ptah to replace the
routine without it. The command warns about the lost default. Inspect the
database again before applying a file that omits defaults you want to keep.

A SQL schema file reads the routines `schema inspect --format sql` writes:
`CREATE [OR REPLACE] FUNCTION` or `PROCEDURE`, parameters with their modes and
default values, `RETURN` and its type, `AUTHID DEFINER` or `AUTHID CURRENT_USER`,
`DETERMINISTIC`, and the body after `IS` or `AS` through the semicolon after
its `END`. The body is kept as written. Any other header clause, such as
`PARALLEL_ENABLE`, `RESULT_CACHE` or `ACCESSIBLE BY`, is refused by name, since
Ptah could neither write it nor compare it back. A conditional compilation
directive in the header, before `IS` or `AS`, is refused and the error names
it: the compilation flags choose which header the server creates, so the file
cannot state one. A directive inside the body is kept as body text.

Ptah takes argument and return types from `ALL_SOURCE` where it can read
the header. This keeps `NOCOPY`, PL/SQL names such as `INTEGER` and
`PLS_INTEGER`, and references such as `users.name%TYPE` and `users%ROWTYPE`.
If the source does not supply a type, Ptah uses `ALL_ARGUMENTS`.

A parameter or a result may be a user-defined type, such as a nested table, a
varray or an object type. The read names it as a declaration writes it:
`rv_nums` for a type of the schema read, `pk.tt` for a type declared in a
package, `sys.odcinumberlist` for a type of another schema, and `"MyColl"` for
a type created under a quoted name. A type named through a synonym keeps the
synonym's name: `ALL_ARGUMENTS` reports the synonym, with `PUBLIC` or the schema
read as `TYPE_OWNER`, so a declaration that writes `odcinumberlist` through a
public synonym and one that writes `sys.odcinumberlist` both read back as
written. `ALL_ARGUMENTS` reports such a type's kind
in `DATA_TYPE` and its name in `TYPE_OWNER`, `TYPE_NAME` and `TYPE_SUBNAME`, so a
function declared `returns="rv_nums"` compares equal to the one it created.

A standalone routine has no overloads. A schema that declares two functions, or
two procedures, of one name with different parameters is refused before any
statement is planned. Ptah writes `CREATE OR REPLACE`, and on Oracle 23.26 the
second statement replaces the first without an error: one routine is left,
holding the second body, and a call with the first one's arguments fails with
`PLS-00306`. A function and a procedure of one name are refused too, because
Oracle keeps both in one namespace and answers `ORA-00955` to the second.

A body change to a function or procedure uses `CREATE OR REPLACE` without a
preceding `DROP`. Both migration directions keep the routine's object grants,
including grants to undeclared users and roles and a user's `WITH GRANT
OPTION`. This also works for an ordinary owner without access to `DBA_ROLES`:
the replacement preserves the grants in the database without reading and
granting them again. Explicit changes to privileges still apply.

Oracle stores a function, procedure, package, package body, type, type body,
trigger or `FORCE` view whose text does not compile, marks it `INVALID`, and
answers the `CREATE` with success; the driver reports no error. A unit may be
`INVALID` only until a later statement runs: a routine created before the
routine it calls compiles once the callee exists. So `schema apply` and
`migrations up` judge such a unit at the end of the run, after the last
statement of the apply or of each migration file and before the revision is
recorded. Each unit that is still `INVALID` is compiled again with `ALTER ...
COMPILE`, and the run fails on a unit that still does not compile, naming it
and its first five errors from `ALL_ERRORS` with their line and column.

The unit stays in the schema, `INVALID`, because Oracle commits DDL and nothing
can undo the statement. `schema apply` also creates a routine after the
routines its code names, and since PL/SQL calls a routine with no arguments
without parentheses, a bare name counts. Two standalone functions that call
each other cannot both compile: on Oracle 23.26 both stay `INVALID` after a
compile, so such a pair belongs in a package.

The semicolon that closes a PL/SQL block belongs to the block, not the client,
so Oracle's own tooling ends one with a `/` on the next line.
A `CREATE` handed to the server without it returns **no error at all** and
leaves the object `INVALID`: `USER_TRIGGERS` still reports such a trigger
`ENABLED`, and `USER_PROCEDURES` omits the routine. Ptah keeps that
semicolon on every statement it sends.

A migration file may keep the `/` lines of a script written for SQL*Plus or
SQLcl. A desired-schema file may keep one only directly after a trigger, a
function or a procedure; after any other statement those clients run the
statement a second time, and `schema render` refuses the line. A line
holding only `/`, with nothing but spaces beside it, ends the statement before
it and is sent nowhere, as those clients read it. A statement still open there
ends there, and after a block whose semicolon already ended it the line ends
nothing more.

Without the line, a function, a procedure, a trigger, a package, a package body
and a type body each end at the semicolon after the `END` of their outermost
block. A package body runs past the `END` of each of its subprograms to the
`END` of the package, and a compound trigger past the `END` of each timing
point, such as `END BEFORE STATEMENT`. A call spec, such as `FUNCTION f RETURN
NUMBER AS LANGUAGE JAVA NAME '...'`, holds no block and ends at its own
semicolon, standalone or inside a package body. The `EDITIONABLE` and
`NONEDITIONABLE` that `DBMS_METADATA.GET_DDL` writes after `CREATE OR REPLACE`
do not change where a migration statement ends. In a desired schema, Ptah
accepts `EDITIONABLE` on a function, procedure or trigger. It refuses
`NONEDITIONABLE` and `IF NOT EXISTS` on those declarations because it cannot
represent their effects.

`FUNCTION` and `PROCEDURE` start a subprogram only as the first word of a
declaration in a declaration section, after modifiers such as `MEMBER` or
`CONSTRUCTOR`. SQL reserves neither word, so a statement in a body may select a
column named `FUNCTION` with an `IS NULL` condition, and the unit still ends at
its last `END`. A `CASE` expression followed by an operator, as in `CASE ... END
|| CASE ... END`, ends at its own `END`, and the next `CASE` opens another. An
`AS` or an `IS` inside a unit's parameters, such as the `AS` of `CAST(1 AS
NUMBER)` in a default, opens nothing.

A conditional compilation directive opens and closes no block. The server
compiles one branch of a `$IF ... $THEN ... $ELSIF ... $ELSE ... $END`, so
each branch is read from the point where the `$IF` stands. A subprogram after
`$END` is a declaration, as it would be with no directive before it. Each
branch may also hold its own header for one body. A semicolon inside an open
branch ends no unit, so a unit whose branches each end its outermost block,
as in `$IF $$a $THEN RETURN 1; END; $ELSE RETURN 2; END; $END`, runs to the
`/` line after `$END`. A condition, and the message of `$ERROR ... $END`, are
not read as code. An inquiry directive, such as
`$$PLSQL_UNIT`, is a word: Oracle has no dollar quotes, so `$$` opens no
string.

A `q'[...]'` or `nq'[...]'` literal is one string, as Oracle reads it. It ends
at the closing form of its delimiter followed by a quote, so a semicolon or an
apostrophe inside it ends nothing. The brackets `[]`, `{}`, `()` and `<>` close
with their mates, and any other delimiter closes with itself.

An anonymous block starts with `BEGIN` or `DECLARE`, optionally preceded by
labels such as `<<backfill>>`. Ptah sends the whole block, including the
semicolon after its outermost `END`. A block
that would end the transaction the migrator holds is refused, as a `COMMIT`
statement is. Ptah reads a block in a transactional file this way:

- A block that commits, rolls back or sets a savepoint where one of its
  statements starts is refused. So is a block that calls a procedure of
  `DBMS_TRANSACTION`, and a `CALL` of one.
- A literal that `EXECUTE IMMEDIATE` runs is read as the statement it holds, a
  `q'[...]'` literal included: a literal that holds an anonymous block is
  refused only when a statement in that block would be.
- Literals joined with `||` are read as the statement they spell, so
  `'COM' || 'MIT'` is a `COMMIT`.
- A concatenation with a variable or a call in it is read by its first word,
  where its first literal holds that word whole and the word cannot start
  transaction control, a block, a `CALL` or a `SET`:
  `'ALTER TABLE t DROP CONSTRAINT "' || name || '"'` is an `ALTER TABLE`.
- Any other computed text, and any member of `DBMS_SQL`, is refused, and the
  error names the construct: the text is computed when the block runs, so Ptah
  cannot read whether it commits. A file that needs one runs without a
  transaction, with `-- atlas:txmode none`.
- A procedure that commits, or a synonym of `DBMS_TRANSACTION`, is called by
  name and is not read.

The JavaScript code of an inline MLE call spec, `AS MLE LANGUAGE JAVASCRIPT {{
... }}`, is sent as written, with the semicolons and quotes it holds. Measured
on 23.26.3, Oracle takes the opening delimiter up to the next whitespace and
ends the code at the first occurrence of the closing one, even inside a
JavaScript string: `{{` closes with `}}`, `({` with `})`, and a delimiter that
is not made of opening brackets only, such as `js`, with itself. Ptah ends the
code there too.

The JavaScript code of `CREATE MLE MODULE ... AS` has no delimiter of its own,
so it ends at the line holding only `/`, as in SQL*Plus, and the semicolons,
quotes and slashes it holds end nothing. A module read with `USING BFILE`,
`BLOB` or `CLOB`, and `CREATE MLE ENV`, hold no code and end at their
semicolon.

A migration that ends inside such a unit, such as a package body that lost
its last `END`, inline code that lost its closing delimiter, or a module
whose code never reaches a `/` line, is refused
before its first statement runs, and the error names the unit's first line. Sent as written, the unit and every statement
after it would be one statement, which Oracle creates `INVALID` without an
error. Measured on 21.3 and 23.26.3.

Use `--dialect oracle` with `ptah sql lint` and `ptah migrations lint`.
Both commands keep a PL/SQL unit together and read the SQL after a line
with `/`. Migration lint checks drops, including `DROP (col)`, and renames.
For `MODIFY (col NOT NULL)` it needs the starting schema to tell whether
the column accepts nulls. Review coverage findings for statements the
parser cannot read. Oracle commits DDL separately, so a failure can leave
earlier changes in place.

The down file `ptah migrations generate` writes for a changed routine creates
it again with the body the database it was planned against held. When the up
migration also drops a table the old body reads, the down file creates the
table before the routine. Plans order routine creation after the tables and
views its body reads, so those references resolve when Oracle compiles the
routine. A routine that a table expression calls precedes that table, and a
cycle between new objects is refused before SQL is returned.

## Triggers

The read takes the account's triggers from `ALL_TRIGGERS`: the name, the table
or view, the timing, the events with the columns of an `UPDATE OF` list in the
order the trigger names them, the level, the `WHEN` condition, the row aliases
of `REFERENCING`, the status and the PL/SQL body. A trigger Oracle created for
a constraint goes with its table and is not read. A declaration in a schema
file is written as Oracle writes it, and a trigger without `FOR EACH ROW` fires
once for each statement:

```sql
CREATE TRIGGER orders_bu BEFORE UPDATE OF note, amount ON orders
REFERENCING OLD AS o NEW AS n
FOR EACH ROW WHEN (n.amount > 0)
BEGIN
  :n.note := 'changed';
END;
/
```

A Go declaration names the aliases with `old_alias` and `new_alias`, the
condition with `when`, and a trigger created disabled with `disabled`. Oracle
refuses a `WHEN` condition on an `INSTEAD OF` trigger with ORA-25004, so a
declaration that has one is refused before anything runs.

`ptah db read` writes every trigger it reads back as SQL in this form. The HCL
that `ptah schema inspect` writes has a trigger block with no attribute for an
`UPDATE OF` list, a `WHEN` condition, row aliases or a status, so a trigger
that has one is reported as a warning and left out of the HCL.

The comparison pairs triggers by their stored name. A change to the body, the
events, the timing, the level, the condition or the aliases replaces the
trigger with `CREATE OR REPLACE TRIGGER`, so the table is never without it.
The aliases and the columns of an `UPDATE OF` list are compared as Oracle
stores them: a bare name in upper case and a quoted one as written. So
`NEW AS n` and `NEW AS N` are one alias and `NEW AS "n"` is another, and
`UPDATE OF note` names another column than `UPDATE OF "note"`.

A change of the status alone is `ALTER TRIGGER orders_bu ENABLE` or `DISABLE`,
which keeps the compiled trigger. A schema file may hold that statement after
the trigger it names, so the migration a plan writes reads back as a schema
file: it sets the status of the trigger declared before it, with the names
compared as Oracle stores them. A name that matches no declared trigger is
refused, and so is every other `ALTER TRIGGER` clause, such as `COMPILE` or
`RENAME TO`. A trigger the schema leaves out is dropped
with `DROP TRIGGER`, without `IF EXISTS`, which Oracle 21 and 19 do not take.

The read takes every trigger the account owns, so a trigger created by hand
that the schema does not declare, such as an audit trigger, is planned as a
`DROP TRIGGER` and rated destructive. `ptah schema apply` prints the rating
and the statement and runs it only after you type `YES`; `--auto-approve`
skips that question. `ptah migrations up` refuses a pending migration that
holds the `DROP` unless `--allow-destructive` is passed. To keep the trigger,
declare it, or leave it out of the comparison by its table and its stored
name, `--exclude 'ORDERS.ORDERS_AUDIT[type=trigger]'`, and the plan neither
drops it nor creates it.

Some triggers have no place in the model: a compound trigger, a trigger on the
schema, the database or a nested table column, a system or DDL event, a parent
row alias, `FOLLOWS` and `PRECEDES`, a crossedition trigger, a trigger whose
body is a `CALL`, and a trigger on a table of another account. A schema file
that declares one is refused before anything runs, and the error names the
trigger and the reason. The read lists one it finds as left out, by kind and
name, and a plan neither drops it nor creates it:

```text
warning: 2 objects were left out: compound trigger "ORDERS_COMP" in the database (Ptah does not model compound triggers); schema trigger "DDL_WATCH" in the database (it fires on a schema event, and Ptah models triggers on a table or a view); PTAH_LOG_LEVEL=debug lists them
```

A trigger whose body does not compile fails the apply, as a routine does; see
[Functions and procedures](#functions-and-procedures).

## Role memberships

Declare both roles, then add `GRANT readers TO app` or `GRANT readers TO app
WITH ADMIN OPTION`. In HCL, use `member_of = [role.readers]` in the `app`
role. Ptah reads direct grants between user-defined roles from
`DBA_ROLE_PRIVS`. To remove the admin option, the plan revokes the role
and grants it back. The member loses access between these statements.

## Revokes on a table

Ptah reads column grants from `ALL_COL_PRIVS`. Use `GRANT UPDATE (salary)
ON employees TO payroll` for one column. Oracle also accepts column lists
for `INSERT` and `REFERENCES`. The grantee must be eligible for the privilege.
For example, Oracle cannot grant `REFERENCES` to a role.

Oracle revokes the privilege across the table. To remove a column grant,
declare the columns to keep. Ptah plans one revoke and grants the retained
columns again. Access can lapse between statements. Ptah refuses this change
when the privilege carries a grant option because a revoke could also remove
grants made by that user.

A `REVOKE` on a table takes only an object privilege granted on that table,
and Oracle refuses a revoke of one the role does not hold there with
`ORA-01927`. A declared `REVOKE SELECT ON t3 FROM READER` on a table the plan
creates therefore has no statement, which would fail after the `CREATE TABLE`
has run.

A plan that drops a table, a view, a sequence or a routine revokes nothing on
it. The `DROP` takes every privilege on the object, and a `REVOKE` run
after it answers `ORA-00942` once the `DROP` has committed. Measured on
23.26.3.

The rollback of a removed routine restores every object grant the database
read found on it, including grants to users the schema does not declare.
An observed grant to a user keeps `WITH GRANT OPTION`: the catalog row proves
that the grantee may hold it. This restoration does not allow a declaration
to grant the option to a role. A generated migration restores the grants of
the database it was planned against; grants made only on another database
where the migration runs are outside that snapshot.

A system privilege held by the role or by `PUBLIC` gives the privilege on every
table, and a revoke on one table cannot take it away. Ptah reads `SELECT`,
`READ`, `INSERT`, `UPDATE`, `DELETE`, `ALTER` and `FLASHBACK ANY TABLE` from
`DBA_SYS_PRIVS`, refuses a declared revoke on a table that one of them keeps,
and names it: revoke `SELECT ANY TABLE` instead, or grant the privilege on each
table that needs it. On Oracle 23 the same privileges granted on the schema,
as `GRANT SELECT ANY TABLE ON SCHEMA app TO r`, give the privilege on every
table of the schema. Ptah reads them from `DBA_SCHEMA_PRIVS` for the schema it
reads, and names `SELECT ANY TABLE ON SCHEMA APP` the same way. Oracle 21 has
no such privilege, and Ptah does not ask. Measured on 23.26.3 and 21.3.

A grant to `PUBLIC` on the table keeps the privilege the same way. Measured on
23.26: with `SELECT` on `t48` granted to `PUBLIC` and to a user,
`REVOKE SELECT ON t48 FROM` the user succeeds and a session of the user still
reads `t48`. Ptah refuses a declared revoke on a table that `PUBLIC` holds the
privilege on, and names the grant: revoke `SELECT ON t48` from `PUBLIC`
instead. A role the user holds keeps it too, and Ptah does not see that one,
since the Oracle read leaves out the roles granted to users: the
revoke is planned, and the role's grant stays.

The revoke's table and role are compared with what the read found as Oracle
stores them, so `REVOKE SELECT ON t48 FROM reader` names the table `T48` and the
role `READER`, as a statement that spells them that way does.

What the account may read decides what Ptah can refuse:

- An account that may not read `DBA_SYS_PRIVS` gets the revoke planned as
  declared, and the server answers for the role.
- One that may read it and not `DBA_SCHEMA_PRIVS` still gets the refusal for a
  privilege on every table. Its revoke on a table the plan creates is planned
  when nothing it read covers the table, and the server answers for the role.

## The grant option

Oracle has no statement that takes the grant option and leaves the privilege.
`REVOKE GRANT OPTION FOR SELECT ON t1 FROM app_user` answers `ORA-00990`, and
`REVOKE SELECT ON t1 FROM app_user` takes `SELECT` from `app_user` and from
every user `app_user` granted it to. Measured on 21.3 and 23.26.3.

So Ptah refuses both ways of asking for it, before any statement runs:

- A declared `REVOKE GRANT OPTION FOR`, wherever it stands in the file, is
  refused by name when the file is read. Declare the `GRANT` without
  `WITH GRANT OPTION`.
- A plan that would keep a privilege and take only its option is refused. A
  user holding `SELECT WITH GRANT OPTION` on `t1` meets this when the schema
  declares `REVOKE ALL ON t1 FROM app_user` and then `GRANT SELECT ON t1 TO
  app_user`:

  ```text
  oracle: cannot take the grant option on SELECT ON T1 from "APP_USER" and leave the privilege: Oracle has no statement for it, and a REVOKE also takes the privilege from everyone "APP_USER" granted it to; revoke the privilege and grant it again by hand
  ```

In both cases, to take an option a grantee holds, revoke the privilege and
grant it again by hand, after checking who the grantee granted it to.

A declared `GRANT ... WITH GRANT OPTION` is refused too. Oracle answers
`ORA-01926` for a role, and a grant does not say whether its grantee is a role
or a user, so the refusal names neither:

```text
oracle: grant to "u48" carries WITH GRANT OPTION, which a declaration cannot ask for on Oracle: the server refuses the option for a role (ORA-01926), and the grant does not say whether "u48" is a role or a user; declare the grant without WITH GRANT OPTION
```

## Grants of ALL

A declared `GRANT ALL ON t1 TO READER` is held once the role holds what
Oracle's `ALL` grants a role on a table: `ALTER`, `DEBUG`, `DELETE`,
`FLASHBACK`, `INSERT`, `ON COMMIT REFRESH`, `QUERY REWRITE`, `READ`, `SELECT`
and `UPDATE`. On a view `MERGE VIEW` takes the place of `ALTER`. A role the
schema creates keeps each of them on the table or the view. On a sequence
`ALL` grants `ALTER` and `SELECT`. Measured on 21.3 and 23.26.

A SQL schema file names a privilege of more than one word as Oracle does,
`GRANT ON COMMIT REFRESH, QUERY REWRITE ON t1 TO READER`, so what `ptah db
read` writes for it reads back, and a plan against the database it came from
is empty. Measured on 21.3 and 23.26.3.

Oracle's `GRANT` names no object kind, so a grant on a sequence reads `GRANT
SELECT ON s1 TO READER`, as a grant on a table does. A SQL schema file that
declares the sequence `s1`, and no table or view of that name, reads the
grant as one on the sequence, which is how the read reports it. An unqualified
name is in the schema of the account that runs the file, so `GRANT SELECT ON
APP.S1` reaches a sequence declared as `S1`. Where an unqualified name could
reach objects of that name in more than one schema, one of them a sequence,
the file is refused: write the schema in the name. Measured on 23.26.3.

`GRANT ALL ON fn_double TO READER` names a function or a procedure the way it
names a table, and on either `ALL` grants `DEBUG` and `EXECUTE`. A declared
`ALL` on a routine is held once the role holds both, and a role the schema
creates keeps them. A privilege on a routine that the schema does not declare
is revoked from a role the schema creates, as on a table, and `ptah db read`
prints one as `GRANT EXECUTE ON FN_DOUBLE TO READER;`. Measured on 21.3
and 23.26.

A grant on an object type, such as `GRANT EXECUTE ON addr TO reader`,
compares like one on a table. Ptah leaves grants on types it cannot describe
in place. Examples include collections and types with methods.

A SQL schema file may grant a privilege on a package it does not create, as
`GRANT EXECUTE ON pkg TO READER`. The read finds the grant, so the next plan
is empty. A privilege on a package that the schema does not grant is left in
place, because no schema can declare the package, and a declared `REVOKE
EXECUTE ON pkg FROM READER` takes it away. `ptah db read` prints no grant on
a package, since nothing it prints creates one. Measured on 21.3 and 23.26.3.

## Versioned migrations

`ptah migrations up`, `down` and `status` run against Oracle, with either
revision table format. The revision table has an Oracle spelling of its own:
`NUMBER` and `CLOB` columns, `DEFAULT` written before `NOT NULL`, and a PL/SQL
block that creates the table only when it is absent, because the 21 line has no
`IF NOT EXISTS`. Oracle stores an empty string as `NULL`, so the text columns of
that table are nullable. The spelling is measured on the 23 line; on the 21 line
it rests on the capability preset.

Ptah writes the names of its own tables quoted, so Oracle stores them in lower
case: the revision table `schema_migrations`, its log and its record of
repeatable migrations, `ptah_migration_tags`, `ptah_schema_apply_log` and the
seed ledger `schema_seeds`. A read leaves them out by those names. A table
`SCHEMA_MIGRATIONS` or `SCHEMA_SEEDS`, which an unquoted name creates, belongs
to the account: a read describes it, and `migrations generate` plans nothing
for it when the schema declares it. `ptah seed` refuses to start a ledger
beside a `SCHEMA_SEEDS` that holds the ledger's columns, and names the rename
that keeps its records; see [seed data](../../operate/seed-data/). The
migration lock's table is the
exception: it is created unquoted and stored as `PTAH_LOCKS`, the name a read
leaves out.

Each statement of a migration commits as it runs, under `--tx-mode file` as
under `none`. Oracle commits before every schema statement, and Ptah opens no
transaction around the body, so when a statement fails, the statements before
it stay applied and the revision row counts them. A statement that a lost
connection or Ctrl-C cut off may have committed, so the row records its outcome
as unknown and a retry does not run it again. See
[what a failed body records](../../versioned/apply/). For the same reason
`--tx-mode all` is refused.

`--migrations-engine` is refused on Oracle, because the revision table has no
engine clause to carry it.

### The account a generated migration names

A read describes the account it connects as, and names none of that account's
objects with it: tables, constraints, indexes, sequences, views, materialized
views, functions, procedures, synonyms and grants. So the files
`ptah migrations generate` writes from a read of `APP` drop and create them in
the account that applies the files. A migration that removes the table `T`
and the view `VV` drops them with `DROP VIEW VV;` and `DROP TABLE T PURGE;`,
and its down file creates them again:

```sql
CREATE TABLE T (
  ID NUMBER(10) PRIMARY KEY,
  CRM_ID NUMBER(10)
);
CREATE VIEW VV AS
SELECT id, rt(id) AS d FROM t;
ALTER TABLE T ADD CONSTRAINT T_CRM_FK FOREIGN KEY (CRM_ID) REFERENCES CRM.ACCOUNTS (ID);
```

Run as another account, `DROP TABLE APP.T PURGE` fails with `ORA-00942`, or
drops the table of `APP` where the account may drop any table. An object of
another account keeps that account's name, as the foreign key into
`CRM.ACCOUNTS` above does, and so does a synonym for it, which `db read`
writes as `CREATE SYNONYM SYN_CRM FOR CRM.ACCOUNTS;`. A view body is the text
its author wrote, so a relation it qualifies with an account keeps that
account. A schema-wide grant, as in `SELECT ANY TABLE ON SCHEMA APP`, names
the account, because the account is what it is on.

Oracle stores a column default or a virtual column that reads one of the
account's own sequences or functions with the account: `DEFAULT sk.NEXTVAL`
as `"APP"."SK"."NEXTVAL"`, and `GENERATED ALWAYS AS (dbl(n))` as
`"APP"."DBL"("N")`. The read leaves the account out, as it does for an index
on a function, so the files write `"SK"."NEXTVAL"` and `"DBL"("N")`, and a row
inserted in another account draws from that account's sequence. A sequence or
a function of another account keeps its account.

A foreign key the declaration writes into another account is accepted and
written as declared. The description holds nothing of that account, so Ptah
checks neither that the account exists nor that it holds the table:
`REFERENCES NOSUCH.T9 (ID)` is planned, and the server refuses it when the
plan runs, with `ORA-00942`. A key that names the account Ptah connects as is
a key into the description, in any spelling: `app.T1`, `APP.T1` and
`"APP".T1` all name the declared `T1`. The declaration has to declare that
table. A key into one it does not declare is refused before anything runs,
because the plan would drop the table the key reads, unless `--exclude` leaves
that table out of the run.

A constraint that its author left unnamed has a name Oracle made, such as
`SYS_C008719`, and that name differs in every account. A file that drops or
enables one by that name answers `ORA-02443` or `ORA-02430` in another
account, after the statements before it have committed, so a plan never writes
such a name:

- a primary key is dropped with `DROP PRIMARY KEY`, a unique key with
  `DROP UNIQUE` over its columns, and a `NOT NULL` with `MODIFY (column NULL)`;
- a `CHECK` and a foreign key are dropped with a PL/SQL block. It finds the one
  constraint of that kind on the table whose name Oracle made and whose
  condition and deferral, or whose columns in order, are the ones read, and
  drops it by the name it finds. The condition is compared without the spaces
  around it. A plan that changes only a `CHECK`'s deferral adds the new
  `CHECK` first, and the deferral tells the two apart;
- a disabled or unvalidated `CHECK` or foreign key is enabled by the same
  block, which runs `ENABLE VALIDATE CONSTRAINT` on the name it finds;
- a rollback adds such a constraint back without a name, so Oracle makes one
  again.

When no constraint matches, or more than one does, the block raises
`ORA-20001` naming the table and the condition or the columns, and changes
nothing. Measured on 21.3 and 23.26.3, a migration that drops such
constraints, generated from one account, applies up and down in another;
measured on 23.26.3, one that enables them does too. In the JSON form of a
diff, such a removal or
validation carries `"generated_name": true`, and a `CHECK` also its
`check_expression` and, when it is deferrable, `deferrable` and `initially`. A
validation of such a foreign key carries its `columns`.

### The migration lock

Two `ptah migrations up` runs against one schema take the migration lock in
turn: the second waits for the first, then finds nothing pending.
`--migration-lock-timeout` bounds the wait, and a lock
still held when it ends refuses the run with `timed out acquiring migration lock
"ptah_migrate" for oracle after 10s`. `ptah schema apply` takes its own lock the
same way, a dry run included. A dry run creates neither the lock table nor the
lock's row, so where no run has taken that lock yet it holds none, and says so
on standard error.

The lock is a row lock. Ptah keeps one row per lock name in the table
`ptah_locks`, which it creates beside the revision table the first time it
takes a lock there: in the session's schema, or in the schema
`--migrations-schema` names (`--revisions-schema` on `ptah-compat`). So two
accounts that record in one revision table take one lock. The row's key is the
lock name exactly as given, `ptah_migrate` unless `--migration-lock-name` names
another, and Ptah locks that row with `SELECT ... FOR UPDATE NOWAIT`. It asks
again every 25 milliseconds until the wait ends, so waiting runs are not served
in the order they arrived. On other engines a table of that name is an ordinary
one.

Creating the table needs `CREATE TABLE` in the account's own schema, and
`CREATE ANY TABLE` in a schema another account owns. Without that privilege, a
DBA creates the table once and grants the account `SELECT`, which
`FOR UPDATE` needs, and `INSERT`, for the row of each new lock name. `READ`
in place of `SELECT` is refused by `FOR UPDATE`.

```sql
CREATE TABLE "APP".ptah_locks (name VARCHAR2(1000) PRIMARY KEY);
GRANT SELECT, INSERT ON "APP".ptah_locks TO deployer;
```

A lock table in another account's schema belongs to that account, so the run
needs `PTAH_ALLOW_FOREIGN_METADATA_TABLE=1`, as the revision table there does.
A table created in a schema is the schema's account's, whoever creates it, so
without the variable the run refuses before it creates or writes anything
there: a lock table, revision table or log that does not exist yet is refused
as one that does, even where `CREATE ANY TABLE` would create it.

Where neither the table nor the privilege is there, the lock refuses before the
run starts and names both remedies. It does not fall back to the account's own
schema, where a table would not exclude another account recording in the same
revision table.

The revision table and its log follow the same rule. Ptah sends no `CREATE` for
a metadata table that `ALL_TABLES` shows the account, so tables a DBA created
in another account's schema need only `SELECT`, `INSERT`, `UPDATE` and
`DELETE`. Oracle checks the privilege before the name, and its guarded
`CREATE` of an existing table answers ORA-01031 to an account without
`CREATE ANY TABLE`. Such tables belong to another account, so they also need
`PTAH_ALLOW_FOREIGN_METADATA_TABLE=1`, as described in
[Maintain migration history](../../versioned/maintain-history/).

Do not name a table of your own `ptah_locks` on Oracle. Schema reads leave out
the table as the lock creates it, unquoted, which Oracle stores as
`PTAH_LOCKS`, as they leave out the revision table. So `schema diff` and
`schema apply` never see a table of that name, the lock fails when its columns
are not the ones Ptah creates, and `db drop-all` drops it with the rest.

The rows are never deleted, and a row holds no state of its own: only the lock
on it does, and the lock ends with the session's transaction. A run that
crashes leaves its row behind, unlocked once the server ends the session, and
the next run takes the lock. The lock session runs nothing but pings and the
lock statement, so it is idle when its client dies. When the client's host
closes the connection, the server notices at once: one second after the client
of an idle holder was killed with `SIGKILL` on its own host, another session
locked the row.

A host that fails, or a network partition, closes nothing, and the session
keeps the row until the server's dead connection detection notices, which
`SQLNET.EXPIRE_TIME` in the server's `sqlnet.ora` configures. A waiting run
waits without end unless `--migration-lock-timeout` bounds it, so set one where
a run must not wait that long. A held row cannot outlive the session that holds
it.

The first time a lock name is taken, Ptah inserts its row, and Oracle makes
that INSERT wait for another session's uncommitted INSERT of the same name.
Neither `--migration-lock-timeout` nor a run that does not wait ends that wait:
Oracle bounds no INSERT, and a canceled call does not stop the server's wait.
Ptah's own runs commit the row in the call that inserts it, so only a session
outside Ptah that inserts into `ptah_locks` without committing can hold a run
there.

Oracle commits every schema statement, and a commit gives a row lock back. So
the lock lives on a database session of its own that runs nothing else, and
the migration runs on other sessions. Each run holds that one extra session for
as long as it holds the lock. Oracle's named lock, `DBMS_LOCK`, would survive a
commit, but only `SYS` can grant `EXECUTE` on it, so an ordinary account cannot
take it.

The migration lock is what serializes runs, retries included. A run that holds
no lock, such as `ptah-compat migrate apply --skip-lock`, is protected only
where its read of the revision table is stale by the time it writes. When
another run recorded the version after this run found no row for it, the
INSERT of the revision row fails on its key, and the run stops with `another
run recorded this migration after this run read the revision table` before any
statement of the body. An `--allow-dirty` retry rewrites the failed row only
while it still has the state, applied count and checksum the retry read, so a
retry that read the row before another retry rewrote it stops with the same
error. Two retries that both read the row before either writes it both pass
that check; see
[Locking](../../versioned/apply/#locking-and---migration-lock-timeout).

## Global temporary tables

Ptah does not model a global temporary table. Oracle keeps the definition of
such a table in the schema and its rows in each session, and a schema file that
declares one is refused by name; see
[SQL schema files](../../schema/sql/).

A read lists such a table and does not describe it. `ALL_TABLES` reports it
with `TEMPORARY` set to `Y`, and the read leaves it out together with its
indexes and constraints, and prints a note:

```text
note: 1 table this read does not describe: APP.GTT: a global temporary table, whose definition Oracle keeps in the schema and whose rows belong to each session; Ptah does not model such a table
```

A plan does not drop the table. A schema that declares an ordinary table of the
same name is refused with the same reason, because the comparison would
otherwise take the global temporary table for that table. A grant on the table
is kept as reading context: a declared grant it holds is not planned again, and
the plan does not revoke it because the declaration leaves it out.

## Properties the read names and does not describe

Some properties of an object have no place in the schema model. The read
describes the object without them and names each one, as it names a trigger it
cannot hold. No comparison sees such a property, and SQL written from the read
creates the object without it.

| Object | Property |
| --- | --- |
| Table | `PARTITION BY`, `ORGANIZATION INDEX`, `ORGANIZATION EXTERNAL`, `CLUSTER` |
| Column | `INVISIBLE` (the column itself is left out), `DEFAULT ON NULL` |
| Index | a type other than a B-tree, such as `BITMAP`, `REVERSE` or a domain index, and partitions |
| Sequence | `ORDER`, `SESSION`, `SCALE`, `KEEP` |
| View | the column names, where they cannot be written into its query |
| Materialized view | `BUILD`, `REFRESH`, `ENABLE QUERY REWRITE`, `FOR UPDATE`, `ON PREBUILT TABLE` |
| Function or procedure | each header clause but `AUTHID` and `DETERMINISTIC`, and a default value of a parameter that the text does not say |

`schema compare` lists them on standard output, and every other command that
reads the database prints one warning:

```text
warning: sequence option "AUDIT_SEQ" in the database is left out: Ptah does not model ORDER, so no comparison sees it, and SQL written from this read creates the sequence without it
```

A changed query of a materialized view is a `DROP MATERIALIZED VIEW` and a
`CREATE MATERIALIZED VIEW`, and a changed body of a routine is a
`CREATE OR REPLACE`. Both write the object without the property, so apply such a
change by hand where the property matters.

## Physical attributes

A SQL schema file may write `PCTFREE` and `INITRANS` after the column list of
a `CREATE TABLE` and after the key of a `CREATE INDEX`, in either order and
beside a `TABLESPACE`:

```sql title="schema.sql"
-- ptah:target oracle
CREATE TABLE orders (id NUMBER PRIMARY KEY, note VARCHAR2(200)) PCTFREE 20 INITRANS 4;
CREATE INDEX orders_note ON orders (note) PCTFREE 15 INITRANS 3;
```

The read takes both values from `ALL_TABLES` and `ALL_INDEXES`. A table that
writes neither holds the server's defaults, `PCTFREE 10 INITRANS 1`, and an
index holds `PCTFREE 10 INITRANS 2`. A value equal to the default is left out
of the declaration and the read alike, so a file that does not write it
compares clean against a database that holds it, and `schema inspect --format
sql` writes only the values that differ. A partitioned table and an
index-organized table keep the values on their partitions or their index, and
the read finds none for the table itself.

`ALTER TABLE ... PCTFREE` changes the value for blocks written later and leaves
the existing ones as they are. So a plan rewrites the object with the new
values, and says so in a comment above the statement:

```sql
-- MOVE ONLINE rewrites every block of the table with the new PCTFREE and INITRANS; on a large table this takes time and space
ALTER TABLE orders MOVE ONLINE PCTFREE 25 INITRANS 4;
-- REBUILD ONLINE rewrites every block of index orders_note with the new PCTFREE and INITRANS; on a large index this takes time and space
ALTER INDEX orders_note REBUILD ONLINE PCTFREE 15 INITRANS 5;
```

Both statements keep the table readable and writable while they run, and need
free space for a second copy of the object. Oracle offers them in Enterprise
Edition and in the Free and Express editions, and not in Standard Edition 2,
where they answer `ORA-00439`. Ptah reads the option from `V$OPTION` when it
connects. Where `Online Index Build` is `FALSE`, a plan with such a change is
refused before its first statement runs. The offline forms stop writes and leave
the indexes of a moved table unusable, so change such an object by hand, or
declare the values it holds. The rollback rewrites the object with the values it
held. A file that leaves a value out declares the default,
so removing `PCTFREE 20` from the file plans a move to `PCTFREE 10`.

A Go, YAML or HCL source has no syntax for the attributes, and says nothing
about them: a table declared there keeps the values the database holds.
`schema inspect --format hcl` reports the values it leaves out.

The values are checked as Oracle checks them: `PCTFREE` runs from 0 to 99 and
`INITRANS` from 1 to 255, or from 2 on an index (`ORA-02207`). Ptah models
these two attributes and no others of the same clause. A file that writes
`PCTUSED`, `MAXTRANS` or `STORAGE` is refused by name rather than read without
it. For `... PCTFREE 20 PCTUSED 40;` on the second line of a file:

```text
schema.sql:2:76: PCTUSED on table orders: Ptah models PCTFREE and INITRANS, not
PCTUSED; declare the table without it
```

`PCTFREE` or `INITRANS` right after the columns of a `PRIMARY KEY` or `UNIQUE`
inside `CREATE TABLE` is refused too. Oracle answers `ORA-03075` there and
takes the attributes of a key's index only in a `USING INDEX` clause, which
Ptah does not read. Declare the index with `CREATE INDEX` to give it values.

## Use a dedicated dev account

Use an empty account on the Oracle service, for example
`oracle://DEV@host:1521/FREEPDB1`. Give it a quota and permission to create
tables and the schema objects the migration needs. Keep its privileges
local to that account. The target and dev users must be different on the
same database. Ptah checks the live container and user, including when
the URLs use different aliases. It refuses a changed current schema.

Migration replay, rehearsal and tests reserve the account with a temporary
`PTAH_LOCKS` table. A busy or nonempty account is refused. Run test cases
in sequence or give each worker its own account. On release Ptah removes
the objects the run created, then the lock table. If the lock has changed,
cleanup stops. Inspect the account before reusing it after an interrupted run.

The default replay guard limits DDL to local objects. Review stored code
before enabling trusted SQL. The account reset removes functions,
procedures and packages, but cannot undo changes outside the account.

## Next steps

- Which release lines are declared and at what support level: [Database support matrix](../support-matrix/).
- Capability keys per dialect: [Capabilities](../../reference/capabilities/).
- Declaring functions, types, and constraints in Go sources: [Go annotation reference](../../reference/go-annotations/).
