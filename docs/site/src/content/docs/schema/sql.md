---
title: SQL schema
description: Use plain SQL DDL files as Ptah's desired schema.
type: how-to
audience:
  - "schema-author"
readerQuestion: "How do I use plain SQL DDL files as Ptah's desired schema?"
goal: "Render a desired schema from SQL DDL."
sourceOfTruth:
  - "internal/cli/schema"
  - "internal/schemaload"
  - "internal/parser"
  - "internal/sqlschema"
generated: false
overlaps: []
disposition: keep
sourceMode: static-file-only
---

Use local SQL DDL files as a desired schema. Ptah parses every statement and
refuses unsupported DDL.

## Write a schema file

Create `schema.sql`:

```sql
CREATE TABLE users (
  id INTEGER PRIMARY KEY,
  email TEXT NOT NULL
);
```

PostgreSQL extension placement is preserved too. In a separate
`extensions.sql`, Ptah accepts both the optional `WITH` spelling and the bare
`SCHEMA` clause:

```sql
CREATE SCHEMA extensions;
CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA extensions VERSION '1.3';
```

Render that PostgreSQL-specific file with the PostgreSQL dialect:

```bash
ptah schema render --schema-file extensions.sql --dialect postgres
```

Expected output includes the schema precondition before the extension:

```sql
CREATE SCHEMA IF NOT EXISTS "extensions";

CREATE EXTENSION IF NOT EXISTS "pgcrypto" WITH SCHEMA "extensions" VERSION '1.3';
```

On PostgreSQL, CockroachDB, YugabyteDB and SQL Server, a plan creates a
schema the file declares and the database lacks, whether or not anything is in it, and a
rollback drops it. A plan never drops a schema the file does not mention. [Atlas
schema commands](../../atlas/schema-commands/#a-schema-with-nothing-in-it) has the
measured table.

A column type may name its schema, quoted or not, the way `pg_dump` writes a
type outside the search path: `m app.mood`, `m "app"."Mood"[]`,
`g public.geometry(Point, 4326)`. A comparison matches it to the type the
database reports by schema and name. A column moved to a type of the same name
in another schema plans the change.

A PostgreSQL column can declare `bit varying(8)` in a SQL schema file.
`varying` is read as part of the column type.

PostgreSQL also accepts a table-level `NOT NULL` constraint that names its
column. Ptah attaches it to that column even when the constraint comes first:

```sql
CREATE TABLE accounts (
  CONSTRAINT account_id_required NOT NULL id,
  id bigint
);
```

The constraint name is kept when the target is PostgreSQL 18 or newer. Ptah
refuses `NO INHERIT` and `NOT VALID` on this form because the schema model does
not represent them.

See [PostgreSQL defaults](../../databases/postgresql/#how-a-declaration-is-compared-with-what-the-server-stored).

A `DELIMITER` line changes what ends a statement, as in the `mysql` client, in
a schema file and in a migration alike. It is read only between statements: at
the start of the file, or after the terminator of the statement before it, with
nothing but white space and comments in between. Inside an open statement, a
line that starts with `delimiter` is part of that statement, so a column named
`delimiter` on a line of its own, or the `DELIMITER ','` option of a `COPY`,
stays where it is. A `GO` line on SQL Server and a `/` line on Oracle end the
statement before them too. Under a declared delimiter, a semicolon does not:
write the delimiter before the next `DELIMITER` line.

## Rename a table or column

Put `-- atlas:renamed_from old_name` on its own line before the new table or
column definition. Use an unqualified SQL identifier. Quote it as you would
in a statement if the old name requires quoting.

```sql
-- atlas:renamed_from contacts
CREATE TABLE public.customers (
  -- atlas:renamed_from address
  email text NOT NULL
);
```

Preview the change before applying it.

```bash
ptah schema apply --db-url "$DATABASE_URL" --schema-file schema.sql --dry-run
```

The plan uses `ALTER TABLE ... RENAME TO` and `ALTER TABLE ... RENAME COLUMN`
when the old names exist and the new names are free. The database keeps the
rows in place. The same hints work when generating a migration from the
declaration. See [HCL schema renames](../hcl/#rename-a-table-or-column) for the
block syntax, supported databases and how Ptah handles name conflicts.

## Render it

```bash
ptah schema render --schema-file schema.sql --dialect sqlite
```

Expected output includes:

```sql
CREATE TABLE "users" (
  "id" INTEGER PRIMARY KEY,
  "email" TEXT NOT NULL
);
```

`--schema-file` is accepted wherever Ptah needs a desired schema:
`ptah schema render`, `ptah schema compare`, `ptah schema drift`, the
migration commands (`ptah migrations plan` / `ptah migrations generate`), and
every target of [`ptah schema export`](../export/#sources) except `hcl`. That
includes the two documentation targets, so
[a Markdown or HTML reference](../document/) can be generated from this file.

Path confinement is shared by every `--schema-file` source; see
[Schema file paths](../../reference/native-commands/#schema-file-paths).

SQL files from an ORM can guard declarations. PostgreSQL accepts a
`DO` block with a single `CREATE SCHEMA` guarded by a matching
`pg_namespace.nspname` lookup, or a `CREATE TYPE ... AS ENUM` that
catches only `duplicate_object` and does nothing in the handler.
On SQL Server, the reader matches `SCHEMA_ID` to a literal `EXEC` of
`CREATE SCHEMA`, and `OBJECT_ID(name, 'U') IS NULL` to a `CREATE TABLE`
for the same name. A `BEGIN TRY` transaction can wrap DDL when the
`CATCH` handler only rolls back and rethrows. Other effects are refused.

On MySQL and MariaDB, `ALTER DATABASE CHARACTER SET utf8mb4` sets the
default character set of the current database.

For PostgreSQL application roles, see [Conditional role bootstrap](../postgres-role-bootstrap/).

## Declare a ClickHouse row policy

With `--dialect clickhouse`, `CREATE ROW POLICY` declares a policy and
`ALTER ROW POLICY` amends an earlier declaration, preserving omitted clauses.
`DROP ROW POLICY` is migration syntax and is refused in a desired schema.
See [ClickHouse row policies](../../databases/clickhouse/#row-policies) for
examples and supported clauses.

## Declare a ClickHouse settings profile or named collection

`CREATE SETTINGS PROFILE` and `CREATE NAMED COLLECTION` declare objects of the
ClickHouse server. A value of a collection may be a reference to an environment
variable, such as `password = $PTAH_SECRET_ORDERS_PASSWORD`, which keeps the secret
out of the file. See [settings profiles](../../databases/clickhouse/#settings-profiles)
and [named collections](../../databases/clickhouse/#named-collections).

## Declare a SQL Server trigger

Read as SQL Server, a trigger names its table before its timing, in the T-SQL
order that `ptah db read` also prints:

```sql
CREATE TABLE t (id int PRIMARY KEY, a int);
GO
CREATE TRIGGER trg ON t FOR INSERT, UPDATE AS
SET NOCOUNT ON;
UPDATE t SET a = a WHERE 1 = 0;
GO
```

The body runs to the end of its batch, to `GO` or to the end of the file,
whatever `BEGIN ... END` blocks it holds. A body that is one block also ends at
its `END` where the next object follows without `GO`. `FOR` is read as
`AFTER`, and `CREATE OR ALTER TRIGGER` replaces a trigger. A header clause that
Ptah does not model is refused by name. See
[SQL Server triggers](../../databases/sqlserver/#triggers).

## A schema on a trigger's name

A trigger is in its table's schema. On MySQL, MariaDB and SQLite the name may
carry that schema, and a table written without one is read in it:

```sql
CREATE TRIGGER app.audit_insert BEFORE INSERT ON orders
FOR EACH ROW SET NEW.created_at = NOW();
```

declares `audit_insert` on `app.orders`. A table in another schema is refused,
as MySQL refuses it with `ERROR 1435` and SQLite with `trigger audit_insert
cannot reference objects in database aux`. SQLite compares the two schemas in
either ASCII letter case, so `MAIN.audit_insert ON orders` declares the
trigger on `orders` in `main`.

A MySQL or MariaDB server compares the two schemas without regard to case only
when it was started with `lower_case_table_names` 1 or 2. `schema apply`,
`schema plan`, `schema compare`, `schema drift`, `schema serve`, `migrations plan`
and `migrations generate` read the setting before they read the file.
So does `schema apply` in `ptah-compat` for a `--to`
file, so on such a server `APP.audit_insert ON app.orders`
declares `audit_insert` on `app.orders`, as the server creates it. A server
started with 0 refuses it with `ERROR 1435`, and so does Ptah, for that server
and for a file read without a connection. The refusal says to write the
trigger's name alone or to qualify it with the table's schema.

PostgreSQL and the other engines take no schema on a trigger's name, and a file
that writes one is refused before anything is planned; write the name alone and
qualify the table.

## Add a column after the table

A column can be added with `ALTER TABLE ... ADD COLUMN` in the same file,
a schema directory, or an ordered `atlas.hcl` SQL `src` list. Columns follow
declaration order.

```sql
CREATE TABLE users (id integer PRIMARY KEY);
ALTER TABLE users ADD COLUMN IF NOT EXISTS password_changed_at timestamptz;
```

`IF NOT EXISTS` skips the statement for a column the table already has, as
the server skips it: the first declaration stands, whatever type, default or
constraint the second one writes. PostgreSQL and CockroachDB skip the whole
subcommand, its keys and sequence included. This is the rule `CREATE TABLE ...
IF NOT EXISTS` follows, described under
[`--dialect` decides how the file is read](#--dialect-decides-how-the-file-is-read-not-only-how-it-is-written).
Without `IF NOT EXISTS`, a column declared again is refused, as the server
refuses it.

On PostgreSQL, `ALTER TABLE IF EXISTS` skips a missing table, including
with `ONLY`. You can omit `COLUMN` in `ADD IF NOT EXISTS c integer`.

On MariaDB a restated column that adds a key is refused: a `REFERENCES`
clause, or a `UNIQUE` or `PRIMARY KEY` the column does not have. MariaDB skips
the column and still adds the key, which a restatement cannot say. Declare the
key with `ALTER TABLE ... ADD FOREIGN KEY`, `ADD UNIQUE` or `ADD PRIMARY KEY`.

On Oracle, `ADD` also takes a parenthesized list of columns and constraints,
mixed and in any order, as Oracle writes it:

```sql
CREATE TABLE t (x NUMBER);
ALTER TABLE t ADD (c NUMBER, d VARCHAR2(10) NOT NULL, CONSTRAINT t_ck CHECK (c > 0));
```

An empty list and a comma after the last element are refused, as Oracle
refuses them with ORA-00931, and so is a list after `ADD COLUMN` (ORA-03050).
Other dialects refuse a list after `ADD`.

Oracle writes the `ADD` clauses of one `ALTER TABLE` one after another, with no
comma between them, and the reader takes them in the same way:

```sql
ALTER TABLE t ADD (i NUMBER) ADD j NUMBER ADD CONSTRAINT t_ck2 CHECK (i > 0);
```

A comma between two clauses is refused, as Oracle refuses it with ORA-01735,
and so is a `DROP` or `RENAME` clause beside another clause, which Oracle
refuses too. Other dialects separate the clauses with commas.

## Limit ON DELETE to some columns

PostgreSQL 15 and later take a column list after `ON DELETE SET NULL` and
`ON DELETE SET DEFAULT`. The action then changes only the listed columns, so
the other columns of a composite key may be `NOT NULL`:

```sql
CREATE TABLE parents (tenant integer, id integer, PRIMARY KEY (tenant, id));
CREATE TABLE children (
  id integer PRIMARY KEY,
  tenant integer NOT NULL,
  parent_id integer,
  FOREIGN KEY (tenant, parent_id) REFERENCES parents (tenant, id)
    ON DELETE SET NULL (parent_id)
);
```

Deleting a parent row sets `parent_id` to NULL and keeps `tenant`. The list is
compared as a set of columns, and a list that names every column of the key
means the same as no list.

A declaration the server would refuse, or would accept and then fail on when a
parent row is deleted, is refused:

- a `NOT NULL` column in the list, or a `NOT NULL` key column with no list;
- a list after any action other than `SET NULL` or `SET DEFAULT`, or after
  `ON UPDATE`;
- a column that is not part of the key. A column-level `REFERENCES` can list
  only its own column.

A target without the clause refuses the list instead of widening the action to
every column: PostgreSQL before 15, YugabyteDB 2024.2, CockroachDB, and the
other engines. Go annotations preserve `on_delete_columns`. Atlas HCL export
refuses a narrowed list; it can omit a list covering the whole key.

A change replaces the key in a transaction, preserving its declared settings
and comment. Reordering or repeating columns produces no migration.

## Defer a check to the end of the transaction

A foreign key, a primary key, a `UNIQUE` and an `EXCLUDE` can put their check
off. The clauses follow the constraint, on the table or on its column, in any
order:

```sql
CREATE TABLE orders (id integer PRIMARY KEY);
CREATE TABLE lines (
  id integer PRIMARY KEY,
  order_id integer REFERENCES orders (id) DEFERRABLE INITIALLY DEFERRED,
  position integer UNIQUE DEFERRABLE,
  replaces integer,
  FOREIGN KEY (replaces) REFERENCES lines (id) INITIALLY DEFERRED
);
```

PostgreSQL functions and procedures accept `LANGUAGE plpgsql`,
`LANGUAGE 'plpgsql'` and `LANGUAGE "plpgsql"`. A procedure can set
`SET "TimeZone" TO 'UTC'`. A `BEGIN ATOMIC` body keeps its SQL,
including `CASE` expressions and quoted aliases.

A PostgreSQL function header can set a custom parameter with
`SET app.tenant = 'x'` or `SET "app.tenant" = 'x'`. A bare parameter in a
table or index `WITH` list means `true`. Ptah refuses `toast.` parameters
because the TOAST table has separate storage settings.

On PostgreSQL, CockroachDB, YugabyteDB, SQLite, SQL Server and Oracle,
`REFERENCES parent` takes the primary key of `parent` in declaration order.
The schema must declare that table and a primary key of the matching width.
A later file in a schema directory can declare the parent table.
On MySQL and MariaDB, name the referenced columns explicitly.

Each `REFERENCES` clause on a column declares a separate foreign key.
PostgreSQL names an unnamed key on `ALTER TABLE c ADD COLUMN a int REFERENCES p(id)`
`c_a_fkey`, with a suffix if that name is taken. A later `COMMENT ON CONSTRAINT`
or `DROP CONSTRAINT` can use that name.
In `ALTER TABLE ... ADD COLUMN`, write any additional key as a separate
`ADD FOREIGN KEY`. PostgreSQL allows `ENFORCED` and, on table constraints,
`NOT VALID` between `DEFERRABLE` and `INITIALLY`. The timing applies to
that same key.

`INITIALLY DEFERRED` alone makes the constraint deferrable, as on
PostgreSQL. The reader refuses what PostgreSQL 18.6 refuses: `DEFERRABLE`
beside `NOT DEFERRABLE`, two timings, `INITIALLY DEFERRED` beside `NOT
DEFERRABLE`, a clause after a `CHECK`, and a clause after a column that
declares no key, as in `a integer NOT NULL DEFERRABLE`.

`ALTER TABLE ... ALTER CONSTRAINT name [NOT] DEFERRABLE [INITIALLY DEFERRED |
IMMEDIATE]` changes the timing of a foreign key declared earlier in the same
file, as Ent's schema export writes it. A property the statement does not name
keeps its value, and `NOT DEFERRABLE` clears the timing. The name has to belong
to a foreign key; the reader refuses any other constraint, as PostgreSQL does.

A deferrable key on a column is read as the table's key over the column, as
PostgreSQL reports it. Changing the timing or reordering the columns of a
`UNIQUE` constraint plans a replacement.

On PostgreSQL a foreign key needs a matching key that is not `DEFERRABLE`.
If the same columns also have a nondeferrable key, that key can satisfy the
reference. On Oracle a unique index alone is insufficient. Declare a primary
key or a `UNIQUE` constraint.

PostgreSQL also accepts some differences between column types. A `varchar`
column can reference a `text` key, and `integer` can reference `numeric`.
The reverse reference from `numeric` to `integer` is refused. Ptah keeps
each column's declared type.

A render for a target without the clause refuses the constraint rather than
write one that checks at once:

| Target | Foreign key | Primary key, `UNIQUE` |
| --- | --- | --- |
| PostgreSQL | yes | yes, and `EXCLUDE` |
| Oracle | yes | yes |
| YugabyteDB | yes | no |
| SQLite | yes, `DEFERRABLE` first | no |
| CockroachDB, MySQL, MariaDB | no | no |

The reader refuses the clauses on MySQL, MariaDB and CockroachDB, which
refuses even `NOT DEFERRABLE`, and on SQLite after anything but a foreign key.
The Atlas HCL and Go annotation exports refuse
a deferrable key, because neither format can write one. The clauses
PostgreSQL takes for the index behind a key, `WITH (...)` and `USING INDEX
TABLESPACE`, are refused by name.

On PostgreSQL, `ALTER TABLE ... ADD [CONSTRAINT name] UNIQUE | PRIMARY KEY
USING INDEX index` makes a key of a unique index the schema declares on the
table, as the server does: the key takes the index's columns, `INCLUDE`
columns and `NULLS NOT DISTINCT`, and the index is renamed to the constraint's
name, or keeps its own where the statement names none. An index the server
does not make a key of is refused with the server's reason, and so is one with
an operator class, storage parameters or a comment, which a key does not keep.
`CREATE TABLE` and the other engines refuse the clause.

## Clauses after a constraint or a key

These clauses after a table element change nothing the server builds, and the
reader takes them:

- `ENFORCED` after a `CHECK`, and after a foreign key on PostgreSQL. MySQL
  takes it after a `CHECK` only, and MariaDB not at all.
- `NOT VALID` after a `CHECK` or a foreign key in a PostgreSQL `CREATE TABLE`,
  where the server records the constraint as validated.
- `MATCH SIMPLE` after `REFERENCES` and its columns, before `ON DELETE` and
  `ON UPDATE`.
- On MySQL and MariaDB, the index options `VISIBLE`, MariaDB's `NOT IGNORED`,
  and `USING BTREE` or `USING HASH` after the parts of a key, the primary key
  included. A method written there is the one `KEY k USING HASH (a)` asks for,
  and the later clause wins.

The [PostgreSQL](../../databases/postgresql/#constraint-enforcement-and-the-match-type)
and [MySQL](../../databases/mysql/) pages cover `NOT ENFORCED`, MATCH types,
index `COMMENT`, `INVISIBLE`, `IGNORED` and `KEY_BLOCK_SIZE [=] n`. Primary
keys keep `COMMENT` and `KEY_BLOCK_SIZE` too. `NOT VALID` after
`ALTER TABLE ... ADD` is [preserved](../../databases/postgresql/#unvalidated-constraints).

The index options `ENGINE_ATTRIBUTE` and `SECONDARY_ENGINE_ATTRIBUTE` have no
model fields and are refused by name. The reader also refuses a clause the
dialect's server rejects, such as `ENFORCED` after a `UNIQUE`.

## Change a table after creating it

A schema file is read as a script. An `ALTER TABLE` after the `CREATE TABLE`,
in the same file, a later file of a schema directory or an imported file,
changes the table the way the server would:

```sql
CREATE TABLE items (id integer NOT NULL, qty integer, note text, legacy text);
ALTER TABLE items ADD PRIMARY KEY (id);
ALTER TABLE items ALTER COLUMN qty SET DEFAULT 1, ALTER COLUMN qty SET NOT NULL;
ALTER TABLE items ALTER COLUMN note TYPE varchar(200);
ALTER TABLE items DROP COLUMN legacy;
```

A PostgreSQL `ALTER COLUMN ... TYPE` can include an array in its `USING`
expression. In `USING ARRAY[a, b], ALTER COLUMN b TYPE int`, only the comma
after the array begins another operation.

A statement finds a table with or without the engine's default schema: on
PostgreSQL, `ALTER TABLE public.items` changes the table `CREATE TABLE items`
created, and `DROP TABLE items` drops one created as `public.items`. A
database URL that selects another schema by `search_path` creates a table
written without a schema in that schema, so a file read for such a run spells
each table one way. A `SET search_path` in the file selects the schema itself;
see [Select a schema or a database in the file](#select-a-schema-or-a-database-in-the-file).

Name each index in a schema file, for example `CREATE INDEX items_qty ON
items (qty)`. Ptah refuses `CREATE INDEX ON items (qty)` without a name.

`CREATE INDEX ... ON` finds a table or a materialized view by the same rule, in
the schema the name spells. A bare name means the default schema: `public` on
PostgreSQL, YugabyteDB and CockroachDB, `dbo` on SQL Server, and `main` on
SQLite. On MySQL and MariaDB it means the database the connection selects,
which the file does not name, so `app.items` and `items` are two tables there,
as they are to `ALTER TABLE`. A name that only a relation of another schema or
database carries is refused on every engine. PostgreSQL refuses
`CREATE INDEX ON items` beside only `app.items` with
`relation "items" does not exist`.

`DROP TABLE`, `DROP INDEX`, `DROP VIEW` and `DROP MATERIALIZED VIEW` remove the
object and what the server drops with it. A drop the server refuses is refused:
an undeclared object without `IF EXISTS`, a table a foreign key or a PostgreSQL
view still reads, a view another view reads there, the index behind a
constraint, and the last index a MySQL or MariaDB foreign key needs.

PostgreSQL requires each enum name to be unique in its schema. Declaring
the same enum twice fails even if the labels match. A table creates a row
type, so its name also conflicts with an enum in the same schema.

On PostgreSQL, dropping a partitioned table removes all its partitions,
including subpartitions. A reference from outside that tree, such as a view
of a partition, can prevent the drop.

On ClickHouse, `DROP TABLE` also removes a declared view or materialized view.
The SQL schema reader removes that view from the desired schema.

`DROP TRIGGER`, `DROP FUNCTION`, `DROP PROCEDURE`, `DROP SEQUENCE` and `DROP TYPE`
are refused by name: the model does not follow them, and stepping over one would
keep an object the script removes. `TRUNCATE`, `LOCK`, `SAVEPOINT` and the other
statements that change no schema object change nothing the read returns.

On PostgreSQL, `ALTER INDEX ... RENAME TO` renames an index, and the constraint
it backs. A column's own `UNIQUE` becomes a named one. A name another relation
holds is refused. `DROP INDEX` and `ALTER INDEX` find an index of a table or of
a materialized view in the schema the name spells, and a bare name means the
default schema, so `DROP INDEX app.items_idx` and `DROP INDEX items_idx` name
two indexes.

On SQLite, `DROP INDEX` finds an index the way SQLite compares index names:
ASCII letters match in either case, quoted or not, so `DROP INDEX IX` drops
the index `ix`. A non-ASCII letter in another case names another index, and
the statement is refused, as SQLite refuses it with `no such index`.

These operations are read:

- `ADD COLUMN`, `ADD PRIMARY KEY` and `ADD CONSTRAINT` (`UNIQUE`, `CHECK`,
  `FOREIGN KEY`);
- on PostgreSQL, `ADD [CONSTRAINT name] NOT NULL column`, which does what `SET
  NOT NULL` does and keeps the name. `NOT VALID` and `NO INHERIT` after the column
  are refused, because the model has no field for them;
- `ALTER [COLUMN] ... SET DEFAULT`, `DROP DEFAULT`, `SET NOT NULL`,
  `DROP NOT NULL` and `[SET DATA] TYPE`, with an optional `USING`;
- `DROP [COLUMN] [IF EXISTS]` and `RENAME [COLUMN] ... TO`;
- `DROP CONSTRAINT [IF EXISTS]` and `RENAME CONSTRAINT`, by the name the
  declaration gave the constraint or, for a column's own `UNIQUE`, the name
  the server gives it. `RENAME CONSTRAINT` also reads a column's named
  `NOT NULL`; use `ALTER COLUMN ... DROP NOT NULL` to remove it;
- the MySQL family's `MODIFY [COLUMN]`, `CHANGE [COLUMN]`, `DROP PRIMARY KEY`, `DROP FOREIGN KEY`,
  `DROP CHECK`, `DROP INDEX` and `RENAME INDEX`, and SQL Server's
  `ALTER COLUMN` with a new definition.

On PostgreSQL, a plan that adds a column with its own primary key writes the
column's `NOT NULL` and the `ADD PRIMARY KEY` as separate clauses of one
`ALTER TABLE` statement. An explicit name on the column's `NOT NULL` stays
with that column.

On MySQL and MariaDB, `ADD`, `MODIFY` and `CHANGE` can place a column
`FIRST` or `AFTER` another column. `CHANGE a b bigint` renames `a` to
`b` and replaces its definition. `ALGORITHM` and `LOCK` on `ALTER TABLE`,
`CREATE INDEX` and `DROP INDEX` describe how to run the operation and
do not change the declared schema.

`MODIFY` keeps the column's keys, as the server does. `UNIQUE` in it adds a
key, so on a column with its own key it adds a second one, such as `x_2`
beside `x`.

Anything else is refused by name rather than read as nothing: an `ALTER COLUMN`
action other than those above, `RENAME TO`, `CASCADE`, and an operation on a
table the document does not declare. So is an operation the server would
refuse:

- a second primary key;
- `DROP NOT NULL` or `DROP COLUMN` on a primary key column;
- a missing column or constraint, or a name already held.

Dropping or renaming a column that an index, a constraint, a partition key,
a view, a policy, a trigger or another table's foreign key still names can
be refused with the name of the dependent object. Drop the object first or
declare the column under its final name. On MySQL, MariaDB and SQL Server a
foreign key written on the column itself also blocks `DROP COLUMN`; drop the
key first. Column grants follow the column
through a rename and end when the column is dropped. A rename also keeps the
generated name of the column's own unique key on PostgreSQL, MySQL and MariaDB.
On MySQL and MariaDB the index the server built for a foreign key covers the
renamed column and keeps its name. The server keeps this index when you drop
the key, and `DROP COLUMN` takes the column out of it. An index left without a
column is gone.

Line comments between index key parts, routine parameters and routine header
clauses are ignored when the statement is rendered. Comments inside a stored
routine body stay part of the body.

An unnamed PostgreSQL primary key on `t` can be dropped or renamed as
`t_pkey`. On SQL Server, `DROP CONSTRAINT df_a` removes the column default
named `df_a`. MySQL and MariaDB ignore case in index and check names.
The reader accepts a quoted key name after `UNIQUE`, `FULLTEXT` or
`FOREIGN KEY` in the same way as after `INDEX`.

## Declare view options

A column list on a PostgreSQL view or materialized view supplies the aliases
of the outer `SELECT`. For example, `CREATE MATERIALIZED VIEW v (n) AS
SELECT a FROM t` gives the column `a` the name `n`. The query can start
with a comment or a `WITH` clause or stand in parentheses. Ptah refuses
a column list on a `VALUES` body. Write a `SELECT` with explicit aliases
instead.

The `WITH` list before `AS` declares a PostgreSQL view's options and a
materialized view's storage parameters, in the spellings `pg_dump` writes and
the bare ones alike:

```sql
CREATE VIEW order_report WITH (security_invoker = 'true') AS
  SELECT id, amount FROM orders;
CREATE MATERIALIZED VIEW order_totals WITH (fillfactor = 70) AS
  SELECT sum(amount) AS total FROM orders;
```

The plan removes a storage parameter or a false option the database holds and
the file leaves out, and [refuses to
remove](../../databases/postgresql/#a-security-option-the-declaration-leaves-out)
a security option the view holds on: write `security_invoker = false` for that.
[View options and storage
parameters](../../databases/postgresql/#view-options-and-storage-parameters) says
how they are compared and changed, and which engines take them.

`ALTER VIEW order_report OWNER TO reporting` after the view declares its owner,
and `ALTER MATERIALIZED VIEW` does the same for a materialized view. A view no
such statement names keeps whatever owner it has; see [View and materialized
view owners](../../databases/postgresql/#view-and-materialized-view-owners).

## Declare a check option

A view that ends in `WITH CHECK OPTION` declares a check option, as
`with_check` does in Go annotations and YAML, and the level the clause names
is kept:

```sql
CREATE VIEW positive_orders AS
  SELECT id, amount FROM orders WHERE amount > 0
  WITH LOCAL CHECK OPTION;
```

`WITH LOCAL CHECK OPTION` checks a row written through the view against the
view's own condition. `WITH CHECK OPTION` and `WITH CASCADED CHECK OPTION`
check it against the conditions of the views it reads as well. Go annotations
and YAML write the level in `with_check`: `true` or `cascaded`, `local`, or
`false`. HCL writes `check_option = LOCAL` or `check_option = CASCADED`.

The clause is not part of the view's query. PostgreSQL, MySQL and MariaDB
store it apart from the query, in `information_schema.views.check_option`, and
the comparison reads it from there. A view whose level differs from the
declared one is replaced. The plan writes `WITH LOCAL CHECK OPTION` for a
`LOCAL` view and `WITH CHECK OPTION` for a `CASCADED` one. The words inside a
string literal, a quoted name, a comment or a subquery stay part of the query.

SQL Server and Oracle have no `LOCAL` level, so the plan refuses a `LOCAL`
view there by name rather than create it with the stricter `CASCADED` check.

## Comments

`COMMENT ON CONSTRAINT ... ON table` stays executable when parsed SQL is rendered.

`COMMENT ON` sets a declared object's comment in the same file or a later
schema file:

```sql
CREATE TABLE notes (id integer PRIMARY KEY, body text);
COMMENT ON TABLE notes IS 'what users wrote';
COMMENT ON COLUMN notes.body IS 'the text, as typed';
```

`COMMENT ON` is read in the forms `pg_dump` writes for the objects Ptah models:

```sql
COMMENT ON FUNCTION app.score(integer, text) IS 'ranks a note';
COMMENT ON MATERIALIZED VIEW app.totals IS 'refreshed nightly';
COMMENT ON TRIGGER stamp_notes ON app.notes IS 'sets updated_at';
COMMENT ON POLICY own_notes ON app.notes IS 'owners only';
COMMENT ON CONSTRAINT positive ON app.notes IS 'ids start at one';
COMMENT ON TYPE app.mood IS 'how a user feels';
```

Ptah plans comments for tables, columns, indexes, constraints, schemas, roles,
views, materialized views, sequences, domains, composite types, ranges, enums,
extensions, functions, procedures, aggregates, triggers, and policies. An
aggregate takes its argument types, as `COMMENT ON AGGREGATE total(integer)`
does. Functions and procedures accept argument lists with optional argument names, or a bare name
when the document declares one overload. Triggers, policies, and constraints
are named `ON` their table. An index is named in the schema of its table or
materialized view, and a
bare name is an index of the default schema, so `COMMENT ON INDEX app.notes_idx`
and `COMMENT ON INDEX notes_idx` name two indexes. CockroachDB names an index
within its table, and two tables of one schema may each have an index of one
name. `COMMENT ON INDEX notes@notes_idx` names the index of one table there.

On PostgreSQL, a comment can name a declaration with or without the default
schema. For example, `COMMENT ON VIEW public.v` reaches `CREATE VIEW v`.

After a `SET search_path` in the file, a bare name in `COMMENT ON` is found
along the path. For example, after `SET search_path TO app`, `COMMENT ON
TYPE mood` comments on the enum `app.mood`. Qualify the type when the path
lists multiple schemas. See
[Select a schema or a database in the file](#select-a-schema-or-a-database-in-the-file).

On the PostgreSQL family a constraint is also found by the name the server
gives it: `users_pkey` for the primary key of `users`, and `users_n_check`,
`users_e_key` or `orders_user_id_fkey` for a CHECK, UNIQUE or foreign key
written on a column. Such a column constraint is then declared on the table,
under that name, so that it carries the comment.

`IS NULL` clears a declared object's comment; `'NULL'` sets the text `NULL`.

A statement that cannot be applied is refused by name, with the file it came
from:

- a comment on an object the document does not declare, or on a trigger or a
  policy of another table;
- a routine named by its name alone when the document declares more than one
  overload of it, or a function named as a procedure;
- on CockroachDB, an index named without its table when more than one table of
  the schema has an index of that name, which the server refuses as ambiguous;
- a comment on a domain's constraint (`ON DOMAIN`) or on any other kind of
  object, such as a foreign table or a cast.

A document may declare several overloads of a function or a procedure, as
`pg_dump` writes them. Each is a routine of its own, told apart by its input
argument types, so `COMMENT ON FUNCTION app.f(integer, text)` names one of them.

PostgreSQL functions retain `LEAKPROOF`, `STRICT` and `PARALLEL` through
conversion and export. Complete declarations without these clauses request
defaults. Property changes use `CREATE OR REPLACE FUNCTION`.

## Row-level security

PostgreSQL, CockroachDB and YugabyteDB schema files declare row-level security
with the statements a migration would run:

```sql
CREATE TABLE sites (id uuid PRIMARY KEY, tenant_id uuid NOT NULL);
ALTER TABLE sites ENABLE ROW LEVEL SECURITY;
ALTER TABLE sites FORCE ROW LEVEL SECURITY;
CREATE POLICY sites_tenant ON sites
  USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::uuid);
CREATE POLICY sites_scope ON sites AS RESTRICTIVE
  USING (current_setting('app.site_scope', true) = 'all');
```

`FORCE` subjects the table owner to policies. It requires `ENABLE` in the same
file and table lifetime, in either order. `DROP TABLE` ends that lifetime;
recreating the table restores its defaults. `DISABLE ROW LEVEL SECURITY` and
`NO FORCE ROW LEVEL SECURITY` are refused; omit protection to declare its absence.

`AS RESTRICTIVE` narrows permissive policies; `AS PERMISSIVE` is the default.
Both table flags are compared and planned in both directions. See
[PostgreSQL](../../databases/postgresql/#row-level-security).

`COMMENT ON POLICY name ON table IS 'text'` sets a declared policy's comment;
`IS NULL` clears it. The declaration must precede the comment, including across
SQL files.

## Role settings

A PostgreSQL schema file gives a role its configuration defaults with the
statements that set them:

```sql
CREATE ROLE app_reader LOGIN;
ALTER ROLE app_reader SET statement_timeout = '30s';
ALTER ROLE app_reader SET search_path TO "$user", public;
ALTER ROLE app_reader RESET work_mem;
```

`RESET` and `SET ... TO DEFAULT` take a setting away; a setting the file does
not name is left as the server holds it. Statements about one setting fold in
file order, and each needs its role declared before it. `ALTER ROLE ... IN
DATABASE`, `ALTER ROLE ALL`, `SET ... FROM CURRENT` and `RESET ALL` are refused.
See [Role settings](../../databases/postgresql/#role-settings).

## Role memberships

A schema file makes one role a member of another with `GRANT role TO member`,
the statement `ptah db read` prints for a membership:

```sql
CREATE ROLE app_reader;
CREATE ROLE app;
GRANT app_reader TO app WITH ADMIN OPTION;
```

The statement declares the membership on the member, as `member_of` does in
the other schema sources, so the member needs its `CREATE ROLE` before the
`GRANT`. The role granted need not be declared. `WITH ADMIN OPTION`, and on
PostgreSQL 16 and later a list such as `WITH ADMIN TRUE, INHERIT FALSE, SET
TRUE`, state the membership's options. A target that holds fewer options
refuses the others when it plans them. `GRANTED BY` is refused.

The statement is read on a target whose capabilities include
`role_membership` ([Capabilities](../../reference/capabilities/)). On another
target a `GRANT` without `ON` is refused. An unquoted `ALL` is a privilege on
every target, and so is an unquoted privilege word such as `SELECT` on MySQL,
so `GRANT ALL TO app` is refused rather than read as a role called `all`. Quote
the name of a role spelled like a privilege: `` GRANT `select` TO app ``.

A role that a `GRANT` makes a member owns its memberships: a membership the
server holds in another declared role, and that no `GRANT` states, is revoked.
A role no `GRANT` names keeps every membership the server holds, because a SQL
file has no statement that says a role belongs to no role.

## Declare a partition

On PostgreSQL and YugabyteDB, `CREATE TABLE ... PARTITION OF` declares a partition of
a table with `PARTITION BY`, whichever order the file writes them in:

```sql
CREATE TABLE events (id bigint NOT NULL, day date NOT NULL) PARTITION BY RANGE (day);
CREATE TABLE events_2026 PARTITION OF events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
CREATE TABLE events_rest PARTITION OF events DEFAULT;
```

The partition takes its columns from its parent, so it declares none. `ALTER TABLE
parent ATTACH PARTITION partition bound`, which `pg_dump` writes after the partition's
own `CREATE TABLE`, declares the same partition. Include the parent in the
dump so the reader can check the partition's columns against it.
[PostgreSQL table
partitions](../../databases/postgresql/#table-partitions) has the bound forms, how a
bound is compared, how a dump reads, and the forms that are refused. Every other
target refuses the statement by name.

## Start from a `pg_dump` file

On PostgreSQL, the reader takes the ownership statements `pg_dump --schema-only`
writes after each object it dumps:

```sql
ALTER SCHEMA app OWNER TO postgres;
ALTER TABLE app.t OWNER TO postgres;
ALTER FUNCTION app.f(integer) OWNER TO postgres;
ALTER AGGREGATE app.total(integer) OWNER TO postgres;
ALTER VIEW app.v OWNER TO postgres;
```

The reader takes `ALTER ... OWNER TO` for a table, schema, type, domain,
function, procedure, aggregate, sequence, view or materialized view, and a
function or procedure may carry its argument list. After a view or a materialized view the
statement declares the view's owner, as it does in any SQL file; see [View and
materialized view owners](../../databases/postgresql/#view-and-materialized-view-owners).
PostgreSQL also accepts `ALTER TABLE v OWNER TO app` for a view or
materialized view `v`. Ptah records that owner under either spelling, even
when an earlier file in the same schema directory declares the view.
After any other object it declares nothing: the role is not a role of the
schema, and the statement plans no `CREATE ROLE`, `GRANT` or `OWNER TO`.

So a plain dump plans as the same dump written with `--no-owner` does, plus the
owner of each view it holds. A dump names the roles of the server it was taken
from: create them on the target, or write the dump with `--no-owner` to leave
the owner of its views unmanaged. Another action on one of these kinds, such as
`ALTER SCHEMA ... RENAME TO`, and a role missing after `OWNER TO` are refused by
name. CockroachDB and YugabyteDB take the statement for a view, a materialized
view, a function and a procedure only, and YugabyteDB for an aggregate too.
Every other target refuses it, because its server has no `OWNER TO`.

### Serial and identity columns

`pg_dump` writes a `serial` column as four statements, and the reader reads
them as the one column `id serial` declares:

```sql
CREATE TABLE public.orders (id integer NOT NULL);
CREATE SEQUENCE public.orders_id_seq AS integer START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1;
ALTER SEQUENCE public.orders_id_seq OWNED BY public.orders.id;
ALTER TABLE ONLY public.orders ALTER COLUMN id SET DEFAULT nextval('public.orders_id_seq'::regclass);
```

The sequence is part of the column, as a read of the database reports it, so
a plan from the dump creates no sequence the database already holds. The
reader folds a sequence into its column only where `serial` builds it as the
dump states it:

- the column is `NOT NULL` or in the primary key, its type is `smallint`,
  `integer` or `bigint`, and its default is `nextval` of the sequence it owns;
- the sequence has the column's type, the name `<table>_<column>_seq`, the
  options `serial` gives it and no comment.

Any other sequence stays a sequence of its own, with its owner and its
options: one whose increment was changed after the table was created, one with
another name, or one with a comment. `ALTER SEQUENCE ... OWNED BY NONE` takes
the owner away, and any other action of `ALTER SEQUENCE` is refused by name. On
CockroachDB and YugabyteDB, the reader keeps the sequence as a sequence the
column owns, and a plan against a database that holds it does not create it
again.

`serial` is shorthand, and `ALTER TABLE` changes what it built. The reader
applies `ALTER COLUMN` to a `serial` column as the server does:

```sql
CREATE TABLE orders (id serial PRIMARY KEY);
ALTER TABLE orders ALTER COLUMN id TYPE bigint;
```

The column is `bigint` and still draws from `orders_id_seq`, which stays an
`integer` sequence and ends at 2147483647. `DROP DEFAULT`, `SET DEFAULT` and
`DROP NOT NULL` likewise leave the sequence owned by the column, and after
`DROP DEFAULT` the column can take an identity. A column renamed by `RENAME
COLUMN` keeps the sequence it was built with. On CockroachDB, a `serial`
column is an `INT8` with `DEFAULT unique_rowid()`, and the statements change
that column. A read with no dialect refuses these statements on a `serial`
column, because what the column keeps depends on the database.

`ALTER COLUMN ... TYPE serial`, or another serial type, is refused on
PostgreSQL and YugabyteDB, as the server answers `type "serial" does not
exist`. CockroachDB reads it as the integer type, with no default, and so does
the reader.

`CREATE SEQUENCE ... OWNED BY` names the owner as `ALTER SEQUENCE ... OWNED BY`
does: `table.column`, or `schema.table.column` where the schema is the
sequence's own. Either form reads as the column a read of the database
reports, so `OWNED BY public.orders.id` is the column `id` of `orders`. The
table and the column are found as an `ALTER TABLE` finds them, and the reader
refuses what PostgreSQL refuses: a table or a column the file has not declared
by then, a column written without its table, and a column of a table in
another schema. CockroachDB accepts a table in another schema, and the reader
refuses it there too. A column a database name qualifies,
`db.public.orders.id`, is refused: PostgreSQL takes it only for the database it
is connected to, and a schema file does not name one.

PostgreSQL renames a key and its backing index together. Dropping
a check or foreign key leaves an unrelated index of the same name.
Dropping a materialized view frees its index names.

The owner follows its column as the server's does. A `DROP TABLE` or a `DROP
COLUMN` drops the sequences the column owns, and a `RENAME COLUMN` keeps them
owned by the column under its new name. A sequence that `OWNED BY NONE`
released, or that a later `ALTER SEQUENCE ... OWNED BY` gave to another table,
stays.

An identity column is the column, `NOT NULL`, and an `ALTER TABLE ... ALTER
COLUMN ... ADD GENERATED ... AS IDENTITY` after it. The reader reads the
statement as the same clause written on the column, with the generation and
the options as the dump writes them. As for the clause on the column, a plan
compares the generation with the database and not the options. It refuses the statement where the server
refuses it: on a column that is an identity already, one with a default, a
nullable one outside the primary key, and one of a type other than `smallint`,
`integer` or `bigint`. CockroachDB reads the statement too; YugabyteDB refuses
it.

A table whose default draws from the sequence another table's `serial` or
identity column creates is created after that table, by `schema render`,
`schema apply`, `migrations generate` and `migrations checkpoint` alike:

```sql
CREATE TABLE orders (id serial PRIMARY KEY);
CREATE TABLE refunds (id integer DEFAULT nextval('orders_id_seq') PRIMARY KEY);
```

PostgreSQL resolves the name when it creates the default, so `refunds` created
first fails with `relation "orders_id_seq" does not exist`. The sequence is
known by the name an identity column declares with `SEQUENCE NAME` or the
name PostgreSQL derives, `<table>_<column>_seq` cut to 63 bytes. A sequence
declared on its own adds no dependency between tables.

A PostgreSQL schema accepts `ALTER TABLE [ONLY] ... REPLICA IDENTITY`,
including the statement `pg_dump` writes when a table uses an identity
other than the default. See [PostgreSQL table settings](../../databases/postgresql/#table-storage-and-replication).

## Select a schema or a database in the file

On PostgreSQL, CockroachDB and YugabyteDB, `SET search_path` selects the
schema that a name of one part after it is created in and found in, as `psql`
reads the file:

```sql
CREATE SCHEMA app;
SET search_path TO app;
CREATE TABLE users (id integer PRIMARY KEY);
CREATE TABLE orders (id integer PRIMARY KEY, user_id integer REFERENCES users (id));
```

Both tables are tables of `app`, and the key references `app.users`. The
reader follows the path for these names of one part:

- the name a `CREATE TABLE`, `CREATE VIEW`, `CREATE MATERIALIZED VIEW`,
  `CREATE SEQUENCE`, `CREATE TYPE`, `CREATE FUNCTION`, `CREATE PROCEDURE` or
  `CREATE AGGREGATE` gives its object;
- the table an index, a key or an `ALTER TABLE` names, the sequence an
  `ALTER SEQUENCE` names, the table of its `OWNED BY` column, and the index an
  `ALTER INDEX` names;
- the object of a `GRANT` or a `REVOKE`, and the object of a `COMMENT ON`,
  including the table of a column, trigger, constraint or policy;
- each relation a view or a materialized view reads, which PostgreSQL binds
  when it creates the view: `SELECT id FROM t` after `SET search_path TO app`
  is read as `SELECT id FROM "app".t`. A relation whose name begins with `pg_`
  stays as written, because `pg_catalog` comes first on every path;
- the sequence a default names in a string, such as
  `nextval('orders_id_seq'::regclass)`, which PostgreSQL also binds when it
  creates the default;
- the table of `CREATE POLICY`, of `COMMENT ON POLICY` and of
  `ALTER TABLE ... ROW LEVEL SECURITY`, the tables of `CREATE PUBLICATION` and
  `ALTER PUBLICATION`, and the name `CREATE DOMAIN` or `CREATE TYPE` gives a
  domain, a composite type or a range type;
- a function the file declares in the path's schema, where a column default,
  a check, an index, a trigger or a view calls it by one part, and an enum the
  file declares there, where a column type or a cast names it by one part.
  PostgreSQL binds both when it creates the object that names them:
  `DEFAULT 'x'::mood` after `SET search_path TO app` is read as
  `DEFAULT 'x'::app.mood`. A built-in function or type, and any name the file
  does not declare in that schema, stays as written. A call by one part of a
  function the file declares there under the name of a function `pg_catalog`
  holds, such as `lower`, is refused: PostgreSQL searches `pg_catalog` first,
  and the types of the call's arguments decide which function binds. Write
  `app.lower(...)` or `pg_catalog.lower(...)`.

On PostgreSQL and YugabyteDB, a `LANGUAGE sql` function or procedure body
that reads or writes a relation of one name part after a path that names a
schema is refused. The server checks the body along the path when it creates
the routine, but each call reads the name along the caller's path, so neither
the text as written nor a qualified text gives the routine `psql` creates. A
PL/pgSQL body reads no relation when the routine is created and is kept as
written.

CockroachDB binds each relation a routine body reads or writes when it creates
the routine, in SQL and in PL/pgSQL, and keeps the body with the schema in
front of each name. The reader does the same: after `SET search_path TO app`,
`INSERT INTO t2 VALUES (3)` in a procedure body is read as
`INSERT INTO "app".t2 VALUES (3)`.

A path of several schemas is followed by looking each name up along it, over
what the file declares:

```sql
CREATE SCHEMA app;
CREATE TABLE users (id integer PRIMARY KEY);
SET search_path TO app, public;
CREATE TABLE orders (id integer PRIMARY KEY, user_id integer REFERENCES users (id));
```

The server creates a name of one part in the first schema of the path that
exists, so `orders` is a table of `app`. The reader takes the first schema
when the file creates it or declares an object in it before the statement,
or when it is the default schema. It finds a name of one part in the first
schema of the path where the file declares an object of that name, so the
key references `public.users`; once the file declares `app.users`, the same
key references `app.users`. After `DROP TABLE app.users`, the next lookup
finds `public.users` again. Ptah also follows the path for `ALTER VIEW ...
OWNER TO` and for the table in CockroachDB's `ALTER INDEX t@k`.

A function or an enum that an expression names
is found the same way, and one the file declares in no schema of the path
stays as written. A relation the file declares in no schema of the path is
refused, because another schema of the path may hold it on the server.

On PostgreSQL and YugabyteDB, `CREATE EXTENSION` without `WITH SCHEMA` after
a path that names a schema is refused, and the error says to add
`WITH SCHEMA`. The server installs such an extension in the first schema of
the path that exists, with its types and functions. The reader does not know
which types and functions an extension creates, so it cannot write the
schema in front of a name that uses one. Write `WITH SCHEMA app` to put an
extension in `app`, and qualify the names that use it. With no path, or with
the default path, the statement reads as written. CockroachDB installs an
extension in no schema, so the statement reads as written there.

The reader reads `SET [SESSION] search_path TO ...` or `= ...`, `TO DEFAULT`,
`RESET search_path`, `RESET ALL`, and
`SELECT pg_catalog.set_config('search_path', '...', false)`, the form
`pg_dump` writes. A `pg_catalog` after the first schema changes nothing the
file creates, and `"$user", public` is the server's default path, which the
connection resolves as it resolves a run with no `SET`.

A name of one part after a path the reader cannot follow is refused, and the
error names the statement that set the path. The reader cannot follow:

- a name created after a path of several schemas whose first schema the file
  does not create before the statement, such as
  `SET search_path TO missing, public`: the server creates the name in
  `missing` where it exists, and in `public` where it does not;
- a relation found after a path of several schemas that the file declares in
  none of them, and every name of one part in a statement the reader does not
  look up along such a path: `ALTER SEQUENCE`, `ALTER INDEX` without its
  table, `DROP`,
  `GRANT ... ON ROUTINE`, the table of `CREATE POLICY`, of
  `CREATE PUBLICATION` and of a `COMMENT ON DOMAIN`, and a function or a type
  `CREATE AGGREGATE` names, other than a built-in one;
- a path that names `"$user"` beside any schema but the default one, because
  the server creates in the schema named after the role when one exists;
- a path that selects no schema, such as the empty path `pg_dump` writes,
  after which the server refuses `CREATE TABLE t` with
  `no schema has been selected to create in`;
- a path whose first schema is `pg_catalog` or `pg_temp`;
- `SET LOCAL` and `set_config(..., true)`, which last until the transaction
  ends;
- a `set_config` call whose value is not a string constant.

```text
error: error parsing schema file: read SQL schema file schema.sql:3:14: unsupported feature: t is created in the first schema of the path SET search_path TO a, b sets that exists; the file does not create a before this statement, so the reader does not know whether the server holds it; create the schema in the file first, or qualify the name
```

A database built from a file with `SET search_path TO app` by a reader that
did not follow the path holds the tables in `public`. Planned against it, the file would create
`app.t` and drop `public.t` with its rows, so the plan is refused and names
the statement that moves each table, `ALTER TABLE "public"."t" SET SCHEMA "app"`.
Run it, and the same for each other object of the file, before the first
apply; see
[A table declared in another schema](../../direct/apply/#a-table-declared-in-another-schema).

A file that writes every name with its schema reads after any of these, so a
`pg_dump` file reads as it is. The name of a schema is not in a schema, so
`ALTER SCHEMA app OWNER TO ...`, which `pg_dump` writes after the empty path,
reads too. The selection lasts to the end of the file that
makes it: a file an `atlas:import` comment pulls in starts from the default.

On SQL Server, `USE` selects a database of the server, and the objects after
it are created there. The reader takes a `USE` that ends at its name, with or
without a semicolon or `GO` after it, and the database the URL names receives
the objects. A file may name one database: after a `USE` that names another
database, the next statement that declares an object is refused, because the
object belongs to a database the schema does not hold. A `USE` that no
declaration follows, such as the `USE [master]` a script ends with, changes
nothing, and `CREATE DATABASE` declares nothing, so a script that creates a
database and then selects it reads. Names are compared without regard to case.
Write the objects of each database in a file of its own. A statement the
reader steps over, such as `SET ANSI_NULLS ON`, ends at the `GO` line of its
batch; see [Where a SQL Server statement ends](#where-a-sql-server-statement-ends).

A SQL Server table, view, index or trigger name may carry its database, as
`app.dbo.t` and `app..t` do, the second in the default schema. The database
part is dropped where it names the database a `USE` before the first
declaration selected. A name in `tempdb` is refused as a temporary object. A
name in any other database, or on a linked server, is refused too, because the
file declares the objects of one database.

On ClickHouse, `USE` selects the database a name of one part after it is in. A
run reaches the one database its URL names, so a `USE` of the connected
database changes nothing, and an object a `USE` places in another database is
refused when the plan is made, as an object written `other.t` is. On MySQL and
MariaDB, `USE` selects the database of the names after it; see
[MySQL](../../databases/mysql/).

## A table created from a query

A schema file declares each table with its columns. A statement that creates a
table from a query is refused, because Ptah does not run the query and so
cannot know the columns it returns:

- `SELECT ... INTO d FROM c` on PostgreSQL, CockroachDB, YugabyteDB and SQL
  Server, after a `WITH` clause too, and `SELECT a INTO UNLOGGED d`;
- `CREATE TABLE d AS SELECT ...`, also when the query is in parentheses or
  starts with `WITH`, `TABLE` or `VALUES`, and when the statement lists some
  columns beside the query;
- on MySQL and MariaDB, the forms without `AS`, such as
  `CREATE TABLE d SELECT ...` and `CREATE TABLE d (SELECT ...)`.

```text
schema.sql:2:10: unsupported feature: SELECT ... INTO d takes the columns of d from a query, so a schema file cannot declare them; write the columns of d out in a CREATE TABLE
schema.sql:2:1: unsupported feature: CREATE TABLE d takes the columns of d from a query, so a schema file cannot declare them; write the columns of d out in a CREATE TABLE
```

A `SELECT` that creates no table in the schema is stepped over: a plain query,
`INSERT INTO ... SELECT`, `SELECT ... INTO` a temporary table, such as
`INTO TEMP d` or `INTO #d`, and on MySQL, MariaDB and Oracle
`SELECT ... INTO` a variable or a file. `CREATE TABLE IF NOT EXISTS d AS
SELECT ...` of a table the file already declares is skipped, as the server
skips it. Migration files may hold all of these statements; the refusal is
about a schema file alone.

## Where a SQL Server statement ends

T-SQL needs no semicolon between statements. A statement in a SQL Server
schema file ends at a semicolon or at a `GO` line. A statement Ptah steps over,
a filtered index condition, a column default and a view body also end where the
next `CREATE`, `ALTER`, `DROP`, `GRANT`, `REVOKE` or `DENY` statement or
`sp_addextendedproperty` call begins, so `SET NOCOUNT ON` followed by
`CREATE TABLE` on the next line declares the table. A procedure, function or
trigger body runs to the end of its batch, as the server reads it.

## API export metadata

SQL DDL cannot author Ptah's export-only `api_name`, `openapi_name`,
`graphql_name`, `proto_name`, `api_type`, or `api_expose` metadata. Exports
work from a SQL schema, with public names, types, and exposure derived from the
persistence schema. Use
[YAML](../yaml/), [HCL](../hcl/), or [Go annotations](../go-annotations/) when
the published contract must differ from database names and types.

## `--dialect` decides how the file is read, not only how it is written

SQL Server and ClickHouse accept a comma after the last column or
constraint of a `CREATE TABLE`. PostgreSQL, MySQL, MariaDB, CockroachDB
and SQLite reject it. Ptah reports the comma as a syntax error on those
dialects. A valid privilege statement outside the parser's coverage, such
as PostgreSQL's `GRANT USAGE ON TYPE mood TO app`, gives
`coverage/unsupported-statement` in `ptah sql lint`.

The dialect selects the tokenizer as well as the renderer: whether a backslash
escapes inside a string, whether `E'...'` is an escape string, whether a string
continues on the next line, whether `--x` without a space is a comment, and
whether `[name]` is an identifier.

**A file that the named engine would reject is rejected here.** PostgreSQL runs
with `standard_conforming_strings` on, so a backslash is an ordinary character
and `DEFAULT 'a\'b'` is an unterminated string — PostgreSQL 18 answers
`unterminated bit string literal`. Read with `--dialect postgres`, Ptah refuses
it too. Read with `--dialect mysql`, where a backslash escapes, the same bytes
are a valid default.

The reader keeps numeric defaults such as `1e3` and `.5`. PostgreSQL
also takes `0::bigint`, `true::boolean` and bit strings such as `B'101'`
or `X'F'`. A SQLite blob default can be written as `X'6A'`.

A foreign key action starts with `ON DELETE` or `ON UPDATE`. Ptah refuses
an unknown action keyword, a second generation clause or a default on a
generated column. PostgreSQL rejects `NULL` and `NOT NULL` together.
MySQL takes the last clause and SQLite keeps `NOT NULL`.

When comparing generated expressions, parentheses in a string are data.
For example, `coalesce(a, '(abc)')` differs from `coalesce(a, 'abc')`,
even though `(a) + 1` and `a + 1` compare as equal.

**A column default that is one word is read as the engine reads it.** A
function the engine calls without parentheses is kept as an expression, in any
letter case:

| Dialect | Words kept as expressions, beside `NULL` and the current-time keywords |
| --- | --- |
| `postgres` | `CURRENT_USER`, `SESSION_USER`, `CURRENT_ROLE`, `USER`, `CURRENT_SCHEMA`, `CURRENT_CATALOG`, `SYSTEM_USER` |
| `cockroachdb`, `yugabytedb` | the same, without `SYSTEM_USER` |
| `sqlserver` | `CURRENT_USER`, `SESSION_USER`, `SYSTEM_USER`, `USER`, `CURRENT_DATE` |
| `mysql` | `LOCALTIME`, `LOCALTIMESTAMP` |
| `mariadb`, `clickhouse` | every word, since the server reads a column or a function name |

The comparison matches a word with the spelling the server stores, such as
SQL Server's `user_name()` for `CURRENT_USER`, so a second apply plans
nothing. `TRUE`, `FALSE` and numbers are values. SQLite stores any other word
as a string, and Ptah writes it as one. PostgreSQL, CockroachDB, YugabyteDB,
MySQL, SQL Server and Oracle refuse such a word, and so does Ptah:

```text
schema.sql:1:44: expected default value: DEFAULT nonsense is a bare word, not a string: write DEFAULT 'nonsense' for the string; PostgreSQL reads it as a column reference and answers cannot use column reference in DEFAULT expression
```

Write `'nonsense'` where the string is meant. A file read with no dialect
keeps `CURRENT_USER`, `SESSION_USER`, `SYSTEM_USER`, `CURRENT_ROLE`, `USER`,
`CURRENT_SCHEMA` and `CURRENT_CATALOG` as expressions.

**A quoted name follows the same rules.** SQLite reads `DEFAULT "new"`,
`` DEFAULT `new` `` and `DEFAULT [new]` as the string `'new'`, and
`DEFAULT ""` as the empty string, in a schema file and in the database, so
Ptah writes each as a single-quoted string. MariaDB and ClickHouse read a
quoted name as a column. MySQL and MariaDB read `"new"` as a string.
PostgreSQL, CockroachDB, YugabyteDB, SQL Server, Oracle, and MySQL with
backticks refuse the name, and so does Ptah.

**A column default with an operator is read as the engine reads it.**
PostgreSQL, CockroachDB, YugabyteDB, SQL Server, Oracle and ClickHouse take
`DEFAULT 5 - 2`, and the default ends where the column's next clause begins.
MySQL, MariaDB and SQLite take an expression default only in parentheses,
`DEFAULT (5 - 2)`, and answer a syntax error to an operator outside them,
`+` included. Read with one of those dialects, the file is refused, and the
refusal names the parenthesized form:

```text
schema.sql:3:19: expected default value: 5 - 2 is an operator expression outside parentheses: write DEFAULT (5 - 2); MySQL 26.10 takes an expression default only in parentheses and answers ERROR 1064 (42000) to an operator outside them
```

A comment inside such a default separates its tokens, as whitespace does, and
is not kept, so `DEFAULT 5 - 2 -- the answer` on a line of its own still ends
before the next column. After an operator, PostgreSQL, CockroachDB and
YugabyteDB read `IS [NOT] DISTINCT FROM` but no other `IS` test, and no `AND`
or `OR`, unless the whole default is in parentheses; SQL Server reads no
predicate in a default at all. Ptah refuses those defaults where the server
does. Oracle and ClickHouse read `DEFAULT 1 + 2 IS NOT NULL` as one
expression, with the `NOT NULL` belonging to the test.

The shifts `<<` and `>>` are read on PostgreSQL, CockroachDB, YugabyteDB and
SQL Server, and refused on Oracle and ClickHouse, which have no shift operator.
`==` is read only on ClickHouse, which stores it as `=`. `DEFAULT NOT NULL`
declares the default `NOT NULL` on Oracle and ClickHouse, which is NULL, and
leaves the column nullable; every other engine answers a syntax error, and Ptah
refuses it. A number written beside a number type, as in `DEFAULT -1` on an
`INT` column, is written as a number on every engine but ClickHouse, which
casts a quoted one. Beside a text type it is quoted, so `DEFAULT 007` on a
`VARCHAR` column is the string `'007'`.

**A PostgreSQL string constant is read in every spelling the server reads.**
With `--dialect postgres` or `yugabytedb`, a comment, a column or domain default and an enum
label may each be written as a dollar-quoted string, an `E'...'` escape string,
a `U&'...'` Unicode escape string with an optional `UESCAPE` clause, or a
string continued on the next line:

```sql
COMMENT ON COLUMN notes.body IS 'the text, '
  'as typed';
COMMENT ON TABLE notes IS $c$what users wrote, apostrophes and all$c$;
```

Each reads as the one string the server stores, so the file compares clean
against a database it was applied to. The continuation follows PostgreSQL's
rule: only whitespace between the two strings, with at least one newline in
it, and a `--` comment counts as whitespace. Two strings on one line, or with a
block comment between them, are refused, as PostgreSQL refuses them, and so is
an escape the server rejects, such as `U&'\0000'`. YugabyteDB 2026.1.2 reads
both spellings by the same rules. With `--dialect cockroachdb`, a comment,
default or label written as a continued string or a `U&'...'` string is
refused: CockroachDB applies a different continuation rule and has no `U&'...'`
strings.

On PostgreSQL, CockroachDB, YugabyteDB, SQL Server and ClickHouse a block
comment may hold another, as `/* a /* b */ c */`, and reads as one comment to
its own `*/`, as the server reads it. The same holds for a migration body, which
`migrations up` splits into statements by these rules. The other dialects end a
comment at the first `*/`. Ptah refuses a schema file or migration body that
ends inside a block comment and reports where the open comment begins. Where
comments nest, a `/*` inside a comment, such as the glob in `/* logs/*.csv */`,
needs a `*/` of its own.

**A version-guarded span is stepped over, except where it holds a key's
options, a database's defaults, a trigger, a view or a `SET`.** `mysqldump` writes
``KEY `k` (`a`) /*!80000 INVISIBLE */`` and ``FULLTEXT KEY `ft` (`bio`) /*!50100 WITH PARSER `ngram` */``, and
both reach the schema. Other guards hold version-conditional fragments Ptah
does not model, and `mariadb-dump` opens every file with `/*M!999999\- enable
the sandbox mode */`, a guard no server executes.

`mysqldump` and `mariadb-dump` write each trigger and view in guards alone,
a view after a stand-in view and a `DROP VIEW`:

```sql
/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`localhost`*/ /*!50003 TRIGGER `tr` BEFORE INSERT ON `t` FOR EACH ROW SET NEW.n = 1 */;
/*!50001 DROP VIEW IF EXISTS `v`*/;
/*!50001 CREATE ALGORITHM=UNDEFINED */
/*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */
/*!50001 VIEW `v` AS select `t`.`id` AS `id` from `t` */;
```

Ptah reads these guards together and follows quoted account names even when
they contain spaces. Inside a guard, a comment or a quoted value in the
trigger body can contain `*/`. An unresolved guarded definition reports its
object and position. The stand-in is dropped and the view after it stays.

A plan creates a trigger, view or routine as the account that runs the plan.
If the file names another `DEFINER`, the body could run with broader privileges.
Ptah refuses a live plan that would create such an object with definer rights
unless it can match the accounts. `schema validate --no-skipped` reports the
omitted account even without a connection. To retain the explicit account,
apply the SQL with its `DEFINER` clause in a migration.
`ALGORITHM=UNDEFINED` lets the server choose, as a view without the clause does.
The reader refuses another algorithm or a guard it cannot resolve, such as a
trigger guarded on MySQL version 50700 or later.

A `SET sql_mode` in a guard sets the mode of the routines and triggers after it. See
[stored program SQL modes](../../databases/mysql/#stored-program-sql-modes).
The guards inside a `CREATE DATABASE` or `CREATE SCHEMA` are read where the
server runs them, so ``CREATE DATABASE /*!32312 IF NOT EXISTS*/ `dv` /*!40100
DEFAULT CHARACTER SET latin1 */`` states the database's character set; see
[a database's character set](../../databases/mysql/#a-databases-character-set).

**An unquoted name folds the way the engine folds it.** PostgreSQL and
YugabyteDB lower the ASCII letters of an unquoted name, so `CREATE TABLE Docs
(Id integer)` declares the table `docs` with the column `id`, and a later
`ALTER TABLE DOCS` or `CREATE POLICY p ON docs` names that table. CockroachDB
lowers every letter of an unquoted name, past ASCII too. A quoted name keeps
its case on all three. The rule covers every name the file writes: tables,
columns, indexes, constraints, policies, roles, and the object a statement such
as `GRANT` or `CREATE INDEX` names. Other dialects, and a read with no dialect,
keep a name as written.

A quoted role name keeps significant white space. On PostgreSQL, MariaDB and
Oracle, `" reader"` and `reader` name different principals; use
backticks for the quoted MariaDB name. A grant, revoke, comparison, rollback
and `ptah db read` keep that distinction. In particular, `" public"` is a role
name and does not mean the `PUBLIC` grantee. SQL Server keeps its
[principal-name restrictions](../../databases/sqlserver/#denying-a-permission).
PostgreSQL and Oracle also preserve trailing spaces. MariaDB preserves
trailing tabs but refuses trailing ASCII spaces, which its `CREATE ROLE`
removes. MySQL refuses surrounding white space in principal declarations;
use the [stored, unpadded name](../../databases/mysql/#roles-and-grants).

An `ALTER TABLE` reaches the table and column its dialect's server would
find for the names it writes. `"Docs"` and `docs` are two tables on PostgreSQL,
and a file may declare both: each keeps its own columns, and `ALTER TABLE docs`
changes `docs`. In a file that declares only `"Docs"`, the same statement is
refused, as PostgreSQL refuses it. ClickHouse compares names exactly too.
SQLite ignores the case of ASCII letters, quoted or not, so `ALTER TABLE docs`
reaches `Docs` there, and `ärger` does not reach `Ärger`. SQL Server, under its
default case-insensitive collation, ignores case past ASCII as well. MySQL and
MariaDB compare column names without case. A MySQL table name follows the
server's `lower_case_table_names`, which a schema file does not carry, so a
spelling reaches a table that matches it exactly, or else the one table that
differs from it only in case. A read with no dialect compares exactly.

A `PRIMARY KEY`, `UNIQUE`, foreign key or index names its columns by the same
rule, and each is read with the spelling its column is declared in. So MySQL and
MariaDB take `PRIMARY KEY (ID)` over a column `id`, and so does the reader. A
primary key, `UNIQUE` or foreign key that names a column the table does not
declare is refused, with the column it names. An expression in a primary key is
refused too, except on ClickHouse, whose key is a list of expressions. There
the column list takes a column or a function of one column, as in
`PRIMARY KEY (toDate(ts), id)`. Write any other expression in the `ORDER BY`
after the engine.

A table takes one primary key. A file that adds a second one is refused at the
statement that adds it: a `CREATE TABLE` with two keys, on its columns or beside
them, and an `ALTER TABLE` that adds a key, or a column with one, to a table that
has a key. On ClickHouse, the columns that say `PRIMARY KEY` form one key, and a
`PRIMARY KEY` clause beside them is refused.

One `ALTER TABLE` may replace the key. PostgreSQL, YugabyteDB, MySQL and MariaDB
drop the old key first, wherever the drop stands in the statement, and so does
the reader: `ADD COLUMN c int PRIMARY KEY, DROP CONSTRAINT a_pkey` leaves the key
over `c`. On CockroachDB, write the drop before the new key.

On SQLite, an unnamed `UNIQUE` constraint matches the live key by its columns.
SQLite's internal `sqlite_autoindex_...` name remains available for selection.

**A name past the limit is cut where the server cuts it.** PostgreSQL and
YugabyteDB keep the first 63 bytes of a longer name, quoted or not, ending on a
character boundary, and print a notice. The reader records the object under the
same name, so render, compare and planning all use the name the database holds:
a foreign key that Ent's schema export names in 64 bytes is the key the server
holds, and an `ALTER TABLE` that names it by its first 63 bytes reaches it.
CockroachDB keeps a long name whole, and so does the reader there.

Every command that reads the file reports the names it cuts in one warning, on
`ptah` and `ptah-compat` alike. One name is reported as itself, such as
`warning: schema file schema.sql: foreign key "…" in table "public.orders" is
69 bytes; the server keeps its first 63: "…"`. Several are one line with how
many, counted once each however often the run reads them. A `PRIMARY KEY` or
`UNIQUE` constraint counts once, although the server stores its index under the
same name:

```text
warning: 47 names are longer than 63 bytes; the server keeps their first 63 bytes, and they are read that way; PTAH_LOG_LEVEL=debug lists them
```

`PTAH_LOG_LEVEL=debug` lists each name written and kept, and
`PTAH_LOG_FORMAT=json` lists them as records with `written`, `stored`, `kind`,
`scope`, `source` and `limit` fields, followed by the summary as a record with
`category` and `count`. The summary record is written at any log level, as the
text line is. The strict compatibility
profile refuses both variables. See
[Warnings about many objects](../../operate/troubleshooting/#warnings-about-many-objects).

Two different names cut to one are refused in the namespace where the server
stores them as one. PostgreSQL keeps one namespace per schema for tables, views,
materialized views, sequences and indexes, including the index that a
`PRIMARY KEY`, `UNIQUE` or `EXCLUDE` constraint builds under its own name.
Constraint, column and trigger names are unique per table, so two tables may
each hold a foreign key of the same cut name. A function or procedure name is
unique per schema together with its argument types. The refusal names both declarations and the
name they share. It holds under `IF NOT EXISTS` and `OR REPLACE` too, where the
server skips the second statement or lets it replace the first: the file names
two objects, and the server would keep one of them without an error. Ptah is
stricter than the server here.

Lint reports the same names without a database. `ptah sql lint` reports each
cut name as `naming/identifier-too-long`, a warning, and each cut name the server refuses as already
in use as `naming/identifier-collision`, an error, at the line and column where the name is written.
`ptah migrations lint` reports them as `naming/identifier-too-long` and `naming/identifier-collision` at the line of the
statement, and follows the names across the directory in the order its
versions apply. A guarded statement whose cut name lands on a name in use is
reported as `naming/identifier-too-long`, with a note that the server keeps one of the
two objects, because the server accepts the statement. Both commands read
`.ptah-lint.yaml`, so a project can promote `naming/identifier-too-long` to an error or disable it
like any other rule; see [Lint rules](../../reference/lint-rules/).

The same namespaces decide a name written twice. A table created again without
`IF NOT EXISTS`, a second index of one name, an index, view or sequence named
like a table, a `CREATE OR REPLACE VIEW` under the name of a table, or a
constraint added under a name the table already uses is refused, as PostgreSQL
refuses it with `already exists` or `is not a view`. Two `PRIMARY KEY` or
`UNIQUE` constraints that one `CREATE TABLE` writes identically, name and
definition alike, are read as one, as the server keeps one.

A schema directory refuses an object that a later file declares again while the name is in use.
A later file may drop a view, materialized view or index and then create it
again. A drop after the duplicate declaration cannot free the name in time.
The files compare names the way the server of the dialect does, as one file does:
ClickHouse and PostgreSQL keep `W` and `w` apart, SQLite folds ASCII letters,
MySQL and MariaDB compare index names without case, and MySQL compares trigger
names without case too.

An extension one file creates twice without `IF NOT EXISTS` is refused on
PostgreSQL and YugabyteDB, which refuse the second `CREATE EXTENSION` with
`extension "pgcrypto" already exists`. CockroachDB runs the second statement,
so a file read for it declares the extension once.

On PostgreSQL and YugabyteDB, a guard on a name written twice is read the way
the server runs it, in one file or across the files of a schema directory, so
a database built from the file and the file itself compare equal:

- A `CREATE TABLE`, `CREATE INDEX`, `CREATE SEQUENCE` or `CREATE MATERIALIZED
  VIEW ... IF NOT EXISTS` is skipped whole when its name is taken in the
  namespace the server checks. The first declaration stands with nothing of
  the second, not its columns, keys or options.
- Another kind of object can hold the name, such as a view of the table's
  name, and so can a name the server derives: `t_pkey` for the primary key of
  `t`, `t_a_key` for a `UNIQUE` column `a`, and `t_id_seq` for the sequence of
  a `serial` or identity column `id`. An identity column's `SEQUENCE NAME`
  names its sequence instead.
- Keys of one `CREATE TABLE` that are equal build one index, the primary key's
  first: `id int PRIMARY KEY UNIQUE` holds `t_pkey` alone. `ALTER TABLE` folds
  no keys.
- A name is free again once the server drops it. A `DROP TABLE` drops the
  indexes, keys and column sequences of its table, and a `DROP COLUMN` the
  column's own key and sequence. A sequence a default only draws from stays.
- A `CREATE OR REPLACE` view, function, procedure or trigger replaces the
  definition of the object the server finds, `public.v` and `v` alike. The
  last definition counts, and a comment on the first one stays.

On other engines the reader skips a `CREATE TABLE`, `CREATE SEQUENCE`,
`CREATE VIEW`, `CREATE MATERIALIZED VIEW` or `CREATE INDEX ... IF NOT EXISTS`
whose name the file already declares, as the server skips it. A table or a sequence of the
statement's own kind holds the name, and so does any object of a kind that
shares the tables' namespace, listed below: on MySQL a `CREATE TABLE IF NOT
EXISTS t` after a view `t` is skipped, as the server skips it with Note 1050.
CockroachDB names indexes per table.

MySQL, MariaDB and SQL Server hold one routine per name, so a
`CREATE OR REPLACE` or `CREATE OR ALTER` replaces the routine of its name,
whatever arguments either takes. MariaDB drops a routine's comment on `OR
REPLACE`, so only the replacement's comment stays there.

MariaDB routine names compare without case. MariaDB trigger names follow
the connected server's `lower_case_table_names`. Oracle replacement follows
the stored name, including the case of quoted names. SQL Server replacement
uses the default case-insensitive lookup for declared objects.

The other engines cut no long names, but they refuse a second object under a
name the tables of the schema share with other kinds of object. The reader
refuses such a file as it reads it, before any statement runs. The kinds that
share the tables' namespace differ by engine:

- Oracle and CockroachDB: views, materialized views and sequences.
- MariaDB and SQL Server: views and sequences.
- MySQL: views.
- ClickHouse: views and materialized views.
- SQLite: views and indexes.

So on Oracle a sequence named like a table is refused, as Oracle refuses it
with ORA-00955, and on SQLite an index named like a table is refused. A table,
or an object of a listed kind, declared twice under one name without `IF NOT
EXISTS` is refused the same way. A kind not in the list keeps a namespace of
its own, so an Oracle index may take a table's name.

Trigger names have a namespace of their own. SQLite, MySQL, MariaDB and Oracle
keep one per schema, so a trigger `h` on `u` after a trigger `h` on `t` is
refused, in one file or across the files of a schema directory. SQLite refuses
it with `trigger h already exists`, MySQL and MariaDB with `ERROR 1359` and
Oracle with ORA-04081. PostgreSQL, CockroachDB and YugabyteDB keep one per
table and create both. SQL Server keeps triggers with its tables, views and
routines, and a plan refuses two of one name. The guards follow the server:

- `CREATE OR REPLACE TRIGGER` replaces the trigger of its name on its own
  table, and is refused over one on another table.
- `CREATE TRIGGER IF NOT EXISTS` is read on SQLite, MySQL, MariaDB and
  Oracle, and skipped over a trigger of its name. MySQL skips it only over a
  trigger on its own table and refuses it over one on another table with
  `ERROR 4100`, and so does the reader. PostgreSQL and CockroachDB refuse the
  guard with a syntax error, and the reader refuses it on the PostgreSQL
  family, YugabyteDB included.
- MySQL compares two trigger names without case, so `H` is refused beside `h`.
  MariaDB started with `lower_case_table_names` 0 keeps them apart.

Two names are one name where the server compares them as one:

- SQLite folds ASCII letters, so an index `T` is refused beside a table `t`,
  and tables `ä` and `Ä` are two tables.
- Oracle compares the name it stores: an unquoted name in upper case, and a
  quoted one as written. A view `"T"` is refused beside a table `t`, and
  `"t"` beside `t` is accepted. So are `"Comment"` beside `"COMMENT"`,
  `"_a"` beside `"_A"` and `"a b"` beside `"A B"`, and a guarded statement
  over such a name is not skipped. Every letter of an unquoted name is
  folded, so a view `"ÉTÉ"` is refused beside a table `été`.
- SQL Server ignores trailing spaces under every collation, so `[t ]` is
  refused beside `t`. Whether `T` and `t` are one name depends on the
  database's collation. The reader does not read it, so it keeps them apart,
  as a case-sensitive collation does. A plan against a database compares the
  names under the collation the connection reads: under a case-insensitive
  collation such as the default one, a file that declares both is refused
  before any statement runs, and under a case-sensitive one both are created.
- MySQL and MariaDB keep `t` and `T` apart, unless the connection reads a
  `lower_case_table_names` of 1 or 2. Then the reader takes two names that
  differ only in the case of ASCII letters for one name. It takes no other
  pair for one: the server keeps `ა` and `Ა` apart but refuses `Ä` beside
  `ä`, and such a file fails when it is applied.
- ClickHouse and CockroachDB keep `t` and `T` apart.

SQLite keeps indexes apart from tables and views for `IF NOT EXISTS`: a guarded
index is skipped over an index of its name, and a guarded table or view over a
table or a view. A guarded table or view named like an index, or a guarded
index named like a table or a view, is refused, as SQLite refuses it with
`there is already an index named i1`.

`CREATE VIEW IF NOT EXISTS` is read on SQLite, MySQL, MariaDB, ClickHouse,
Oracle and CockroachDB. MySQL 8.4 refuses the guard, and MySQL 9.7 and later
take it. The view the guard skips never reaches the schema, so no plan writes
the guard. PostgreSQL, YugabyteDB and SQL Server refuse the guard, and so does
the reader there. With `OR REPLACE` it is refused on every engine, as every
server refuses it. CockroachDB skips a guarded view or materialized view only
over a view or a materialized view of its name, and refuses it over a table
or a sequence with `"t" is not a view`; the reader refuses the file there.

A `CREATE OR REPLACE VIEW` replaces a view of its name and is refused over a
table or a sequence, as these servers refuse it. ClickHouse replaces a table
or a materialized view with the view, and the reader reads the file the same
way: the table leaves the schema, with its columns and indexes, and the view
takes its place. The server drops the table and its rows when it runs such a
file. A plan from it against a database that holds the table drops the table
in a statement of its own, which an apply reports as destructive.

A `CREATE EXTENSION IF NOT EXISTS` of an extension a statement before it
declared is skipped whole, as PostgreSQL skips it with a notice, in one file
or in a later file of a schema directory. The extension stays in the schema
and at the version the first statement gave it, and a `COMMENT ON EXTENSION`
after the repeat comments on it. `COMMENT ON EXTENSION pg_trgm IS NULL`
clears the comment. Without the guard, a second declaration that differs from
the first is refused.

Role names differ on CockroachDB, which lowers every role name, quoted or not:
read with `--dialect cockroachdb`, `"App_Reader"` names the role `app_reader`,
and `"PUBLIC"` is the `PUBLIC` keyword.

**Omitting `--dialect` keeps a permissive reader.** No dialect means no
dialect's rules, which is what lets one file mixing conventions be read at all.
Name the dialect when the file belongs to one engine.

A clause that only one engine has is refused without its dialect. The files
`ptah schema inspect --format sql` writes are in the SQL of the server they came
from, so give that server's dialect to a command that reads them without a
database. The refusal names each dialect that reads the source:

```text
error: error parsing schema file: read SQL schema file /work/schema/t.sql:3:14: unsupported column attribute: EPHEMERAL; no dialect is set, and the source reads with --dialect clickhouse
```

`ptah viz` and `ptah schema lineage` read a file as PostgreSQL when you give no
dialect, and their refusal says so.

## Use it

Everything a desired schema is for is the same for every source and lives on
[Work with a desired schema](../work-with-a-source/). For SQL the flag is
`--schema-file`. What follows is specific to this source.

## Split a schema across files

A SQL schema file can pull in other SQL files with an `atlas:import` comment,
one per line:

```sql
-- schema/main.sql
-- atlas:import ./tables/orders.sql
-- atlas:import ./tables/users.sql
```

Write the directive on a line of its own. Ptah ignores markers inside
block comments, strings and dollar-quoted function bodies.

Point `--schema-file` at the entry point and the declarations merge in the order
the file lists them. The entry point may declare objects of its own, and an
imported file may import in turn. `ptah-compat schema inspect` writes this
layout when its output goes through `split`, so an export reads back as the
schema it was taken from.

Each path is relative to the file that writes it and must stay inside the entry
point's directory. Symbolic links must also resolve inside that directory.
An absolute path, a path that climbs out with `..`, a missing
file, one that is not `.sql`, and a cycle are each refused by name.

A file that several files import runs once for each import, so its statements
must allow that, as `CREATE TABLE IF NOT EXISTS` does. Import a shared file
once, before the files that need it. A chain may nest 32 levels. It may read
files it has already read 20,000 times, up to 16 MiB in all. Ptah refuses a
chain that goes further.

## Diff two SQL files locally

`ptah schema diff` compares local SQL files directly. With `old.sql`
describing the deployed shape and `schema.sql` adding a `pets` table, a dev
database replays both sides:

```bash
ptah schema diff \
  --from old.sql \
  --to schema.sql \
  --dev-url "sqlite://dev?mode=memory"
```

Expected output includes:

```sql
CREATE TABLE "pets" (
  "id" INTEGER PRIMARY KEY,
  "name" TEXT NOT NULL,
  "user_id" INTEGER NOT NULL CONSTRAINT "fk_pets_user_id" REFERENCES "users" ("id")
);
```

## Failure modes

- When SQLite cannot change a table in place, Ptah can plan a rebuild.
  It creates a replacement, copies the rows, drops the old table and renames
  the replacement. Adding a required column without a value for existing
  rows still fails with `sqlite: rebuilding table users cannot add NOT NULL column email without a default`.
- A refusal names the file, line and column where the reader stopped, in the
  form an editor and a terminal open:

  ```text
  read SQL schema file schema.sql:7:12: expected '(' after table name: expected Operator, got Identifier
  ```

  Lines count from 1 and end at LF, CRLF or a lone CR. Columns count from 1 in
  characters, so a multi-byte character is one column and a tab is one column,
  which is what `ptah sql lint` reports for the same file. A refusal at the end
  of the file names the place after its last character, which is column 1 of
  the next line when the file ends with a line ending. Both numbers belong to
  the file as written, with its comments, multi-line strings and `DELIMITER`
  lines counted, and a schema directory or an import names the file that holds
  the statement. Text read from a command rather than a file has no file to name,
  and reads `line 7, column 12: ...`. A refusal of what a statement declares,
  such as an `ALTER TABLE ... ADD COLUMN` for a column the table already has,
  comes after the statement was read, and names where that statement begins.
  The examples below leave out the leading `read SQL schema file`.
- Unsupported DDL constructs fail with a parse error naming the statement.
  Treat the error as a compatibility gap and check the conformance reports.
- A table element ends at a comma or at the closing parenthesis. A clause
  the reader does not take after a column or constraint is refused by its
  first word rather than read as another column:

  ```sql
  CREATE TABLE t (a integer, CHECK (a > 0) NO INHERIT);
  ```

  ```text
  schema.sql:1:42: unexpected NO after a table element: expected ',' or ')'
  ```
- A `LIKE` clause, which copies the columns of another table, is refused.
  PostgreSQL writes it in the column list, `CREATE TABLE a (LIKE b)`, and MySQL
  and MariaDB take `CREATE TABLE a LIKE b` as well. Write the columns out in
  the file:

  ```text
  schema.sql:2:17: unsupported feature: LIKE, which copies the columns of
  another table: write the columns out, or quote the name of a column called like
  ```

  An unquoted `LIKE` is refused wherever a column definition starts, `ADD` and
  `MODIFY` included, because the server reserves the word. Quote the name of a
  column called like. SQLite and ClickHouse do not reserve it, so there
  `CREATE TABLE a (LIKE b)` declares a column named `LIKE` of type `b`.
- A parenthesis or bracket that its statement does not close is refused where
  it opens: a type's parameters, a `CHECK`, a generated or default expression,
  an index's column list, a table clause and the like. A group ends with its
  statement, at a semicolon or on SQL Server at `GO`, so a missing `)` cannot
  take the statements after it:

  ```text
  schema.sql:2:35: expected column type: unterminated type parameter list
  ```
- An index on a view is refused where the server indexes no view: SQLite,
  PostgreSQL, YugabyteDB, CockroachDB, MySQL, MariaDB and Oracle. SQL Server
  indexes a view only when it is declared `WITH SCHEMABINDING`, so an index on
  such a view is read and an index on any other view is refused there:

  ```text
  schema.sql:3:1: CREATE INDEX i ON v: v is a view, and the server indexes no view
  ```

- A temporary object is refused. It belongs to the session that creates it,
  and the server keeps it apart from the schema, so it has no place in a
  schema file. Leaving it out would put a later statement on the wrong object,
  such as an index SQLite puts on the temporary table:

  ```text
  schema.sql:1:13: CREATE TEMP TABLE: a temporary table belongs to the session
  that creates it, and the server keeps it apart from the schema a file
  declares; leave it out of the schema file
  ```

  `CREATE TEMP` and `CREATE TEMPORARY` make a table, a view, a sequence or a
  SQLite trigger temporary. So do `GLOBAL` or `LOCAL` in front of them on
  PostgreSQL, YugabyteDB and CockroachDB, and `PRIVATE TEMPORARY` on Oracle.
  So does a schema the server keeps temporary objects in:
  `temp` on SQLite, written in any case, quoted or not, and on PostgreSQL,
  YugabyteDB and CockroachDB `pg_temp` and the schema the server gives one
  session, such as `pg_temp_3`. On ClickHouse it is the database
  `_temporary_and_external_tables`, which the server keeps for temporary and
  external tables: a table created there is hidden from every read and leaves
  when the server restarts. A table, view or sequence named in such a
  schema is refused, and so is an index or a trigger on one of its tables.
  On PostgreSQL the refusal also covers routines, materialized views,
  enums, domains, composite types and range types. A
  SQLite index takes its table's schema on its name, so `CREATE INDEX temp.i
  ON t` is refused too. On SQL Server a table whose name begins with `#`, as
  `#t` and `##t` do, is created in `tempdb`, and it is refused with any index
  or trigger on it. So is a table, view or sequence whose name places it in
  `tempdb`, as `tempdb.dbo.t` and `tempdb..t` do. `main` is SQLite's default
  schema, and a schema named `temp` is an ordinary schema on PostgreSQL:

  ```text
  schema.sql:1:1: CREATE TABLE temp.t, in the temporary schema temp: a
  temporary table belongs to the session that creates it, and the server keeps
  it apart from the schema a file declares; leave it out of the schema file
  ```

  Oracle's `CREATE GLOBAL TEMPORARY TABLE` is refused by name too. Oracle
  keeps the definition of such a table in the schema and only its rows in a
  session, and Ptah does not model such a table:

  ```text
  schema.sql:1:25: CREATE GLOBAL TEMPORARY TABLE is unsupported: oracle keeps
  the definition of a global temporary table in the schema and its rows in
  each session, and Ptah does not model such a table
  ```

  A global temporary table already in the database is read as a table the read
  does not describe; see
  [Global temporary tables](../../databases/oracle/#global-temporary-tables).

- A constraint name on `DEFAULT` is refused everywhere but SQL Server. Ptah
  keeps a name on `NOT NULL`, `CHECK`, `REFERENCES`, `UNIQUE` and `PRIMARY KEY`
  where the dialect's grammar takes one; the last two are read as the table
  constraint they describe, which is the level a name lives at. A default has
  no such level, and SQL Server is the one engine Ptah supports that records a
  name for it (see [Column defaults](../../databases/sqlserver/#column-defaults)).
  On every other engine:

  ```sql
  CREATE TABLE t (b INTEGER CONSTRAINT c_x DEFAULT 1);
  ```

  ```text
  schema.sql:1:42: named column constraint "c_x": Ptah has nowhere to keep a
  name on DEFAULT, and does not read one back from a database, so write the
  constraint without a name; a name is kept on NOT NULL, CHECK, REFERENCES,
  UNIQUE and PRIMARY KEY
  ```

  Write `b INTEGER DEFAULT 1` instead. A name Ptah accepts and cannot read back
  would make every later comparison report a difference no apply can settle.

- An index name between `FOREIGN KEY` and its column list is read under
  `--dialect mysql` and `--dialect mariadb`, and refused elsewhere. On MySQL
  it names the index the server builds for the key, which is not built where
  another index covers the key and gives way to a later index that begins with
  its columns. On MariaDB it is the key's own name, and the key's index takes
  it. No other engine has the syntax:

  ```sql
  CREATE TABLE child (a INT, FOREIGN KEY zidx (a) REFERENCES parents (id));
  ```

  ```text
  schema.sql:1:40: an index name after FOREIGN KEY is the MySQL family's alone;
  postgres has no such syntax, so write the key as FOREIGN KEY (columns) and
  declare the index "zidx" separately
  ```

  A name written beside an explicit `CONSTRAINT` symbol is accepted and
  ignored, because both engines record the symbol for the backing index too.
- `CONSTRAINT` without a name is read under `--dialect mysql` and
  `--dialect mariadb`, where the name is optional, and refused elsewhere. On
  those engines `CONSTRAINT FOREIGN KEY (a) REFERENCES parents (id)` is the
  same unnamed key as `FOREIGN KEY (a) REFERENCES parents (id)`, and it takes
  the same name. Every other dialect requires the name:

  ```sql
  CREATE TABLE child (a INT, CONSTRAINT FOREIGN KEY (a) REFERENCES parents (id));
  ```

  ```text
  schema.sql:1:28: CONSTRAINT is followed by FOREIGN, not by a name: postgres
  requires a name after CONSTRAINT, and only MySQL and MariaDB accept the
  keyword without one; name the constraint, or drop the CONSTRAINT keyword
  ```

  The MySQL family accepts the form at table level before `PRIMARY KEY`,
  `UNIQUE`, `FOREIGN KEY` and `CHECK`. On a column, MySQL accepts it only
  before `CHECK` and MariaDB only before `REFERENCES`. The engine answers
  `ERROR 1064` to every other column spelling, and Ptah refuses it too. A
  `CONSTRAINT` in front of `KEY`, `INDEX`, `FULLTEXT` or `SPATIAL` is refused
  on every dialect, with a name or without one, because an index takes no
  `CONSTRAINT` keyword.
- A named column constraint is read under `--dialect mysql` only before
  `CHECK`, and under `--dialect mariadb` only before `REFERENCES`. On a column,
  each engine takes `CONSTRAINT` before that one kind alone, with a name or
  without one. MySQL 8.4, MySQL 26.7 and MariaDB 11.8 answer `ERROR 1064` to
  every other kind, and Ptah refuses it too:

  ```sql
  CREATE TABLE t (a INT CONSTRAINT uq UNIQUE);
  ```

  ```text
  schema.sql:1:23: CONSTRAINT uq is followed by UNIQUE: on a column, mysql
  accepts CONSTRAINT with a name only before CHECK, and answers ERROR 1064
  (42000) to this; drop CONSTRAINT uq
  ```

  Drop the name, or declare the constraint at table level to keep it, as in
  `CONSTRAINT uq UNIQUE (a)`. PostgreSQL takes a name before every column
  constraint, so `--dialect postgres` reads a named `UNIQUE`, `PRIMARY KEY`,
  `CHECK`, `REFERENCES` and `NOT NULL` on a column.
- A column-level `REFERENCES` clause is refused under `--dialect mysql`. What
  MySQL builds from it depends on the server version: MySQL 8.4 accepts the
  syntax and builds nothing, while MySQL 9.7 and 26.7 build a foreign key and
  its index. Ptah reads a SQL file with its dialect alone: neither
  `--server-version` nor the version of the database it connects to reaches
  the reader, so either reading would be wrong on one of those lines:

  ```sql
  CREATE TABLE child (a INT REFERENCES parents (id));
  ```

  ```text
  schema.sql:1:27: a column-level REFERENCES clause: MySQL 8.4 builds nothing from
  the clause, while MySQL 9.7 and 26.7 build a foreign key and its index, and
  the SQL file is read without the server version, so Ptah refuses the clause
  rather than guess which schema it declares; write a table-level FOREIGN KEY
  clause, which every MySQL line builds
  ```

  Write the relationship as a table-level `FOREIGN KEY (a) REFERENCES parents
  (id)` instead. MariaDB enforces the column-level spelling and builds a backing
  index for it, so `--dialect mariadb` reads it unchanged.

- A `REFERENCES` clause in the column definition of `ALTER TABLE ... MODIFY` is
  refused under `--dialect mysql` and `--dialect mariadb`, with `CONSTRAINT` in
  front or without it. MySQL 8.4, 9.7 and 26.7 and MariaDB 10.11, 11.8 and
  12.3 each answer `ERROR 1064` to it, while `ADD COLUMN` takes the same
  clause. MariaDB takes no `CONSTRAINT` at all in a `MODIFY` column definition,
  so Ptah refuses a `CONSTRAINT ... CHECK` there too:

  ```sql
  ALTER TABLE c MODIFY a INT REFERENCES p (id);
  ```

  ```text
  schema.sql:1:28: REFERENCES in ALTER TABLE ... MODIFY: mariadb takes no
  REFERENCES clause in a MODIFY column definition, and answers ERROR 1064
  (42000) to one; add the key with ALTER TABLE ... ADD FOREIGN KEY
  ```

  Add the key with `ALTER TABLE c ADD FOREIGN KEY (a) REFERENCES p (id)`.

- `ALTER TABLE ... ADD KEY` adds a secondary index on MySQL and MariaDB, in
  every spelling the engines take: `ADD KEY`, `ADD INDEX`, `ADD SPATIAL KEY` and
  `ADD FULLTEXT KEY`, with a key part's prefix length and direction. A
  `UNIQUE` key stays a constraint, because it is a uniqueness guarantee rather
  than an index alone. On ClickHouse, `ADD INDEX` declares a data-skipping
  index, as the same keyword does inside a table body.
- `ALTER TABLE ... ADD PRIMARY KEY` is read onto the table it names, with its
  prefix length and direction, exactly as the same key written inside the
  `CREATE TABLE` would be. A statement naming a table the document does not
  declare is refused rather than dropped:

  ```sql
  ALTER TABLE nosuch ADD PRIMARY KEY (a);
  ```

  ```text
  the schema model has no place for this statement: ALTER TABLE nosuch ADD
  PRIMARY KEY names a table this schema does not declare
  ```

  A primary key has nowhere to live without its table, and the document is not
  one any engine would run either. Declare the table first, in the same file or
  in an earlier one, or drop the statement. Every other `ALTER TABLE` operation
  is refused the same way.

- A primary key name is refused where the engine cannot keep it, because
  creating the key would drop the name without a word. ClickHouse has no named
  primary key: the key is a clause of the table.

  ```text
  table "items" declares primary key "items_pk", and clickhouse keeps no name
  for a primary key, which is a clause of the table, so the key cannot carry
  the name; remove the name
  ```

  MySQL and MariaDB accept `CONSTRAINT items_pk PRIMARY KEY (id)` and name the
  key `PRIMARY`, so any other name is refused there. The name is compared as
  the server compares index names, so `primary` passes, and so does a key with
  no name.

  ```text
  table "items" declares primary key "items_pk", and mysql names every primary
  key PRIMARY, so the key cannot carry the name; remove the name
  ```

  DBML, YAML and Go annotations follow the same rule, and an HCL `primary_key`
  label is refused as the file is read.

- A routine whose body Ptah did not parse is refused rather than dropped. The
  parser understands the outer boundary of every `CREATE PROCEDURE` and
  `CREATE FUNCTION` it accepts; where it cannot model the body, it keeps the
  text — and text nothing read cannot be compared, so it has no place in a
  desired schema:

  ```sql
  DELIMITER //
  CREATE PROCEDURE bump(n int) IF n > 0 THEN SET @counter = @counter + n; END IF//
  DELIMITER ;
  ```

  ```text
  the schema model has no place for this statement: a mysql procedure whose
  body was kept as text rather than parsed, so nothing here can compare it:
  CREATE PROCEDURE bump(n int) IF n > 0 THEN SET @counter = @counter + n; END IF
  ```

  MySQL and MariaDB accept a body that is one `IF`, `CASE`, `LOOP`, `WHILE`
  or `REPEAT` statement, but its semicolons sit outside a `BEGIN ... END`
  block, and a plan that created the routine would be cut into statements at
  them. Write the body in a form Ptah reads — a `BEGIN ... END` block, a
  `RETURN`, any other single statement of a procedure, as in
  `CREATE PROCEDURE p() SELECT id FROM t`, or on MySQL the source of a routine
  in JavaScript after `LANGUAGE JAVASCRIPT ... AS` — or keep the routine out of
  the desired schema and manage it separately. Carried silently, the routine
  would be missing from the desired schema: a comparison against a database
  that has it reports no difference, and a migration against one that does not
  plans it out of existence.

- A constraint name on `NOT NULL` is carried where the target **persists** it.
  The distinction is not whether the syntax parses: PostgreSQL 17 accepts
  `CONSTRAINT c_x NOT NULL` and stores nothing, while PostgreSQL 18 records one
  row per `NOT NULL` in `pg_constraint` with `contype = 'n'`, keyed to the
  column through `conkey`, and can drop, add and rename it by name. MySQL and
  MariaDB answer `ERROR 1064 (42000)` for the syntax outright, so
  `--dialect mysql` and `--dialect mariadb` refuse it when the file is read.
  Elsewhere the name is gated on the target's measured capability, and a target
  that cannot keep it refuses the declaration rather than silently dropping the
  name.

## Next steps

- Combining SQL files with Go packages or other sources? [Composite desired schema](../composite/).
- Planning versioned migrations from this file? [Generate migrations](../../versioned/generate/).
- Using Atlas-style commands end to end? [Atlas compatibility overview](../../atlas/overview/).
