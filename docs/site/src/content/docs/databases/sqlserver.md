---
title: SQL Server
description: SQL Server in Ptah - connection URLs, the supported T-SQL subset, collation-aware identifier comparison, and filtered indexes.
type: reference
audience:
  - "database-engineer"
readerQuestion: "Which SQL Server surface and release lines does Ptah support?"
goal: "Identify the SQL Server surface and release lines Ptah supports."
sourceOfTruth:
  - "internal/capabilityprobe/cells.go"
  - "internal/dbschema"
  - "internal/lintscan"
generated: false
searchAliases:
  - "SQL Server support"
overlaps: []
disposition: keep
sourceMode: live-database-only
owns:
  - dialect-sqlserver
  - gopkg-dbschema-azuresql
---

Ptah supports SQL Server and Azure SQL as a deliberately conservative portable
subset under the canonical dialect name `sqlserver` (the aliases `mssql`,
`sql-server`, `sql_server`, and `tsql` normalize to it).
Commands that introspect this behavior require a live SQL Server database URL.

Microsoft Fabric Data Warehouse is outside this support contract. A
`sqlserver://` URL does not select Fabric key or transaction semantics.

## Connecting

Pass a canonical `sqlserver://` URL; `mssql://` input is accepted and
normalized:

```bash
ptah db read --db-url "sqlserver://sa:$SA_PASSWORD@localhost:1433?database=app&encrypt=disable"
```

For Microsoft Entra ID, use `azuresql://`. It selects
`fedauth=ActiveDirectoryDefault` when the URL omits the method.

```bash
ptah db read --db-url "azuresql://example.database.windows.net:1433?database=app&fedauth=ActiveDirectoryDefault"
```

The same `fedauth` option selects the Entra driver on `sqlserver://` and
`mssql://`. To supply an access token, set
`fedauth=ActiveDirectoryServicePrincipalAccessToken` and put the URL-encoded
token in the password field. Keep the URL in a secret. The driver also accepts
`ActiveDirectoryManagedIdentity` (`ActiveDirectoryMSI`) and
`ActiveDirectoryServicePrincipal` (`ActiveDirectoryApplication`). Ptah
rejects an empty, repeated or unsupported method before connecting.

Both CLIs register the Entra driver at startup. In a Go program, import
`ptah.run/dbschema/azuresql` and call `azuresql.Register()` before you open
an Entra connection. A program that omits this step gets a configuration
error for an Entra URL. SQL Server password connections need no registration.
This keeps the Azure SDK out of programs that only plan local migrations.

The Ptah-only `schema` query parameter selects the default schema for
introspection, migration metadata, and write helpers; it is removed before the
URL reaches the driver. Without it the schema is the default schema of the
connection's database user, which `SCHEMA_NAME()` returns: `dbo` for a
database owner, and `app` for a user created `WITH DEFAULT_SCHEMA = app`.
SQL Server creates a name written without a schema there, so an unqualified
table or routine is compared where the server puts it. Without a connection,
as in `ptah migrations generate` with no dev database, an unqualified name is
read as `dbo`'s:

```bash
ptah db read --db-url "sqlserver://sa:$SA_PASSWORD@localhost:1433?database=app&schema=audit&encrypt=disable"
```

With `mode=schema` (the default), a read covers the selected schema.
Set `mode=database` to read `dbo` and all user schemas visible to the login.
An explicit list of schemas limits either read. The URL still selects the
default schema for unqualified names and migration metadata. Ptah removes
`mode` before calling the driver and refuses any other value.

A foreign key reference written without a schema is read by the same rule.
SQL Server finds `REFERENCES u` in the default schema of the connection's user
and then in `dbo`, whichever schema holds the referencing table. From `s1.t2`
it reaches `dbo.u` beside a table `s1.u`, and for a user whose default schema
`app` holds no `u` it reaches `dbo.u` too. Ptah writes the reference as the
file writes it and compares the key with the table of the first of those
schemas that declares one. Write `s1.u` to reference the table of `s1`.
Names compare under the catalog collation, as the server compares them: under
the default, case-insensitive collation `REFERENCES u` reaches a declared
`dbo.U`, and under a case-sensitive or binary one it does not. Where no schema
of that order declares the table, the refusal names the schemas in the order
the server tries them, such as `app, dbo` for a user whose default schema is
`app`.

A reference written with a schema keeps it:
`REFERENCES dbo.u` stays `[dbo].[u]` for a table declared as `u`, since a user
whose default schema is `app` creates that table as `app.u`. Without a
connection, a reference written without a schema is looked up in `dbo`, and
`ptah schema render` refuses one that reaches no declared table, naming the
qualified reference that reaches a table of that name in another schema.

The parameter does not change where the server creates a name written
without a schema: that stays the default schema of the connection's user. A
URL whose `schema` parameter names another schema reads that schema, so Ptah
refuses a desired schema that writes a table, a view, a routine or a sequence
without a schema through it, naming each name and both schemas. Qualify the
names, or leave the parameter out for a user whose default schema is the one
to read.

A migration file is applied later, by whichever login runs it, so a name
written without a schema stays that way in it. `ptah migrations generate` and
`migrate diff` in `ptah-compat` write `ALTER TABLE [u] ADD [c] int` for a
desired `u`, and SQL Server resolves `[u]` in the default schema of the login
that applies the file. Measured on SQL Server 2022, a file planned as `sa` and
applied by a login whose default schema `app` holds a `u` beside `dbo.u` adds
the column to `app.u`.

The rest of the file resolves by the same rule, so one file never changes
`app.u` in one statement and `dbo.u` in another:

- A comment on `u` reads its schema from the table `[u]` reaches when the
  batch runs.
- The existence guard of a sequence written without a schema looks in the
  default schema of the login.
- A security policy on `u` reads its schema the same way, since a
  schema-bound policy takes only a two-part table name. It is created in that
  schema when its own name has none. Give every predicate table an explicit
  schema when one policy binds several tables. Go export keeps an explicit
  policy schema even when the policy's table has no schema.
  If a read cannot describe a policy, Ptah resolves the policy name under
  the target collation and login's default schema before planning a creation.
- A key the server named is found by its table and the table it references,
  each named as the read names it. A key added back around a column change or
  by a rollback references the table as the read names it.

To pin the schema, write it in the desired schema: a desired `dbo.u` is
written as `[dbo].[u]`. `--qualifier` is refused for SQL Server. A plan saved
by `ptah schema plan` is bound to the read it was computed from:
`ptah schema apply --plan` reads the target again through the applying login
and refuses the plan when that login reaches another schema.

`ptah schema diff` through such a URL reads that schema alone and compares a
table the desired schema declares in another schema as absent. Where the
desired schema declares, in the schema read, a foreign key to a table it
declares in another schema, the diff is refused, since the plan would create a
table the key already references, and the refusal names the schemas to pass to
`--schemas`.

A dev database works in a schema by the same rule, and a rehearsal needs the
dev database to read the target's schema and to create an unqualified name
where the target does. A dev URL that logs in as `sa` works in `dbo`, so
beside a target whose account works in `app` it is refused with
`--dev-url schema scope "dbo" does not match --db-url schema scope "app"`.
Adding `schema=app` to that dev URL makes it read `app`, while `sa` still
creates unqualified names in `dbo`, so it is refused with
`--dev-url default schema "dbo" does not match --db-url default schema "app"`.
Log in to the dev database as a user whose default schema is `app`.

Ptah keeps its own tables in the schema the `schema` parameter names, or else
in `dbo`, whatever the default schema of the connection's user is: the
migration history with its log, tags and repeatable record, and the schema
apply log. A database migrated as `sa` keeps its history in `dbo`, and an
account whose default schema is `app` reads that history, so it does not run
the migrations again. `--migrations-schema` takes precedence for the migration
history, and `ptah migrations status` prints the schema it reads the history
from.

A run that names no schema refuses to start when `dbo` holds no revision table
and the default schema of the connection's user holds one, as it does after an
account whose default schema is `app` migrated through `--migrations-schema app`
or `schema=app`: reading the empty `dbo` would apply every migration again. The
refusal names both schemas and the flag of the binary that ran. Pass
`--migrations-schema app` (`--revisions-schema app` in `ptah-compat`) or add
`schema=app` to the URL to keep the history where it is, or move the migration
tables into `dbo`. Passing `--migrations-schema dbo` starts a new history in
`dbo`, which applies every migration again: it suits a second project in the
same database, not this one.

The tag table sits beside the history, so the same refusal comes before a tag
is read or written: `ptah migrations down --to-tag`, `ptah migrations tag` and
`ptah-compat migrate down --to-tag` refuse rather than report a tag kept in
`app` as not found.

Only a table with the columns of Ptah's or Atlas's revision table in the
default schema counts as a history. A table of the same name that another tool
keeps there, such as golang-migrate's `schema_migrations`, is left alone, and
the run starts its history in `dbo`.

A user who cannot create a table in `dbo`, such as one outside `db_owner`,
cannot start a history there, and the error names the same flag and parameter.
Such a user keeps no schema apply log either: `ptah schema apply` warns for each
entry it cannot write, and applies the plan. Add `schema=app` to the URL to keep
the log in the user's schema.

`ptah seed` keeps its ledger, `schema_seeds`, in the same schema, so a seed
applied as `sa` is skipped for an account whose default schema is `app`. A run
that names no schema refuses to start when `dbo` holds no ledger and the default
schema of the connection's user holds one with the ledger's columns: add
`schema=app` to the URL to keep the ledger where it is, or move the table into
`dbo`. Adding `schema=dbo` starts a new ledger in `dbo`, which applies every
seed again. A table named `schema_seeds` in `dbo` is the ledger the run reads,
whatever its columns, so one without them fails the run, and the server's error
names every missing column the run reads: `seed_path`, `checksum` and
`applied_at`. A user who cannot create the table in `dbo` is told to add
`schema=app`.

## Supported surface

- T-SQL rendering with bracket-quoted identifiers and schema-qualified names
  such as `dbo.users`.
- `IDENTITY(start,increment)` for auto-increment columns and
  `NVARCHAR`/`NVARCHAR(MAX)` string mapping for portable type names.
  `ptah-compat` reads a SQL schema file in SQL Server's own types instead; see
  [Type names in a SQL schema file](#type-names-in-a-sql-schema-file). A change to a column's identity
  is refused by name, because `ALTER COLUMN` has no `IDENTITY`; create the
  column again instead. A declared seed or increment that differs from the one
  the column holds is refused for the same reason: SQL Server keeps both as the
  column was created, and `DBCC CHECKIDENT` moves the counter alone. A schema
  that states neither takes the column as it is.
  `SERIAL`, `BIGSERIAL` and `SMALLSERIAL` are written as `INT`, `BIGINT` and
  `SMALLINT` with `IDENTITY(1,1)`, unless the field gives its own SQL Server
  type. A table takes one identity column (`Msg 2744`), so a serial column
  beside another auto-increment column is refused by name. A SQL schema file
  reads `IDENTITY` and `IDENTITY(seed, increment)` as `ptah db read` prints
  them. An identity column is `NOT NULL` whether or not the file says so, and
  `NULL` on one is refused, as the server refuses it (`Msg 8147`).
- Core table DDL: primary keys, unique constraints, foreign keys, `CHECK`
  constraints, and indexes with ascending or descending key columns. The
  direction of a primary key's columns is read back and compared; no plan
  changes it, so a schema that declares another one is refused with the key the
  database holds. A table key in an SQL file and a `primary_key` block in an HCL
  file state a direction, ascending where they write none. A Go annotation, a YAML
  file and a `PRIMARY KEY` written on its column cannot state one, so the key is
  kept as it is, and a warning names it. An index over an expression is refused by name, because SQL
  Server indexes columns alone (`Msg 16216`): declare a computed column and
  index that.
- [Column collations](#column-collations) in table creation, inspection, and
  migration plans.
- Filtered indexes (see below).
- Views and triggers rendered from raw SQL definitions. A SQL schema file
  declares a trigger in T-SQL's own order (see [Triggers](#triggers)).
- Synonyms: declared, rendered, introspected from `sys.synonyms`, and diffed,
  including targets in another database or behind a linked server (see below).
- Extended properties at database, schema, table and column scope: declared,
  rendered, introspected from `sys.extended_properties`, and diffed (see
  below).
- Filegroups with their data files, partition functions and partition schemes:
  declared, rendered, introspected from `sys.filegroups`,
  `sys.database_files`, `sys.partition_functions` and
  `sys.partition_schemes`, and diffed (see
  [Filegroups and partition schemes](#filegroups-and-partition-schemes)).
- Schemas the declared objects live in, created before them (see below).
- Scalar functions and procedures, with the options of their header (see
  below).
- Introspection from the `sys` catalog views.
- Transactional migration apply for DDL SQL Server supports in transactions,
  and migration-run serialization through a session application lock.
- Transactional dev-database cleanup across supported user schemas, with a
  preflight that rejects replication-enabled databases and replicated tables.
- One-row upsert rendering to `MERGE` through the Go DML AST (an embedder
  surface, not a CLI command).

SQL Server has no native enum object, so enum annotations render as
`NVARCHAR(255)` columns with a generated `CHECK` constraint:

```sql
[status] NVARCHAR(255) NOT NULL CHECK ([status] IN ('active', 'blocked'))
```

## Columnstore, XML, spatial and full-text indexes

Use a clustered columnstore index for the entire table. For a separate
columnstore index, name the columns it stores.

```sql
CREATE CLUSTERED COLUMNSTORE INDEX cci ON dbo.facts;
CREATE NONCLUSTERED COLUMNSTORE INDEX ncci ON dbo.orders (order_number);
CREATE PRIMARY XML INDEX xi ON dbo.documents (body);
CREATE SPATIAL INDEX si ON dbo.places (location) USING GEOGRAPHY_AUTO_GRID;
CREATE FULLTEXT CATALOG search_docs AS DEFAULT;
CREATE FULLTEXT INDEX ON dbo.documents (title) KEY INDEX documents_pk ON search_docs;
```

In HCL set `type = COLUMNSTORE` and omit the column list for a
clustered index. A list of columns selects a nonclustered index.
A primary XML index takes `type = XML` and one XML column. A spatial
index takes `type = SPATIAL`, one spatial column and an optional
`tessellation_scheme`. Ptah does not model secondary XML indexes,
spatial bounding boxes or custom grid settings. A table that declares only
ordinary indexes leaves existing special indexes alone. Naming a special
index on the table manages this set. A same-name change is explicit.

Declare a full-text catalog with `fulltext_catalog "search_docs" {}`.
Inside the table, name a unique index or set `primary_key = true`.

```hcl
fulltext {
  catalog     = fulltext_catalog.search_docs
  columns     = [column.title]
  primary_key = true
}
```

Use a migration outside an explicit transaction for full-text index
statements. A file without full-text index declarations keeps the
indexes it finds. A file without catalog declarations keeps the catalogs.
To remove the last index, write a migration with
`DROP FULLTEXT INDEX ON dbo.documents`. After removing all indexes
that use a catalog, drop the last catalog with
`DROP FULLTEXT CATALOG search_docs`.
The declaration uses the server's language and change
tracking defaults. Ptah refuses unsupported options such as a type
column or statistical semantics.

## Primary key and unique constraint clustering

In a SQL schema file, write `CLUSTERED` or `NONCLUSTERED` after
`PRIMARY KEY` or `UNIQUE` in a `CREATE TABLE` or `ADD CONSTRAINT` clause. In HCL, `nonclustered = true` selects
`NONCLUSTERED` and `nonclustered = false` selects `CLUSTERED`.

```sql
CREATE TABLE orders (
    id int NOT NULL,
    order_number int NOT NULL,
    CONSTRAINT orders_pk PRIMARY KEY NONCLUSTERED (id),
    CONSTRAINT orders_number_key UNIQUE CLUSTERED (order_number)
);
```

SQL and HCL inspection preserve the layout of each key's backing rowstore
index. A migration that changes a key's declared layout drops and rebuilds
the key. The rollback restores the layout the catalog reported. A key whose
declaration omits clustering keeps its observed layout during comparison.
For a new key with no declared layout, SQL Server chooses the layout.

## Synonyms

A synonym is an alias for another object, and it is the one schema object whose
target may live somewhere Ptah does not manage:

```go
//ptah:schema:synonym name="current_orders" schema="app" target="sales.orders"
type CurrentOrdersSynonym struct{}
```

```sql
CREATE SYNONYM [app].[current_orders] FOR [sales].[orders];
```

Two parts name an object in this database, three another database, and four a
linked server. Ptah keeps the target as written, because the part count tells
SQL Server where to resolve the name.

**Ptah manages the alias and never the target.** SQL Server does not require
the target to exist, so nothing creates or drops the object a synonym points
at. A plan creates the alias after the tables, views and
routines it creates, and drops it before any of them is dropped. A target
behind a linked server with no database part, `srv..dbo.orders`, keeps its
empty part.

A changed target is planned as a drop and a create in that order, because T-SQL
has no `ALTER SYNONYM` and `CREATE SYNONYM` refuses a name that already exists.

Targets are compared with the server's own bracket quoting normalized away, so a
declared `dbo.orders` and a stored `[dbo].[orders]` are the same target. Each
part is compared under the database collation, as a table name is: under a
case-insensitive collation `dbo.Orders` is that target too, and under a
case-sensitive one it is another.

A synonym belongs to the synonym owner and is bound to SQL Server and Oracle,
the two targets that have one. A schema rendered or planned for any other
target leaves it out. Two declarations of one synonym are refused, and two
spellings the database collation reads as one name declare one synonym.

Go export preserves the alias, schema, target spelling, and comment, including
schemas that declare only synonyms. An explicit scope that names a different set is refused.

A SQL schema file declares a synonym with `CREATE SYNONYM`, the statement
`ptah schema inspect --format sql` writes, so the file it writes reads back.
The statement ends at a semicolon or at a `GO` line, so a script that ends
each statement with `GO` and no semicolon, as SQL Server Management Studio
writes one, reads every statement after the synonym too. SQL Server has no
`CREATE OR REPLACE SYNONYM` and refuses it with Msg 102, so the reader refuses
it too. Write `CREATE SYNONYM` instead, and no `DROP SYNONYM` before it: the
file declares the synonym, and a plan drops and creates it where the database
holds it with another target.

## Extended properties

Go export preserves database, schema, table, and column properties, including
empty string values and declaration comments. The `value` attribute is required;
`value=""` is valid. Synonym and property export
refuse incomplete namespace or object coverage so an unread object cannot
become a planned removal through the exported file.

An extended property is a named value attached to a schema, a table, or a
column of one:

```go
//ptah:schema:extendedproperty name="retention" schema="app" table="orders" value="90d"
type OrdersRetentionProperty struct{}

//ptah:schema:extendedproperty name="classification" schema="app" table="orders" column="email" value="pii"
type OrdersEmailClassification struct{}
```

```sql
EXEC sp_addextendedproperty @name = N'retention', @value = N'90d', @level0type = N'SCHEMA', @level0name = N'app', @level1type = N'TABLE', @level1name = N'orders';
EXEC sp_addextendedproperty @name = N'classification', @value = N'pii', @level0type = N'SCHEMA', @level0name = N'app', @level1type = N'TABLE', @level1name = N'orders', @level2type = N'COLUMN', @level2name = N'email';
```

**The address is the identity.** SQL Server stores a property under a class and
up to two ids, so the same name on the database, on a schema, on a table of it,
and on a column of that table is four different properties. Which levels a
declaration sets decides its scope: **no level at all** is the database's own
property, `schema` alone is schema scope, adding `table` addresses the table,
and adding `column` addresses a column of it. A level without the one above it
is refused, because SQL Server has no level N without a level N-1.

```go
//ptah:schema:extendedproperty name="deployment_tier" value="production"
type DeploymentTierProperty struct{}
```

```sql
EXEC sp_addextendedproperty @name = N'deployment_tier', @value = N'production';
```

A database-scoped property passes no level: an empty `@level0name` would name
a schema called `""`. It is in no schema either,
so `--schema` neither selects nor removes it.

`--include` and `--exclude` name a property as `name[type=extended_property]`,
qualified by its schema, or by its name alone for a property on the database.
A property on a table or a column follows its table: a scope keeps or leaves it
with the table, on the declaration and on the database alike.

A changed value plans `sp_updateextendedproperty` rather than a drop and an
add, so the property is never absent partway through a script. A `DROP TABLE`
in a SQL schema file removes the properties on the table and its columns, as
SQL Server drops them with the table, and a scope that leaves a table out
leaves its properties out. Properties are
emitted after every object one can hang off, and dropped before the objects
they belong to.

Go and HCL declarations reserve `MS_Description` in every letter case.
Set the schema, table or column comment instead. A property on an index
with the same numeric identifier as a column cannot supply its comment.
If a declaration names a property the read cannot describe, comparison
reports the reason and leaves the property in place.

**A value Ptah cannot write back is reported and left alone.**
`sp_addextendedproperty` takes a `sql_variant`, so a property may hold an `int`
or a `date` as well as a string, and Ptah writes values as `N''` literals,
which would change a non-string value's stored type. Such a property appears in a read with its base type and
no value, and a comparison plans nothing for it in either direction.

A property on an object other than a table, such as a view, a procedure or an
index, is not read.

Realm cleanup refuses a database whose database- or schema-scoped properties
it would leave behind.

An extended property belongs to the SQL Server owner. A declaration is bound
to SQL Server, so a schema rendered or planned for another target leaves the
property out. Two declarations of one property are refused, and two
spellings the database collation reads as one name declare one property.

The owner compares, plans and reverses extended properties, and the HCL that
`schema inspect` writes carries them, as it does synonyms.

```hcl
synonym "current_orders" {
  schema = schema.app
  target = "sales.orders"
}

extended_property "MS_Label" {
  schema = schema.app
  table  = "orders"
  column = "total"
  value  = "order total including tax"
}
```

The owner is written as plain strings rather than as `table.orders` and
`column.total` references, because that is what the statement carries:
`@level1name = N'orders'` is a name, and a reference would resolve to nothing
once `--include` left the table out. A block with no `schema` is a
database-scoped property, the address that passes no level at all.

**What a document cannot name it does not drop.** YAML has no key for either
object, so a YAML file could not have declared one, and a plan from it leaves
the synonyms and the extended properties of the database alone.

HCL and a Go schema — `//ptah:schema:synonym` and
`//ptah:schema:extendedproperty` — can both declare the two objects and claim
them, so silence in either is a request to remove. A `.sql` document claims
synonyms the same way: one it leaves out is dropped. It claims extended
properties only when it declares at least one. A `.sql` document with no
`sp_addextendedproperty` call, or with calls that only set comments, leaves
the extended properties of the database alone. One that declares a property
drops each property it leaves out.

A `.sql` document declares an extended property with `EXEC
sp_addextendedproperty`, the statement `schema inspect --format sql` writes, so
the file it writes for a database with such properties reads back. You can
write `EXEC` or `EXECUTE` and qualify the procedure with `sys.`. A call that
names `MS_Description` on a schema, a table or a column is that object's
comment. The reader takes the arguments by name, each a string literal, and
refuses a call it cannot hold: an argument passed by position, a value that is
not a string or is absent, and a property on an object other than the
database, a schema, a table or a column of a table.

## Filegroups and partition schemes

A filegroup holds data files. A partition function maps the values of one
column onto partitions, and a partition scheme maps those partitions onto
filegroups. Each is a database object, so a declaration takes no schema:

```go
//ptah:schema:filegroup name="fg_hot" files="fg_hot_1,fg_hot_2=/var/opt/mssql/data/fg_hot_2.ndf"
type HotFilegroup struct{}

//ptah:schema:partition_function name="pf_orders" input="int" range="RIGHT" values="100,200"
type OrdersFunction struct{}

//ptah:schema:partition_scheme name="ps_orders" function="pf_orders" filegroups="fg_hot,fg_hot,PRIMARY"
type OrdersScheme struct{}
```

```sql
ALTER DATABASE CURRENT ADD FILEGROUP [fg_hot];
ALTER DATABASE CURRENT ADD FILE (NAME = N'fg_hot_2', FILENAME = N'/var/opt/mssql/data/fg_hot_2.ndf') TO FILEGROUP [fg_hot];
CREATE PARTITION FUNCTION [pf_orders] (int) AS RANGE RIGHT FOR VALUES (100, 200);
CREATE PARTITION SCHEME [ps_orders] AS PARTITION [pf_orders] TO ([fg_hot], [fg_hot], [PRIMARY]);
```

A SQL schema file accepts the statements above. Each `ADD FILE` needs
a literal path and a filegroup declared earlier in the script. Name the
path explicitly when the SQL must read back. The reader refuses the
dynamic batch that looks up a path on the server.

`files`, `values` and `filegroups` are lists separated by commas, and a file
is a name or `name=path`. A comma between two single quotes belongs to its
entry. A list that this syntax reads another way has no Go annotation. So `ptah
introspect` writes the filegroup `[a,b]`, and refuses a partition scheme on it
by name. An HCL or SQL schema can declare the scheme.

The listing leaves out the statement that adds `fg_hot_1`. That file has no
path, so an `EXEC sp_executesql` statement builds its path on the server (see
below).

`range` is `LEFT` when it is left out. `values` are the boundary values as
SQL literals, such as `100` or `'2024-01-01'`. SQL Server reports a boundary
in its own spelling, so a comparison reads a number and a date or time as a
value of the input type: `1.5` matches the `1.50` a `decimal(10,2)` function
reports, and `'2024-01-01'` matches `2024-01-01T00:00:00`.

SQL Server sorts boundaries. Ptah compares their values in any order and
rejects duplicates after conversion to the input type. For example, `int`
and `integer` give the same partitions, and `datetime` rounds to the nearest
tick. The read keeps all four decimal places of a `money` or `smallmoney`
boundary and enough digits to restore a `float` or `real`.

A scheme names one filegroup
for each partition, one more than the function has values, or a single
filegroup for every partition, which is written as `ALL TO`. A scheme whose
filegroup count fits neither is refused.

`PRIMARY` belongs to every database. A declaration of it is refused, and a
read leaves it out.

**Which objects a schema manages.** A schema manages filegroups, partition
functions and partition schemes kind by kind, and only a kind it declares at
least one object of. A filegroup, function or scheme of a kind the schema
declares nothing of is left alone: nothing is planned for it, and the plan or
report writes an `UNMANAGED:` line for it, such as

```text
UNMANAGED: SQL Server filegroup fg_dba: the schema declares no filegroup, so it manages none and nothing is planned for this one
```

Once the schema declares one filegroup, it describes every filegroup of the
database, and a plan removes a filegroup the schema leaves out. The same holds
for functions and for schemes.

**Where a file is written.** A file written `name=path` is added at that path,
as written, and the path must be absolute. A file written as a name alone is
placed in the directory that holds the database's primary data file, as
`<database>_<file>.ndf`. The statement reads that directory on the server
when it runs. A plan applied to another server therefore writes the file
beside that database's own files, and never into a directory the declaration
did not name. Give an explicit path only where every server you apply to has
that directory. A plan refuses to move a file when the declaration and
the database name different paths. An omitted path leaves a retained file
where it is, including when a migration rolls back.

**Transactions.** SQL Server refuses `ALTER DATABASE` inside a user
transaction (error 226), so every filegroup and file statement runs outside
one. Mark a handwritten migration that contains `ALTER DATABASE` with
`-- +ptah no_transaction`. Ptah refuses it in a transaction before it runs.

Migration generation writes those statements to a migration of their own
that runs without a transaction. Adding a filegroup or a file runs before the
migration that holds the rest of the change, so a scheme that names the
filegroup finds it. Removing one runs after that migration, once nothing it
holds uses the filegroup. A partition function or scheme statement runs
inside the migration's transaction. `ptah schema apply` runs a plan in one
transaction mode, so it refuses a plan that adds or removes a filegroup or a
file before running a statement, and names `--tx-mode none`, which runs each
statement on its own.

**What a plan does.** It creates filegroups, then functions, then schemes, and
drops them in the reverse order. A file a filegroup gains is added with
`ADD FILE`, and a file it loses is removed with `REMOVE FILE`. Removing a file
or a filegroup is rated destructive: it gives storage back, and SQL Server
refuses it while the file or the filegroup still holds data. Dropping a
function or a scheme is rated behavioral, since SQL Server refuses to drop one
a table or an index still uses. `migrations lint` reports all four removals
under `destructive/drop-object`.

These changes are refused by name, because they need statements Ptah does not
plan yet:

- another boundary list, range or input type of a partition function
  (`SPLIT RANGE` and `MERGE RANGE`);
- another filegroup mapping of a partition scheme;
- another path of a file that exists.

A filegroup declaration has no options: a file's `SIZE`, `MAXSIZE` and
`FILEGROWTH`, and a filegroup's `DEFAULT`, `READ_ONLY` and `AUTOGROW_ALL_FILES`,
are not modeled. A file is created with the server's defaults, and a read does
not compare them.

`ptah-compat` reads the `partition_function` and `partition_scheme` blocks in
the shape Atlas documents them. It writes the input type as `sql("int")` and
the range as a quoted string, and reads both spellings back.
`PTAH_ATLAS_STRICT_COMPAT=1` refuses them, as it refuses every SQL Server
object. The HCL format has no filegroup block, so declare filegroups in Go or SQL.

### Table and index placement

In a SQL schema file, write `ON [fg_hot]` or `ON ps_orders(id)`
after a table or standalone index. `ON [PRIMARY]` means the default,
including on a key. A key on a different filegroup requires a migration.
The reader accepts default index settings such as `WITH (PAD_INDEX = OFF,
ALLOW_ROW_LOCKS = ON)`. It refuses a setting it cannot preserve and names
the option.

The `on` attribute of a table or an index directive stores its rows on a
filegroup, or spreads them over a partition scheme by one column:

```go
//ptah:schema:table name="orders" on="fg_hot"
type Order struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int
	//ptah:schema:field name="amount" type="INT" not_null="true"
	//ptah:schema:index name="ix_orders_amount" fields="amount" on="ps_orders(amount)"
	Amount int
}
```

```sql
CREATE TABLE [orders] (
  [id] INT CONSTRAINT [orders_pkey] PRIMARY KEY,
  [amount] INT NOT NULL
) ON [fg_hot];
CREATE INDEX [ix_orders_amount] ON [orders] ([amount]) ON [ps_orders]([amount]);
```

SQL output quotes a filegroup or partition column name that contains a
parenthesis. The Go `on` attribute reserves parentheses for the column of a
partition scheme. Go export refuses names it cannot express in that form.

A table is stored where its heap or its clustered index is, so a clustered
primary key follows the table's `on`. An index declared with
`type="CLUSTERED"` moves the table's rows to its own `on`, and both read back
there; declare the placement on the index alone, or the same one on both. A
table whose `on` differs from its clustered index's is refused on every later
plan, because its rows are where the index put them. A read takes the placement from
`sys.indexes` and `sys.data_spaces`, and the partition column from
`sys.index_columns`. A table or an index on `PRIMARY` reads back with no
placement, and one whose declaration has no `on` is left wherever the database
stores it. A plan creates the filegroups, functions and schemes before the
tables, and drops them after the tables.

A changed placement of a table or an index that exists is refused by name,
such as

```text
SQL Server placement of dbo.orders: the declaration places it ON PRIMARY and the database holds it ON fg_hot; moving an existing table or index rebuilds it with every row, which Ptah does not plan, so move it by hand or declare the placement it has
```

Moving a table or an index to another data space rebuilds it with every row,
so Ptah does not plan it. An index the plan drops and creates again for
another reason, and a table it rebuilds, are created on their declared
placement. Other targets leave `on` out. The HCL format has no `on`
attribute; Atlas documents a SQL Server `partition` block in a table, which
`ptah-compat` does not read, and a schema file that writes one is refused.

## Schemas

A schema on SQL Server is an ordinary object inside the connected database, so a
declaration that puts a table in one is asking for the schema too. Ptah creates
it before the objects that need it:

```sql
IF SCHEMA_ID(N'app') IS NULL
    EXEC(N'CREATE SCHEMA [app]');
CREATE TABLE [app].[widget] (
  [id] INT PRIMARY KEY
);
```

SQL Server has no `CREATE SCHEMA IF NOT EXISTS`, a repeated `CREATE SCHEMA`
fails with `Msg 2714`, and `CREATE SCHEMA` must open its batch, which the `EXEC`
does. The `N` prefix preserves names outside the database code page
in both the lookup and the statement.

The schemas come from the objects being added and from the `schema` blocks a
document declares, so a migration that adds nothing emits no schema statement and
a single-schema declaration emits none either. A schema a document declares and
puts nothing in is created too, and a rollback drops it with `DROP SCHEMA`, which
the server refuses while the schema holds an object. A plan never creates `dbo`,
and never drops a schema the document does not mention.

A schema's `comment` is its `MS_Description` extended property, because T-SQL has
no `COMMENT ON`:

```sql
EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'application',
  @level0type = N'SCHEMA', @level0name = N'app';
```

A plan writes it with the schema, sets it on a schema the database holds, and
replaces a different one. A declaration that names a schema and states no comment
leaves the comment as the server holds it. A rehearsal's reset takes the comment
back, on `dbo` as well, so a dev database's own comment on `dbo` does not survive
one.

A table's `comment` and a column's take the same shape, written right after
`CREATE TABLE`. `ptah db read` writes them that way as well, and a schema file
reads them back, so a description keeps them.

**MySQL, MariaDB, ClickHouse and Oracle do not do this:** a schema there is a
database, or on Oracle a user, which a migration does not create.

## Column collations

Declare a column's collation with `COLLATE` in a SQL schema file or `collate`
in HCL. Ptah writes it in `CREATE TABLE`, `ADD`, and `ALTER COLUMN`. SQL and
HCL inspection report the collation each character column holds, including
one that took the database default. A computed column or a column of an
alias type gets its collation from the expression or type definition.

A declaration without `COLLATE`, or with `COLLATE DATABASE_DEFAULT`, takes
the connected database's default. Ptah uses that default for comparison when
it can read it from the database. A comparison with no database read leaves
an omitted collation unresolved.

When a collation change affects a `CHECK` constraint, Ptah drops it before
the change and restores it afterward. The plan refuses an index that would
block the change unless the plan also removes the index. A change to a
`char`, `varchar`, or `text` collation can replace characters or cut the stored text
when the destination code page uses a different encoding. Ptah checks the
values in the destination collation and reports any that would change.

## Identifier collation

Ptah asks SQL Server to compare names under the database collation.
The lookup works at database compatibility levels below 130 as well.

SQL Server compares object identifiers and routine execution principals using catalog collation rules — case,
accent, locale, kana, and width sensitivity all depend on the target catalog.
When comparing against a live database, Ptah asks SQL Server to resolve
candidate identifier equivalence under `COLLATE CATALOG_DEFAULT` and carries
that resolved snapshot through comparison, planning, checkpoint generation,
and shadow verification (shadow execution is rejected when the shadow catalog
resolves names differently).

The snapshot covers the names of schemas, tables, columns, indexes, views,
sequences, functions, procedures, triggers and roles, of synonyms and the parts
of their targets, and of extended properties and the objects they are on. A
declared object pairs with the object the database holds when the server reads
their names as one. Under a case-sensitive collation a synonym in `[B]` and one
in `[b]` are two synonyms, and so are two extended properties on `[B].[t]` and
`[b].[t]`.

A selection keeps a trigger, an index and a grant with the table or the view it
is on, and reads that name under the same snapshot: on a case-insensitive
database, `--include v` keeps a trigger the document declares `ON V`.

A selection keeps an extended property with the table it is on, and reads
that table's name under the same snapshot. On a case-insensitive database
that holds `[b].[t]`, `--schemas b` or `--include b.t` keeps a property the
document declares with `table = "T"`, and the plan pairs it with the property
on `[t]`. Under a case-sensitive collation `[T]` is another table. A selection
that would keep a table of that name keeps the property, so the plan adds it
on `[T]` as a run without a selection does, and the server refuses a property
on a table that does not exist (`Msg 15135`).

Full-text indexes and table options follow the same comparison rules.
When the server treats `dbo.Items` and `dbo.items` as separate tables, each
has its own index, storage mode and history. Unqualified table and type
names use the connection's default schema.

A role is no exception: on a case-insensitive database that holds the
role `App`, a schema that declares `APP` plans nothing, where `CREATE ROLE
[APP]` would fail with error 15023. On a
case-insensitive database that holds the procedure `MixedCase`, a schema that
declares `MIXEDCASE` with another body changes `MixedCase`. It does not create
a second procedure and drop the first, which on that database would drop the
procedure the plan has changed. Under a case-sensitive collation the two names are two
procedures, and the plan creates `MIXEDCASE` beside `MixedCase`.

The plan writes each name as the schema declares it, and no plan renames an
object only to change the case of its name. A routine changes by `DROP` and
`CREATE`, so the server then stores the declared spelling. A table, a view, a
sequence and a trigger change in place, and the server keeps the spelling it
already stores. Either way the next comparison reads both spellings as one name
and plans nothing.

A routine is replaced in the schema the read found it in. The `DROP` and the
`CREATE` both put the declared name in that schema. A routine the schema
declares without a schema is compared in the connection's schema (see
[Connecting](#connecting)) and is replaced there. A URL whose
`schema` parameter names a schema other than the user's default schema is
refused for a routine declared without a schema (see
[Connecting](#connecting)).

A database side of `ptah schema diff` is read at that one schema. When the
run names no `--schemas`, it says so on standard error, and names the schemas
the other side declares beyond it, whose objects the diff compares as absent
from the database. `--schemas dbo,app` reads both.

A selection runs after the names are paired. `--schemas`, `--include` and
`--exclude`, in both binaries (`--schema` in `ptah-compat`), select a schema
by the spelling the database holds. An inline `REFERENCES` clause keeps its constraint name. Under a
case-insensitive collation,
`--schemas sales` selects the database's `Sales` and the file's `sales`, so
the plan keeps both sides of the schema. Under a case-sensitive collation
the two are two schemas.

A pattern is matched as written against the names the database holds. Under a
case-insensitive collation, `--exclude sales.u` matches nothing and the apply
refuses it, as it refuses every exclusion that protects nothing. `migrations
plan` and `migrations generate` warn about it instead and compare the table as
if no exclusion named it, as they do with every exclusion that matches nothing.
Write the pattern as the database spells the schema. Where no connection
answers how the database compares names, a selection whose two sides spell a
schema in two cases is refused.

Two declarations of one kind that the database may read as one name are
refused, because only one of them could be compared: under a case-insensitive
collation the views `MixedView` and `MIXEDVIEW` are one view, and the roles
`App` and `APP` are one role.

A plan that would create one object and drop another of its kind whose name
the target may read as the same name is refused too, before any statement
runs. The check covers schemas, tables, views, sequences, functions,
procedures and roles. Two functions or two procedures spelled alike are one
routine, because SQL Server has no routine overloading, so a plan that creates
one and drops the other is refused as well. The comparison never plans that
pair: a routine whose definition changes is planned as a change of that
routine. A role is created with `CREATE ROLE`, which fails with error 15023
while the other role exists, so nothing is lost and the refusal only says so
earlier.

Triggers and columns are outside the check, because a plan that would lose one
fails visibly instead. The plan drops a trigger before it creates one whose
name differs from it only in case, so the drop frees the name the create
takes, and `CREATE TRIGGER` fails while another trigger holds the name. A
column added to a table that holds a column of that name fails the same way.

Tables, views, functions, procedures, sequences, constraints and triggers
share one namespace in a schema: a procedure cannot take the name a view or a
function holds there. A constraint and a trigger are in the schema of their
table, so two tables of a schema cannot each have a constraint named `pk`, or
a trigger named `Audit`. A declaration that gives two of these objects names
the database may read as one is refused and names both objects, such as the
view `dbo.Report` and the procedure `dbo.REPORT` under a case-insensitive
collation, the function `dbo.x` and the procedure `dbo.x` under any
collation, the view `dbo.REPORT` and the primary key `Report` of `dbo.t1`, or
the primary keys `pk` of `dbo.t1` and `dbo.t2`.

A constraint the declaration leaves unnamed is compared under the name Ptah
writes for it: `t1_pkey` for the primary key of `t1`, `t1_n_check` for a
`CHECK` on its column `n`, and the foreign key name Ptah derives, such as
`fk_t1_n`. So the view `dbo.t1_pkey` beside a table `dbo.t1` whose primary key
nobody named is refused too.

A constraint the database holds is compared too, because a declaration that
leaves the constraint unnamed keeps the name the database holds it under. On a
database whose table `dbo.t1` holds the primary key `Report`, a schema that
declares the table with an unnamed primary key beside the view `dbo.REPORT`
is refused before anything runs, and so is a new table `dbo.t2` whose primary
key is named `Report`, or a new synonym `dbo.REPORT`. A default constraint counts too: where `u.m` holds a
default named `t_n_check` that the declaration writes without a name, a `CHECK`
on `t.n` nobody named, which takes `t_n_check`, is refused and the refusal names
the default and its table. Give the new object another name, or rename the
constraint first.

So is a plan that creates an object of one kind and drops an object of another
kind under such a name, because the plan creates before it drops and the
server would refuse the create with error 2010 or 2714. A constraint that
moves to another table under its name is refused for the same reason, and so
is a table replaced by another table under its primary key name. Make the
change in two migrations: the first drops the old object, and the second
creates the new one. A trigger that moves to another table under its name is
applied, because the plan drops a trigger before it creates one. The plan is not reordered to drop first. The drop takes every privilege
on the old object, and a rollback would have to create the old object while
the new one holds the name.

A synonym and a security policy share that namespace too, and the check reads
a declared one beside every other object of the declaration. A synonym `dbo.x`
beside a `CHECK` named `x` or a table `dbo.x` is refused before anything runs,
and so is `CREATE SYNONYM [dbo].[REPORT]` beside the view `dbo.Report` under a
case-insensitive collation, where the server would refuse the create with error
2714. Under a case-sensitive collation the synonym `dbo.REPORT` and the view
`dbo.Report` are two names, and the declaration is accepted.

A plan that replaces a table, a view, a routine or a sequence with a synonym or
a security policy of its name, or replaces one of those with a table, a view, a
routine or a sequence, drops the old object before it creates the new one, in
the up and in the down. Where a view or a routine the plan creates reads such a
synonym, the synonym has to exist before its reader. A view the synonym
replaces is dropped ahead of the views the plan creates, so the order is: drop
the old view, create the synonym, create the reader. A table the synonym
replaces is dropped after the views, so no order exists. The plan is refused,
names the reader, and asks for two steps, two migrations or two applies, the
first removing what holds the name and the second creating the synonym. Under a
case-sensitive collation a table `S` and a synonym `s` are two names, and the
plan creates the synonym ahead of the view.

A rollback can meet the same contradiction. A change that replaces a synonym a
view reads with a table, and drops the view, applies; its rollback would have
to create the synonym again ahead of the view, while the table holds the name
until after the views. `migrations generate` refuses before it writes anything:
the message says the rollback cannot be planned and asks for two steps, the
first changing or removing the view and the second removing the synonym.

`schema diff` of two schema files, in both binaries, asks the dev database how
it compares the names the two files hold, and pairs them the way it answers.
The dev URL may come from `--dev-url` or from the project file. Ptah opens it
beside `--server-version` too, because a server version says what the plan may
use, not how the database compares names. A dev database that does not answer
fails the run, and the error names where the URL came from. The tables `Größe`
and `Zähler` are two tables. On a case-insensitive dev database the views
`MixedView` and `MIXEDVIEW` are one view, and the plan changes it in place.
Under `Hungarian_CI_AS` the functions `ccs` and `cscs` are one function, so the
plan replaces it.

`schema diff` from a schema file or a migration directory to a SQL Server
database asks the `--to` database how it compares the names of both sides, and
the plan pairs them under the `--to` database's collation. The plan turns the
`--from` state into the `--to` one, and a file has no collation. A native diff
from a file to a database needs no dev database for that.

The Go comparison APIs that take no connection compare names offline, by these
rules:

- A plan that creates an object and drops another of its kind is refused
  unless the two are spelled alike, whatever the two names are. No offline rule
  says that two names are two under every collation. A collation with
  contractions, which reads a group of letters as one letter, breaks the
  obvious one: under `Hungarian_CI_AS` and `Hungarian_100_CI_AS`, `ccs` and
  `cscs` are one name, and so are `ddz` and `dzdz`. On such a database a plan
  from `ccs` to `cscs` that creates one function and drops the other leaves
  neither. The refusal says that no connection answered. A plan that only adds
  or only drops objects is written.
- Two names are spelled alike when they are in one schema and written the same
  way, with an unqualified name in `dbo`: `f` and `dbo.f` are spelled alike,
  and `DBO.f` and `dbo.f` are not. A plan that creates the function `DBO.f`
  and drops `dbo.f` is refused, because a case-insensitive database reads the
  two as one function and the drop would remove it.
- Roles are the exception to the first rule, because nothing is lost there: a
  plan that creates the role `APP` and drops `App` is refused, and one that
  creates `reader` and drops `writer` is written. The comparison never drops a
  role, so only a diff built by hand carries such a pair. Offline, a role
  declared as `APP` on a database that holds `App` is planned as `CREATE ROLE
  [APP]`, which a case-insensitive database refuses with error 15023, and the
  database keeps `App`.
- Two declarations whose names differ only in ASCII case are refused, because
  they are one name under a case-insensitive collation. Two ASCII names that
  differ beyond case are kept as two declarations, since nothing is lost when
  both are created.
- A name that holds a non-ASCII character may be any other name. Two
  declarations of one kind are compared part by part, the schema and the
  object name, and are refused when each part may be the other's. The views
  `sales.Größe` and `sales.v2` are refused, and the refusal says that Ptah
  cannot tell whether the two are one name under the database collation. The
  views `sales.Größe` and `dbo.v2` are two views under every collation,
  because `sales` and `dbo` are two schemas.

Plan with a connection. An embedder gets the server's answer from
`schemadiff.ResolveIdentifierSemantics`; see
[Public Go API](../../extend/public-api/). A plan whose identifier semantics
are neither these offline rules nor a snapshot a connection resolved is
refused, because its rules would say which names are one by a rule SQL Server
does not follow.

A dev or shadow database must use the target's collation. A case-sensitive dev
database would hold `MixedCase` and `MIXEDCASE` as two procedures where the
target holds one, and a rehearsal there would prove nothing about the target.
A command that runs a change on a dev or shadow database before the target
asks both servers how they compare names that differ in case, in accent, in
width and in kana, and refuses when the answers differ. The refusal names both
collations and the clause to create the dev or shadow database with, such as
`COLLATE SQL_Latin1_General_CP1_CI_AS`. Ptah does not provision a SQL Server
database from a `docker://` URL, so you create it.

SQL Server database roles cannot declare `NOINHERIT`. Ptah refuses
`inherit="false"` when rendering the role.

A database role belongs to the database that holds it, so `schema apply
--dev-url` runs the `CREATE ROLE` of a role the plan adds on the dev database,
and creates there the roles the target holds. Both `ptah migrations
validate --dev-url` and `ptah migrations down --shadow-db` can replay
`CREATE ROLE` and `DROP ROLE` in a migration history. The cleanup after the
rehearsal or the replay drops each role the database did not hold when the run
began, with its memberships, so no role outlives the run. A dev or shadow
database that holds a role of its own is refused, because the cleanup cannot
tell whose the role is. The refusal comes before the rehearsal or the replay
runs a statement there, so the database keeps only what it held.

A `GRANT`, `DENY` or `REVOKE` runs on the dev database when every principal it
names after `TO` or `FROM` is a role the run created. Dropping a role removes
every permission granted or denied to it, so these leave nothing behind
either. One that names `public`, `dbo`, `guest`, a fixed database role or the
user the dev URL logs in as is refused, since that principal outlives the
run. So is `AS` on a `GRANT` or a `DENY`: it makes another principal the
grantor, and SQL Server cannot drop a role that has granted a permission.
`ALTER ROLE`, an application role and a user stay refused on a dev database:
each can reach a principal the run did not create.

Collations with different names that agree on the four sensitivities pass,
such as `SQL_Latin1_General_CP1_CI_AS` and `Latin1_General_100_CI_AS`. They
can still read some names differently: a collation of an older version gives
no weight to some characters a newer one weighs, so the first reads `p`, `pȡ`
and `p😀` as one name and the second reads them as three.

The check runs in these commands:

- `schema apply --dev-url`, in both binaries;
- `ptah migrations down --shadow-db`, and `ptah-compat migrate down --dev-url`;
- the other commands that verify on a shadow database.

`ptah migrations generate --replay` and `ptah-compat migrate diff` hold no
connection to the target, so they cannot compare, and the generated migration
is planned under the dev database's collation.

## Indexes created once

SQL Server has no `CREATE INDEX IF NOT EXISTS`. Where an index is to be created
only when its table holds none of that name, Ptah writes a guard in front of it,
and `ptah schema inspect --format sql` writes every index this way:

```sql
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'child_note' AND object_id = OBJECT_ID('app.child'))
CREATE INDEX [child_note] ON [app].[child] ([note]);
```

A SQL schema file reads this statement as the index, so the file inspect writes
reads back. The guard must ask about the index the statement creates and about
its table, written with the same parts: `OBJECT_ID('child')` in front of an index
on `app.child` is refused, as is any other `IF`.

## Filtered indexes

Declare a filtered index with the index annotation's `condition` (or `where`)
attribute:

```go
//ptah:schema:index name="idx_active_users" fields="status" condition="status = 1"
```

The predicate renders verbatim as `CREATE INDEX ... WHERE status = 1`. SQL
Server cannot alter a predicate in place, so a changed predicate plans as
`DROP INDEX` plus `CREATE INDEX ... WHERE` with the new predicate.

SQL Server stores predicates in a canonical spelling — `status = 1` comes back
as `([status]=(1))` — and Ptah normalizes bracket quoting, parenthesized
numeric literals, case, and whitespace before deciding whether an index
changed. Rewrites beyond that spelling (such as the `N'...'` prefix on Unicode
string literals) are not reconstructed, so those predicates compare as changed
on every run. If a filtered index keeps reporting drift, write the spelling
`ptah db read` prints in the annotation.

## Indexed views

A view created `WITH SCHEMABINDING` can carry indexes. A SQL schema file states
them as SQL Server takes them:

```sql
CREATE VIEW [dbo].[order_totals] WITH SCHEMABINDING AS
SELECT customer_id, COUNT_BIG(*) AS orders FROM dbo.orders GROUP BY customer_id;
GO
CREATE UNIQUE CLUSTERED INDEX [order_totals_customer] ON [dbo].[order_totals] ([customer_id]);
CREATE NONCLUSTERED INDEX [order_totals_orders] ON [dbo].[order_totals] ([orders]);
```

The view keeps `SCHEMABINDING` and `VIEW_METADATA` in the order written.
`ENCRYPTION` is refused, because the server then reports no body to compare.

A view in the schemas a read covers whose definition the server does not answer,
one created `WITH ENCRYPTION` or one the connection may select from but lacks
`VIEW DEFINITION` on, is read without a body. `ptah db read` and
`ptah-compat schema inspect` only report what they read, so they go on, write no
statement for the view, and name it, with its schema, and the reason on stderr.
`ptah schema stats`, `ptah schema security` and `ptah schema lineage` report too
and go on the same way. Their note says the counts leave the view out, the
findings do not analyze its body, though its grants are still checked, or the
lineage traces none of its columns. The lineage also lists the view among the
views not fully resolved, so a column only that view reads does not look unused.

Every other command refuses the read while such a view is part of it, on either
side of a comparison: a plan, a diff or an apply cannot tell whether the view
matches, and a desired schema, a checkpoint or Go models made from the read would
leave the view out. The refusal names every such view, and an exclusion such as
`--exclude dbo.ve` or `--exclude '*.ve'` lets a command that takes a selection go
on. For a view the connection lacks `VIEW DEFINITION` on, the refusal says to
grant it. `ptah db drop-all` drops tables and leaves views, so such a view does
not stop it.

`ptah migrations lint` takes no selection. It reads what such a view reads from
the server's dependency records instead of its body: SQL Server answers them for
an encrypted view. A drop of a column the view reads is then the
`dependency/drop-column-in-use` error, as for a readable view. The records count
only where every object they name is a table. Where they cannot say what the
view reads, the drop of any column is the same error, saying the rule cannot
judge that view. That covers an empty answer, a view that reads through a
synonym or another view, and a view that reads a column gone from its table.
A readable view that reads through a synonym for a table of the same database,
named with or without that database's name, counts as a reader of that table.

An empty answer cannot tell a view that reads no table, such as one that
selects only constants, from a view whose records the connection cannot see,
as for a connection without `VIEW DEFINITION`. To clear the finding, drop or
rebuild that view earlier in the migration, or make its definition readable.

`DENY VIEW DEFINITION` on a view hides it from a connection that is not a member
of `db_owner`: measured on SQL Server 2025, `sys.objects`, `sys.views` and
`OBJECT_ID` answer nothing for it, so the read holds no trace of the view and
cannot refuse. A declared view of the same name is planned as `CREATE VIEW`, and
the server rejects it with `Msg 2714`. Read with a connection the `DENY` does not
name. A `DENY` on a `db_owner` member does not hide the view, which is read with
its body.

An excluded view takes what belongs to it out of the run too: its indexes and its
`INSTEAD OF` triggers stay in the database, and no plan drops them. A table that
an excluded view created `WITH SCHEMABINDING` reads cannot be dropped while the
view exists (`Msg 3729`), so a plan that drops such a table is refused before any
statement, naming the view.

`CLUSTERED` is kept on the index, and a connected database reports it back.
Ptah creates a view's indexes after the view, with its clustered index first:
the server refuses any other index on a view that has no unique clustered index
(`Msg 1940`). An index on a view without `SCHEMABINDING` is refused, as the
server refuses it (`Msg 1939`).

`CREATE OR ALTER VIEW` drops every index of the view it changes. A plan that
changes the query of an indexed view writes no `DROP INDEX` for its indexes and
creates them again after the change. The rollback does the same.

## Primary keys nobody named

SQL Server names a primary key with no name itself, as
`PK__orders__3213E83F2B3A1E5C`, and the hash differs from one database to the next. A
later file that drops the key could name only the one its dev database held, and any
other database answers that it is not a constraint. So Ptah writes the name:
`<table>_pkey`. A name the author wrote stays. Where the table's name leaves no room
within the server's limit of 128 characters, the name is the table's cut short with a
hash of the whole name in front of the suffix.

The key of a table the plan creates takes `<table>_pkey1` where the schema holds a
synonym or a security policy named `<table>_pkey` that the plan keeps, described below. So does a key the plan adds to a
table the database holds without one, and the key `schema render` writes beside a
declared synonym of that name. Where the number does not fit within 128 characters,
the table's name is cut short and hashed as above, with the number after the suffix.
The rollback drops such a key, and a foreign key named past a synonym, under the name
the up gave it. A key the database holds keeps its name.

`ptah schema inspect`, in HCL, SQL and DBML alike, `ptah db read` and `ptah-compat
schema inspect` write the name a primary key carries, so a database built from the
file holds the same name, and a later `DROP CONSTRAINT` written against one database
runs on the other. A key the server named, which it marks `is_system_named`, is
written without a name: in SQL `[id] INT PRIMARY KEY`, or `PRIMARY KEY ([a], [b])`
for a composite key. The file planned back against the database it came from pairs
the unnamed key with the server's and finds the schema synced. A database built from
the file holds the key under `<table>_pkey`, the name Ptah writes for a key nobody
named.

A schema that names a primary key differently from the key the database holds, over
the same columns, plans a rename: `EXEC sp_rename N'[dbo].[rich_pkey]', N'rich_pk',
N'OBJECT';`. The key keeps its columns, the index that backs it takes the new name,
and a foreign key over it references the renamed key. A key the server named itself
is renamed the same way to any name the schema writes, `<table>_pkey` and the
cut-short name included: the author asked for the name, and a later
`DROP CONSTRAINT <table>_pkey` finds the key. A schema that names no key keeps the
name the database holds. The rename runs in the apply's transaction. When one
key takes a name another key is leaving, Ptah renames the key leaving that name
first. The rollback orders the inverse renames the same way. To swap names in a
cycle, rename one key to an unused intermediate name in a separate migration.

A rollback that `migrations generate` writes for such a rename renames the key back
to the name the server chose, since rebuilding it would stop at a foreign key over
it. The server then marks that name as a user's, `is_system_named` 0, and a schema
that names no key still pairs with it.

A schema that moves the primary key to other columns drops the old key before it
adds the new one, under the same name or another: SQL Server holds one primary key
per table and refuses a second with error 1779. A foreign key over the old key that
the schema drops, or points at the new key, goes before the old key, because SQL
Server refuses to drop a key that a foreign key references with error 3725. One the
schema points at the new key comes back after the new key. The rollback runs the
same steps the other way.

Under a case-insensitive collation, `REFERENCES p (A)` and `REFERENCES
p (a)` depend on the same key. This also applies when comparing schema files.

A foreign key that the schema keeps unchanged over the old columns goes before the
old key too, and comes back unchanged after the new keys, so the schema gives those
columns a key of their own, such as a `UNIQUE`. This holds for a foreign key in another
schema the read covers. The rollback drops that `UNIQUE` before it adds the foreign key back:
SQL Server binds the foreign key to one of the keys over its columns, so added while
the `UNIQUE` stands, it may take the `UNIQUE`, and the drop after it fails with error
3725.

A foreign key in a schema the read leaves out is not compared, so the plan cannot
drop it first and add it back. The read still lists it, because `sys.foreign_keys`
holds every foreign key of the database. A plan that drops or moves the key it
references, or drops its table, is refused before anything runs, and the refusal
names the foreign key and its schema. The server would refuse the drop with error
3725, or error 3726 for the table. Add that schema to the schemas the run reads,
with `--schemas` (`--schema` in `ptah-compat`).

## Unique constraints and checks nobody named

A `UNIQUE` on the table with no name, in a SQL schema file, takes
`<table>_<columns>_key`, for the same reason as a primary key. A `CHECK` on the table
with no name takes `<table>_<column>_check` when its condition reads one column and
`<table>_check` otherwise, in a SQL schema file and in a Go entity alike. Each is
numbered past a name the schema holds. A `UNIQUE` written on a column keeps the name
the server gives it.

A `CHECK` written on a column with no name takes `<table>_<column>_check`, numbered
past every name the schema declares, and an unnamed one on the table that reads the
same column is numbered past it: `n int CHECK (n > 0), CHECK (n < 100)` holds
`t_n_check` and `t_n_check1`. A column takes one `CHECK` of its own: SQL Server
refuses `n int CHECK (n > 0) CHECK (n < 100)`, named or not, with Msg 8148, and a
schema file that writes it is refused when it is read. Write the second at table
level, after a comma, as above.

SQL Server keeps constraints in one namespace per schema with the tables, views,
sequences, routines, triggers, synonyms and security policies of the schema. So a
`CHECK` on column `n` of `t`, written on the column or on the table, takes
`t_n_check1` where the schema holds `t_n_check` as one of these:

- a `CHECK`, a primary key, a unique constraint, a foreign key or a default of
  another table;
- a table, a view or a sequence;
- a function, a procedure or a trigger;
- a synonym or a security policy, declared or held by the database.

Any object `--exclude` or `--include` hides from the comparison counts, because the
plan changes none of them: a table, a view, a sequence, a routine, a trigger, a synonym
or a security policy, and each constraint and named default of a table the selection
hides. With `--exclude u`, where `u` holds the `CHECK` `t_n_check`, the `CHECK` on
`t.n` takes `t_n_check1`. A named default on a hidden column also holds its name
when the selection keeps the rest of the table.

A synonym or a security policy the database holds counts where the plan keeps it
without a declaration: a security policy a SQL schema file cannot describe, and one whose
predicate the read cannot read. One the plan drops, because the source describes every object of its kind
and leaves it out, does not count: the plan drops it ahead of the statement that adds
the `CHECK`, a column change or the `CREATE TABLE` of a new table, so the `CHECK`
takes `t_n_check`. The rollback creates it again after it drops the `CHECK`, alone or
with its table. The same holds for a default constraint named as the synonym, and for
the derived name of a key the server named: a synonym `nt_pkey` beside the drop of
`nt`, whose key the server named, does not wait for the drop.

A view the plan drops does not count either. Where a column change adds a `CHECK` the
server named back under `t_n_check`, the plan drops the view `t_n_check` ahead of the
column change, and the rollback drops the `CHECK` with its column change, before it
creates the view again. A table, a sequence, a routine or a trigger the plan drops
holds the name until after the column change, and the plan is not reordered to drop
first, for the reason [Identifier collation](#identifier-collation) gives. So that plan is
refused before anything runs, and the refusal names the `CHECK`, the name and the
holder. Declare a name for the `CHECK`, such as `n bigint CONSTRAINT t_n_positive
CHECK (n > 0)`, or make the change in two migrations: the first drops the holder, and
the second changes the column.

The other way round, a `CHECK` or a foreign key the plan drops whose name a synonym
or a security policy the plan creates takes is dropped ahead of the views, since
nothing depends on either. A view the plan creates that reads the synonym then finds
it, in the up and in a rollback that gives the name back to the synonym. An index name does not count, because SQL Server keeps index names per
table. The names compare without case, because the default collation,
`SQL_Latin1_General_CP1_CI_AS`, refuses `t_n_check` beside `T_N_CHECK` with error
2714. Under a case-sensitive collation this only passes over a name that was free.

A foreign key nobody named, `fk_<table>_<column>`, passes over a synonym or a security
policy of its name the plan keeps and takes a hashed suffix, as `fk_t_n_check_f3860456`.
The primary key of a table the plan creates takes `<table>_pkey1` past one, as the
primary key names above say.

`schema inspect` writes a `CHECK` the server named as a `check` block with no label.
The block takes `<table>_check`, numbered `<table>_check_2` and on past every name the
schema declares, so a document that holds a `CHECK` named `t_check` and one the server
named reads back as two constraints.

A table created with an unnamed `CHECK (n > 0)` holds it as `CK__items__n__4CA06362`
or similar. A declared unnamed `CHECK` whose condition the server stores the same way
is that constraint, and the plan neither drops nor adds it. A held condition the schema
does not declare is dropped, and the declared one is added under the name Ptah writes.

A foreign key written without a name, as `u_id int REFERENCES u (id)` on `t`, is
held the same way, as `FK__t__u_id__4CA06362` or similar. A schema that leaves the
foreign key unnamed is that key where the columns and the referenced table and
columns agree, and the plan neither drops nor adds it. A key with another delete or
update rule is replaced, as any changed key is.

Another database that holds the same table gave its `CHECK` another name, so a
migration does not drop a `CHECK`, a primary key or a foreign key the server named
by the name it read. It looks the name up when it runs: the `CHECK` of the table
whose definition `sys.check_constraints` holds as the one read, such as
`([n]>(0))`, compared exactly whatever the database's collation, the table's
primary key, or the foreign key of the table on exactly the columns read, in key
order, that references the table read. The file then runs on a staging or production copy
as on the database it was generated against.

The lookup reads the constraints marked `is_system_named` and the one that holds
the name read. A script written from the database adds such a constraint back
under that name, and the server then marks the name as its author's, so the
migration still finds it when it runs again. Where a table holds
two such `CHECK`s of one definition, the one in the state read is dropped. `CHECK`s
of one definition in one state cannot be told apart, so the statement drops any one
of them, the one under the name read where the table holds it.

The statement counts what it finds before it drops. It expects one constraint, or,
among identical `CHECK`s, more than the plan keeps and no more than it read. Any
other count fails the statement with error 50000, which names the table, what it
looked for and the count it found, and nothing is dropped: a database that holds
fewer such `CHECK`s than the plan read would lose one the plan keeps. The message
ends with the definition, cut at the 2,048 characters an error message holds.
`migrations up` reports the statement as the `DROP CONSTRAINT` it is.

A schema that names the `CHECK` plans a rename of the server's `CHECK` to that name:
`EXEC sp_rename N'[CK__items__n__4CA06362]', N'items_n_check', N'OBJECT';`. The author
asked for the name, so this holds for `items_n_check` too, the name Ptah writes for an
unnamed `CHECK`, and a later `DROP CONSTRAINT items_n_check` finds the constraint. The
rename runs in the apply's transaction, so a statement that fails after it leaves the
server's name in place.

`ptah schema inspect`, in HCL, SQL and DBML alike, `ptah db read` and `ptah-compat
schema inspect` write a `CHECK` the server named without a name, as its declaration
was: the server marks it `is_system_named`. SQL writes `CHECK (([n]>(0)))`, HCL a
`check` block with no label, and DBML a `Checks` entry with no `name`. Each reader
gives such a `CHECK` the name Ptah gives an unnamed one, which is not a name the
author wrote, so the file planned back against the database it came from pairs the
unnamed `CHECK` with the server's and finds the schema synced. A database built from
the file holds the `CHECK` under the name Ptah gives an unnamed one, which depends on
the format: `items_n_check` from SQL, `items_check`, `items_check_2` and on from HCL
`check` blocks, and `items_check`, `items_check1` and on from a `checks` list in HCL
or DBML. A label or a `name` is the author's, and renames the server's `CHECK` to
it.

A rollback that `migrations generate` writes for such a rename drops the named `CHECK`
and adds it back without a name, so the server names it again. Renamed back, the
`CHECK` would carry a name the server marks as a user's, and a schema that leaves the
`CHECK` unnamed would plan to drop it and add it again.

A `CHECK` name is held once per schema, across its tables. Two `CHECK`
constraints of one name, spelled the same, are refused before any statement
runs, with the error the server answers: `There is already an object named
'ck' in the database.` for two tables, and error 8168 for one. Whether `ck` and
`CK` are one name follows the database collation: the default
`SQL_Latin1_General_CP1_CI_AS` refuses the pair and `Latin1_General_100_CS_AS`
accepts it. Ptah compares the names exactly and refuses only what holds under
every collation, so a pair that differs in case reaches the server, which
decides.

## Checks and foreign keys the server does not check

`ALTER TABLE ... NOCHECK CONSTRAINT` keeps a `CHECK` or a foreign key and
stops checking rows against it, and a constraint enabled again without
`WITH CHECK`, or added `WITH NOCHECK`, checks new rows and not the rows the
table held. The server does not trust either: `sys.check_constraints` and
`sys.foreign_keys` report `is_disabled` and `is_not_trusted`, and Ptah reads
both.

A schema can declare a constraint disabled. A SQL file writes the statement
after the one that creates the constraint, an HCL file writes
`disabled = true` in the `check` or `foreign_key` block, and a YAML file
writes `disabled: true` on the constraint:

```sql
CREATE TABLE [dbo].[t] (
  [id] INT NOT NULL,
  [n] INT NULL,
  CONSTRAINT [t_pkey] PRIMARY KEY ([id]),
  CONSTRAINT [ck_n] CHECK (([n]>(0)))
);
ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [ck_n];
```

`schema inspect` writes a disabled constraint the same way in SQL and in HCL,
so a diff from the database to its own description plans nothing. A DBML
export reports the disabled constraints it leaves out. A `CHECK` or foreign
key written on its column has no room for the state: the SQL reader refuses
`NOCHECK CONSTRAINT` on one, and it is written as a constraint of the table
instead. `NOCHECK CONSTRAINT ALL` names no constraint and is refused.

A plan disables a declared-disabled constraint the database holds enabled.
It creates a missing one without checking the rows the table holds, and then
disables it:

```sql
ALTER TABLE [dbo].[t] WITH NOCHECK ADD CONSTRAINT [ck_n] CHECK (n > 0);
ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [ck_n];
```

`WITH NOCHECK ADD` alone leaves the constraint enabled and not trusted, so
new rows are still checked until the second statement disables it. It enables
a declared-enabled constraint the database holds disabled, checking every
row:

```sql
ALTER TABLE [dbo].[t] WITH CHECK CHECK CONSTRAINT [ck_n];
```

A row the constraint refuses fails the statement with error 547, and the
migration's transaction takes back every statement before it, so the
constraint stays as it was. Every later plan writes the same statement until
the rows agree with the constraint.

A generated rollback restores the state the migration started from. It
disables again a constraint the migration enabled, and it enables, checking
every row, a constraint the migration disabled, which fails with error 547 on a
row the table took in between. A constraint the migration created disabled,
alone or with its table, is dropped by the rollback without being checked. A
constraint the database held disabled and the migration dropped or replaced
is added back the same way a plan creates one, without checking the rows,
and disabled.

A `CHECK` whose name the server chose is added back without a
name, so the server of the database the rollback runs on names it, and the
statement that disables it looks the name up: the `CHECK` of the table the
server named, with the definition read, enabled and not trusted, which is the
state the add leaves it in. Added back under the name read, it would hold a
name that server never gave it, marked as its author's. A foreign key the
server named, which `sys.foreign_keys` marks `is_system_named`, is added back
without a name the same way, and the statement that disables it looks up the
foreign key on the columns read that references the table read.

Every other statement that enables or disables a `CHECK` or a foreign key the
server named looks the name up the same way, since the name read fails with
error 4917 on a database whose server named the constraint otherwise. An
enable takes a `CHECK` of the definition read, or a foreign key on the columns
and to the table read, that is disabled or not trusted, and a disable takes
one that is enabled. Where two such constraints are in different states, the
statement cannot tell which one the plan means, so it raises error 50000 and
changes neither.

A constraint that is enabled and not trusted has no spelling: a schema file
that writes `WITH NOCHECK ADD` is refused with `unsupported ALTER operation`.
`schema inspect` writes it as an enforced one, so a diff from the database to
its own description plans the same validation. A migration that Ptah writes
uses `WITH NOCHECK ADD` only before the `NOCHECK CONSTRAINT` that disables the
constraint. Without a dev database, `migrations lint` reports that statement,
and `WITH CHECK CHECK CONSTRAINT`, as statements it could not read.

## A lower scale or precision

`ALTER COLUMN` rounds each value to the new digits and succeeds: `999.95` under
`decimal(5,1)` reads `1000.0`, and `10:00:00.9876543` under `datetime2(0)` reads
`10:00:01`. `time`, `datetimeoffset` and `money` round the same way, `smalldatetime`
rounds to the minute, and `datetime` rounds to 1/300 of a second, so
`10:00:00.001` under `datetime` reads `10:00:00.000`, and `10:00:00.123` is stored as
`10:00:00.1233333`, which counts as a change. A decimal under an integer is cut:
`1234.567` under `int` reads `1234`. A `datetimeoffset` under `datetime2`, `datetime` or
`smalldatetime` keeps its clock time and drops the offset, and only the digits count.
While a row holds a value the change would alter, `ptah schema plan`,
`ptah schema apply`, `ptah migrations plan` and `ptah migrations generate` refuse the
change, and a generated migration file reads the rows again where it runs; see
[A change that rounds stored values](../../direct/plan-and-approve/#a-change-that-rounds-stored-values).

## Column defaults

SQL Server keeps a column default as a constraint of its own, so `ALTER
COLUMN` cannot set or drop it. A default the schema does not name is created
without a name, in `CREATE TABLE` and in a migration alike, so the server names
it, and the name differs from one database to the next. A migration therefore
does not write the name down: it reads it from `sys.default_constraints` when
it runs. This statement replaces the default of `users.status`:

```sql
EXEC sp_executesql N'DECLARE @drop nvarchar(max) = (SELECT N''ALTER TABLE [dbo].[users] DROP CONSTRAINT '' + QUOTENAME(dc.name) FROM sys.default_constraints AS dc WHERE dc.parent_object_id = OBJECT_ID(N''[dbo].[users]'') AND dc.parent_column_id = COLUMNPROPERTY(dc.parent_object_id, N''status'', ''ColumnId'')); EXEC (@drop); ALTER TABLE [dbo].[users] ADD DEFAULT ''active'' FOR [status];';
```

It drops the current default, if the column has one, and adds the declared
default. It is one statement because the constraint name is held in a variable,
and a variable does not outlive its batch. A removed default is the same
statement without the `ADD DEFAULT`. The safety report treats the drop as a
default change rather than as the removal of a constraint that protects data:
a removed default is a warning, and a replaced one is safe.

A SQL schema file can name a default, as SQL Server takes it:

```sql
CREATE TABLE users (status nvarchar(10) CONSTRAINT df_users_status DEFAULT N'active');
```

Ptah creates that default under its name, with `CONSTRAINT [df_users_status]
DEFAULT` in `CREATE TABLE` and `ADD CONSTRAINT [df_users_status] DEFAULT ...
FOR` in the batch above. A connected database reports the name back, so
`ptah schema inspect --format sql` writes it. A name the server made up, which
`sys.default_constraints` marks `is_system_named`, reads as no name.

A default the schema names differently from the database is renamed. A name a
statement gave the default is renamed in place with `EXEC sp_rename
N'[df_old]', N'df_users_status', N'OBJECT'`. A default the server named is
replaced by the same default under the declared name, through the batch above,
since a plan holds no name to rename from. A default the schema does not name
keeps the name the database holds.

A default shares the namespace of its schema with constraints, so a default
that takes the name of a constraint the plan drops waits for that drop. The
plan drops the constraint before the column changes that add or rename the
default, and a rollback does the same: where the change drops the default
`t_n_check` and adds a `CHECK` under that name, the rollback drops the `CHECK`
before it adds the default back. Otherwise the server refuses the default with
error 2714.

Beside a Unicode character type, `NCHAR`, `NVARCHAR`, `NTEXT` or `sysname`,
Ptah writes a string default as a Unicode constant, `N'active'`, in
`CREATE TABLE` and in `ADD DEFAULT` alike. Without the `N` the server reads the
constant in the code page of the database collation when it creates the
default: measured on SQL Server 2025 under `SQL_Latin1_General_CP1_CI_AS`,
`DEFAULT '日本'` on an `NVARCHAR(5)` column is stored as `('??')`. A schema
file may write `DEFAULT N'日本'`. The `N` is upper case and stands directly
before the quote, as SQL Server requires. A default that joins Unicode
strings, such as `N'a'+N'b'`, remains an expression.

The statement is an `EXEC`, which the
[dev replay guard](../../concepts/database-urls-and-dev-databases/#statement-forms-that-fail-closed)
refuses unless the replayed SQL is trusted. It accepts this one without trust,
in the shape above and with or without the `ADD DEFAULT`, so a history that
drops or replaces a default replays on a shadow or dev database. A batch that
differs from that shape in any byte is refused, and so is one whose new
default is more than one expression. A rename, `EXEC sp_rename`, is accepted
in the shape Ptah writes it, for a column, an index or an object in the dev
database.

The guard judges every statement of a batch where the server ends it, since
T-SQL needs no semicolon between two statements. Without trust it refuses a
name of another database the dev session reaches, a read as well as a write,
a `DBCC CHECKIDENT`, `CHECKTABLE` or `CHECKCONSTRAINTS` on a table of another
database, and the functions that read a file on the server; every other
`DBCC` is refused with trust as well. A method called on a column through its
table's alias, such as `p.geo.STAsText()`, passes when the dev session reaches
no database named `p`, and so does `DBCC CHECKIDENT ('dbo.items', RESEED, 1)`.
The guard's page lists each rule.

For temporal columns, the comparison ignores case in `GETDATE()` and
`SYSDATETIME()`. It treats `CURRENT_TIMESTAMP` as `GETDATE()` because both
return the same value. `SYSDATETIME()` remains distinct because it returns
more fractional-second digits.

A default that reads a sequence, `NEXT VALUE FOR seq`, is kept as an
expression, with or without parentheses, a schema or brackets;
`'NEXT VALUE FOR seq'` stays a string. SQL Server stores the clause in upper
case and each name bracketed: `next value for dbo.seq` is stored as
`(NEXT VALUE FOR [dbo].[seq])`. The comparison reads each reference by the
names it holds, so a second apply plans nothing. It compares those names as
the database's collation does: under the default,
`SQL_Latin1_General_CP1_CI_AS`, `NEXT VALUE FOR SEQ` and a stored
`NEXT VALUE FOR [seq]` read one sequence, and under a case-sensitive collation
they differ. A schema is part of the reference, as SQL Server keeps it:
`NEXT VALUE FOR dbo.seq` and `NEXT VALUE FOR seq` differ.

SQL Server refuses to change the data type of a column that has a default, so
a plan that changes the type drops the default first and sets it again after
the `ALTER COLUMN`. It does this for a longer length of the same type too,
which the server would accept with the default in place. A nullability change
leaves the default where it is.

A `CHECK` that reads the column blocks the same change, enabled or disabled,
and so does a change of the column's collation: the server answers the
`ALTER COLUMN` with error 5074. A plan that changes the type or the collation
drops each such `CHECK` before the `ALTER COLUMN` and adds it back after, in
the state the database holds it in. A disabled one is added back with
`WITH NOCHECK ADD` and disabled again (see
[Checks and foreign keys the server does not check](#checks-and-foreign-keys-the-server-does-not-check)).
A generated rollback does the same.

A foreign key on the column, or one that references it, blocks a change of
type or collation the same way, so the plan drops it before the `ALTER COLUMN`
and adds it back after. A foreign key the server named is dropped by a lookup
of its columns, since the name read fails with error 3728 on a database whose
server named it otherwise, and comes back without a name, so the server names
it again and the next plan pairs it with the schema's foreign key. A
`CHECK` the server named comes back under a name instead, described below: a
foreign key comes back on the same columns and reference, which is all the
lookups need, and leaving it unnamed keeps it marked as the server's. A
disabled one comes back with `WITH NOCHECK ADD` and is disabled again by its
columns and the table it references.

In a migration file the drop is a
`DROP CONSTRAINT` that a later statement of the same file adds back under its
name. The name alone does not say the constraint came back, since a foreign
key added back as `CHECK (1 = 1)` keeps its name. So `migrations lint
--dev-url` reads the state each version starts from and leaves out a drop whose
add-back is of the same kind with the same definition:

- a `CHECK` with the condition the server holds, spaces inside a bracketed
  name kept, so `[my col]` and `[mycol]` are two columns;
- a primary key or a unique constraint on the same columns, with nothing
  after the column list: `WITH (IGNORE_DUP_KEY = ON)` drops a duplicate row
  where the constraint refused it, so such an add-back restores nothing;
- a foreign key on the same columns that references the same table and
  columns, with the same `ON DELETE` and `ON UPDATE` actions, `NO ACTION`
  written or not.

An add-back after a statement that renames the table, moves it to another
schema with `ALTER SCHEMA ... TRANSFER`, or drops or creates a table of its
name lands on whatever the name then means, so it restores nothing.

`migrations up` judges the same way: where it would refuse a pending
migration, it reads the target, which is the state the first pending version
starts from, and applies a file whose every drop comes back. A later pending
version starts from a state the target does not show, so its drops ask for
`--allow-destructive`. A database DDL trigger can still rename the table and
create another under its name between the drop and the add-back. So before
the migration commits, `migrations up` checks that each such constraint is on
the same `object_id` with the definition it had, and rolls the migration back
where it is not ([lint rules](../../reference/lint-rules/)).

A `CHECK` or a foreign key added back `WITH NOCHECK` checks none of the rows
the table holds, so it restores only one the state holds untrusted or
disabled. Over a trusted one the drop is reported: a row the file inserts
between the drop and the add-back stays, and the constraint stays untrusted.
A foreign key added back `NOT FOR REPLICATION` is reported too.

In T-SQL the kind after `DROP` is `CONSTRAINT` unless `COLUMN` is written, and
each name of a `DROP` list drops what the item before it drops. So `DROP ck`
drops the constraint `ck`, and `DROP COLUMN a, CONSTRAINT ck` drops the column
`a` and the constraint `ck`; lint reports each as that kind of drop. Only
another `DROP` ends the list: SQL Server accepts a word such as `owner`,
`lock` or `period` as a constraint name without brackets, so `DROP CONSTRAINT
ck_a, owner` drops two constraints. Every
constraint of such a list counts as dropped, and every constraint of an
`ADD CONSTRAINT a ..., CONSTRAINT b ...` list as added.

Every drop by name of a run that reads no state stays reported. A table is the
same table whether a statement writes it with its schema or without one: `t`
is the table of the first schema that holds one among the user's default
schema and `dbo`, so for a user whose default schema is `dbo`, `[dbo].[t]`,
`dbo.t` and `t` name one table, in the file and in the state alike. A URL's
`schema` parameter does not move where the server finds `t`, so a run that
reads only that schema cannot say which `t` a statement names, and its drop
stays reported.

A `CHECK` the server named is dropped by a statement that finds it by
definition when it runs. The drop is left out of the report when the
starting state identifies the constraint and a later statement adds the
same definition back to the same table. A run with no starting state
reports the drop. When several candidates fit the lookup, the drop stays
reported as well. An add-back `WITH NOCHECK` can restore an unchecked
constraint.

A primary key the server named comes back on the columns the state holds for
it. A foreign key the server named is found by its columns and the table it
references, and comes back on
them with the table, the columns and the actions the state holds for it, so a
run that reads no state keeps its drop reported.

A `CHECK` the server named, such as `CK__t__n__4AB81AF0`, comes back under the
name of the unnamed declaration the comparison pairs it with: `t_n_check` for
one written on the column of a SQL file, and `t_check`, `t_check_2` and on for
the `check` blocks of an HCL document that `schema inspect` wrote (see
[Unique constraints and checks nobody named](#unique-constraints-and-checks-nobody-named)).
The comparison asks the server how it stores each declared condition and
compares string literals byte for byte, so two `CHECK`s whose conditions
differ only in the case or the spaces of a literal keep their own names.

Two such `CHECK`s on the column take two names, and a `CHECK` over more than
one column comes back too. The next plan pairs each with its declaration and
plans nothing, and the rollback drops the names and adds each `CHECK` back
unnamed, so the server names it again. One the database held disabled is
disabled again by its definition (see
[Checks and foreign keys the server does not check](#checks-and-foreign-keys-the-server-does-not-check)). The up of a generated migration finds a
`CHECK` the server named by its definition, as a drop of one does (see
[Unique constraints and checks nobody named](#unique-constraints-and-checks-nobody-named)).

SQL Server holds constraint names per schema, so a constraint of another
table can hold that name. Where the file removes that constraint, the plan
drops it before the column change, so the name is free when the `CHECK` comes
back. This holds for a `CHECK`, a foreign key, a unique constraint and a
primary key. A key goes after the foreign keys that the file removes and that
reference its table. A primary key of another table that the file renames is
renamed before the column change instead, with `sp_rename`, so the key and its
foreign keys stay. The rollback adds the other table's constraint back, or
renames the key back, after its own column change has dropped the name.

A default goes with the column changes, before the `CHECK` comes back, so a
named default that the file drops, or gives another name, frees the name too.
This holds on any table, the `CHECK`'s own included. A default of a column that
the file drops goes with its column, so it does not hold the name either; the
plan for such a file stops at the column removal, which SQL Server plans refuse,
and the message says so.

Where that name is not free, the plan is refused before any statement runs,
and the message names the constraint that holds it. The comparison reads every
constraint and every named default in the schema, including those of tables
the file does not change. Some holders go only after the column change:
another constraint of the same table, or a constraint of a table that the file
drops. For those, give the `CHECK` a name that no constraint in the schema
holds, in the same change, or drop the holder in a change of its own first.

Other holders keep the name past the change. One is a key or a default that
the file declares without a name, because the plan keeps the name the
database gave it. Another is a key that the file drops and adds back under
the same name. A primary key of the same table that the file renames keeps
its name until the end of the plan, because the plan renames keys after the
`CHECK`s come back. For those, give the `CHECK` another name in the same change,
or give the holder another name in a change of its own first. Giving the
`CHECK` the name that the holder has does not help.

A name longer than the 128 characters SQL Server allows is refused too, and so
is a `CHECK` that no declaration pairs with. A constraint of a table excluded
with `--exclude` holds its name past the plan, so the `CHECK` passes over it,
as `t_n_check1`.

One the database holds disabled comes back disabled as `t_n_check` too, and a
plan that enables or disables it names `t_n_check`. A schema file can disable
a `CHECK` only by name, so a declaration that keeps it disabled names it
`t_n_check`, and the plan adds it under that name rather than renaming the one
the column change dropped. The rollback drops `t_n_check` and adds the `CHECK`
back without a name, so the server names it again, and disables it through a
lookup of the server-named `CHECK` of that definition, as
[a rollback restores one](#checks-and-foreign-keys-the-server-does-not-check).
The database then holds the `CHECK` as it did before the migration: named by
the server, disabled and not trusted. A second up of the same migration
succeeds, because its drop finds the `CHECK` by its definition.

An index, a primary key, a unique constraint or a computed column over the
column can block a change of its type or collation. When the schema removes or
renames a blocking unique constraint, the plan drops it before changing the
column and adds any replacement afterward. The rollback uses the same order
for the inverse change. A blocking constraint the schema keeps is reported
before any statement runs. An index or a key takes a longer `varchar`,
`nvarchar` or `varbinary` that stays short of `(max)`. The planner also allows
the rollback of a length increase. SQL Server can refuse that shorter length
with error 5074 while the index stands. A computed column takes no change.

A change of nullability is refused the same way where the server refuses it:
`NULL` to `NOT NULL` under an index or a unique constraint, `NOT NULL` to
`NULL` under a primary key the file keeps, and either under a computed column.
A primary key that the file drops goes first, and its column takes `NULL` after
it. A column that gains a primary key takes `NOT NULL` before the key is added,
because SQL Server refuses a key over a nullable column with error 8111. The
rollback of each runs the same steps the other way. `NOT NULL` to
`NULL` under an index is planned, but its rollback is `NULL` to `NOT NULL`, so
`migrations generate` refuses it. A `CHECK`, a default and a foreign key take a
change of nullability in place.

Statistics made with `CREATE STATISTICS` block what an index blocks for a column
they are built on: a change of type other than a longer length, a change of
collation, and `NULL` to `NOT NULL`. A column the `WHERE` of filtered statistics
reads, and a column a view or function created `WITH SCHEMABINDING` reads, block
every change of type, collation or nullability, a longer length too. The plan
drops a schema-bound view the desired schema removes before changing the column.
If the desired schema also removes views that read it, the plan drops those
readers first. The rollback restores the old column definition before creating
the views. Ptah still refuses a change blocked by statistics or a binding that
the plan cannot remove. This includes a kept view, a function, and a binding
hidden by `WITH ENCRYPTION`. Statistics the server creates for an index or on
its own do not block a change.

A temporal column's precision is compared. `datetime2`, `datetimeoffset` and `time`
hold seven fractional-second digits where a column declares none, so `datetime2` and
`datetime2(7)` are one type and `datetime2(3)` is another. A plan that lowers a
precision, or moves a column to `datetime`, `smalldatetime` or `date`, is rated
destructive, since the server rounds the digits away without a word. See
[how a column change is rated](../../direct/plan-and-approve/#how-a-column-change-is-rated).

A column's size is compared by what it holds. `(max)` has no limit, so `nvarchar(max)`
declared `nvarchar(50)` plans an `ALTER COLUMN` rated destructive, and the server
answers `2628` and keeps the column if a value is too long. `varchar`, `nvarchar`,
`char`, `nchar`, `binary` and `varbinary` hold one where a native column declares no length,
`decimal` and `numeric` are `decimal(18,0)`, and `float` is `float(53)`. So each of those
plans nothing against the size it stands for, and `decimal(10,2)` declared `decimal`
rounds `1.50` to `2`.

Lower capacities are rated destructive on the same terms: `varbinary(max)` declared
`varbinary(50)`, `image` or `ntext` under a length, `money` declared `smallmoney`, and
`float` declared `real`, where the server keeps seven digits of `1.23456789012` without a
word.

A column declared with a portable name is compared with the type that name writes.
`timestamp` is `datetime2`, `timestamptz` is `datetimeoffset`, `boolean` is `bit`, `text`
and `citext` are `nvarchar(max)`, `bytea` and `blob` are `varbinary(max)`, `char` is
`nchar`, and a bare `varchar` is `nvarchar(max)` regardless of case. A `varchar(n)`
declaration writes `nvarchar(n)`. A declared timestamp precision is preserved:
`timestamp(3)` writes `datetime2(3)`, while `timestamptz(3)` and
`timestamp(3) with time zone` write `datetimeoffset(3)`. Each plans nothing
against the type it writes.

A native `sql("VARCHAR(50)")` declaration differs from an `NVARCHAR(50)` column.
An `NVARCHAR(50)` declaration differs from a `VARCHAR(50)` column. The portable
`VARCHAR(50)` declaration still writes `NVARCHAR(50)`.

A word the server also takes as a type of its own matches the column it builds from that word too:
`text` over `text`, `char(5)` over `char(5)`, and `varchar(50)` over `varchar(50)`. Any
other column plans a change: `varchar(max)` declared `text`, `tinyint` declared `boolean`,
and `datetime2(3)` declared `timestamp`, which writes `datetime2`. A `rowversion`,
which the server builds from the word `timestamp` and the catalog names
`timestamp`, does not match a declared `timestamp` either: it holds no time. The
change is refused before any statement, since the server refuses any change of
the type of a `rowversion` column, as described below.
An integer-to-`bit` change is rated destructive because values outside
`0` and `1` collapse, and while a row holds such a value, `ptah schema plan` and
`ptah schema apply` refuse it; see
[A change that rounds stored values](../../direct/plan-and-approve/#a-change-that-rounds-stored-values). The `datetime2(3)` change gains precision and is rated
as a warning.

### Type names in a SQL schema file

`MAX` in `nvarchar(max)`, `varchar(max)` or `varbinary(max)` is a size
even if the table also declares a column named `max`.

The two binaries read the type names of a SQL schema file differently, because
each reads the file its users write. Native `ptah` reads them as the portable
names above, so one file serves every engine: `varchar(50)` is `nvarchar(50)` and
`timestamp` is `datetime2`. `ptah-compat` reads a SQL schema file as SQL Server
reads it, as the Atlas CLI does: `varchar`, `char` and `text` are the server's
code-page types, and `timestamp` is a `rowversion`. A Go, YAML or HCL schema is
read the same way by both. The SQL output of a schema program is read as a SQL
schema file is: in SQL Server's own types for an `atlas.hcl` `data "external_schema"`
program and for `ptah-compat schema test`, and in portable names for `--schema-cmd`
and `ptah schema test`. `ptah-compat schema validate` reads a SQL schema file in
SQL Server's own types, and `ptah schema validate` in portable names.

A file read by `ptah-compat` that names a type SQL Server does not have is refused
before any work, with the line and column and the type to declare instead:
`boolean` is `bit`, `bytea` is `varbinary(max)`, `citext` is `nvarchar(max)`,
`timestamptz` is `datetimeoffset`, and `serial` is `int IDENTITY(1,1)`. The server
would refuse the statement with `Cannot find data type`.

A change from `nvarchar` to `varchar` keeps the characters supported by the
destination collation's code page. The destination is the declared collation
or the database default when the declaration omits `COLLATE`.
`ptah-compat schema apply` refuses the change while a row holds a character
the destination cannot store, unless
`PTAH_ALLOW_VALUE_ROUNDING=1` is set; see
[A change that rounds stored values](../../direct/plan-and-approve/#a-change-that-rounds-stored-values).

A character or binary type declared with no length is one character or byte long
in a column. A change of a longer column to such a type is refused by name, because
the server's `ALTER COLUMN` fails with `2628` as soon as a value is longer; declare
the length the column should hold, or `varchar(1)` to shorten it on purpose.
The change is refused too where the server cuts each value with no error: under a
bare `char` or `varchar` a number of up to four bytes is stored as `*`, and a date
or time keeps its first character; under a bare `nchar` or `nvarchar` a date, a time
or a binary value is cut; under a bare `binary` or `varbinary` a number keeps one
byte.

A date or time changed to a character type with a stated length is refused
when the type is shorter than the text the server writes for the value, such as
`varchar(4)` over a `date`, which needs 10 characters. A `datetime` or
`smalldatetime` is written with the month name of the session's language: 19
characters in English, `janv  1 2020 12:34PM` in French, and 25 in Bulgarian,
whose month names are Cyrillic.

Under `nchar(n)` or `nvarchar(n)` the length
counts characters, so 25 holds the text in any language and a shorter length is
refused. Under `char(n)` or `varchar(n)` the length counts bytes in the code page
of the destination collation. The Bulgarian text takes 34 bytes under a
UTF-8 collation, and a code page without Cyrillic letters stores each one as `?`
at any length. So the plan reads the rows in the session that runs it, and a row
whose text the type would not hold refuses the change, naming `nchar(25)` and
`nvarchar(25)` as the types that hold the text in any language. The server makes
each of these changes with no error.

An `int`, `smallint` or `tinyint` changed to a `char(n)` or `varchar(n)` shorter
than its longest value, 11, 6 or 3 characters, is refused, because the server
stores `*` for a value that does not fit; the refusal names the national type of
the same length, such as `nchar(5)` for `char(5)`, under which the server refuses
such a value. An integer changed to a `binary(n)` or `varbinary(n)` shorter than
its storage size, 1, 2, 4 or 8 bytes for `tinyint`, `smallint`, `int` and
`bigint`, is refused too: the server keeps the low bytes of each value with no
error, so an `int` holding 70000 under `binary(2)` reads `0x1170`.

Changes the server refuses after the plan has started are refused before any
statement, and each refusal names its remedy, with the statements where it is a
migration written by hand:

- a change of a column to a `rowversion` (`Msg 4927`): drop the column and add a
  `rowversion` column in its place, which the server fills with new values;
- a change of the type of a `rowversion` column (`Msg 4928`): for `bigint`,
  `binary(8)`, a `varbinary` of 8 bytes or more and `image`, which keep the 8
  bytes of each value, add a column of the new type, copy the values, drop the
  `rowversion` column and rename the new one. Any other type keeps no rowversion
  whole: a copy into `datetime2` fails with `Msg 206`, and one into `int` or
  `binary(4)` keeps 4 of the 8 bytes with no error, so the refusal prints no copy,
  names `bigint` and `binary(8)`, and replaces the column. A replacement declared
  `NULL` holds `NULL` in every row. One declared `NOT NULL` is added with its
  default, which the server gives every row; with no default, nothing fills the
  rows, so the refusal prints no statement and asks for a default or `NULL`;
- a change of the nullability of a `rowversion` column (`Msg 4927`): drop the
  column and add it again;
- a change between `text`, `ntext` and `image` (`Msg 4927`): declare
  `nvarchar(max)` before `text` for an `ntext` column, `varchar(max)` before
  `ntext` or `image` for a `text` column, and `varbinary(max)` and then
  `varchar(max)` or `nvarchar(max)` for an `image` column, each in a change of its
  own. Each such change keeps every byte, `NULL` and an empty value included;
- a change of an `ntext` column to `image` (`Msg 4927`), and of a national
  character, number, time, `bit`, `xml` or `sql_variant` column to `image`
  (`Msg 206`): the server converts the values to bytes only through `CONVERT`,
  so the remedy is a migration written by hand that reads the text in
  `nvarchar(max)`, which keeps a character the database's code page lacks.

The statements a remedy prints for a migration written by hand go in batches of
their own, separated by `GO`: a batch that adds a column cannot name it, and the
server answers `Msg 207`. A remedy that adds, copies, drops and renames puts the
new column last in the table, and the server refuses to drop a column a default,
a constraint or an index uses, so drop those first and declare them again on the
new column in the same migration.

Three types have a second name, and each is compared by the name the catalog
reports: `rowversion` is `timestamp`, `sysname` is `nvarchar(128)`, and `dec` is
`decimal`. So are the SQL-standard spellings of the character and binary types:
`char varying(n)` and `character varying(n)` are `varchar(n)`, `national character
varying(n)`, `national char varying(n)` and `nchar varying(n)` are `nvarchar(n)`,
`national character(n)` and `national char(n)` are `nchar(n)`, `national text` is
`ntext`, and `binary varying(n)` is `varbinary(n)`. A `rowversion` or `sysname` column is `NOT NULL` unless it says `NULL`,
as the server builds it, and Ptah writes `NULL` on a nullable one.

`ptah migrations lint` reports `ALTER COLUMN c datetime2(0) NULL` as `data-dependent/alter-column-type`, with or
without brackets around the names, since SQL Server names the new type with no word
before it. That clause has to name a type to change a nullability too, so under
`--dev-url` a clause that names the type the column holds is not reported, and `data-dependent/set-not-null`
speaks for the `NOT NULL`. Without a dev database every such clause is reported.

A read keeps the dimensions of `vector(n)` and the spelling and schema of
an alias type such as `app.PhoneNumber`.

## Alias and table types

Declare a scalar alias with `CREATE TYPE dbo.email FROM nvarchar(320) NULL`.
For a table-valued parameter, use
`CREATE TYPE dbo.id_list AS TABLE (id int NOT NULL PRIMARY KEY)`.
Ptah creates types before tables and routines. SQL Server has no
`ALTER TYPE` for these definitions. Ptah drops a changed type and
creates its replacement. A table column that still uses it stops the plan.
A file without type declarations leaves these types alone. A file that
declares types manages the set within the selected schemas.
To remove the last type, write a migration such as `DROP TYPE dbo.email`
after removing its dependencies.

In HCL, use `type_alias` and `type_table`. A column can refer to an alias
with `type = type_alias.email`. Write `null = true` for a nullable alias.

```hcl
schema "dbo" {}

type_alias "email" {
  schema = schema.dbo
  type   = nvarchar(320)
  null   = true
}

type_table "id_list" {
  schema = schema.dbo
  column "id" {
    type = int
    null = false
  }
  primary_key { columns = [column.id] }
}
```

A table type can declare columns and an unnamed primary key. A read
reports CLR types and table types with unsupported column properties,
constraints or additional indexes by name.

## Sequences

The read keeps the precision of a `decimal(p,0)` or `numeric(p,0)` sequence.
If the bounds exceed the signed 64-bit range, Ptah reports the sequence and
leaves it alone. The read continues with the other objects.

A SQL schema file takes `NO CACHE` as two words. Brackets preserve a dot
in a name, so `[a.b].[s1]` names sequence `s1` in schema `a.b`.

SQL Server spells a new start `ALTER SEQUENCE ... RESTART WITH n`. Unlike
`START WITH` on PostgreSQL, which changes only where a later restart begins,
that statement makes `n` the next value. `sys.sequences.start_value` follows
every restart as well, so after an operator runs `RESTART WITH 5000`, the start
the schema declares and the one the server reports differ.

Ptah compares the declared start with the counter, `current_value`:

- A start the counter has reached plans nothing. The sequence would issue values
  a second time that rows already hold. To move a sequence back, run
  `ALTER SEQUENCE ... RESTART WITH` by hand.
- A start the counter has not reached is planned. The statement asks the server
  where the counter is when it runs, and leaves a counter that has reached the
  start in place, since a migration made on one database runs on others. The plan
  says beside the statement that the counter moves.
- To reverse the direction, declare a new `START WITH` in an unused range.
  Ptah refuses a reversal if the start is unchanged or omitted. A reversal
  restarts the counter at the new value, so check that it will not issue
  values that rows already hold.

A sequence declared `int`, `int4` or `integer` equals one of type `int`. Another
type is refused with the reason, because `ALTER SEQUENCE` takes no `AS` clause. A
sequence of a `decimal` type that counts past the 64-bit range is named in a
warning and left out.

`OWNED BY` has no T-SQL form. `schema render` writes a comment and a warning for
it, and `ptah schema validate --no-skipped` reports it, as it reports a
`GRANT USAGE`, which T-SQL has no permission for.
`OWNED BY NONE` declares no owner, so nothing is reported for it.

## Temporal tables

Declare the row boundaries and their period together. For example,

```sql
CREATE TABLE dbo.price (
  id int NOT NULL PRIMARY KEY,
  valid_from datetime2 GENERATED ALWAYS AS ROW START HIDDEN NOT NULL,
  valid_to datetime2 GENERATED ALWAYS AS ROW END NOT NULL,
  PERIOD FOR SYSTEM_TIME (valid_from, valid_to)
) WITH (SYSTEM_VERSIONING = ON (
  HISTORY_TABLE = dbo.price_history,
  HISTORY_RETENTION_PERIOD = 3 MONTHS
));
```

A read keeps the history name and retention on the main table. Leave out
`HISTORY_TABLE` to let SQL Server choose a name. The comparison accepts
the server's choice. Changing the period or versioning requires an explicit
migration. Ptah refuses an implicit drop of a system-versioned table.
A migration or checkpoint that needs an automatic rollback cannot add
a system-versioned table. The server refuses to drop the main table while
versioning is on. The history table may have existed before the migration.
Write the rollback explicitly and decide which history to retain.

Go annotations cannot describe a period, a memory-optimized or graph table,
a user-defined type, a database user or a full-text catalog or index.
`ptah introspect` names the unsupported object. Use `ptah db read` for SQL.

In HCL, mark the columns with `generated_always { as = ROW_START }` and
`generated_always { as = ROW_END }`. The block also accepts `hidden = true`.
Set `type = SYSTEM_TIME`, `start = column.valid_from` and
`end = column.valid_to` in a `period "system_time"` block. Use
`system_versioned = true` or a `system_versioned` block with
`history_table`, `retention` and `retention_unit` (`DAY`, `WEEK`,
`MONTH` or `YEAR`).

If catalog permissions hide the period or its partner, Ptah names the
incomplete pair. To work with the rest of the database, exclude both tables.

```bash
ptah schema apply --db-url "$DATABASE_URL" --schema-file schema.sql \
  --exclude price --exclude price_history
```

The refusal names the way out of the command that refuses:

| Command | How to leave an object out |
| --- | --- |
| `schema apply`, `diff`, `drift`, `inspect` and `plan`, `migrations generate`, `plan` and `checkpoint`, `db read`, `introspect` | `--exclude` |
| `migrations down --plan`, `schema serve`, `ptah-compat migrate diff` | the `exclude` list of the project file |
| `schema test --source-db-url` | test a file that `ptah schema inspect --exclude` wrote |
| `ptah-compat migrate checkpoint` | none |

The commands that write no SQL from the read go on without it:
`ptah schema stats`, `ptah schema lineage`, `ptah schema security`,
`ptah migrations up`, `ptah migrations lint` and
`ptah migrations baseline`. The last one names the table in a warning. `ptah migrations down --plan` goes on too, and refuses a plan that would
drop, create or change the table. `ptah-compat schema clean` turns versioning off
before it drops the tables.

## Memory-optimized and graph tables

Use `WITH (MEMORY_OPTIMIZED = ON)` or `memory_optimized = true`.
The database needs a memory-optimized filegroup. Use a nonclustered
primary key. A change to this storage option requires a rebuild and
stops the plan.

Use `AS NODE` or `AS EDGE` at the end of a table statement. In HCL set
`graph = NODE` or `graph = EDGE`. Reads leave out the graph columns
SQL Server generates. Graph tables cannot also declare a system period
or memory-optimized storage.

## Computed columns

A generated column is a SQL Server computed column, and SQL Server either
stores it or computes it when it is read. A column declared `STORED`, written
`stored`, or declared with no kind is stored, as `AS (expr) PERSISTED`. A
column declared `VIRTUAL`, or `stored="false"`, is computed on read, as
`AS (expr)`. `ptah db read` and `ptah introspect` describe each column with
the kind it has, and `ptah-compat schema inspect` writes it as the `type` of
the `as` block, `PERSISTED` or `VIRTUAL`. A SQL schema file reads `AS (expr)`
as computed on read and `AS (expr) PERSISTED` as stored.

SQL Server stores the expression rewritten: `amount + 1` is stored as
`([amount]+(1))`. A comparison against a connected database creates the
declared column in a temporary table, reads back how the server stores it,
and compares the two stored forms. SQL Server derives the type and
nullability from the expression.

SQL Server allows `UNIQUE` on both stored and virtual computed columns.
A primary key, a `CHECK` or a foreign key on a computed column requires
`PERSISTED`. Ptah names the column and refuses the constraint if you declare
it on a virtual column. For a non-nullable stored primary key, Ptah writes
`NOT NULL`.

The temporary table is created inside a transaction that is rolled back, and a
CHECK is asked the same way. T-SQL needs no semicolon between two statements,
so an expression that closed the parentheses around it could end the
transaction, and what it ran after a `COMMIT` would stay. An expression is
therefore not asked when it leaves a string, a quoted name or a comment open,
closes a parenthesis it does not open, leaves one open, or holds a semicolon
outside a string. A block comment holds the block comments inside it, as SQL
Server reads it. Such an expression is compared as written, and the run prints
a warning that names the column or the constraint and the reason. After each
probe Ptah reads `CURRENT_TRANSACTION_ID()` and `@@TRANCOUNT`, and a command
whose probe ended the transaction stops with an error.

SQL Server stores only a deterministic expression. A stored column that reads
`GETDATE()` is refused when the migration runs, with `Computed column 'seen'
in table 'events' cannot be persisted because the column is non-deterministic.
(4936)`, and the migration leaves no table behind. Declare such a column
`VIRTUAL`.

## Routines

A routine header accepts `EXEC AS` and `EXECUTE AS`. A quoted name,
a comment or a string that contains `AS` does not start the body.

A function or a procedure is written `CREATE OR ALTER`. Its header's `WITH`
list states how it runs, and `sys.sql_modules` reports each option back:

| Header | `sys.sql_modules` | Ptah |
| --- | --- | --- |
| none, or `EXECUTE AS CALLER` | `execute_as_principal_id` `NULL` | security `INVOKER` |
| `EXECUTE AS OWNER` | `execute_as_principal_id` -2 | security `DEFINER` |
| `EXECUTE AS 'auditor'` | `execute_as_principal_id` the user's id | security `DEFINER`, principal `auditor` |
| `SCHEMABINDING` | `is_schema_bound` 1 | kept |
| `RETURNS NULL ON NULL INPUT` | `null_on_null_input` 1 | kept |
| `RECOMPILE` | `is_recompiled` 1 | kept |

Parameter declarations accept the optional `AS`: `@amount AS DECIMAL(10, 2)`
and `@amount DECIMAL(10,2)` compare as the same parameter. Another name of the
same type compares as that type, such as `INTEGER` for `int`, `datetime2(7)` for
`datetime2` and `OUT` for `OUTPUT`, and a type written without its schema as the
one of that name the database holds. A statement keeps the text of the
declaration. Parameter names, order, type dimensions, defaults, `OUTPUT` and
`READONLY` remain significant, and so does the result of a multi-statement
table-valued function, `RETURNS @rows TABLE (...)`.

A parameter's default, such as `@days int = 7`, is read from the text of the
routine, because `sys.parameters` does not hold it. Two defaults are the same
when their text is, so `'x'` and `N'x'` differ.

When a plan replaces a routine that holds a default, `OUTPUT`, `READONLY`, a
type size or a result table the declaration leaves out, the command writes a
warning with the routine and the parameter. A description written by an earlier
version of Ptah can lack any of them. Inspect the database again before you
apply such a file, or the plan removes them.

The options Ptah keeps are read from a SQL schema file and from a connected
database, compared, and planned. A routine whose options change is replaced
with the declared `WITH` list, and the rollback writes the options it held. A
SQL schema file states every option a routine has, so a routine declared there
without `SCHEMABINDING` loses it. A Go annotation and an Atlas HCL block have
no way to state these options, so a routine declared there keeps the ones it
has. A plan that would replace such a routine is refused, because the
replacement would drop them.

`EXECUTE AS SELF` is refused when a SQL schema file is read. It means the
account that runs the `CREATE`, which can differ each time the schema is
applied. Write `EXECUTE AS 'name'` with that user instead.

Every other option is refused by name, because Ptah cannot write it and compare
it back: `ENCRYPTION`, `NATIVE_COMPILATION`, `INLINE` and `FOR REPLICATION`
among them. A SQL schema file that writes one is refused when it is read, and
so is a database holding a routine created with `ENCRYPTION`,
`NATIVE_COMPILATION` or an explicit `INLINE` setting, `INLINE = OFF` included;
the refusal names the routine. A routine the connection lacks `VIEW DEFINITION`
on is refused by name too, with the permission to grant. `CALLED ON NULL INPUT`, the default, is accepted.

T-SQL has no volatility clause. SQL Server judges a function deterministic
from its body and `SCHEMABINDING`, and no declaration states that verdict, so
the reader reports every routine `VOLATILE`.

A routine replaced for a new body is dropped first, and the plan grants back
what each grantee held on it and denies again what was denied. Measured on SQL
Server 2025.

A generated rollback of a routine removal restores every grant and `DENY`
the database read held on the routine. This includes unmanaged users and
roles, and preserves `WITH GRANT OPTION` on a grant. A privilege granted only
on another database where the migration later runs is outside the captured
snapshot.

The down file `ptah migrations generate` writes for a changed routine creates
it again with the body and the options the database it was planned against
held. Plans create a routine after the tables and views the same plan creates
that its body reads, so a `SCHEMABINDING` body resolves against the restored
objects. A table's `DEFAULT`, `CHECK` or computed column
that calls the routine follows it. This order applies to both up and down
migrations. A cycle that requires each new object to exist before the other
is refused before the plan returns SQL.

## Scripts and batches

A SQL Server script runs in batches, and `GO` on a line of its own ends one.
The body of a trigger, a procedure or a function runs to the end of its batch,
and `CREATE TRIGGER`, `PROCEDURE`, `FUNCTION` and `VIEW` must each open a
batch. Ptah runs a statement as a batch of its own unless a `DECLARE` keeps
it in its piece (see below), and every SQL Server script it writes ends each
statement with a `GO`: `ptah db read`,
`ptah schema inspect --format sql`, `ptah schema render`, `ptah migrations
generate`, the plan that `schema plan` and `schema apply` print and open for
`--edit`, and the `sql` helper of `ptah-compat migrate diff` and
`ptah-compat schema inspect`. Such a script runs the same way in `sqlcmd` and
in `ptah migrations up`, and reads back as a schema file.

```sql
CREATE TABLE [t] (
  [id] INT PRIMARY KEY
);
GO

CREATE TRIGGER [trg] ON [t] AFTER INSERT AS SET NOCOUNT ON;
GO
```

Without the `GO` after it, the trigger above would take every statement after
it into its body. A migration file of a layout another tool reads, such as
goose or golang-migrate, takes no `GO`, because such a tool may send the line
to the server as written.

A schema file may select its database with `USE` before its first object, in
the batch shape `sqlcmd` reads: `USE [app]` ends at the name, so the batch
after a `GO` is a statement of its own. The database the URL names receives
the objects. A `USE` after an object that names another database is refused,
because the objects after it belong to a database the schema does not hold:

```text
error: error parsing schema file: read SQL schema file schema.sql:5:1: unsupported feature: USE [other] moves the objects after it into database "other", which the schema of one database does not hold; write the objects of each database in a file of its own
```

Ptah reads `GO` wherever it reads a SQL Server script: the migrator, the
schema-file parser and `ptah migrations lint` each end a statement at a `GO`
line. An optional repeat count and a comment may follow it on the line. The
`GO` line belongs to no statement, so a `-- ptah:nolint` directive goes after
it, directly above the statement it suppresses. A schema file needs no
semicolon before the line; see
[Where a SQL Server statement ends](../../schema/sql/#where-a-sql-server-statement-ends).

Inside a batch, the migrator cuts a script at the semicolon after a statement,
and never inside a statement, which it finds where SQL Server does. A
`BEGIN ... END` block, a `TRY` block with its `CATCH` block, and an `IF`,
`ELSE` or `WHILE` with the statement or block it runs are each one statement,
semicolons inside included. A `MERGE` keeps its semicolon, which the server
requires (`Msg 10713`); every other statement is sent without the one that ends
it. Where Ptah cannot find the statement boundaries of a batch, it cuts the
batch at each semicolon outside a routine body.

A procedure, function, trigger or view, and `CREATE SCHEMA`, must open its
batch (`Msg 111`), so each starts a piece of its own, which ends here:

- a procedure, function or trigger whose body opens with `BEGIN ... END` or
  `BEGIN TRY`, at the first semicolon after the `END` that closes the block;
- a procedure or trigger whose body is one such block with no semicolon after
  it, at the `END`, where the next statement declares an object and no `GO`
  line follows;
- any other procedure, function or trigger at the end of the batch, whatever
  blocks its body holds, or before a statement that must open its batch;
- a view, and the elements of `CREATE SCHEMA`, at the first semicolon after
  them.

A delimiter the file declares ends a piece as a `GO` line does.

An `ALTER` of a procedure, function or trigger states a whole body, so its
piece ends where the `CREATE`'s does.

What follows runs as a batch of its own. `sqlcmd` sends it in the same batch,
where the server refuses it (`Msg 156`) or stores it in the body.

A file may leave untold where a procedure or a trigger ends. In this one the
body is more than one block, and the `CREATE TABLE` after it is part of the
body to SQL Server:

```sql
CREATE PROCEDURE p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;
CREATE TABLE after_it (a int);
```

Ptah refuses such a file before any statement of the run. Sent as written, it
would create the procedure, and the table would be missing:

```text illustration
error: error running migrations: migration 1 cannot run up on sqlserver: 0000000001_init.up.sql: line 2, column 1: cannot tell where the routine body ends: CREATE can be part of the body or stand after it, and no GO line follows. SQL Server reads it as part of the body; write GO where the body ends
```

One `GO` line states either meaning. Before the `CREATE TABLE`, it makes the
table a statement of its own. After it, the `CREATE TABLE` is part of the body.

The refusal covers the declarations that a schema file reads, listed under
[Triggers](#triggers), in any statement after the first one of the body, also
inside a block such as `IF OBJECT_ID('t') IS NULL BEGIN CREATE TABLE ... END`.
These stay part of the body:

- a declaration in the first statement of the body, which is the whole block of
  a body that is one block, and an `IF` with its `ELSE`;
- a declaration of a temporary table;
- dynamic SQL such as `EXEC ('CREATE TABLE ...')`.

Any other statement that follows such a body, such as an `INSERT` or an `EXEC`,
becomes part of it too, and Ptah does not refuse the file: a body may hold any
number of them. The routine then runs the statement each time it is called, and
the migration or the seed file does not run it. Write `GO` after each routine.

The rule holds wherever Ptah runs a script: `ptah migrations up` and `down` in
every transaction mode, repeatable migrations, `ptah-compat migrate apply`, the
replay on a dev database, and SQL edited with `--edit`. `ptah seed` checks each
file before its first statement, so the seed files before it stay applied.
`ptah migrations lint` and `ptah sql lint` report the file as
`correctness/syntax-error`.

Each piece runs as a batch of its own, and a variable lives only in its batch.
Statements written with no semicolon between them run as one batch, as they do
in `sqlcmd`. A `DECLARE` keeps the statements after it in its piece, semicolons
included, through the last one that reads a variable, table variable or cursor
it declares. A statement in the piece that declares a name read further on
extends the piece to that reader. A cursor is read where a cursor is used:
`OPEN`, `FETCH`, `CLOSE`, `DEALLOCATE` and `CURRENT OF`. A `DECLARE` inside a
`BEGIN ... END` block, after an `IF` or in a `WHILE` counts too, since T-SQL
scopes a variable to its batch. So this migration inserts the declared value,
as `sqlcmd` does:

```sql
CREATE TABLE dbo.regions (code nvarchar(20));
DECLARE @region nvarchar(20) = N'emea';
INSERT INTO dbo.regions (code) VALUES (@region);
```

The `CREATE TABLE` is sent on its own and the `DECLARE` and the `INSERT`
together. A failure inside such a piece names the whole piece. The statements
after the last reader are sent one by one again. In one batch the server
compiles its statements together, so a statement that reads a column an
earlier `ALTER TABLE` of the same batch adds fails (`Msg 207`), and a second
`DECLARE` of the same name fails too (`Msg 134`).

When nothing outside them reads the variable, put a `DECLARE` and the
statements that read it in one `BEGIN ... END` block. The block is one piece,
and two blocks may declare the same name:

```sql
BEGIN
  DECLARE @region nvarchar(20) = N'emea';
  INSERT INTO dbo.regions (code) VALUES (@region);
END;
```

A `RETURN`, a `GOTO` and a label act on the piece they are in, not on the
batch the script writes (stokaro/ptah#7066). A `RETURN` ends its own piece,
and the statements after its semicolon still run. A `GOTO` whose label is in
another piece fails with `Msg 133`. A procedure, function or trigger body is
one piece, so a `RETURN` or a `GOTO` in it keeps its effect.

`ptah migrations lint` and `ptah sql lint` report both cases as
`side-effect/batch-control-flow`: a `RETURN` that skips nothing in its own
piece while more pieces follow in the batch, and a `GOTO` whose label is not in
its piece. Put the `RETURN` and the statements it guards in one `BEGIN ... END`
block, and a `GOTO` with its label. A `RETURN` followed by statements in its
block is read as guarding them and is not reported; the pieces after the block
still run. The server compiles the block as one batch, so a statement that
reads a column the block adds fails with `Msg 207`. Run such a statement
through `EXEC`:

```sql
BEGIN
  IF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;
  ALTER TABLE dbo.t ADD c int;
  EXEC(N'UPDATE dbo.t SET c = 0');
END;
```

`ptah-compat migrate lint` does not report the rule, since the community binary
has no such check.

The safety rating of `ptah schema plan` and `ptah schema apply` reads every
statement written in a piece. `CREATE TABLE dbo.a (id int) TRUNCATE TABLE
dbo.x` is rated by its `TRUNCATE`, an `IF` by the statements it runs, a
`MERGE` with a `DELETE` arm as destructive, and text whose statement
boundaries Ptah cannot find is rated destructive.

An `EXEC` of one string literal, `EXEC(N'...')` or `EXEC sp_executesql
N'...'`, is read as the statements the literal holds, so
`EXEC(N'DROP TABLE dbo.x')` is destructive. Text the server computes when it
runs is not read: an `EXEC` of a variable, of a concatenation or of a
procedure is rated by its own words, and `EXEC(@sql)` rates safe whatever
`@sql` holds. An `INSERT` that stores the rows of an `EXEC` is read the same
way: `INSERT INTO dbo.log (v) EXEC (N'DROP TABLE dbo.x; SELECT 1')` drops the
table before it stores the row, so it is destructive.

The same reading decides which statements control a transaction. Ptah refuses
a migration that commits or rolls back the transaction it manages, or opens one
of its own. A `COMMIT` inside a `BEGIN ... END` block, after an `IF` or in an
`EXEC` of a literal such as `EXEC(N'COMMIT')` is refused as a `COMMIT` on its
own is. Under `-- atlas:txmode none` the guarded form,
`IF @@TRANCOUNT > 0 ROLLBACK`, is refused too, as a bare `ROLLBACK` is. A
`COMMIT` in the body of a procedure or a trigger is stored, not run, and is not
refused, and neither is one in text Ptah does not read, such as `EXEC(@sql)`.
`ptah migrations lint` reports transaction control as
`transaction/explicit-transaction`.

`ptah migrations lint --dialect sqlserver` checks statements inside
`BEGIN ... END`, `IF ... ELSE`, `WHILE`, and `TRY`/`CATCH` blocks, and the
elements of `CREATE SCHEMA`. It also checks statements written without a
semicolon between them, and the statements an `EXEC` of one string literal
runs, also where an `INSERT` stores the rows of the `EXEC`. A nested `DROP TABLE` receives the same destructive finding as a
standalone drop, at the line where the `DROP` starts. An `EXEC` of a
variable, a concatenation or a procedure is reported as a statement the parser
could not read.

Lint checks each possible branch without evaluating its condition. A condition
the schema parser does not model retains its coverage finding. Lint follows the
pieces the migrator sends, as described above. A routine's stored body stays
whole within its piece. A `DROP` after `END;` is checked even without `GO`,
because the migrator sends it separately. Without the semicolon after `END`,
text that stays in the same routine piece remains stored body text.

Place a [suppression directive](../../versioned/lint/#suppress-a-single-statement-inline)
directly above the statement inside a block. A directive before an `IF` or
`WHILE` condition applies only to that condition, and one before `BEGIN` is
not inherited by the statements in the block.

Under `-- atlas:txmode none` the server commits each statement as it runs,
each statement of a block included. A migration that fails inside a statement
that runs several, such as a block, an `EXEC` of a procedure or two
statements with no semicolon between them, leaves the statements before the
failure committed. `ptah migrations up --allow-dirty` and `ptah-compat migrate
apply --allow-dirty` refuse to run that statement again, and
`ptah migrations status` names the repairs that end the row;
see [Repair a dirty revision state](../../versioned/maintain-history/#repair-a-dirty-revision-state).
They run it again after an error that comes before any of it ran: a syntax error,
a missing procedure, wrong arguments, or no permission on the procedure.

A resume replays the session state of the statements before the failed one. A
block of statements that write is durable, a `DECLARE`, a `SET` of a variable
and a `PRINT` leave nothing, and a block that sets a session option is refused.

## Column names of a view

`CREATE VIEW v (n, m) AS SELECT id, id + 1 FROM t` is read, from a schema file and
from a database alike, as the query `SELECT id AS n, id + 1 AS m FROM t`. An alias
the query gives in another T-SQL form, `total = a` or `SELECT f(a) 'total'`, is
replaced by the name of the list. A view whose names cannot go into its query,
such as one that selects `*`, is refused in a schema file. In a database it keeps
its query, and the run names it in a warning, since SQL written from the read
gives its columns other names.

## Views that read other views

SQL Server checks a view's query when the view is created, so Ptah creates each view
after the views it reads and refuses views that read one another in a ring;
[Views that read other views](../mysql/#views-that-read-other-views)
on the MySQL page says what counts as a read.

## Triggers

A SQL schema file declares a DML trigger with its table before its timing:

```text
CREATE [OR ALTER] TRIGGER [schema.]name ON table [WITH EXECUTE AS CALLER]
  {FOR | AFTER | INSTEAD OF} {INSERT | UPDATE | DELETE} [, ...]
  AS body
```

`FOR` and `AFTER` are one timing, which `sys.triggers` records as `AFTER`, so
either compares equal to the database. Each event is written once, and the
events are separated by commas. A trigger fires once per statement, as every
SQL Server DML trigger does. A schema in the trigger's name must be the schema
of its table, and an unqualified table is in `dbo`; SQL Server refuses any
other schema with `Msg 2103`. The table may be a view: an `INSTEAD OF` trigger
is how a view takes writes, and `ptah db read` describes one on a view as it
describes one on a table.

A plan writes the name of a trigger with the schema of its table:
`CREATE TRIGGER [app].[audit] ON [app].[orders]`, and `DROP TRIGGER
[app].[audit]`. The server looks a trigger name without a schema up in the
login's default schema, so `DROP TRIGGER [audit]` can drop the `dbo.audit` of
another table.

The body follows `AS` and runs to the end of its batch. In a migration file,
the migrator ends a body that opens with a block at the first semicolon after
the block's `END`, and refuses a file that leaves the end of a body untold, as
[Scripts and batches](#scripts-and-batches) says.

A schema file's body, of a trigger or a procedure, runs to a `GO` line or to
the end of the file, whatever blocks it holds: an `IF` or a `WHILE` with its
`BEGIN ... END`, `TRY` and `CATCH`, and the statements after them are all part
of it. A delimiter the file declares ends it as a `GO` line does. It ends
sooner only where the file states the next object:

- before a statement that must open its batch, a `CREATE` or `ALTER` of a
  procedure, function, trigger or view, or `CREATE SCHEMA`;
- at the `END` of a body that is one `BEGIN ... END` or `TRY`/`CATCH` block,
  where the statement right after it is a `CREATE`, `GRANT`, `DENY`, `REVOKE`,
  an `ALTER` of a table, schema, sequence, role, authorization or security
  policy, or an `sp_addextendedproperty` call, and no `GO` line follows.

So a file may write one object after another without `GO` where each body is
one block. A declaration in a later statement of any other body leaves the end
untold, and the file is refused:

```text
error: error parsing schema file: read SQL schema file schema.sql:8:1: cannot tell where the routine body ends: CREATE can be part of the body or stand after it, and no GO line follows. SQL Server reads it as part of the body; write GO where the body ends
```

Write `GO` after each routine to say where its body ends.

One shape is refused although SQL Server stores it: a body that opens with a
block, such as `BEGIN ... END;`, and goes on after a semicolon that follows the
block's `END`. `ptah schema apply` and `ptah migrations up` end such a body at
that semicolon, as [Scripts and batches](#scripts-and-batches) says, and would
run the rest on its own. Put the whole body inside one `BEGIN ... END` block.

Ptah refuses a trigger with an unsupported header clause in a schema file
or a database read. It also refuses a disabled trigger because it cannot
restore that state. Leave out the trigger with `--exclude t.tr` or its table
with `--exclude t`. Commands that only report on the database continue.
See [Temporal tables](#temporal-tables) for the list.

If the connection lacks `VIEW DEFINITION`, Ptah warns that it cannot read
the trigger body. It still checks the state and options the catalog shows.

Measured on SQL Server 2025:

| Clause | What SQL Server records | Ptah |
| --- | --- | --- |
| `WITH EXECUTE AS CALLER` | `execute_as_principal_id` `NULL`, as for no clause | read |
| another `WITH EXECUTE AS` | `execute_as_principal_id` -2 or a user's id | refused |
| `WITH ENCRYPTION` | no definition: `OBJECT_DEFINITION` is `NULL` | refused |
| `WITH NATIVE_COMPILATION` or `SCHEMABINDING` | a trigger on a memory-optimized table | refused |
| `NOT FOR REPLICATION` | `is_not_for_replication` 1 | refused |
| `ON DATABASE` or `ON ALL SERVER` | a DDL or logon trigger | refused |

What SQL Server itself refuses is refused as well: `IF NOT EXISTS`,
`OR REPLACE`, `BEFORE`, `UPDATE OF`, `TRUNCATE`, events joined by `OR`, an
event written twice, and `WITH APPEND`, which SQL Server 2025 answers with
`Msg 195`.

## Database users and role membership

Declare a database user with `CREATE USER [app] FOR LOGIN [service];` or
`CREATE USER [app] WITHOUT LOGIN;`. The login must exist on the server.
In HCL, omit `login_name` for a user without a login.

```hcl
role "readers" {}
user "app" {
  login_name = "service"
  member_of  = [role.readers]
}
```

Ptah reads SQL users without a login and users mapped to an existing SQL
login. A missing or hidden login produces a warning. Ptah does not create
server logins, change login mappings or manage contained passwords.

When comparing individual schemas on live databases, Ptah leaves out the
source connection's user unless a grant, membership or owner needs it.
Reading the database for inspection still lists that user.

A rehearsal leaves unrelated users, including the user that read the target,
out of the dev database. A user named in the plan or needed for a grant,
membership or object owner stays in scope. The dev database refuses
`CREATE USER`, so a rehearsal that would create that user stops before it
writes the baseline.

Declare the member and role, then write `ALTER ROLE readers ADD MEMBER app`.
In HCL, set `member_of = [role.readers]` on `app`. An explicit empty list
removes memberships in declared roles with `ALTER ROLE ... DROP MEMBER`.
SQL Server has no admin option on a membership. Ptah refuses that option.

## Granting and revoking every permission

`GRANT ALL ON t TO r` grants `DELETE`, `INSERT`, `REFERENCES`, `SELECT` and
`UPDATE` on a table, a view or a table-valued function, `EXECUTE` on a
procedure, and `EXECUTE` and `REFERENCES` on a scalar function. A role holding
the list for its object holds a declared `ALL`, and a role the schema creates
loses every other permission, `CONTROL` included.

`REVOKE ALL ON t FROM r` takes every permission the role holds on `t` and its
columns. SQL Server's own `REVOKE ALL` leaves `ALTER`, `CONTROL` and
`VIEW DEFINITION`, through which a member still reads and drops the table.
Ownership of `t` or its schema, a permission on the schema such as `CONTROL`,
and a role such as `db_datareader` still reach `t`.

Permissions of users, application roles and `public` on the schema's objects
are read, as a role's are. Measured on SQL Server 2025:

- `ptah db read` and `ptah schema inspect --format sql` write their grants and
  their `DENY`s, but do not create the user or the application role. See
  [Denying a permission](#denying-a-permission).
- `ptah schema security` reports them: a grant to `public` raises the warning
  `PRV03`, so `--fail-on any` can fail on a database it passed. A grant on a
  procedure, a function, a sequence or a synonym raises no `PRV01`, since
  row-level security is a property of a table.
- `ptah schema diff` between two databases reads `--to` as complete, so it
  revokes a grant of a user or of `public` that `--to` lacks, and takes away a
  `DENY` that `--to` lacks.

## Permissions on a schema

`GRANT SELECT, VIEW DEFINITION ON SCHEMA::dbo TO reader` names the schema
after its class and `::`, and a SQL schema file reads it the same way. A
permission named in more than one word, such as `VIEW DEFINITION`,
`TAKE OWNERSHIP` or `VIEW CHANGE TRACKING`, is read as one permission, on a
schema and on an object alike. So what `ptah db read` writes for them reads
back, and a plan against the database it came from is empty. Measured on SQL
Server 2025.

SQL Server has no `ALL` permission on a schema: a `GRANT`, a `REVOKE` or a
`DENY` of `ALL` on `SCHEMA::` fails with Msg 4623. Ptah refuses such a
declaration before anything runs, so an apply stops with no statement sent,
and the schema lists the permissions it means, such as `SELECT`, `INSERT`,
`UPDATE`, `DELETE`, `EXECUTE` or `VIEW DEFINITION`. `ALL` on a table, a view
or a routine stays as written.

## Denying a permission

`DENY SELECT ON dbo.t TO reader` withholds a permission from the grantee and
every member of it, whatever grant on the schema or membership gives it. A SQL
schema file declares one on an object, on columns (`DENY SELECT (secret) ON
dbo.t TO reader`) or on a schema (`DENY DELETE ON SCHEMA::app TO reader`). The
reader reads each row of `sys.database_permissions` with state `D`, so
`ptah db read` writes it, and its output applied to another database denies
what the source denies.

The server keeps one row for a permission of one grantee on one securable, and
a statement on a whole object reaches the rows of the permission on its
columns. A schema file, and a schema directory read file by file, follow the
same order, measured on SQL Server 2025:

- a `DENY` takes the place of a `GRANT` before it, and a `GRANT` or a `REVOKE`
  after it takes the `DENY`;
- a `DENY` on a table takes the column grants and column denies of the
  permission, and a `GRANT` or a `REVOKE` on a table takes its column denies;
- a column grant after a `DENY` on its table keeps both rows, and a member
  reads that column;
- a column `DENY` after a grant on its table keeps both rows, and a member
  reads every other column;
- a column `DENY` under a `DENY` on its table adds nothing.

So a schema that keeps a column grant under a `DENY` on its table writes the
`GRANT` after the `DENY`, and one that denies a column under a grant on its
table writes the `DENY` after the `GRANT`. A plan runs a `DENY` on an object
before the grants it adds and a `DENY` on a column after them. After a `DENY`
on a table it grants again each column grant the schema declares, and nothing
else: a grant the database holds and the schema does not declare stays
taken. Where a plan grants or revokes a permission on a whole table, it
denies again each column `DENY` of that permission that the database holds
and the plan keeps. A revoke of the grant option alone leaves the column
`DENY` in place.

A `DENY` of a permission the grantee holds `WITH GRANT OPTION`, on the object
or on a column a `DENY` on the object reaches, carries `CASCADE`, because the
server answers `Msg 4611` without it. A column `DENY` carries it too where the
plan grants the option before it, on that column or on the whole object.
`CASCADE` also takes the permission from
every principal the grantee granted it to on the whole object or on the denied
column, and leaves a grant on another column. So a plan where the schema keeps
a grant `CASCADE` takes is refused:

```text
sqlserver: cannot deny SELECT on dbo.t to "r": "r" holds it WITH GRANT OPTION, so SQL Server denies it with CASCADE, which also takes the SELECT that "r" granted to "r_v" (name), and the schema does not revoke those grants; revoke them first, or declare their REVOKE in the schema
```

A schema file is refused where it writes `DENY ... CASCADE`, `DENY ... AS`,
`DENY ALL`, or a permission it also grants or revokes to the same grantee.
Every other target refuses a `DENY` by name.

`PUBLIC` without brackets, in any case, and `[public]` name the fixed role
`public`, the principal with `principal_id` 0. The read names that principal
`PUBLIC` too, and a plan writes it as `[public]`. Measured on SQL Server 2025,
a case-sensitive database refuses `[PUBLIC]` with `Msg 15151` unless a role of
that name exists, and it accepts a role named `[Public]` beside `public`, which
stays a role of its own. On a case-insensitive database `[Public]`, and every
bracketed spelling but `[public]` and `[PUBLIC]`, reaches `public` as well, but
a schema file records it as a role named `Public`, so a plan never settles
there; write `PUBLIC` or `[public]`.

A role named `PUBLIC`, spaces aside, cannot be told from `public` in a
comparison, and a principal whose name starts with a space, such as `[ x]`,
cannot be told from `x`. The SQL Server restriction also covers leading or
trailing tabs; other engines keep the complete principal name. Where nothing in
the database uses such a role, the read leaves it out and names it on standard
error, so a plan neither drops it nor pairs a declared role `x` with it, and a
declared `x` is created beside it:

```text
warning: role " x" in the database is left out: a comparison cannot tell its name from another principal's, and nothing in the database uses it, so no plan reads, pairs or drops it
```

Where a grant on a schema, an object or a column, a role membership, the
ownership of a schema or an object, or a permission it granted names the
principal, the database is refused before anything runs, because a plan would
read those for another principal's:

```text
sqlserver: read roles: a role in use as a member, a role with members, an owner or a grantor: unsupported feature: the database principal "PUBLIC" has the name a schema gives the fixed role public, so a grant to one cannot be told from a grant to the other; rename the principal
```

A schema file refuses such a grantee too. SQL Server ignores trailing spaces
when it compares names, so `[r ]` names `r` in the database and in a schema
file, and is read as `r`.

A `DENY` the database holds and the schema leaves out stays, and the run names
it on standard error:

```text
UNMANAGED: the database denies SELECT on TABLE dbo.t (secret) to "reader", and the schema does not declare the DENY, so the plan does not revoke it; declare it to manage it, or revoke it by hand
```

A Go annotation, a YAML document and an HCL document cannot declare one, so
taking it away would give the role what an administrator denied it. A
comparison of two databases reads the desired side as complete, so it takes
away a `DENY` that side lacks, as it revokes a grant. A column `DENY` under a
grant on its table that the plan keeps goes with a `GRANT` on the column,
because a `REVOKE` there leaves a row that still withholds the column.
`ptah introspect` refuses a database that holds a `DENY`, because no
annotation writes one, and `ptah schema inspect --format hcl` leaves it out
and reports it. The plan check and the drift report rate a `DENY` added or
taken away a warning.

The down file `ptah migrations generate` writes gives back the row its up
file replaced. It revokes what the up file granted or denied, then grants or
denies the replaced row again, with its grant option, so a role that held
`GRANT SELECT ON dbo.t` before a `DENY` holds it again after the rollback, and
a role that held a `DENY` before a `GRANT` is denied again.

Measured on SQL Server 2025, a statement run by a member of `sysadmin` or
`db_owner`, or by a principal holding `CONTROL` on the securable or on its
schema, records the owner of the securable as its grantor. That is `dbo` for a
table in `dbo`, the owner of the schema for a table in a schema another
principal owns, and the principal a procedure, a function or a table was given
to with `ALTER AUTHORIZATION`. A `DENY` needs `CONTROL`, so the read takes the
owner of each row's securable from the server, and the down file gives back a
row that owner gave. Run as the same principal, it records the same grantor.
A row another principal gave from its own grant option is a row of its own,
which the `DENY` leaves in place, and the down file leaves it alone. That holds
for the principal that runs the migrations too: a grant it gave from its grant
option stays through its `DENY`.

A grant on a whole table beside a column grant of the same permission is read
as a grant on each column, and the down file gives it back that way. A member
reads the same columns after the rollback, and a column the table gains later
is not covered.

`ptah migrations down --plan` derives the rollback from a replay of the
migrations up to the target version, and the replay holds no row of a role the
migrations do not create. So the derived plan cannot give back what a `DENY`
on such a role replaced. It leaves the `DENY`, and names it on standard error:

```text
UNMANAGED: the database denies SELECT on TABLE dbo.t to "reader", and the target version does not declare the DENY, so the derived rollback leaves it and cannot give back a grant it replaced; this lists every such DENY, not only the ones the rolled-back migrations added, so revoke it by hand if one of them added it
```

The replay does not run the migrations above the target version, and could
not run such a `DENY` without the role, so the plan cannot tell which `DENY`
they added. The lines name every `DENY` of the database that the target
version does not declare, whoever added it. The run exits 0.

A permission on the database itself, such as `GRANT CREATE TABLE TO app` or
`GRANT EXECUTE TO app`, and a permission on another securable class, such as
a role, a user, a type or a certificate, are outside the schema. The read keeps
each out of the grants it compares, so no plan grants, denies or revokes it,
and names it the way the statement that gives it does: `schema compare` lists
it under the report, and `db read`, `schema apply`, `schema diff`,
`migrations plan` and `migrations generate` warn on standard error and compare
the rest:

```text
warning: permission "GRANT ALTER ON ROLE::auditor TO app" in the database is left out: Ptah compares permissions on a schema, an object or a column, and no permission on the database or on another securable class, so no plan grants, denies or revokes it
```

A class the read cannot name, such as an external language, is named by its
class and the `major_id` the catalog holds.

## Permissions on columns

`GRANT SELECT (id, name) ON dbo.t TO reader` limits a permission to columns
of a table or a view. `SELECT`, `UPDATE`, `REFERENCES` and `UNMASK` take a
column list, `UNMASK` from SQL Server 2022 on. Any other permission with one
is refused by name, as the server refuses it with `Msg 1020`.

A table permission replaces the column rows of the same permission, and a
column revoke under one withholds the column, so a plan runs every revoke
before any grant. A table permission with a column revoked under it, such as
by `REVOKE SELECT (secret)`, reads as the permission on each other column. It
also covers a column added later: measured on SQL Server 2025, a member reads
that column until the next plan revokes it, and nothing revokes it from a role
the schema does not create. A table permission with a column `DENY` under it
reads as the permission on the table and the `DENY`; see
[Denying a permission](#denying-a-permission).

A grantable permission loses its option first, with `REVOKE GRANT OPTION FOR
... CASCADE`, because the server refuses the revoke otherwise (`Msg 4611`).
`CASCADE` also revokes the permission from every principal the role granted it
to, for every permission held with the option, `CONTROL` and `ALTER` included.
Column names compare under the database's
[collation](#identifier-collation). Measured on SQL Server 2019, 2022 and 2025.

Each planned revoke names the grantor reported by the database with
`AS [grantor]`. When several principals granted the same permission, the plan
revokes each row, on an object, a schema or a column. An option revoke names
only the rows that hold the option, leaving plain grants intact. The account
running the plan must have permission to revoke as those grantors; SQL Server
refuses the statement otherwise.

A generated down migration that undoes a new grant or grant option uses the
default grantor of the original statement, preserving other grantors'
preexisting rows.

A plan refuses to revoke a grant option, or a grantable permission, where
the grantee has granted the permission onward and the schema does not revoke
that grant. The server keeps a row for each grantor, and the refusal names each
principal holding a row the grantee granted:

```text
sqlserver: cannot revoke the grant option for SELECT on dbo.t1 from "r": SQL Server revokes it with CASCADE, which also takes the SELECT that "r" granted to "r_v", and the schema does not revoke those grants; revoke them first, or declare their REVOKE in the schema
```

This holds for a `REVOKE GRANT OPTION FOR` in a SQL schema file and for a role
the schema creates that it declares without the option. A grant `r_v` holds
from another grantor stays, and with no onward grant `CASCADE` takes nothing
more. Measured on SQL Server 2025.

The plan revokes the option where `r_v` also holds the permission from the
owner of the object, on the whole object or on the column `r` granted, and
the schema keeps that grant: `CASCADE` takes the row `r` granted, and `r_v`
keeps the owner's. A grant from another grantor is not enough, since that
grantor may hold its own option from `r`, and neither is a row `r` granted
with the option, since `CASCADE` takes what `r_v` granted with it.

`ptah schema render` preserves an explicit option revoke and writes it before
the corresponding grant. SQL Server can remove the base permission when the
option revoke runs on an ordinary grant, so this order restores the declared
permission whether it was absent, ordinary or grantable. Whole-table pairs
precede column pairs, so a table operation cannot erase a declared column
option written earlier in the source.

This render is SQL for execution by SQL Server. Its option revoke includes
the `CASCADE` the server requires, so the rendered script is refused as a
declarative `--schema-file`: that reader refuses a cascade whose onward
grants it cannot inspect. Keep the original declaration as the input for
another render or comparison. `schema apply` checks the live onward grants
before it plans the cascade; an offline render cannot make that check.

## Limitations

- No PostgreSQL-style extensions and no materialized views.
- Row-level security is a `SECURITY POLICY`, declared by a Go row-level
  security annotation scoped to SQL Server. Its `USING` is a filter predicate
  and its `WITH CHECK` a block predicate, each a call of a two-part inline
  table-valued function, and `FOR INSERT`, `UPDATE` or `DELETE` names the
  block predicate's operation. A declaration T-SQL has no form for, such as
  one with a `TO` role list, an inline expression, or a table switch, is
  refused when the schema is read, because SQL Server scopes a predicate
  inside the function body. SQL Server stores some predicate arguments
  rewritten, such as a `CAST`; a comparison against a connected database asks
  the server how it stores the declaration, whatever else in the policy
  changes, so a predicate that stays is not rated as a change of access. One
  statement moves a predicate to another table. Where the database collation may
  have the two names as one table, such as `Café` and `Cafe`, the predicate is
  dropped and added in two statements, in one transaction. A policy on a table
  declared without a schema is compared in the default schema of the connection, where
  SQL Server creates it, and the statement that creates it binds the table SQL
  Server resolves the name to when the statement runs
  (see [Connecting](#connecting)).
- Column drift planning handles type, nullability, and default changes, and
  the `CHECK`s that read a column whose type changes (see
  [Column defaults](#column-defaults)). A change of a computed column's
  expression or kind, and unique and `CHECK` changes, need a manual
  migration; the plan refuses them by name.
- A removal of a column that the schema asks for is rejected, because the
  constraints, defaults and indexes on the column must be dropped in the
  correct order first. The rollback of a migration that adds a column does
  drop it. SQL Server drops no constraint with its column, so the down file
  first drops the default, the key and the `CHECK` that the migration wrote
  with it, and finds a name the server chose when it runs. A view or a
  function that the same migration added over the column leaves before it, as
  the server refuses the drop under one created `WITH SCHEMABINDING`.
- A read reports an index whose kind or metadata Ptah cannot preserve.
  See [Temporal tables](#temporal-tables) for a table whose history SQL Server
  keeps.
- Routines have no overloads. A schema that declares two functions, or two
  procedures, of one name is refused before any statement is planned: under
  `CREATE OR ALTER` the second replaces the first without an error, measured
  on SQL Server 2022.
- Linked servers are not managed. A linked server belongs to the whole
  instance, so a schema for one database cannot own or drop it without
  changing the others. It also opens a path to another server, which is why
  a replay against a dev database refuses `sp_addlinkedserver`. Its remote
  login holds a password the server never returns, so a plan could not tell a
  changed password from an unchanged one. A SQL schema file that runs `EXEC
  sp_addlinkedserver` is refused (`unsupported SQL statement: EXEC`), a
  `linked_server` block in an HCL schema is refused, and `ptah-compat` reports
  the block as ignored. Define the linked server where the instance is
  provisioned. A synonym may still name an object behind one (see
  [Synonyms](#synonyms)).
- Ptah does not validate a synonym's target: SQL Server creates a synonym
  naming a missing object, and the synonym fails when something uses it.
- View and trigger introspection records the persisted definition text without
  normalizing it into drift-safe definitions.
- Index planning preserves key order, direction, filtered predicates, and
  `INCLUDE` columns in the order written. A change to the included columns
  rebuilds the index with `DROP INDEX` and `CREATE INDEX`.
- Engine-specific options such as `WITH (ONLINE = ON)` are not planned.
- Partition functions take no `SPLIT RANGE` or `MERGE RANGE`, a partition
  scheme keeps the filegroups it maps, files and filegroups take no options
  such as `SIZE` or `FILEGROWTH`, and a table or an index keeps the data space
  it is stored on. Each such change is refused by name; see
  [Filegroups and partition schemes](#filegroups-and-partition-schemes).
- Dev-database cleanup rejects database replication, replicated tables, and
  unsupported database-scoped artifacts before its first DDL statement.
- A column declared both `PRIMARY KEY` and `UNIQUE` is refused rather than
  rendered. SQL Server rejects `a INT PRIMARY KEY UNIQUE`, and emitting the key
  alone would discard what the author wrote. Write the key alone, or write
  `a INT UNIQUE, PRIMARY KEY (a)`, which Ptah renders as the key and a unique
  constraint.

## Next steps

- Comparing engine depth before committing: [Database support matrix](../support-matrix/).
- Declaring indexes and constraints: [Go annotation reference](../../reference/go-annotations/).
- Gating destructive changes on any engine: [Lint and gate unsafe SQL](../../versioned/lint/).
