---
title: Go annotation reference
description: Every //ptah directive and attribute accepted by Ptah's Go annotation parser.
type: reference
audience:
  - "all-users"
readerQuestion: "Which Go annotation directives and attributes does Ptah accept?"
goal: "Look up every accepted Go annotation directive and attribute."
sourceOfTruth:
  - "internal/annotationmeta"
  - "docs/site/public/ptah-annotations.schema.json"
generated: false
searchAliases:
  - "Go annotations"
overlaps: []
disposition: keep
owns:
  - cli-ptah-schema-annotations
---

Every `//ptah` comment directive and attribute accepted by Ptah's Go annotation
parser is listed below. The same metadata is exported as a JSON Schema
document by `ptah schema annotations`, and that document is published at
<https://docs.ptah.run/ptah-annotations.schema.json>, which is the address it
declares as its own `$id`. Point an editor's JSON Schema setting at that URL to
get completion and validation for `//ptah` directives. Each published version
also serves its own copy, so `/edge/ptah-annotations.schema.json` is the one
built from the development source. The schema and the `ptah-ls` language
server also list the directives an official provider claims for an engine the
binary does not serve, read from a copy recorded from a provider build, so an
editor completes them without the provider installed. Ptah reads such a
directive in a model only when the command selects the provider. Every
directive and attribute below that declares a YDB object or setting is such a
directive: the [YDB provider](../../extend/providers/ydb/) claims it.
For the workflow — modeling, rendering, and generating migrations from
annotated structs — see [Go annotations](../../schema/go-annotations/).

## Syntax

A directive is a single Go comment line: the directive name followed by
space-separated `key="value"` attributes.

```go
//ptah:schema:table name="products"
```

Write each attribute once. Double-quoted values use Go string escapes.
Write `\\d` for a literal `\d` in a regular expression and `\\b` for a word
boundary. A single `\b` escape inserts a backspace. Single quotes around
a value, unclosed quotes and unknown escapes are errors.

- A boolean attribute, marked "bare form allowed", takes exactly `true` or
  `false`, and may be written without a value: `primary` is equivalent to
  `primary="true"`. Any other value, `TRUE`, `1` and an empty value included,
  fails parsing with `invalid "<name>" value "<value>" on //<directive> at
  <location>: not a boolean; write true or false`.
- Any other attribute written without a value fails parsing with `<name> on
  //<directive> takes a value and is written bare; write <name>="..."`.
- An attribute and its alias, such as `createdb` and `create_db`, cannot both
  be written on one directive, whatever their values: the pair fails parsing
  with `"<one>" and "<other>" on //<directive> at <location> spell one
  attribute; write one of them`.
- An unknown attribute fails parsing with
  `unknown annotation attribute "<name>" on //<directive>`.
- An unknown directive, a `//ptah:` comment that names no directive of Ptah
  or of a selected provider, fails parsing with
  `unknown annotation directive "//<name>" on <struct or field> at <file>:<line>`.
  A misspelled `//ptah:schema:colum` would otherwise leave its column out. In
  a comment no struct and no field owns, such as one below a struct, the
  message says `in a comment outside any struct` or `in a comment inside
  struct <name> that no field owns` in place of `on <struct or field>`.
- Directives marked "Platform overrides: yes" also accept
  `platform.<dialect>.<attribute>="..."` pairs that override the base
  attribute for one dialect, for example
  `platform.mysql.type="JSON" platform.mariadb.type="LONGTEXT"`.
  Rendering, comparison and planning for that dialect all read the overridden
  value. A type may carry column attributes, as
  `platform.mysql.type="INT AUTO_INCREMENT"` does. The column is built from the
  whole text, and compared as the type and the attribute for `NOT NULL` and `NULL` on every
  built-in dialect except ClickHouse and Oracle, for `COLLATE` on MySQL, MariaDB,
  PostgreSQL, SQL Server and SQLite, for `AUTO_INCREMENT` and `CHARACTER SET` on
  MySQL and MariaDB, for `IDENTITY` on SQL Server, and for `GENERATED ... AS
  IDENTITY` on PostgreSQL and CockroachDB. A changed attribute is planned as a
  change of that attribute. A `CHARACTER SET` without `COLLATE` stands for the
  default collation of that character set. MySQL and MariaDB refuse a `COLLATE`
  that belongs to another character set. The seed of an `IDENTITY` and the options
  of `AS IDENTITY` are written with a new column and are not compared. A type name
  with arguments is still the portable one, so `VARCHAR(20) NOT NULL` is an
  `NVARCHAR(20)` column on SQL Server and a `TEXT` column on SQLite. `SERIAL` as
  the type of a MySQL or MariaDB override is the server's own, a `BIGINT UNSIGNED
  NOT NULL AUTO_INCREMENT UNIQUE`. A type with anything else behind it,
  such as `DEFAULT` or `CHECK`, is compared as its whole text, so every later run
  plans a change of the column. Give those their own attribute, as
  `platform.postgres.default` does.
  For index settings owned by a provider, these pairs declare source properties.
  A selected provider decodes its keys into typed settings and refuses competing
  common and scoped declarations of the same property.
- An attribute that names a schema (`schema`, `on_schema`, and the `name` of
  `//ptah:schema:schema`) and the `name` of a table keep the bytes of a name
  written as one quoted identifier: `schema="\" a\""` names the schema ` a`.
  A bare name that begins or ends with white space fails parsing with
  `<attribute> " a" begins or ends with white space, which a bare name loses:
  write it as one quoted identifier, " a", or remove the space`.
- The name of a column, index, constraint, trigger or policy is the name the
  database stores. A quote or bracket in it is part of the name, so
  `name="\"email\""` declares a column named `"email"`, quotes included, which
  is not the column `email`. Ptah quotes each name once when it writes SQL.
- A table needs a `name`. A column needs a type for the selected dialect,
  either in `type` or in a platform override. SQLite also accepts a column
  without a declared type. SQL Server derives the type of a computed column
  from its expression. Ptah rejects an unknown platform and an override that
  the selected engine cannot read.
- Choose `default` for a literal or `default_expr` for a SQL expression.
  Setting both is an error, even when the literal is empty.
- On a field, `foreign_key_name`, `on_delete` and `on_update` require
  `foreign`. A `check_name` requires a check. On a table, use
  `primary_key_comment` with a table-level `primary_key`. On a constraint,
  use `check` only for `CHECK` and foreign key attributes only for `FOREIGN KEY`.
- Use `enum` with `ENUM` or a named enum. A column that names a declared enum
  can omit the list. If it supplies one, the values and their order must
  match the declaration. A subset would allow different values on different
  engines.

## Placement

Each directive attaches to one of three places in Go source:

- **struct** — the comment lines directly above a `type ... struct`
  declaration. Any struct works, including empty marker structs declared only
  to carry directives, and one struct can carry several directives.
  In a grouped `type (...)` declaration, place directives above each struct.
  A directive above the group can describe a struct only when that struct
  is the sole declaration in the group.
- **field** — the comment line directly above a struct field. Directives that
  allow both struct and field placement (`index`, `constraint`) can use a
  blank `_ int` placeholder field inside the struct.
- **file** — a detached comment line anywhere in a Go file, separated from
  declarations by blank lines (row-level security directives only). The named
  `table` must be declared in the same file. A detached policy also needs a
  `name`. Ptah reports missing attributes and tables with the file and line.

If several roots contain the same file name, use the root in the error
message and the file's relative path and line to find the annotation.

A blank line between a comment and the field below it detaches the comment, and
so does writing it after a field on the field's line, inside a struct nested in
a field, or after the struct's closing brace. Every other directive in such a
comment fails parsing with
`annotation directive "//<directive>" at <file>:<line> is in a comment inside struct <name>, where no field owns it ...; write it ...`,
or `... in a comment outside any struct ...` when the comment is outside a
struct. Read nowhere, an index or a trigger written there would be missing from
the model, and a plan would drop the one the database holds.

Moving such a directive to where it is read declares its object for the first
time, so the next plan creates it. On a large table a new index can block
writes for as long as the build takes, and a new constraint fails when rows
already in the table break it. Review the plan before you apply it.

```go
//ptah:schema:table name="users"
//ptah:schema:constraint name="users_email_check" type="CHECK" check="email <> ''"
type User struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="email" type="VARCHAR(255)" not_null="true"
	Email string

	//ptah:schema:index name="idx_users_email" fields="email"
	_ int
}

//ptah:schema:enum name="user_status" values="active,disabled"
type StatusEnumMarker struct{}
```

## Directive index

| Directive | Declares | Placement |
| --- | --- | --- |
| [`ptah:schema:table`](#ptahschematable) | A database table | struct |
| [`ptah:schema:field`](#ptahschemafield) | A table column | field |
| [`ptah:embedded`](#ptahembedded) | Columns or relations from an embedded Go field | field |
| [`ptah:schema:index`](#ptahschemaindex) | An index | struct or field |
| [`ptah:schema:constraint`](#ptahschemaconstraint) | A table constraint | struct or field |
| [`ptah:schema:exclude`](#ptahschemaexclude) | A PostgreSQL exclusion constraint | file, struct or field |
| [`ptah:schema:hypertable`](../../databases/postgresql/#hypertables) | A TimescaleDB hypertable | struct |
| [`ptah:schema:continuousaggregate`](../../databases/postgresql/#continuous-aggregates) | A TimescaleDB continuous aggregate | struct |
| [`ptah:schema:synonym`](../../databases/sqlserver/#synonyms) | A SQL Server or [Oracle synonym](../../databases/oracle/#synonyms) | struct |
| [`ptah:schema:extendedproperty`](../../databases/sqlserver/#extended-properties) | A SQL Server extended property | struct |
| [`ptah:schema:filegroup`](../../databases/sqlserver/#filegroups-and-partition-schemes) | A SQL Server filegroup | struct |
| [`ptah:schema:partition_function`](../../databases/sqlserver/#filegroups-and-partition-schemes) | A SQL Server partition function | struct |
| [`ptah:schema:partition_scheme`](../../databases/sqlserver/#filegroups-and-partition-schemes) | A SQL Server partition scheme | struct |
| [`ptah:schema:enum`](#ptahschemaenum) | A reusable enum type | struct |
| [`ptah:schema:domain`](#ptahschemadomain) | A PostgreSQL domain type | struct |
| [`ptah:schema:composite`](#ptahschemacomposite) | A PostgreSQL composite type | struct |
| [`ptah:schema:collation`](#ptahschemacollation) | A PostgreSQL collation | struct |
| [`ptah:schema:range`](#ptahschemarange) | A PostgreSQL range type | struct |
| [`ptah:schema:schema`](#ptahschemaschema) | A database schema/namespace | struct |
| [`ptah:schema:extension`](#ptahschemaextension) | A PostgreSQL extension | struct |
| [`ptah:schema:sequence`](#ptahschemasequence) | A standalone PostgreSQL sequence | struct |
| [`ptah:schema:function`](#ptahschemafunction) | A database function | struct |
| [`ptah:schema:procedure`](#ptahschemaprocedure) | A stored procedure | struct |
| [`ptah:schema:aggregate`](#ptahschemaaggregate) | A PostgreSQL user-defined aggregate | struct |
| [`ptah:schema:trigger`](#ptahschematrigger) | A database trigger | struct |
| [`ptah:schema:view`](#ptahschemaview) | A database view | struct |
| [`ptah:schema:matview`](#ptahschemamatview) | A materialized view | struct |
| [`ptah:schema:role`](#ptahschemarole) | A database role | struct |
| [`ptah:schema:grant`](#ptahschemagrant) | Database grants | struct |
| [`ptah:schema:revoke`](#ptahschemarevoke) | Privileges a role must not hold | struct |
| [`ptah:schema:defaultprivilege`](#ptahschemadefaultprivilege) | A PostgreSQL default privilege | struct |
| [`ptah:schema:rls:enable`](#ptahschemarlsenable) | Row-level security enablement | file or struct |
| [`ptah:schema:rls:policy`](#ptahschemarlspolicy) | A row-level security policy | file or struct |
| [`ptah:schema:rowpolicy`](#ptahschemarowpolicy) | A ClickHouse row policy | struct |
| [`ptah:schema:settingsprofile`](#ptahschemasettingsprofile) | A ClickHouse settings profile | struct |
| [`ptah:schema:namedcollection`](#ptahschemanamedcollection) | A ClickHouse named collection | struct |
| [`ptah:schema:data`](#ptahschemadata) | Reference/seed row data for a table | struct |
| [`ptah:schema:notdescribed`](#ptahschemanotdescribed) | What this schema does not describe | struct |

The directives that declare an object only YDB has, from
`ptah:schema:columnfamily` and `ptah:schema:changefeed` to `ptah:schema:topic`,
`ptah:schema:coordinationnode` and `ptah:schema:externaltable`, are claimed by
the YDB provider and listed in its
[Declaring YDB objects](../../extend/providers/ydb/declarations/#go-annotations).

Placement is semantic, not cosmetic. A struct directive belongs in the doc
comment of a Go struct declaration; a field directive belongs in the doc comment
of the field it describes. A directive written where it is not read, such as
`//ptah:schema:field` in a struct's doc comment, fails parsing with
`annotation directive "//<directive>" on <struct or field> at <file>:<line> is not read ...; write it ...`.
File-scoped RLS directives may use a separate comment
group, but they still need enough attributes to resolve to a parsed RLS object.
`ptah schema export --cleanup-go-annotations` refuses to remove any recognized
standalone directive that does not meet those conditions. Directive names use an
exact token boundary: `//ptah:schema:tableau` is not read as a table directive.
It names no directive, so it fails parsing as an unknown directive wherever it
is written.

## Scoping an object to dialects

Every directive that declares a standalone database object accepts `dialects`, a
comma-separated list of the targets the object belongs to:

```go
//ptah:schema:function name="get_current_tenant_id" returns="TEXT" language="plpgsql" dialects="postgres,cockroachdb,yugabytedb" body="BEGIN RETURN current_setting('app.tenant_id', true); END;"
type CurrentTenant struct{}
```

An object whose `dialects` excludes the target is **absent** from that target's
desired state. It is not skipped and not refused: nothing compares it, nothing
plans it, and `ptah schema render` prints a note on stderr naming what was left
out and which dialects it was declared for.

The comparison identifies a routine by its input types, a trigger by its
table and name, and a grant by its role, object, privilege and columns.
It uses the target's identifier rules. A scope on one overload or grant
leaves the others under comparison.

Absence is what makes a shared schema converge. Without a scope, a
PostgreSQL-only object on a MySQL target is either passed over with a comment —
in which case `schema apply` exits 0 having created nothing and the next
comparison asks for the same object again, forever — or refused outright, which
makes one schema across `postgres`, `mysql` and `mariadb` impossible.

Rules:

- **Omitting `dialects` means every dialect.** Declarations written before this
  attribute existed are unaffected, and a scope can only narrow an object, never
  widen one.
- **Every accepted spelling resolves to the same target.** `dialects="postgresql"`
  and `dialects="postgres"` select the same dialect.
- **A dialect family is not implied.** `dialects="postgres"` does not include
  `cockroachdb` or `yugabytedb`; name each target you mean.
- **A scope that names no supported dialect is a parse error**, including an
  empty `dialects=""`. Reading a typo as "belongs to nothing" would drop the
  object from every target with every command still exiting 0.
- **`ptah schema export --to hcl` reports the scope as an export loss.** Atlas
  HCL cannot carry it, so `--cleanup-go-annotations` refuses to delete an
  annotation whose scope the exported file would not preserve.

`dialects` is accepted on `extension`, `sequence`, `domain`, `composite`,
`range`, `function`, `procedure`, `trigger`, `view`, `matview`, `role`, `grant`, `revoke`,
`defaultprivilege`,
`rls:enable` and `rls:policy`. Directives that describe table structure —
`table`, `field`, `index`, `constraint`, `embedded`, `enum` and `schema` — do
not accept it.

An `extension` scope may name only targets that can host an extension:
`postgres`, `cockroachdb` and `yugabytedb`. A scope that names any
other target is a parse error, because it asks for an extension where none can
exist. An extension declared without `dialects` reaches every target, and a
target that cannot host it leaves it out with a note, as a shared schema
needs.

A `domain` or `composite` declaration is PostgreSQL's unless its scope names
another target. One without `dialects`, or scoped only to `postgres`,
`cockroachdb` and `yugabytedb`, is a PostgreSQL type, and a plan for
any other target refuses it. One scoped to `oracle` is an Oracle domain or
object type:

```go
//ptah:schema:domain name="email" type="VARCHAR2(320)" not_null="true" dialects="oracle"
type OracleEmail struct{}
```

A scope that names a PostgreSQL-family target or `oracle` beside another target
is a parse error, because it declares two different types. Declare each on its
own struct. A scope that names only targets without these types, such as
`mysql`, is a parse error too: no model holds the declaration.

## Tables and columns

### `//ptah:schema:table`

Maps a Go struct to a database table.

| Attribute | Required | Description |
| --- | --- | --- |
| `api_name` | No | Default name for API exports. A target-specific name takes precedence. |
| `graphql_name` | No | GraphQL type name stem. |
| `openapi_name` | No | OpenAPI schema name. |
| `proto_name` | No | Protobuf message name stem. |
| `checks` | No | Comma-separated table-level check expressions. Commas in parentheses or quoted text stay in the expression. |
| `collate` | No | MySQL/MariaDB table default collation; see the note below the table. |
| `comment` | No | Table comment. |
| `depends_on` | No | Comma-separated tables this table must be created after. |
| `custom` | No | Raw custom CREATE TABLE SQL. |
| `engine` | No | MySQL/MariaDB table engine shortcut; see the note below the table. |
| `name` | Yes | Table name. A name written as one quoted identifier keeps its bytes, so `name="\" t\""` names ` t` and `name="\"x.v2\""` names `x.v2`. A bare dot separates a schema from the name. A bare part that begins or ends with white space, such as `name=" t"` or `name="public. t"`, is refused. |
| `on` | No | SQL Server data space the rows are stored on: a filegroup, `on="fg_hot"`, or a partition scheme with its column, `on="ps_orders(id)"`. Other targets leave it out. See [SQL Server](../../databases/sqlserver/#table-and-index-placement). |
| `primary_key` | No | Comma-separated primary key columns. |
| `primary_key_block_size` | No | MySQL-family primary index block-size hint. Zero uses the engine default. Needs `primary_key`; a field's `primary` key has no place for it. |
| `primary_key_comment` | No | MySQL-family primary index comment. Requires `primary_key` on the table. |
| `primary_key_without_overlaps` | No | `true` applies `WITHOUT OVERLAPS` to the last `primary_key` column, a range or multirange. Exactly `true` or `false`; bare form allowed. Needs two or more key columns and a target with `temporal_keys`; see [Temporal keys](../../databases/postgresql/#temporal-keys). |
| `schema` | No | Database schema name. |

Use `primary_key` for a key over one or several columns, in key order. All
listed columns must exist on the table. `primary=true` on a field can declare
a single-column key or identify a column already in the table's key. If several
columns carry `primary=true`, the table must declare `primary_key`.

The table engine, character set, collation and `AUTO_INCREMENT` start are
MySQL-family options. The character set and the start are platform properties
of the `mysql` and `mariadb` targets, which another target leaves out as it
leaves out any other target's properties. The engine and the collation are
attributes of the directive. Every other built-in target leaves them out of
the statement and reports each one as a skipped table option, ClickHouse
except for the engine, which it writes as its table engine. A
PostgreSQL-family target also names each one on a `skipped` comment above the
statement; declare a key's start there with `identity_start` on the column.
An engine provider that has no table collation refuses a table that declares
one.

CockroachDB row-level TTL is declared with `platform.cockroachdb` properties
named for the storage parameters, such as
`platform.cockroachdb.ttl_expiration_expression="expires_at"`; the bare
parameter names are not attributes of the directive. Either
`ttl_expiration_expression` or `ttl_expire_after` enables the policy, and the
rest are refused without one. A table that names none declares no TTL.
See [CockroachDB row-level TTL](../../databases/distributed/#cockroachdb-row-level-ttl).

A Spanner row deletion policy and a YDB TTL are declared with the platform
properties of their own engine, which that engine's provider reads:
`platform.spanner.row_deletion_column` and
`platform.spanner.row_deletion_interval`, or `platform.ydb.row_deletion_column`,
`platform.ydb.row_deletion_interval` and, for an integer column,
`platform.ydb.row_deletion_unit`. A policy needs its column and its interval,
and each engine reads the interval in its own spelling. The bare names are not
attributes of the directive, and nothing turns one engine's policy into the
other's. See
[Spanner row deletion policies](../../extend/providers/spanner/declarations/#row-deletion-policies)
and [YDB TTL](https://github.com/stokaro/ptah-ydb-plugin#ttl).

For a YDB column table, the provider reads `store`, `column_shards`,
`partition_by_hash` and `column_ttl`. See [YDB declarations](../../extend/providers/ydb/declarations/).

A YDB row table also takes its partitioning, its read replicas and its key bloom
filter, in attributes spelled as YDB names the settings, in lower case. A
setting the table leaves out keeps what the table holds. Every other dialect
refuses a table that declares one, rather than build it with the server's
defaults. See
[table partitioning](https://github.com/stokaro/ptah-ydb-plugin#partitioning-settings-read-replicas-and-key-bloom-filter).

| Attribute | Value |
| --- | --- |
| `auto_partitioning_by_size` | `ENABLED` or `DISABLED` |
| `auto_partitioning_partition_size_mb` | megabytes, at least 1 |
| `auto_partitioning_by_load` | `ENABLED` or `DISABLED` |
| `auto_partitioning_min_partitions_count` | at least 1 |
| `auto_partitioning_max_partitions_count` | at least 1 |
| `read_replicas_settings` | `PER_AZ:<n>` or `ANY_AZ:<n>` |
| `key_bloom_filter` | `ENABLED` or `DISABLED` |
| `uniform_partitions` | partitions a new table starts with, at least 1 |
| `partition_at_keys` | split points a new table starts with: `10, 20` or `(10, 'a'), (20)` |

Platform overrides: yes.

### `//ptah:schema:field`

Put this annotation on a named Go field in a table, view, embedded helper, or
managed-data struct. The reader reports the annotation's location when the
field has no name or its struct has no such declaration. Data-only structs
use the columns of the existing table named by `//ptah:schema:data`.

| Attribute | Required | Description |
| --- | --- | --- |
| `api_name` | No | Default name for API exports. A target-specific name takes precedence. |
| `graphql_name` | No | GraphQL field name. |
| `openapi_name` | No | OpenAPI property name. |
| `proto_name` | No | Protobuf field name. |
| `api_type` | No | Contract type override. The database type stays the same. |
| `api_expose` | No | Export visibility. Use `read`, `write`, `read-write` or `none`. |
| `auto_increment` | No | Marks the column as auto-incrementing. Exactly `true` or `false`; bare form allowed. |
| `check` | No | Column CHECK expression. |
| `check_name` | No | Explicit CHECK constraint name. |
| `comment` | No | Column comment. |
| `default` | No | Literal column default. On a text column it is a string: `default="now()"` stores the five characters, and plans a change against a column whose default is the call. |
| `default_expr` | No | SQL default expression. Cannot be combined with `default`. |
| `enum` | No | Values for `ENUM`. For a named enum, supply the complete list in declaration order or omit it. |
| `foreign` | No | Foreign key reference in table(column) form. A table written without a schema is read as the engine reads one in SQL: PostgreSQL, CockroachDB, YugabyteDB, SQL Server and Oracle read it in the session's default schema, so a key to a table of another schema names it, `app.users`. |
| `foreign_key_name` | No | Explicit foreign key constraint name. If omitted, Ptah derives a name from the database definition. A Go struct rename leaves shortened names unchanged. |
| `collate` | No | Column collation. |
| `generated` | No | Generated column expression. |
| `generated_kind` | No | Generated column kind: STORED or VIRTUAL, on SQL Server also PERSISTED, and on ClickHouse MATERIALIZED, ALIAS or EPHEMERAL. Only ClickHouse's EPHEMERAL stands without `generated`; any other kind without an expression is refused. |
| `identity_generation` | No | SQL identity generation mode. |
| `identity_increment` | No | SQL identity increment value, an integer. |
| `identity_options` | No | Raw SQL identity options, for anything but an integer start or increment. |
| `identity_start` | No | SQL identity start value, an integer. |
| `name` | No | Column name. |
| `not_null` | No | Marks the column NOT NULL. Exactly `true` or `false`; bare form allowed. |
| `on_delete` | No | Foreign key ON DELETE action. |
| `on_update` | No | Foreign key ON UPDATE action. |
| `primary` | No | Marks the column as part of the primary key. Exactly `true` or `false`; bare form allowed. |
| `stored` | No | Shortcut controlling generated column storage: `true` is `STORED`, `false` is `VIRTUAL`. Exactly `true` or `false`; bare form allowed. Ignored unless `generated` is set. |
| `type` | No | Database column type. |
| `unique` | No | Adds a single-column unique constraint. Exactly `true` or `false`; bare form allowed. |
| `unique_expr` | No | Uniqueness over an expression. Not implemented: rendering fails with `column "…" declares unique_expr`, because emitting the column's own `UNIQUE` instead would enforce a different constraint. |

Platform overrides: yes.

A column's MySQL-family character set and `ON UPDATE` clause are platform
properties of the field: `platform.mysql.charset="latin1"` and
`platform.mysql.on_update="CURRENT_TIMESTAMP(6)"`, with the same keys under
`platform.mariadb` for MariaDB. The bare `on_update` attribute is the foreign
key action. See
[column character set and ON UPDATE](../../databases/mysql/#column-character-set-and-on-update).
`platform.mysql.secondary="false"` keeps a column out of the table's
[secondary engine](../../databases/mysql/#a-secondary-engine-mysql-heatwave),
which the table states with `platform.mysql.secondary_engine`.

### `//ptah:embedded`

Controls how an embedded Go field contributes schema objects.

| Attribute | Required | Description |
| --- | --- | --- |
| `comment` | No | Generated column comment. |
| `field` | No | Generated relation field name. |
| `mode` | No | Embedding mode. Accepts inline, json, relation, or skip. Defaults to inline. |
| `name` | No | Column name for json embedding. |
| `nullable` | No | Marks generated embedded columns nullable. Exactly `true` or `false`; bare form allowed. |
| `on_delete` | No | Generated foreign key ON DELETE action. |
| `on_update` | No | Generated foreign key ON UPDATE action. |
| `prefix` | No | Column prefix for inline embedded fields. |
| `ref` | No | Relation target in table(column) form. |
| `type` | No | Generated column type for json or relation embedding. |

Platform overrides: yes.

An inline field takes a struct type or a pointer to one. Declare that struct
in the same Go package and give it a name unique across the schema root. An
inline field whose type cannot be resolved reports the file and line. If two
packages declare that type name, the error also names both declarations.
Declare indexes and constraints on the table using the resulting column names.
When a prefix renames an embedded column with a check, move the check to the
table and use the prefixed column name.

Relation embedding requires `field` and `ref`. Set `type` to the referenced
column's physical type.
When it is omitted, Ptah uses a conservative numeric or string heuristic,
which cannot infer every user-defined or dialect-specific key type.

### `//ptah:schema:index`

Declares an index for a table.

Platform overrides: yes. Provider-owned keys declare target-scoped source
properties; a selected provider validates their values.

| Attribute | Required | Description |
| --- | --- | --- |
| `columns` | No | Synonym for `fields`. |
| `comment` | No | Index comment. |
| `condition` | No | Partial index condition. |
| `fields` | No | Comma-separated column names. A Go field name is not translated to its column, and an empty item is refused. |
| `key_block_size` | No | MySQL-family index block-size hint. Zero uses the engine default. See [MySQL and MariaDB](../../databases/mysql/) for retention and range limits. |
| `include` | No | Comma-separated INCLUDE columns for PostgreSQL, YugabyteDB, CockroachDB or Spanner, and `COVER` columns on YDB. Order is preserved, and a changed list rebuilds the index. |
| `invisible` | No | Hides the index from the optimizer: `INVISIBLE` on MySQL, `IGNORED` on MariaDB, `NOT VISIBLE` on CockroachDB. Exactly `true` or `false`; bare form allowed. A target whose capability set does not carry `invisible_indexes` refuses it at render time rather than building a visible index. |
| `name` | Yes | Index name. |
| `on` | No | SQL Server data space the index is stored on, as the table's `on` writes it. |
| `nulls_distinct` | No | Controls NULLS DISTINCT behavior. Exactly `true` or `false`; bare form allowed. The clause is PostgreSQL's; a target whose capability set does not carry `unique_nulls_distinct_clause` refuses it at render time rather than dropping it, in either spelling. |
| `ops` | No | PostgreSQL operator class. |
| `table` | No | Explicit target table. |
| `type` | No | Index type or method. On YDB, `async` builds a `GLOBAL ASYNC` index and `vector_kmeans_tree` a vector index. |
| `unique` | No | Creates a unique index. Exactly `true` or `false`; bare form allowed. |
| `where` | No | Atlas-style partial index condition alias. |

Omit `include` when the index has no payload columns. A present value with any
empty element fails parsing instead of silently removing that element. This
includes empty, whitespace-only, comma-only, sparse, and trailing-comma lists.

The accepted access methods depend on the target: PostgreSQL accepts the
default, `BTREE`, and `GIST`, plus `SPGIST` on PostgreSQL 14 and newer;
YugabyteDB accepts the default and `LSM`, with `BTREE` normalized to its
documented default-LSM alias; CockroachDB accepts the default and `BTREE`, and
refuses `GIN` and `GIST`, both of which name an inverted index there; the
Spanner provider writes them as `INCLUDE (...)` with the default method; and
YDB writes the columns as `COVER (...)` on a synchronous or an asynchronous global index.
Every other dialect rejects `include` before emitting SQL.

A YDB global index also takes its partitioning, in attributes spelled as YDB
names the settings, in lower case. Every other dialect refuses an index that
declares one, rather than build it with the server's defaults. See
[index partitioning](https://github.com/stokaro/ptah-ydb-plugin#index-alteration).

| Attribute | Value |
| --- | --- |
| `auto_partitioning_by_size` | `ENABLED` or `DISABLED` |
| `auto_partitioning_partition_size_mb` | megabytes, at least 1 |
| `auto_partitioning_by_load` | `ENABLED` or `DISABLED` |
| `auto_partitioning_min_partitions_count` | at least 1 |
| `auto_partitioning_max_partitions_count` | at least 1 |
| `read_replicas_settings` | `PER_AZ:<n>` or `ANY_AZ:<n>` |

For full-text and bloom filter indexes, the YDB provider reads `tokenizer`,
`language`, `case_sensitive`, `ngram_size`, `false_positive_probability`,
`use_filter_edge_ngram`, `use_filter_length`, `use_filter_lowercase`,
`use_filter_ngram`, `use_filter_snowball`, `use_filter_stopwords`,
`filter_length_min`, `filter_length_max`, `filter_ngram_min_length` and
`filter_ngram_max_length`. See [YDB declarations](../../extend/providers/ydb/declarations/).

A YDB vector index, `type="vector_kmeans_tree"`, takes its settings in
attributes spelled as YDB names them. It names one of `distance` and
`similarity`, and every other one. Every other dialect refuses an index that
declares them. See [vector indexes](https://github.com/stokaro/ptah-ydb-plugin#vector-and-full-text-indexes).

| Attribute | Value |
| --- | --- |
| `distance` | `cosine`, `euclidean` or `manhattan` |
| `similarity` | `inner_product` or `cosine` |
| `vector_type` | `float`, `uint8`, `int8` or `bit` |
| `vector_dimension` | 1 to 16384 |
| `levels` | 1 to 16 |
| `clusters` | 2 to 2048 |

A ClickHouse data-skipping index takes its settings as ClickHouse platform
properties. On ClickHouse the `type` attribute names the skipping-index type as
well; declaring the type both ways is refused. A property with a `.state`
suffix and the value `default` asks for the creation default, `minmax` or one
granule. See [data-skipping indexes](../../databases/clickhouse/#data-skipping-indexes).

| Property | Value |
| --- | --- |
| `platform.clickhouse.type` | the type with its parameters, such as `set(100)` |
| `platform.clickhouse.granularity` | granules per index block, a positive integer |

CockroachDB's catalog names its access methods `prefix` and `inverted`, and it
refuses both as input. `ptah db read` reports them as `btree` and `gin`, the
spellings the same server prints in `pg_get_indexdef`, so a description it
produces replays against the database it came from.

### `//ptah:schema:constraint`

Declares a table constraint.

| Attribute | Required | Description |
| --- | --- | --- |
| `check` | No | Condition of a CHECK or ASSUME constraint. |
| `columns` | No | Comma-separated local columns. An empty item is refused. |
| `comment` | No | Constraint comment. |
| `foreign_column` | No | Single referenced column for FOREIGN KEY constraints. |
| `foreign_columns` | No | Comma-separated referenced columns for composite FOREIGN KEY constraints. |
| `foreign_table` | No | Referenced table for FOREIGN KEY constraints. A table written without a schema is read as the engine reads one in SQL: PostgreSQL, CockroachDB, YugabyteDB, SQL Server and Oracle read it in the session's default schema, so a key to a table of another schema names it, `app.users`. |
| `include` | No | Comma-separated INCLUDE columns for a covering UNIQUE or PRIMARY KEY constraint. Order is preserved. |
| `key_block_size` | No | Block-size hint for a MySQL-family `PRIMARY KEY`. Any other constraint type refuses it when the source is read. Declare a unique index to give a `UNIQUE` key this option. |
| `name` | No | Constraint name. |
| `nulls_distinct` | No | Controls NULLS DISTINCT behavior. Exactly `true` or `false`; bare form allowed. The clause is PostgreSQL's; a target whose capability set does not carry `unique_nulls_distinct_clause` refuses it at render time rather than dropping it, in either spelling. |
| `on_delete` | No | Foreign key ON DELETE action. |
| `on_delete_columns` | No | CSV list of local columns changed by PostgreSQL `ON DELETE SET NULL` or `SET DEFAULT`. |
| `on_update` | No | Foreign key ON UPDATE action. |
| `period` | No | `true` applies `PERIOD` to the last column on each side of a FOREIGN KEY. Exactly `true` or `false`; bare form allowed. Needs two or more columns on each side, no action but `NO ACTION`, and a target with `temporal_keys`; see [Temporal keys](../../databases/postgresql/#temporal-keys). |
| `table` | No | Explicit target table. |
| `type` | No | Constraint type: CHECK, UNIQUE, PRIMARY KEY, FOREIGN KEY, or [ASSUME](../../databases/clickhouse/#assume-constraints) on ClickHouse. |
| `using` | No | PRIMARY KEY access method on MySQL and MariaDB (`BTREE` or `HASH`). Refused on UNIQUE, CHECK and FOREIGN KEY. |
| `without_overlaps` | No | `true` applies `WITHOUT OVERLAPS` to the last column of a UNIQUE or PRIMARY KEY constraint, a range or multirange. Exactly `true` or `false`; bare form allowed. Needs two or more columns and a target with `temporal_keys`; see [Temporal keys](../../databases/postgresql/#temporal-keys). |

`include` belongs to a UNIQUE or a PRIMARY KEY constraint, and the two accept it
on different targets:

| `type` | Targets that accept `include` |
| --- | --- |
| `UNIQUE` | PostgreSQL, YugabyteDB, CockroachDB |
| `PRIMARY KEY` | PostgreSQL, YugabyteDB |

Every other target refuses the constraint before emitting SQL, naming the
constraint and the targets that accept it. CockroachDB stores a covering UNIQUE
constraint as a unique index with a `STORING` clause, which is its spelling of
the same payload; it has no covering primary key.

`include` on a CHECK or FOREIGN KEY constraint is refused on every
target: those constraints carry no payload to render. Omit `include` when there
are none; a present list with an empty element is refused rather than trimmed.

The targets for a constraint are not the targets for an index. CockroachDB
takes it on an index and on a UNIQUE constraint but not on a primary key. See
[`//ptah:schema:index`](#ptahschemaindex) for the index list.

A PRIMARY KEY constraint's `name` is the name the key is built with on
PostgreSQL; without one the server names it `<table>_pkey`. MySQL and MariaDB
call every primary key `PRIMARY` whatever it is declared as, so there the
comparison matches the key without its name.

### `//ptah:schema:exclude`

Declares a named PostgreSQL exclusion constraint on the annotated struct's
table. An explicit `table` selects another table, and a directive in a comment
of the file must name one. Other targets refuse the declaration. The Go
directive does not accept `dialects`.

```go
//ptah:schema:exclude name="no_overlap" using="gist" elements="room WITH =, during WITH &&" requires="btree_gist"
```

| Attribute | Required | Description |
| --- | --- | --- |
| `name` | Yes | Constraint name. |
| `elements` | Yes | Ordered expressions and operators, without outer parentheses. |
| `using` | Yes | Index access method, such as `btree` or `gist`. |
| `condition` | No | Optional WHERE predicate, without outer parentheses. |
| `deferrable` | No | Allows deferred enforcement. Exactly `true` or `false`; bare form allowed. |
| `initially` | No | `immediate` or `deferred`. Deferred timing requires `deferrable`. |
| `comment` | No | Constraint comment. |
| `table` | No | Explicit target table. |
| `requires` | No | Comma-separated extension dependencies. |

Each name declares a separate constraint, including when definitions match.
A comment-only change uses `COMMENT ON CONSTRAINT`. A definition change drops
and recreates the constraint and restores its desired comment. The backing
index belongs to the constraint and is omitted from independent index exports.

## Reusable types

### `//ptah:schema:enum`

Declares a reusable enum type. Repeated definitions of the same name must
agree, even within a single file.

| Attribute | Required | Description |
| --- | --- | --- |
| `comment` | No | Enum type comment. |
| `name` | Yes | Enum type name. A bare dot separates a schema from the name, so `name="app.mood"` is `mood` in the schema `app`; a name that holds a dot is written as one quoted identifier, `name="\"mood.v\""`. |
| `values` | Yes | Comma-separated enum values. An empty list declares a type whose values are added later. |

`values`, and `enum` on a field, split at each comma, trim outer whitespace,
and skip empty items. `ptah introspect` reports the enum and label when a
standalone enum contains a label these annotations cannot preserve. A MySQL
inline enum keeps its literal values in the column type. For PostgreSQL-family
enums, introspection writes the schema-qualified name in the enum declaration
and in the column type. A [YAML schema](../yaml-schema/) or Atlas HCL schema
can express standalone enum labels that require a list of strings.

### `//ptah:schema:domain`

Declares a PostgreSQL domain type.

| Attribute | Required | Description |
| --- | --- | --- |
| `check` | No | CHECK constraint expression (uses VALUE). |
| `check_name` | No | Name of the CHECK constraint. Needs `check`. Omitted, or `<domain>_check`, leaves the name to PostgreSQL. A PostgreSQL-family domain only. |
| `checks` | No | Comma-separated name:(expression) list, for a domain with several CHECK constraints. A PostgreSQL-family domain only. |
| `collate` | No | Collation of the domain's values, as the catalog names it, such as C. A PostgreSQL-family domain only. |
| `comment` | No | Domain comment. |
| `default` | No | Literal DEFAULT value. |
| `default_expr` | No | DEFAULT expression. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `name` | Yes | Domain name. |
| `not_null` | No | Marks the domain NOT NULL. Exactly `true` or `false`; bare form allowed. |
| `schema` | No | Target schema/namespace. |
| `type` | Yes | Underlying base data type. |

### `//ptah:schema:composite`

Declares a PostgreSQL composite type.

| Attribute | Required | Description |
| --- | --- | --- |
| `comment` | No | Composite type comment. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `fields` | Yes | Comma-separated name:type field list. A type may end in COLLATE and a collation. |
| `name` | Yes | Composite type name. |
| `schema` | No | Target schema/namespace. |

### `//ptah:schema:collation`

Declares a PostgreSQL collation. Set `locale` or supply both `lc_collate`
and `lc_ctype`. The declaration keeps the collation with the range, domain
or table that refers to it.

| Attribute | Required | Description |
| --- | --- | --- |
| `deterministic` | No | Use byte comparisons to break ties. Exactly `true` or `false`. |
| `dialects` | No | Use `postgres` to scope the declaration to PostgreSQL. |
| `lc_collate` | No | Locale for sorting. |
| `lc_ctype` | No | Locale for character classification. |
| `locale` | No | Locale for sorting and character classification. |
| `name` | Yes | Collation name. |
| `provider` | No | Collation provider. Use `libc`, `icu` or `builtin` where the server supports it. |
| `rules` | No | ICU collation rules. |
| `schema` | No | Target schema/namespace. |

```go
//ptah:schema:collation name="ci" provider="icu" locale="und-u-ks-level2" deterministic="false"
type CaseInsensitive struct{}
```

### `//ptah:schema:range`

Declares a PostgreSQL range type.

| Attribute | Required | Description |
| --- | --- | --- |
| `canonical` | No | Canonicalization function. |
| `collation` | No | Collation for the subtype. |
| `comment` | No | Range type comment. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `multirange_type_name` | No | Name of the multirange type PostgreSQL 14 and later create beside the range type. |
| `name` | Yes | Range type name. |
| `schema` | No | Target schema/namespace. |
| `subtype` | Yes | Element subtype the range is built over. |
| `subtype_diff` | No | Subtype difference function. |
| `subtype_opclass` | No | Operator class for the subtype. |

**Omitting an attribute and writing it empty are different instructions.**
Omission says nothing about the attribute, so a range in an existing database
that carries a `SUBTYPE_DIFF` keeps it when the declaration does not mention
one — which is what makes pointing Ptah at a database somebody else built safe.
Writing the attribute empty says the range has none, and is the spelling that
removes one:

```go
//ptah:schema:range name="measurement" subtype="int8" subtype_diff=""
type Measurement struct{}
```

This applies to `canonical`, `collation`, `subtype_diff` and `subtype_opclass`.
PostgreSQL has no `ALTER TYPE … AS RANGE`, so removing one is planned as a drop
and a create: the drop is non-`CASCADE` and fails while the type is in use.
That is the reason omission cannot mean removal.

## Database objects

### `//ptah:schema:schema`

Declares a database schema or namespace. On PostgreSQL, CockroachDB, YugabyteDB
and SQL Server, a plan creates it when the database lacks it, whether or not
anything is in it.

| Attribute | Required | Description |
| --- | --- | --- |
| `comment` | No | Schema comment. |
| `engine` | No | Engine of a [ClickHouse database](../../databases/clickhouse/#choosing-databases), with its arguments and settings. |
| `name` | Yes | Schema name. |

### `//ptah:schema:extension`

Declares a PostgreSQL extension.

Go export preserves the installation schema, version, comment, existence guard,
and target scope. Extensions are written in name order. An export refuses
incomplete extension coverage rather than treating unread extensions as absent.

| Attribute | Required | Description |
| --- | --- | --- |
| `comment` | No | Extension comment. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `if_not_exists` | No | Adds IF NOT EXISTS where supported. Exactly `true` or `false`; bare form allowed. |
| `name` | No | Extension name. |
| `schema` | No | PostgreSQL installation schema. Empty means the target's default schema. |
| `version` | No | Extension version. |

### `//ptah:schema:notdescribed`

Declares that this description does not describe an object family, or one named
object in it, so its absence is not a removal.

| Attribute | Required | Description |
| --- | --- | --- |
| `kind` | Yes | Object family, such as `extension`, `schema`, `role` or `sequence`. |
| `name` | No | One object of that family. Omitted, the whole family is declined. |
| `reason` | No | Coverage reason, such as `not-inspected` or `outside-scope`. |
| `provenance` | No | How the limit was learned, such as `observed`. Omitted means `declared`; an empty value preserves unknown provenance. |

```go
//ptah:schema:notdescribed kind="extension" name="pg_trgm"
//ptah:schema:notdescribed kind="role"
type _ struct{}
```

An object a schema declines is neither created nor dropped: the comparison
treats the silence as a limit of the description rather than as a statement that
the database should not have the object. An extension a bootstrap step installs
is the usual case — declaring it instead hands Ptah the object, and that
includes removing it.

`kind="schema"` declines everything in the schema it names. No table, key,
index, trigger, routine, enum, sequence, view, policy, row-level security
setting or grant there is removed, which leaves a schema another tool owns
whole. A table this schema does declare there is still compared with the
database.

Exports retain the reason and provenance of a limit. Both attributes use the
closed coverage vocabulary; an unknown token is refused. For example,
`reason="not-inspected" provenance="observed"` preserves an unread family
reported by an inspection.

The source parser recognizes common kinds and, when a command selects the YDB
provider, the YDB kinds `coordination_node`, `streaming_query`, `resource_pool`,
`resource_pool_classifier`, `secret`, `topic`, `external_data_source` and
`external_table`. Dots in pool and classifier names are literal characters. It
also recognizes the kinds an owner registers for state its read records and
does not model: the YDB provider's kinds `changefeed`, `column_table`,
`table_option` and `ttl`. A run that does not select the owner refuses its kinds by
name, here and in a document's `ptah:not-described` header.

A secret, a topic, an external data source or an external table is named by
its path relative to the database root, as YDB writes it: a slash separates
directories and a dot is part of a name.
`name="pg.pw"` is the secret `pg.pw` at the root, never `pw` in a directory
`pg`, and `name="ext/pg.pw"` is `pg.pw` in `ext`. A path written from the
server root, such as `/local/ext/pg.pw`, is refused. A YQL schema file takes the
same limit in its header, as `-- ptah:not-described secret "ext/pg.pw"` or
`-- ptah:not-described topic "app/events"`. An HCL document and an SQL file of
another dialect refuse these kinds, since neither can declare one.

A dotted limit such as `name="app.events"` differs from `app/events` only in
the separator. When the database holds no root object `app.events` and the
plan would drop `app/events`, the comparison is refused, since the source most
likely means to keep that object, and the refusal names the spelling
`app/events` that does.

Go export adds whole-family annotations when those namespaces were not
inspected. These annotations keep the generated source from claiming that
unread objects are absent. Repeated export preserves authored family and object
limits. Each generated file carries the limits, so reading one table file on
its own preserves them too. An export for YDB, or one that names no target,
writes them; an export for another target leaves them out, since that target
never holds these objects. Export refuses detailed inspection errors and
model definitions that the annotations cannot reproduce.

A kind this build does not know is refused
rather than ignored: a directive nothing understands reads as no directive at
all, and the absence it was protecting becomes a removal.

A serialized description says the same thing in its own grammar, as a directive
in the leading comment header:

```hcl illustration
// ptah:not-described extension "pg_trgm"
```

The two produce one plan. Which one fits depends on where the description lives,
not on what it means.

### `//ptah:schema:sequence`

Declares a standalone PostgreSQL sequence.

| Attribute | Required | Description |
| --- | --- | --- |
| `as` | No | Underlying integer type, such as bigint. |
| `cache` | No | CACHE size. CockroachDB keeps a cache per node or per session, and no attribute names which: a changed size keeps the scope the database holds. |
| `comment` | No | Sequence comment. |
| `cycle` | No | Enables CYCLE wrap-around. Exactly `true` or `false`; bare form allowed. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `if_not_exists` | No | Adds IF NOT EXISTS where supported. Exactly `true` or `false`; bare form allowed. |
| `increment` | No | INCREMENT BY value; must be non-zero. |
| `maxvalue` | No | MAXVALUE bound. |
| `minvalue` | No | MINVALUE bound. |
| `name` | Yes | Sequence name. |
| `owned_by` | No | Owning table.column association (OWNED BY). |
| `schema` | No | Target schema/namespace. |
| `start` | No | START WITH value. |

### `//ptah:schema:function`

Declares a database function.

| Attribute | Required | Description |
| --- | --- | --- |
| `body` | No | Function body SQL. |
| `comment` | No | Function comment. |
| `data_access` | No | SQL data access on MySQL and MariaDB: NO SQL, CONTAINS SQL, READS SQL DATA or MODIFIES SQL DATA; on a function, only when IMMUTABLE. Omitted means the one the volatility implies. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `language` | No | Function language. Omitted means the target's own: plpgsql on PostgreSQL, SQL on MySQL, MariaDB and SQL Server, PL/SQL on Oracle. |
| `leakproof` | No | Marks the function `LEAKPROOF`. Exactly `true` or `false`; bare form allowed. |
| `name` | Yes | Function name. |
| `parallel` | No | Parallel level: `SAFE`, `RESTRICTED` or `UNSAFE`. |
| `params` | No | Function parameter list. |
| `returns` | No | Return type. |
| `schema` | No | Target schema/namespace. |
| `security` | No | Security mode: DEFINER or INVOKER. Omitted means the target's own: INVOKER on PostgreSQL and SQL Server, DEFINER on MySQL, MariaDB and Oracle. |
| `settings` | No | Routine configuration settings, `name=value`, separated by `;`. |
| `sql_mode` | No | The sql_mode the function runs with on MySQL and MariaDB, which create it under that mode. Omitted leaves the mode the server holds; an empty value is the mode that names no mode. |
| `strict` | No | Marks the function `STRICT`. Exactly `true` or `false`; bare form allowed. |
| `volatility` | No | Volatility class. |

`strict` makes the function return NULL without running its body when any
argument is NULL. PostgreSQL also spells it `RETURNS NULL ON NULL INPUT`, and
`false` is `CALLED ON NULL INPUT`, the server's default, which is left out of the
rendered statement.

`leakproof` and `parallel` decide how the query planner may use the routine, and
the first decides it across a security boundary: a filter using a leakproof
function may be pushed past a row-level-security predicate, so a function marked
leakproof by mistake can reveal rows a policy withholds. PostgreSQL reserves the
attribute for a superuser for that reason. `UNSAFE` is the server's default and
is left out of the rendered statement, so a routine that states no level renders
as it did; a level that is none of the three is refused at parse time rather
than read as a default, because neither direction of that guess is safe.

`settings` pins the routine's own configuration, and `search_path` is the entry
that matters: a `SECURITY DEFINER` routine without one resolves unqualified
names through whatever the caller had set.

`schema` places the routine in a named schema, and is also accepted on
`view` and `matview`. A function, view or materialized view carries its schema
inside its NAME rather than in a field of its own — `schema="app" name="fn"`
becomes `app.fn` — which is the same spelling the `atlas.hcl` frontend produces
for these three kinds, and what the renderers split back apart when they emit
DDL. A declaration naming no schema keeps its name exactly as written.

### `//ptah:schema:procedure`

Declares a stored procedure: a routine that returns nothing and is invoked with `CALL`.

A procedure is the same catalog object as a function with one property removed, so it takes
the same attributes minus `returns`. Declaring `returns` is refused rather than ignored:
`CREATE PROCEDURE ... RETURNS` does not parse on either engine that has procedures, and
accepting the attribute would mean a declaration that says one thing while the database holds
another.

```go
//ptah:schema:procedure name="archive_tenant" params="tenant_id integer" language="sql" body="DELETE FROM tenants WHERE id = tenant_id"
type ArchiveTenant struct{}
```

| Attribute | Required | Description |
| --- | --- | --- |
| `body` | No | Procedure body SQL. |
| `comment` | No | Procedure comment. |
| `data_access` | No | SQL data access on MySQL and MariaDB: NO SQL, CONTAINS SQL, READS SQL DATA or MODIFIES SQL DATA. Omitted means the one the volatility implies. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `language` | No | Procedure language. Omitted means the target's own: plpgsql on PostgreSQL, SQL on MySQL, MariaDB and SQL Server, PL/SQL on Oracle. |
| `name` | Yes | Procedure name. |
| `params` | No | Procedure parameter list. |
| `schema` | No | Target schema/namespace. |
| `security` | No | Security mode: DEFINER or INVOKER. Omitted means the target's own: INVOKER on PostgreSQL and SQL Server, DEFINER on MySQL, MariaDB and Oracle. |
| `settings` | No | Routine configuration settings, written as `name=value` pairs separated by semicolons. |
| `sql_mode` | No | The sql_mode the procedure runs with on MySQL and MariaDB, which create it under that mode. Omitted leaves the mode the server holds; an empty value is the mode that names no mode. |
| `volatility` | No | Volatility class. |

### `//ptah:schema:aggregate`

Declares a user-defined aggregate on PostgreSQL and YugabyteDB. Leaving out an
option asks for its default. See
[user-defined aggregates](../../databases/postgresql/#user-defined-aggregates).

```go
//ptah:schema:aggregate name="sum_of_squares" params="x double precision" state_func="add_square" state_type="double precision" initial_value="0"
type SumOfSquares struct{}
```

| Attribute | Required | Description |
| --- | --- | --- |
| `combine_func` | No | Function that joins two states. |
| `comment` | No | Aggregate comment. |
| `deserial_func` | No | Function that reads a state back from bytea. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means PostgreSQL and YugabyteDB. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `final_func` | No | Function that computes the result from the state. |
| `final_func_extra` | No | Passes the final function the arguments as NULLs. Exactly `true` or `false`; bare form allowed. |
| `final_func_modify` | No | What the final function does to the state: READ_ONLY, SHAREABLE or READ_WRITE. |
| `hypothetical` | No | Makes an ordered-set aggregate a hypothetical-set one. Exactly `true` or `false`; bare form allowed. |
| `initial_value` | No | Text of the first state; omitted for NULL. |
| `moving_final_func` | No | Final function of the moving-aggregate mode. |
| `moving_final_func_extra` | No | Passes the moving final function the arguments as NULLs. Exactly `true` or `false`; bare form allowed. |
| `moving_final_func_modify` | No | What the moving final function does to the state: READ_ONLY, SHAREABLE or READ_WRITE. |
| `moving_initial_value` | No | Text of the first moving state; omitted for NULL. |
| `moving_inverse_func` | No | Function that takes a row out of the moving state. |
| `moving_state_func` | No | State transition function of the moving-aggregate mode. |
| `moving_state_size` | No | Approximate size of the moving state in bytes. |
| `moving_state_type` | No | Type of the moving state. |
| `name` | Yes | Aggregate name. |
| `parallel` | No | Parallel safety: SAFE, RESTRICTED or UNSAFE, the default. |
| `params` | No | Argument list, such as `x double precision`; omitted for an aggregate over no argument. An ordered-set aggregate writes ORDER BY in it. |
| `schema` | No | Schema of the aggregate. |
| `serial_func` | No | Function that writes a state of the type internal as bytea. |
| `sort_operator` | No | Operator whose first row in its order the aggregate returns, such as `>`. |
| `state_func` | Yes | State transition function. |
| `state_size` | No | Approximate size of the state in bytes. |
| `state_type` | Yes | Type of the state. |

### `//ptah:schema:trigger`

Declares a database trigger.

| Attribute | Required | Description |
| --- | --- | --- |
| `body` | No | Trigger body SQL. Required when `execute_function` is absent. |
| `comment` | No | Trigger comment. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `disabled` | No | Creates the trigger disabled, so that it does not fire. Oracle. |
| `event` | Yes | Trigger event, such as INSERT or UPDATE. |
| `execute_function` | No | Name of the function the trigger runs. PostgreSQL family. |
| `follows` | No | Trigger that runs immediately before this trigger. MySQL and MariaDB. |
| `for` | No | Trigger granularity; defaults to ROW. |
| `function_arguments` | No | JSON array of text arguments passed to the function. PostgreSQL family. |
| `function_reference` | No | Name of the function that holds an inline body. PostgreSQL family. |
| `name` | Yes | Trigger name. |
| `new_alias` | No | Name the body and the WHEN condition give the new row (REFERENCING NEW AS name). Oracle. |
| `new_table` | No | Transition table holding the rows after the change (REFERENCING NEW TABLE). PostgreSQL family. |
| `old_alias` | No | Name the body and the WHEN condition give the old row (REFERENCING OLD AS name). Oracle. |
| `old_table` | No | Transition table holding the rows before the change (REFERENCING OLD TABLE). PostgreSQL family. |
| `sql_mode` | No | The sql_mode the trigger runs with on MySQL and MariaDB, which create it under that mode. Omitted leaves the mode the server holds; an empty value is the mode that names no mode. |
| `table` | Yes | Target table or view. |
| `timing` | Yes | Trigger timing, such as BEFORE or AFTER. |
| `when` | No | WHEN condition; the trigger fires only where it is true. PostgreSQL family and Oracle. |

On SQLite and PostgreSQL, write `body` as statements or as a `BEGIN ... END`
block. Ptah wraps bare statements and terminates the last one if needed.
Separate statements inside the body with semicolons.

Write `function_arguments` as a quoted JSON array of strings. For example,
`function_arguments="[\"first\",\"two, words\"]"` passes two arguments.

### `//ptah:schema:view`

Declares a database view.

| Attribute | Required | Description |
| --- | --- | --- |
| `body` | Yes | View SELECT body. |
| `depends_on` | No | Comma-separated objects this view must be created after. |
| `comment` | No | View comment. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `name` | Yes | View name. |
| `options` | No | Comma-separated PostgreSQL view options, `name=value`, such as `security_invoker=true`; a bare name is true. PostgreSQL family. |
| `owner` | No | The role that owns the view. PostgreSQL family. Omitted, the owner is not managed. See [View and materialized view owners](../../databases/postgresql/#view-and-materialized-view-owners). |
| `schema` | No | Target schema/namespace. |
| `security` | No | MySQL and MariaDB SQL SECURITY mode: `DEFINER` or `INVOKER`. Omitted, it is `DEFINER`, and a plan that would change a view held as `INVOKER` that way is [refused](../../databases/mysql/#view-security). |
| `with_check` | No | The view's check option: `true` or `cascaded` for WITH CHECK OPTION, `local` for WITH LOCAL CHECK OPTION, `false` for none. Any other value is refused. |

`options` states every option the view holds. The plan removes a false option
the database holds and the declaration leaves out, and [refuses to
remove](../../databases/postgresql/#a-security-option-the-declaration-leaves-out)
one held on: write `security_invoker=false` for that. See [View options and storage parameters](../../databases/postgresql/#view-options-and-storage-parameters)
for how they are compared and which engines take them.

```go
//ptah:schema:view name="order_report" body="SELECT id, amount FROM orders" options="security_invoker=true,security_barrier"
type OrderReport struct{}
```

### `//ptah:schema:matview`

Declares a materialized view. An index on the same struct belongs to this
view even if another package declares a struct with the same Go name.

| Attribute | Required | Description |
| --- | --- | --- |
| `body` | Yes | Materialized view SELECT body. |
| `depends_on` | No | Comma-separated objects this view must be created after. |
| `comment` | No | Materialized view comment. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `name` | Yes | Materialized view name. |
| `options` | No | Comma-separated PostgreSQL storage parameters, `name=value`, such as `fillfactor=70`. PostgreSQL family. |
| `owner` | No | The role that owns the materialized view, as on `//ptah:schema:view`. PostgreSQL family. |
| `schema` | No | Target schema/namespace. |
| `refresh` | No | ClickHouse refresh schedule, as ClickHouse spells it. See below. |

`options` states the materialized view's storage parameters as a view's
`options` states its options. A change to them alone is made in place, and the
view keeps its rows.

`refresh` carries a ClickHouse **scheduled** materialized view's schedule, in
the engine's own words: `every 1 hour`, `after 30 minute`,
`every 1 day offset 2 hour randomize for 30 minute append`. Omitting it leaves
an ordinary materialized view, maintained by inserts into its source.

The server rewrites intervals — `every 60 minute` is stored as `EVERY 1 HOUR` —
so the declaration is normalized to the stored spelling when it is parsed. Any
spelling of the same schedule converges. A schedule the server would refuse is
refused here instead: an interval mixing calendar units with clock units, a
zero interval, or `offset` on an `after` schedule.

It is a ClickHouse setting of the view and only that. It reaches ClickHouse
alone: a PostgreSQL or Oracle view rendered from the same declaration has no
schedule, and nothing reports one as dropped. Because a Go source states every
view's schedule, a view declared without `refresh` asks for a plain view, and
a schedule the server holds for it is removed. A changed schedule is applied
with `MODIFY REFRESH`; gaining or losing a schedule, or its `append`, replaces
the view. [ClickHouse](../../databases/clickhouse/) has the details.

It is not the retired cross-dialect strategy below, which described an
operation rather than state:

`refresh_strategy` is not an attribute. Ptah does not refresh materialized
views: one is populated when it is created, a changed `body` is reconciled as a
drop and a create that populates it again, and it goes stale only when its
source data changes, which schema reconciliation cannot observe. Refresh from
your own scheduler.

An annotation that still declares it is refused while the source file is
parsed, with that reason, on every dialect -- including the bare form with no
value, and including a view scoped away from the current target by `dialects`.
The name stays recognized so the refusal explains itself instead of reading as
a misspelling.

## Security

### `//ptah:schema:role`

Declares a database role.

| Attribute | Required | Description |
| --- | --- | --- |
| `comment` | No | Role comment. |
| `create_db` | No | Alias for `createdb`. Exactly `true` or `false`; bare form allowed. |
| `create_role` | No | Alias for `createrole`. Exactly `true` or `false`; bare form allowed. |
| `createdb` | No | Allows database creation. Exactly `true` or `false`; bare form allowed. |
| `createrole` | No | Allows role creation. Exactly `true` or `false`; bare form allowed. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `group` | No | Declares a group, which never logs in and has members. YDB only. Exactly `true` or `false`; bare form allowed. |
| `inherit` | No | Controls role inheritance; defaults to true. Exactly `true` or `false`; bare form allowed. |
| `login` | No | Creates the role with LOGIN. Exactly `true` or `false`; bare form allowed. |
| `member_of` | No | Comma-separated groups the role is a member of. A group may carry membership options in parentheses, such as readers(admin;inherit=false;set=true). A role that states the attribute, even empty, loses a membership the server holds in another declared role and the list leaves out; a role without it keeps every membership the server holds. |
| `name` | Yes | Role name. |
| `password` | No | Role password, a password hash, or `$PTAH_SECRET_<NAME>` to read it from that variable. Ptah never prints it; statements name the variable it is read from. See [Role passwords](../../databases/postgresql/#role-passwords). |
| `replication` | No | Allows replication. Exactly `true` or `false`; bare form allowed. |
| `reset_settings` | No | Comma-separated settings to take away with `ALTER ROLE ... RESET`, such as `work_mem, app.tenant`. PostgreSQL only. |
| `settings` | No | Configuration defaults the role logs in with, `name = value` separated by semicolons, each value written in SQL: `statement_timeout = '30s'; search_path = '$user', public`. PostgreSQL only. |
| `superuser` | No | Creates the role as SUPERUSER. Exactly `true` or `false`; bare form allowed. |

A membership option in `member_of` written alone is true, as in
`readers(admin)`; written with a value, the value is exactly `true` or
`false`, and `admin=TRUE` or `admin=1` is refused.

`settings` and `reset_settings` manage only the settings they name: a setting
the role holds and neither attribute names stays as the server holds it. A
value with a unit is a string literal, `'30s'`. See
[Role settings](../../databases/postgresql/#role-settings).

Most of these attributes are PostgreSQL-family notions. A ClickHouse role
carries none of them — `system.roles` is `(name, id, storage)` — so declaring
`password`, `login`, `superuser`, `createdb`, `createrole`, or `replication`
for a ClickHouse target is refused rather than dropped, and `comment` is
emitted as a leading SQL comment because the engine cannot store one. See
[ClickHouse roles and grants](../../databases/clickhouse/#roles-and-grants).
A MySQL or MariaDB role carries none of them either, and the same attributes
are refused there. `inherit="false"` is refused too: a role on those engines
always passes on the privileges of the roles granted to it. See
[MySQL and MariaDB](../../databases/mysql/). On CockroachDB,
`superuser="true"` and `inherit="false"` are refused, because a CockroachDB
role is a superuser only as a member of `admin` and always inherits. See
[CockroachDB and YugabyteDB](../../databases/distributed/).

`member_of` names the groups a role joins on PostgreSQL, MySQL 8, ClickHouse,
SQL Server, Oracle and YDB. A group may be followed by the options of the membership in parentheses,
separated by semicolons: `member_of="readers(admin), writers(inherit=false;set=false)"`.
An option written without a value is true. `admin` is `WITH ADMIN OPTION` and
is held on PostgreSQL, MySQL 8, ClickHouse and Oracle. `inherit` and `set` are held on
PostgreSQL 16 and later. A target that cannot hold a stated option refuses the
declaration, rather than leaving the option out. A role that states
`member_of`, even as `member_of=""`, loses a membership the server holds in
another declared role and the list leaves out; a role without the attribute
keeps every membership the server holds, so deleting the attribute revokes
nothing. See
[Role memberships](../../databases/postgresql/#role-memberships).

On YDB a role is a user, and `group="true"` declares a group instead. A user
takes `login` and `password`; a group takes neither. `member_of` names the
groups a user or a group joins, a group of the cluster's own such as
`DATA-READERS` included. The other attributes are refused, and so is a name
holding anything but lower-case letters and digits. See
[YDB users, groups and permissions](https://github.com/stokaro/ptah-ydb-plugin#common-objects).

### `//ptah:schema:grant`

Use one target attribute per grant or revoke. To name table `t` in schema
`app`, write `on_table="app.t"`.

Declares database grants.

| Attribute | Required | Description |
| --- | --- | --- |
| `columns` | No | Comma-separated columns of `on_table` the privileges are limited to, such as `state,decided_at`. PostgreSQL, MySQL, MariaDB and SQL Server. |
| `comment` | No | Grant comment. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `grant_option` | No | Alias for `with_option`. Exactly `true` or `false`; bare form allowed. |
| `on_async_replication` | No | Target async replication, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_coordination_node` | No | Target coordination node, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_database` | No | Targets the database itself: on MySQL and MariaDB the database the session selects, as `GRANT ... ON *` names it. YDB, MySQL and MariaDB. Exactly `true` or `false`; bare form allowed. |
| `on_external_data_source` | No | Target external data source, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_external_table` | No | Target external table, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_function` | No | Target function with its argument types, such as `purge(uuid)`. PostgreSQL, MySQL and MariaDB; MySQL and MariaDB name a routine by its name alone, so the parentheses stay empty, as in `purge()`. |
| `on_procedure` | No | Target procedure with its argument types, such as `archive(uuid)`. PostgreSQL, MySQL and MariaDB; MySQL and MariaDB name a routine by its name alone, so the parentheses stay empty, as in `archive()`. |
| `on_resource_pool` | No | Target resource pool, named by its name alone, such as `batch`: a pool belongs to the database, not to a directory. YDB only. |
| `on_schema` | No | Target schema. |
| `on_secret` | No | Target secret, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_sequence` | No | Target sequence. |
| `on_streaming_query` | No | Target streaming query, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_table` | No | Target table. |
| `on_topic` | No | Target topic, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_transfer` | No | Target transfer, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `privilege` | No | Privilege or comma-separated privileges. |
| `privileges` | No | Alias for `privilege`. |
| `role` | No | Target role. |
| `with_option` | No | Adds WITH GRANT OPTION where supported. Exactly `true` or `false`; bare form allowed. |

A function or procedure is named with its argument types in parentheses,
because PostgreSQL tells overloads apart by them. A name without them is
refused while the file is parsed.

On ClickHouse a grant names one scope, and `on_table` must be qualified as
`database.table` because rendering is offline and has no current database to
resolve a bare name against. `on_sequence`, wildcard scopes and column-scoped
privileges such as `SELECT(id)` are refused, as is declaring the same privilege
on both `db.*` and `db.t` — the server would absorb the narrower grant, so the
pair could never converge. `role` must name a role the same schema declares,
because ClickHouse resolves a grantee across users and roles and a user of that
name would win. Privilege names the server rewrites on the way in — `ALL`,
`CREATE`, `DROP`, `SYSTEM` and the rest — are refused too, because they never
read back as written. See
[ClickHouse roles and grants](../../databases/clickhouse/#roles-and-grants).

On YDB a grant is on the database (`on_database="true"`), a directory
(`on_schema`), a table or a view (`on_table`), or a topic, a coordination node,
a secret, an external data source, an external table, an async replication, a
transfer or a streaming query (`on_topic`, `on_coordination_node`,
`on_secret`, `on_external_data_source`, `on_external_table`,
`on_async_replication`, `on_transfer`, `on_streaming_query`), each named as
`on_table` names a table, such as `app.events`. A resource pool
(`on_resource_pool`) belongs to the database and is named by its name alone,
such as `batch`. A privilege is a YDB permission, by its
name, such as `ydb.granular.select_row`, or as `GRANT` spells it, such as
`SELECT ROW`. `with_option` is refused: YDB records the grant option as a
permission of its own, so grant `ydb.access.grant` instead.

### `//ptah:schema:revoke`

Declares privileges a role must not hold, including ones it holds without a
grant: the `EXECUTE` every new function gives `PUBLIC`, or what `ALTER DEFAULT
PRIVILEGES` gives a role on a new table.

| Attribute | Required | Description |
| --- | --- | --- |
| `columns` | No | Comma-separated columns of `on_table` the privileges are limited to, such as `state,decided_at`. PostgreSQL, MySQL, MariaDB and SQL Server. |
| `comment` | No | Comment. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `on_async_replication` | No | Target async replication, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_coordination_node` | No | Target coordination node, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_database` | No | Targets the database itself: on MySQL and MariaDB the database the session selects, as `GRANT ... ON *` names it. YDB, MySQL and MariaDB. Exactly `true` or `false`; bare form allowed. |
| `on_external_data_source` | No | Target external data source, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_external_table` | No | Target external table, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_function` | No | Target function with its argument types, such as `purge(uuid)`. PostgreSQL, MySQL and MariaDB; MySQL and MariaDB name a routine by its name alone, so the parentheses stay empty, as in `purge()`. |
| `on_procedure` | No | Target procedure with its argument types, such as `archive(uuid)`. PostgreSQL, MySQL and MariaDB; MySQL and MariaDB name a routine by its name alone, so the parentheses stay empty, as in `archive()`. |
| `on_resource_pool` | No | Target resource pool, named by its name alone, such as `batch`: a pool belongs to the database, not to a directory. YDB only. |
| `on_schema` | No | Target schema. |
| `on_secret` | No | Target secret, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_sequence` | No | Target sequence. |
| `on_streaming_query` | No | Target streaming query, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_table` | No | Target table. |
| `on_topic` | No | Target topic, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `on_transfer` | No | Target transfer, its name qualified by its directory as `on_table` names a table, such as `app.events`. YDB only. |
| `privilege` | No | Privilege or comma-separated privileges. |
| `privileges` | No | Alias for `privilege`. |
| `role` | Yes | Role the privileges are taken from; `PUBLIC` names every role. |

```go
//ptah:schema:revoke role="PUBLIC" privilege="EXECUTE" on_function="purge_workspace(uuid)"
//ptah:schema:grant role="app" privilege="EXECUTE" on_function="purge_workspace(uuid)"
type AccessControl struct{}
```

Ptah plans the `REVOKE` whenever the database holds the privilege, and in the
same plan that creates the object, since the privilege arrives with it. The
same privilege declared both granted and revoked to one role on one object is
refused: annotations have no order, so neither declaration could win. A grant
of a privilege beside a revoke of `ALL` on the same object is accepted: the
role keeps that privilege and nothing else.

### `//ptah:schema:defaultprivilege`

Declares a PostgreSQL default privilege: what a grantee receives on objects a
named role creates, in a named schema or in every schema. It is
`ALTER DEFAULT PRIVILEGES`, and no other engine has the statement.

| Attribute | Required | Description |
| --- | --- | --- |
| `comment` | No | Default privilege comment. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `for_role` | Yes | Role whose newly created objects the privileges apply to. |
| `grantable` | No | The subset of `privileges` carrying `WITH GRANT OPTION`. |
| `grantee` | Yes | Role receiving the privileges; `PUBLIC` names every role. |
| `object_type` | Yes | `TABLES`, `SEQUENCES`, `FUNCTIONS` or `TYPES`, and without `schema` also `SCHEMAS` or `LARGE OBJECTS`. |
| `privileges` | No | Comma-separated privileges, such as `SELECT,INSERT`. Required unless `revoked` is set. |
| `revoked` | No | Comma-separated privileges the grantee must not hold by default, such as `INSERT,UPDATE`; `ALL` names every privilege of the object type. A name also in `privileges` is refused. |
| `schema` | No | Schema the default applies in. Left out, the directive is the global default, which applies in every schema. |

Put this directive on a holder struct. Ptah refuses it at file level.

```go
//ptah:schema:defaultprivilege for_role="app_owner" schema="app" object_type="TABLES" grantee="app_reader" privileges="SELECT,INSERT" grantable="INSERT"
type AccessControl struct{}
```

The object's identity is `for_role`, `schema`, `object_type` and `grantee`
together. Two declarations differing only in `for_role` are two objects:
PostgreSQL enforces the grantor and refuses the statement from a role that is
not a member of it.

`grantable` names a subset of `privileges`, not a second list. Grantability is
recorded per privilege, so one identity granted `SELECT` plainly and `INSERT
WITH GRANT OPTION` reads back from the catalog as two rows. A name in
`grantable` that is absent from `privileges` is refused while the file is
parsed, rather than kept as a declaration nothing can render.

`object_type` accepts those keywords and nothing else; any other value is
refused at parse time. Without `schema` the directive declares the global
default, `ALTER DEFAULT PRIVILEGES` without `IN SCHEMA`, which applies in every
schema and starts from the built-in default:

```go
//ptah:schema:defaultprivilege for_role="app_owner" object_type="FUNCTIONS" grantee="PUBLIC" revoked="EXECUTE"
type NoPublicExecute struct{}
```

`SCHEMAS` and `LARGE OBJECTS` exist only in that form, so either one with a
`schema` is refused. See
[global default privileges](../../databases/postgresql/#global-default-privileges)
for how the comparison treats the built-in default.

### `//ptah:schema:rls:enable`

Enables row-level security on a table.

| Attribute | Required | Description |
| --- | --- | --- |
| `comment` | No | RLS enablement comment. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `force` | No | Apply the table's policies to its owner too. Exactly `true` or `false`; bare form allowed. |
| `table` | No | Target table. |

Enabling row-level security leaves the table's owner exempt from every policy on
it. `force="true"` adds `ALTER TABLE ... FORCE ROW LEVEL SECURITY`, which binds
the owner as well. The two are separate flags on the relation, so the render
emits two statements.

### `//ptah:schema:rls:policy`

Declares a row-level security policy. A bare table name on a policy or an
enablement directive refers to the declaring struct's table if its name
matches. Otherwise the name must identify a single table in the file. Without
`table`, either directive secures the struct's own table, and one in a comment
of the file is refused.

| Attribute | Required | Description |
| --- | --- | --- |
| `as` | No | `PERMISSIVE` (the default) or `RESTRICTIVE`. |
| `comment` | No | Policy comment. |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means every dialect. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `for` | No | Policy command, such as ALL or SELECT. |
| `name` | Yes | Policy name. |
| `table` | No | Target table. |
| `to` | No | Comma-separated roles; omitted means PUBLIC on PostgreSQL. |
| `using` | No | USING expression. |
| `with_check` | No | WITH CHECK expression. |

A row passes when at least one permissive policy admits it and every restrictive
policy admits it, so the two combine differently and neither substitutes for the
other. `PERMISSIVE` is the server's default and is left out of the rendered
statement. Any value other than the two is refused at parse time rather than
read as the default: permissive is the weaker of the two, so a misspelled
`RESTRICTIVE` folded into it would grant the access the policy was written to
withhold.

A policy scoped to SQL Server alone, `dialects="sqlserver"`, is a SQL Server
security policy. Its `using` is a filter predicate and its `with_check` a
block predicate, each a call of a two-part inline table-valued function such
as `dbo.fn_tenant(tenant_id)`. `for` names the block predicate's operation,
`INSERT`, `UPDATE` or `DELETE`, and `ALL` or no `for` covers every write.
Annotations that name one policy on several tables are its predicates on each
table. SQL Server has no form for a `to` list, `as="RESTRICTIVE"`, a comment,
`for="SELECT"` or an inline expression, so each is refused while the file is
parsed, and so is an `rls:enable` scoped to SQL Server, which has no table
switch, and a scope naming SQL Server beside another dialect. See
[SQL Server](../../databases/sqlserver/#limitations).

A ClickHouse row policy is not declared here: a policy or an enablement scoped
to ClickHouse is refused while the file is parsed. Declare one with
[`//ptah:schema:rowpolicy`](#ptahschemarowpolicy).

### `//ptah:schema:rowpolicy`

Declares a ClickHouse row policy: a filter on the rows of one table that the
users and roles it names may read. The directive binds the policy to
ClickHouse, so another target leaves it out. See
[ClickHouse](../../databases/clickhouse/#row-policies).

| Attribute | Required | Description |
| --- | --- | --- |
| `name` | Yes | Policy name, unique on its table. |
| `table` | Yes | Table the policy filters, optionally database-qualified. |
| `using` | No | Filter condition. Omitted, the policy admits every row to the users it names. |
| `to` | No | Users and roles: names, `ALL`, `ALL EXCEPT` names, or `NONE`. Omitted, the policy applies to nobody. |
| `as` | No | `PERMISSIVE`, the default, or `RESTRICTIVE`. |

A user reads the rows that pass at least one permissive policy and every
restrictive one. A `with_check` attribute is refused: ClickHouse parses
`WITH CHECK` and discards it, so the policy would filter reads and leave
writes open.

### `//ptah:schema:settingsprofile`

Declares a ClickHouse settings profile. `settings` takes the list as SQL writes it
after `SETTINGS`. See [settings profiles](../../databases/clickhouse/#settings-profiles).

```go
//ptah:schema:settingsprofile name="analyst_limits" settings="max_memory_usage = 10000000000 CONST, max_threads = 8" inherit="base" to="analyst"
type Access struct{}
```

| Attribute | Required | Description |
| --- | --- | --- |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means ClickHouse. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `inherit` | No | Comma-separated settings profiles to inherit, a later one winning over an earlier one. |
| `name` | Yes | Settings profile name. |
| `settings` | No | Settings with their constraints, as SQL writes them: `max_memory_usage = 10000000000 MAX 20000000000 CONST, readonly = 2`. |
| `to` | No | Users and roles the profile applies to: names, ALL, ALL EXCEPT names, or NONE. Omitted, it applies to nobody. |

### `//ptah:schema:namedcollection`

Declares a ClickHouse named collection. `items` takes the list as SQL writes it after
`AS`. Keep a value out of the source code with `$PTAH_SECRET_NAME`, which reads it
from the environment variable of that name. See
[named collections](../../databases/clickhouse/#named-collections).

```go
//ptah:schema:namedcollection name="orders_db" items="host = 'orders.internal', password = $PTAH_SECRET_ORDERS_PASSWORD NOT OVERRIDABLE"
type Integrations struct{}
```

| Attribute | Required | Description |
| --- | --- | --- |
| `dialects` | No | Comma-separated target dialects this object belongs to; omitted means ClickHouse. See [Scoping an object to dialects](#scoping-an-object-to-dialects). |
| `items` | Yes | Keys and values as SQL writes them: `host = 'db', password = $PTAH_SECRET_DB_PASSWORD NOT OVERRIDABLE`. `$PTAH_SECRET_NAME` reads the value from the environment variable of that name. |
| `name` | Yes | Named collection name. |

## Reference data

### `//ptah:schema:data`

Declares external reference/seed row data for a table.

| Attribute | Required | Description |
| --- | --- | --- |
| `file` | Yes | Path to the YAML row-data file, relative to the Go source file. |
| `key` | Yes | Comma-separated key column(s) forming each row's identity. |
| `schema` | No | Database schema the table belongs to. |
| `table` | Yes | Target table the rows belong to. |

Several annotations can name one table, each with a file of its own. Their rows
are one row set, so they must state the same `key` and declare each row once.

## Editor support

The repository ships `ptah-ls`, a language server for `//ptah` annotations
in Go source. It speaks the Language Server Protocol over stdio and provides
hover documentation, attribute completion, and diagnostics backed by the same
directive metadata as this page. Build it from the repository root:

```bash
go build -o bin/ptah-ls ./cmd/ptah-ls
```

To run the [Visual Studio Code sample](../../extend/editor-and-shell/) from
the repository root, run `npm install --prefix editors/vscode` and
`code --extensionDevelopmentPath="$PWD/editors/vscode" .`. In a trusted
workspace, set `ptah.languageServer.path` to the executable if it is outside
`PATH`. Any other
LSP-capable editor can run `ptah-ls` directly as a stdio language server.

Serve mode takes no arguments. `ptah-ls version` and `ptah-ls --version` print
build metadata and exit; anything else on the command line is a usage error and
exits `2`. Earlier releases silently discarded arguments and started serving
anyway, so an editor configuration that passes a document or workspace path now
fails loudly instead of appearing to work.

## Next steps

- Modeling a schema with these directives: [Go annotations](../../schema/go-annotations/).
- Declaring rows, not only structure: [Reference data](../../versioned/reference-data/).
- Checking which features your dialect supports: [Capabilities](../capabilities/).
