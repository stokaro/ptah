---
title: DBML
description: Read a DBML document as a desired schema, and write any Ptah schema back out as canonical DBML.
type: how-to
audience:
  - "schema-author"
readerQuestion: "How do I read a DBML document as a desired schema, and write any Ptah schema back out as canonical DBML?"
goal: "Round-trip a desired schema through canonical DBML."
sourceOfTruth:
  - "internal/cli/schema"
  - "internal/schemaload"
generated: false
overlaps: []
disposition: keep
sourceMode: static-file-only
---

[DBML](https://dbml.dbdiagram.io/) is a compact way to write down tables,
columns, enums, indexes and relationships. Ptah reads it as a desired schema and
writes it back out, so a diagram-as-code document and a database can be the same
thing rather than two descriptions that drift.

```text
DBML  ->  Ptah  ->  reviewed migration plan  ->  database
database  ->  Ptah  ->  DBML
```

DBML is a format adapter around Ptah's own schema model. It is not a second
planner, there is no DBML-to-SQL shortcut, and nothing here runs Node.js or a
subprocess — the grammar is read in Go.

## Read a document

A `.dbml` file is a schema source like any other, so every command that takes
`--schema-file` accepts one:

```bash
ptah schema validate --schema-file ./schema.dbml --dialect postgres
ptah schema render   --schema-file ./schema.dbml --dialect postgres
ptah schema plan     --schema-file ./schema.dbml --db-url "$DATABASE_URL" --dry-run
ptah migrations generate --schema-file ./schema.dbml --db-url "$DATABASE_URL" \
  --migrations-dir ./migrations
```

## Write one

```bash
ptah schema export  --schema-file ./schema.hcl --to dbml --output ./schema.dbml
ptah schema inspect --db-url "$DATABASE_URL" --format dbml > schema.dbml
```

Both write the same canonical form: LF endings, one trailing newline, and an
order that comes from the schema rather than from a map. Two exports of one
schema are the same bytes, so a checked-in `.dbml` file diffs cleanly.

Ptah quotes SQL types with spaces or a schema as one DBML type name.
It writes `app.kind` as `"app.kind"` so the reader keeps the qualifier.
Likewise,
`timestamp with time zone` appears as `"timestamp with time zone"` and reads
back as the same SQL type.

Columns keep the order they were declared in. Enums, tables, indexes and
references are sorted by identity — the order a schema states for its columns is
part of what it says, and the others carry no order to preserve.

## What a document can say

| DBML | Ptah |
| --- | --- |
| `Table`, with `schema.name` | a table, in that schema |
| a column, with its type | a column |
| `pk`, `increment`, `unique`, `not null` | the matching column property |
| `default: 'text'`, `default: -1` or `default: -1.5` | a literal default |
| `default: null` | no default, so an omitted value is SQL `NULL` for a nullable column |
| ``default: `expr` `` | an expression default |
| `note:` and `Note:` | a column or table comment |
| `Indexes { … }` with `unique`, `type`, `name` | an index |
| `Indexes { (a, b) [pk] }` | a composite or named primary key |
| `Ref` and `[ref: > table.column]` | a foreign key, with `delete:` / `update:` |
| `Ref: t.(a, b) > p.(a, b)` | a composite foreign key |
| ``Checks { `expr` }`` and ``check: `expr` `` | a CHECK constraint |
| `Enum` | an enum type |

A primary key `name` is refused on ClickHouse, whose grammar has no named
primary key. Created there, the key would lose the name without a word. MySQL
and MariaDB accept the name, as their grammar does, and the server names the
key `PRIMARY`.

A `Ref` may come before its tables. Either endpoint can use a table
alias, such as `U.id` for `Table users as U`. Inline references accept
`>`, `-` and `<`. With `[ref: < posts.author]` on `users.id`, the foreign
key belongs to `posts.author`. A table's `headercolor: #3498DB` affects
only the diagram. Ptah reports it and enum value notes as unapplied.
A table header such as `Table users [note: 'All users']` sets the table comment.
The names `note`, `indexes` and `checks` can also name columns. A column can
use a qualified type such as `app.status` or a type with quoted arguments
such as `enum('a','b')`.

Write an index expression in backticks, alone or with other keys, as in
``Indexes { (tenant_id, `lower(email)`) [unique] }``. A primary key needs
column names. In quoted names and enum values, double a literal double quote.

A **literal default and an expression default stay apart** in both directions.
`default: 'now()'` is the six-character string; ``default: `now()` `` is the
call. For a default containing the four characters `null`, write
`default: 'null'`.

## What it cannot

DBML describes tables, columns, enums, indexes, checks and references,
composite keys included. It has no syntax for views, materialized views,
functions, procedures, triggers, sequences, domains, composite types, ranges, policies, roles, extensions,
synonyms, extended properties, hypertables, continuous aggregates or virtual
tables. Inside the keys it does write, it has no spelling for an EXCLUDE
constraint, DEFERRABLE, MATCH FULL or PARTIAL, NOT ENFORCED, INCLUDE columns or
NULLS NOT DISTINCT. A UNIQUE constraint over columns is written as a unique
index, the only way DBML says a rule over more than one column is unique, so it
reads back as an index.

Ptah skips indexes with predicates so that a partial unique index cannot
become a unique index over every row. It also skips unique indexes when
dropping a prefix length, operator class or key collation could change
which values count as equal. A unique key on a column with a collation
is omitted too. A unique expression index is omitted if any column of
its table has a collation, since the expression can inherit it. The export warns about these losses, index
sort order, generated column expressions and column collations. An expression
default or index expression with a backtick or line break cannot fit between
DBML backticks. Ptah warns and skips the default or the entire index.

DBML has no spelling for YDB's native objects, such as topics, coordination
nodes and secrets, or for its table settings, such as TTL, changefeeds, column
families and partitioning, which the YDB provider reads.

DBML also has no lossless spelling for Ptah API export metadata: `api_name`,
`openapi_name`, `graphql_name`, `proto_name`, `api_type`, and `api_expose` are
not DBML settings. Ptah deliberately does not hide them in `note:` text or
presentation settings, because another DBML reader would not recover the same
contract. An attempted table or column setting fails explicitly:

```text
DBML cannot represent export metadata "api_name" on a table; use YAML, HCL, or Go annotations
```

Going the other direction is fail-closed too. Exporting any desired schema that
already carries API metadata to DBML fails before stdout is written or an
existing `--output` file is opened. Use [YAML](../yaml/), [HCL](../hcl/), or
[Go annotations](../go-annotations/) when the source must own API names, type
overrides, or exposure. A DBML source without that metadata can still generate
OpenAPI, GraphQL, and Protobuf; Ptah derives the contract from persistence
names and types.

That has a consequence worth understanding before you apply a DBML document to
an existing database. Ptah records the unsupported families as **not described**.
An existing view, materialized view, function, procedure, trigger, sequence,
or policy is kept when its declaration is absent from the document.

Going the other way, an export names what it left behind:

```console
$ ptah schema export --schema-file ./schema.hcl --to dbml --output ./schema.dbml
warning: DBML cannot express views (2); the export leaves them out
warning: DBML cannot express triggers (1); the export leaves them out
```

A reference is written with the names its target is declared with: for a table
declared as `a`, `REFERENCES public.a(id)` on PostgreSQL becomes `"a"."id"`.

A table filter leaves out the foreign keys that point to a table it leaves out,
because a document with such a key names a table it does not define. The export
names each of them:

```console
$ ptah schema export --schema-file ./schema.sql --dialect postgres --to dbml \
    --exclude-tables customers --output ./orders.dbml
warning: foreign key orders_customer_id_fkey of table orders references table customers; the table filter leaves that table out, so the export leaves the key out
```

The triggers, policies, grants and managed rows of a table that the filter
leaves out are not counted as a loss.

With `--dialect`, the options of a table in a schema file, such as a MySQL
engine and character set or SQLite's `STRICT`, are counted as they are for a
database. Without it, the warning says `table options` and covers what the
reader keeps for no dialect. A character set in a SQL file is not among that, so
pass `--dialect mysql` or `--dialect mariadb` to see it reported.

A ClickHouse `JSON` or `Time` column is counted in such a warning too. DBML
writes the type under its portable name, which a ClickHouse reader takes as
[another type](../../databases/clickhouse/#json-and-time-columns).

The warnings go to standard error, so redirecting the document to a file keeps
the document clean. `ptah schema inspect --format dbml` reports the same way,
for what the database holds and DBML cannot write, a key's EXCLUDE or
DEFERRABLE included.

Feature owners supply the omission labels for their models. Exporting Go
declarations to DBML does not require a database target. Table filters also
filter the features owned by those tables. If a feature's parent cannot be
resolved, or its reporter is unavailable, the export fails before writing a
document.

## What is refused, and why

A **many-to-many relationship** — `Ref: a.id <> b.id` — has no foreign key
behind it. A database expresses one with a join table, and Ptah will not invent
a table the document never declared. Declare the join table and two references
to it.

**`use`, `reuse`, `include` and `import`** are refused. Ptah reads one document;
a directive that pulls in another describes a schema it has not read, and
carrying on would hand back a model missing whatever that file declared —
silently, and looking complete.

**`TablePartial` and `~name`** add columns that Ptah cannot expand. Declare
the columns directly on each table.

An **unsupported setting** on a table, enum value, column, index or reference is refused
rather than ignored. A property Ptah does not implement is one it would apply
differently than the document reads, and dropping the difference quietly is how
a declared property disappears from a database.

## What is read and not applied

Some DBML describes the diagram rather than the database. Ptah reads it, does
not apply it, and says so:

```text
warning: schema file /path/to/schema.dbml:1:1: project describes the diagram
rather than the database, and is not applied
```

`Project`, `TableGroup`, and top-level `Note` use blocks delimited by braces.
`Records` uses the same delimiters and contains seed rows. To manage those
rows, declare them as [reference data](../../versioned/reference-data/).

One such block prints the line above. When a document has several, Ptah prints
their number, and `PTAH_LOG_LEVEL=debug` lists them:

```text
warning: 2 schema file constructs are ignored and have no effect; PTAH_LOG_LEVEL=debug lists them
```

## Diagnostics

Ptah rejects an unterminated block comment and a declaration missing its
required block. A syntax or binding error names the file, line, and column.

```console
$ ptah schema validate --schema-file ./schema.dbml --dialect postgres
postgres: source: error parsing schema file: /path/to/schema.dbml:3:1: unsupported column setting "unlock_everything"
```

## Related

- [Work with a source](../work-with-a-source/) — how `--schema-file` picks a format.
- [API schema export](../export/) — the OpenAPI and GraphQL targets.
- [Visualize a schema](../visualize/) — diagrams from the same model.
