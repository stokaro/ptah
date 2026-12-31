---
title: Composite desired schema
description: Merge static schema files, Go annotations, and an external loader into one desired schema.
type: how-to
audience:
  - "schema-author"
readerQuestion: "How do I merge several schema sources into one desired schema?"
goal: "Build and verify one desired schema from multiple sources."
sourceOfTruth:
  - "internal/cli/schema"
  - "internal/schemaload"
generated: false
overlaps: []
disposition: keep
sourceMode: source-neutral
---

Assemble one desired schema from several ownership boundaries. Repeat
`--schema-file` for static files, add `--root-dir` for Go annotations when the
project uses them, or add one external loader. Ptah merges every selected
source before rendering or connecting to a database. This page owns the merge
rules; source-specific pages link here instead of restating them.

## Combine sources

The first complete form uses three static sources and no Go toolchain. Each
file owns different objects, and references may cross file boundaries:

```bash
ptah schema render \
  --schema-file ./schema.sql \
  --schema-file ./shared.yaml \
  --schema-file ./vendor.hcl \
  --dialect postgres
```

The same repeated sources work on `ptah schema compare`, `ptah schema drift`,
`ptah migrations plan`, and `ptah migrations generate`, so the merged schema
diffs, drift-checks, and migrates like one source.

Go annotation roots join the same merge when a project uses them:

```bash
ptah schema render \
  --root-dir ./models \
  --schema-file ./vendor/thirdparty.hcl \
  --schema-file ./shared/lookups.yaml \
  --dialect postgres
```

An [external loader](../orm-and-external/) composes the same way through
`--schema-cmd` or the `external_schema` config block.

## How sources merge

The SQL files among the sources are read first, as one script in the order
they are named, the way the files of a schema directory are read. A later
file may change what an earlier one declared, such as with an `ALTER TABLE`,
and each imported SQL file participates in the same declaration order.
Ptah reports a repeated, unguarded table, view, or index declaration with
the name of the later file. A file can drop a table and create it again.
For a PostgreSQL index created `ON ONLY`, a later file can attach
the partition indexes. The final check follows the parent's name across
a rename and skips a dropped index.
The script then joins the merge as one source.

Sources are merged and finalized together. A YAML file can add an index, a
key or a foreign key to a table that another source declares, and Ptah looks
for the columns it names in the merged table.

At source boundaries, Ptah checks every named object by its database identity:
schema-qualified names where the object supports schemas, table-qualified names
for columns, indexes, constraints, triggers, and row-level security (RLS)
policies, and global names for extensions and roles. Identical definitions are
deduplicated even when their parser-only Go names differ.

If the same identity has different desired properties, Ptah stops before
rendering or connecting to a database. Two file sources (or a file source and
a Go root) that disagree fail with:

```text
error merging composite schema: conflicting field "id" definitions on table "users"
```

Two Go roots that disagree fail during parsing with the same identity detail:

```text
error parsing packages: conflicting field "id" definitions on table "users"
```

The conflict rules cover tables, columns, indexes, constraints, enums,
extensions, functions, sequences, user-defined types, views, triggers, RLS
objects, and roles. Ptah resolves table-scoped identities before comparing
definitions, so different Go struct names cannot hide a database-object
conflict.

The merge compares names as they are written, so `users` and `public.users`
are two identities there. On the target they can be one table: a table without
a schema is created in the target's default schema. Once the target is known,
Ptah refuses a schema that declares one table both ways:

```text
table "users" is declared twice, once without a schema and once as "public.users"; a table without a schema is created in the default schema "public", so both name one table -- declare it once, or spell it the same way in every source
```

`ptah schema render` takes the default schema from the dialect: `public` on
PostgreSQL, `dbo` on SQL Server, `main` on SQLite. A command that connects,
such as `ptah schema compare` or `ptah migrations generate`, asks the server
instead. When the search path puts another schema first, `users` and
`public.users` are two tables there, and both are kept. A dialect without a
default schema, such as MySQL, checks nothing: `public` is a database of its
own.

API export metadata follows the same complete-definition rule. A table or
column loaded from YAML, HCL, or Go keeps its `api_name`, target-specific names,
`api_type`, and `api_expose` in the merged schema. Identical complete
definitions deduplicate. If another source declares the same database identity
with missing or different metadata, the definitions conflict before rendering
or connecting; Ptah does not guess that one source is a metadata overlay.

SQL and DBML cannot author this metadata, so do not repeat a YAML/HCL/Go-owned
table in one of those formats merely to add storage syntax. Give each component
distinct object ownership instead. An external loader carries metadata only
when its declared payload is YAML or HCL, and an OCI component carries the
metadata preserved in its canonical HCL artifact. See
[API schema export](../export/#names-in-the-contract) for the source-by-source
contract.

## Source boundaries and type ownership

Treat each repeatable `--root-dir` and `--schema-file` value, plus the selected
`--schema-cmd` when present, as one ownership boundary. Ptah applies the same
strict database-identity conflict checks inside and across boundaries.

Go roots also keep separate type namespaces:

- Two roots may use the same Go type name for different schema-qualified
  tables without mixing their columns.
- Source-local embedded helper types are scoped per root, including nested
  helpers, so two roots may each define a `Metadata` helper without either
  table receiving the other root's fields.
- A single recursively scanned root remains one type namespace. An inline
  helper name must be unique across that root. If two packages declare the
  helper name, the diagnostic gives both locations.
- Managed-data annotations retain the absolute directory of their declaring Go
  source, so equal relative `file=` paths in different roots load the correct
  row files after the merge. A row file has to stay inside one of the roots.

## Relation to Atlas

This is Ptah's open, local, no-account equivalent of Atlas's Pro-only
`composite_schema` data source. `ptah-compat` also reads that data source from
`atlas.hcl` and merges its parts by the rules on this page; see
[Composite schema data source](../../atlas/project-config/#composite-schema-data-source).

## Next steps

- Feeding an ORM into the merge? [ORM and external loaders](../orm-and-external/).
- Generating migrations from the merged schema? [Generate migrations](../../versioned/generate/).
- Reviewing what the merge produced? [Visualize the schema](../visualize/).
