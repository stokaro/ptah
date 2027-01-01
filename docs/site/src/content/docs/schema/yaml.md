---
title: YAML schema
description: Author the desired schema in Ptah's strict YAML format and feed it to render, compare, and migration commands.
type: how-to
audience:
  - "schema-author"
readerQuestion: "How do I author the desired schema in Ptah's strict YAML format and feed it to render, compare, and migration commands?"
goal: "Render and validate a desired schema from Ptah YAML."
sourceOfTruth:
  - "internal/cli/schema"
  - "internal/schemaload"
  - "core/yamlschema"
generated: false
overlaps: []
disposition: keep
sourceMode: static-file-only
---

Use YAML when Ptah owns the schema file and you want compact, explicit input
without HCL syntax. The parser is strict: unknown keys fail instead of being
silently ignored, so a typo cannot masquerade as an intentional setting.

## Write a schema file

Create `schema.yaml`:

```yaml
tables:
  accounts:
    columns:
      id:
        type: SERIAL
        primary: true
      email:
        type: VARCHAR(255)
        not_null: true
    indexes:
      accounts_email_key:
        fields: [email]
        unique: true
extensions:
  pgcrypto:
    schema: extensions
    if_not_exists: true
```

Columns, fields, indexes, constraints and enums can refer to anchors in
the same document. For a merge (`<<`), explicit keys take precedence.
An alias keeps the scalar text of the original value, including line
breaks in folded and literal blocks. Unknown keys still cause an error.

Use `default` for a literal or `default_expr` for an expression. A column
that declares both fails at its source location. A platform override must
name a known dialect and a property that the target understands. The
effective column type can come from the override. SQLite also accepts a
column without a type. SQL Server derives the type of a computed column
from its expression.

## Render it

Preview the SQL Ptah derives before any database is involved:

```bash
ptah schema render --schema-file schema.yaml --dialect postgres
```

Expected output includes:

```sql
CREATE SCHEMA IF NOT EXISTS "extensions";

CREATE EXTENSION IF NOT EXISTS "pgcrypto" WITH SCHEMA "extensions";

CREATE TABLE "accounts" (
  "id" SERIAL PRIMARY KEY NOT NULL,
  "email" VARCHAR(255) NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS "accounts_email_key" ON "accounts" ("email");
```

The rendered SQL proves Ptah understood the desired schema. `--schema-file` is
accepted wherever Ptah needs a desired schema: `ptah schema render`,
`ptah schema compare`, `ptah schema drift`, the migration commands
(`ptah migrations plan` / `ptah migrations generate`), and every target of
[`ptah schema export`](../export/#sources) except `hcl`. That includes the two
documentation targets, so
[a Markdown or HTML reference](../document/) can be generated from this file.

Path confinement is shared by every `--schema-file` source; see
[Schema file paths](../../reference/native-commands/#schema-file-paths).

Use one entry for each table, column, index, view, materialized view, and
routine overload. If two entry keys resolve to the same database object,
Ptah reports both keys and stops before planning changes. If inline enums
generate the same type name with different values, declare a distinct named
enum under `enums` and use its name as the column type.

Role names and the `role` of a grant or revoke keep their exact bytes. For
example, `role: " reader "` names the principal with both spaces, not
`reader`. Use the same spelling in the `roles` entry when the document
manages that principal.

Column names keep their bytes too, and so does each item of a sequence that
names columns, such as `primary_key`, `fields`, `columns`, `include` and
`foreign_columns`: `fields: [" note"]` indexes the column ` note`, not `note`.
In the one-line form, `fields: "a, b"`, the comma separates the names and the
space around them is dropped.

A `primary_key`, or the `columns` of a `UNIQUE`, `PRIMARY KEY` or `FOREIGN KEY`
constraint, may name only columns the table declares. The table's columns can
come from [another source](../composite/), so Ptah checks the merged schema. It
refuses any other name before it renders, compares or plans anything. A name
that differs from one column of the same file in letter case alone is that
column.

## Declare API export metadata

YAML can carry the API contract identity without changing the database
identity. Tables accept `api_name`, `openapi_name`, `graphql_name`, and
`proto_name`. Columns accept those four keys plus `api_type` and `api_expose`:

```yaml
tables:
  billing_invoices:
    api_name: invoices
    openapi_name: invoice_documents
    graphql_name: invoice_records
    proto_name: invoice_records
    columns:
      billing_amount_minor:
        type: INTEGER
        api_name: amount
        openapi_name: amount_value
        graphql_name: amountMinor
        proto_name: amount_minor
        api_type: TEXT
        api_expose: read
```

The target-specific name wins over `api_name`, which wins over the database
name. Table GraphQL and Protobuf values are type/message stems; column GraphQL
and Protobuf values are exact field names. `api_type` changes only the generated
contract type, and `api_expose` accepts `read`, `write`, `read-write`, or
`none`. Invalid or unknown keys fail before output. See
[API schema export](../export/#names-in-the-contract) for target naming rules,
collisions, and exposure behavior.

## Use it

Everything a desired schema is for — comparing, gating on drift, generating
migrations, applying directly, composing sources, validating across dialects —
is the same for every source and lives on
[Work with a desired schema](../work-with-a-source/). For YAML the flag is
`--schema-file`. Plan first, then generate files only after reviewing the plan:

```bash
ptah migrations plan \
  --schema-file schema.yaml \
  --db-url "$DATABASE_URL"

ptah migrations generate \
  --schema-file schema.yaml \
  --db-url "$DATABASE_URL" \
  --migrations-dir ./migrations
```

Then seal and check the migration directory:

```bash
ptah migrations hash --migrations-dir ./migrations
ptah migrations validate --migrations-dir ./migrations
```

## Next steps

- Need the exact accepted keys and shapes? [YAML schema reference](../../reference/yaml-schema/).
- Combining YAML with Go packages or other files? [Composite desired schema](../composite/).
- Ready to run the lifecycle? [Versioned migrations](../../versioned/overview/).
