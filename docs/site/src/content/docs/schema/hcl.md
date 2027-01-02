---
title: HCL schema
description: Reuse Atlas-compatible HCL schema files as Ptah's desired schema.
type: how-to
audience:
  - "schema-author"
readerQuestion: "How do I reuse Atlas-compatible HCL schema files as Ptah's desired schema?"
goal: "Render a desired schema from Atlas-compatible HCL."
sourceOfTruth:
  - "internal/cli/schema"
  - "internal/schemaload"
  - "internal/atlashcl"
  - "internal/atlashclrender"
generated: false
overlaps: []
disposition: keep
sourceMode: static-file-only
---

Use HCL schema files when you already maintain schema files in Atlas-compatible
HCL syntax and want Ptah to read the supported subset. Unsupported constructs
fail explicitly instead of being silently guessed.

## Write a schema file

Create `schema.hcl`:

```hcl
schema "public" {}

table "accounts" {
  schema = schema.public

  column "id" {
    type = int
  }

  column "email" {
    type = varchar(255)
    null = false
  }

  column "created_at" {
    type = timestamptz
  }

  index "accounts_email_key" {
    unique = true
    columns = [column.email]
  }

  unique "accounts_email_covering" {
    columns = [column.email]
    include = [column.created_at]
  }
}

schema "extensions" {}

extension "pgcrypto" {
  schema        = schema.extensions
  if_not_exists = true
}
```

## Rename a table or column

Put `renamed_from` on the block with the new name. The value is the old
unqualified name as stored in the database. A table rename stays in its schema.

```hcl
schema "public" {}

table "customers" {
  schema       = schema.public
  renamed_from = "contacts"

  column "email" {
    type         = text
    null         = false
    renamed_from = "address"
  }
}
```

When `contacts` exists and `customers` is free, the plan renames the table
first and then renames `address` on `customers`. Both operations keep the
stored rows. On a fresh database the same declaration creates the table and
column with their new names. Once the rename has run, the hints can stay in the
declaration and the next plan has no rename to apply.

Ptah plans these renames on PostgreSQL, SQLite, MySQL and MariaDB
versions that support the required `ALTER TABLE` statements. SQLite table
renames require SQLite 3.26 or later to update incoming foreign keys.

Keep both names within any include or exclude selection. If both names already exist, or Ptah
cannot safely plan the rename with existing dependencies, it reports an error.
Apply renames before reconciling managed rows on the affected table. A rename
can also be blocked by a view or routine that reads the old name, or by a
constraint whose name the database changes along with the table.
Apply the rename before any type conversion on that object that can change
stored values. Save the rename and type conversion in separate plans if the
plan cannot verify the conversion under the name the database currently holds.
For a migration format with a rollback file, the rollback reverses the order
of the renames.

See [SQL schema renames](../sql/#rename-a-table-or-column) for the comment syntax.

## Render it

```bash
ptah schema render --schema-file schema.hcl --dialect postgres
```

Expected output includes:

```sql
CREATE SCHEMA IF NOT EXISTS "public";

CREATE SCHEMA IF NOT EXISTS "extensions";

CREATE EXTENSION IF NOT EXISTS "pgcrypto" WITH SCHEMA "extensions";

CREATE TABLE "public"."accounts" (
  "id" int NOT NULL,
  "email" varchar(255) NOT NULL,
  "created_at" timestamptz NOT NULL,
  CONSTRAINT "accounts_email_covering" UNIQUE ("email") INCLUDE ("created_at")
);

CREATE UNIQUE INDEX IF NOT EXISTS "accounts_email_key" ON "public"."accounts" ("email");
```

`--schema-file` is accepted wherever Ptah needs a desired schema:
`ptah schema render`, `ptah schema compare`, `ptah schema drift`, the
migration commands (`ptah migrations plan` / `ptah migrations generate`), and
every target of [`ptah schema export`](../export/#sources) except `hcl`, whose
source is `--root-dir`. That includes the two documentation targets, so
[a Markdown or HTML reference](../document/) can be generated from this file.

Path confinement is shared by every `--schema-file` source; see
[Schema file paths](../../reference/native-commands/#schema-file-paths).

A `schema` block with nothing in it is still a declaration. On PostgreSQL,
CockroachDB, YugabyteDB and SQL Server, `ptah schema apply` and `ptah migrations
generate` create it when the database lacks it, and report it as synced when the
database holds it. A plan never drops a schema the file does not mention. [Atlas
schema commands](../../atlas/schema-commands/#a-schema-with-nothing-in-it) has the
measured table.

To replace Go annotations with an HCL source, use the review-aware one-time
export workflow in [Go annotations](../go-annotations/#move-the-schema-to-hcl).

## Declare view options

A MySQL or MariaDB view can state `security = DEFINER` or
`security = INVOKER`. Omitting it states the server default, `DEFINER`, and the
plan [refuses to change](../../databases/mysql/#view-security) a view held as
`INVOKER` that way.
`schema inspect` writes the mode read from the database.

A `view` block states PostgreSQL's `security_invoker` and `security_barrier` in
a `security` block, the spelling the Atlas PostgreSQL reference documents:

```hcl
view "order_report" {
  schema = schema.public
  as     = "SELECT id, amount FROM orders"
  security {
    invoker = true
    barrier = true
  }
}
```

A view without the block states no options, and the plan
[refuses to remove](../../databases/postgresql/#a-security-option-the-declaration-leaves-out)
a security option the view holds on. Set `invoker = false` or `barrier = false`
to remove it. `schema inspect` writes the block for a view that holds these
options, so a document it wrote plans nothing for them.

A `materialized` block has no attribute for storage parameters such as
`fillfactor`, as Atlas's has none, so an HCL schema cannot set or change them.
It states nothing about them: the plan keeps the values the database holds, a
materialized view the plan creates again gets them back, and a new one is
created without any. To set or change them, declare the view in
[SQL](../sql/#declare-view-options), [Go annotations](../../reference/go-annotations/#ptahschemamatview)
or [YAML](../../reference/yaml-schema/#view-options-and-storage-parameters).
[View options and storage parameters](../../databases/postgresql/#view-options-and-storage-parameters)
says how they are compared.

Neither block has an owner attribute, as Atlas's has none, so an `owner`
attribute is refused, and an HCL schema leaves the owner of its views
unmanaged. A schema rendered as HCL from a source that declares an owner
reports each owner it leaves out. To declare one, use SQL, Go annotations or
YAML; see [View and materialized view
owners](../../databases/postgresql/#view-and-materialized-view-owners).

## Declare API export metadata

Ptah HCL extends the Atlas-compatible table and column blocks with contract
metadata. Tables accept `api_name`, `openapi_name`, `graphql_name`, and
`proto_name`. Columns accept those four attributes plus `api_type` and
`api_expose`:

```hcl
table "billing_invoices" {
  api_name     = "invoices"
  openapi_name = "invoice_documents"
  graphql_name = "invoice_records"
  proto_name   = "invoice_records"

  column "billing_amount_minor" {
    type         = integer
    api_name     = "amount"
    openapi_name = "amount_value"
    graphql_name = "amountMinor"
    proto_name   = "amount_minor"
    api_type     = "TEXT"
    api_expose   = "read"
  }
}
```

The target-specific name wins over `api_name`, which wins over the database
name. Table GraphQL and Protobuf values are type/message stems; column GraphQL
and Protobuf values are exact field names. `api_type` changes only the generated
contract type, and `api_expose` accepts `read`, `write`, `read-write`, or
`none`. Canonical HCL export and OCI schema artifacts preserve all six column
attributes and all four table attributes. Unknown or non-string attributes fail
before output. See [API schema export](../export/#names-in-the-contract) for
target naming rules and collision behavior.

These attributes are Ptah extensions, not Atlas CE schema syntax. Native Ptah
and the default compatibility profile preserve them; strict Atlas CE mode
refuses a schema that contains API export metadata instead of discarding it.

## Use it

Everything a desired schema is for — comparing, gating on drift, generating
migrations, applying directly, composing sources, validating across dialects —
is the same for every source and lives on
[Work with a desired schema](../work-with-a-source/). For HCL the flag is
`--schema-file`:

```bash
ptah migrations plan \
  --schema-file schema.hcl \
  --db-url "$DATABASE_URL"
```

## Schema HCL is not project config

Ptah reads schema HCL as desired-schema input. An `atlas.hcl` project
configuration is a different file type: it provides database URLs, migration
directories, and environment selection, while a schema HCL file provides
desired schema objects. See [Configuration](../../reference/configuration/) and
the [Atlas project config subset](../../atlas/project-config/).

:::caution[Supported subset]
Ptah's HCL schema format is compatible with the Atlas HCL schema language for
the supported subset and adds documented Ptah extensions for Go annotation
parity. Export reports opaque SQL bodies and any byte-level
normalization before automatic cleanup. Cleanup also verifies that every
removable directive produced parsed schema intent. Ptah is not affiliated with
or endorsed by Ariga or Atlas. If a construct is not implemented, the command
fails with an explicit error; treat that as a compatibility gap and check the
conformance reports.
:::

## Declare ClickHouse row policies

Use a `row_policy` block for a ClickHouse SELECT filter. Its `on` attribute
names the table; `using`, `to`, and `as` declare the filter, recipients, and
composition. HCL export preserves these values. See the
[ClickHouse example](../../databases/clickhouse/#row-policies) for a complete schema.

## Declare a ClickHouse settings profile or named collection

Use a `settings_profile` block for settings with their limits, and a
`named_collection` block for the connection parameters of an integration. Take a
secret of a collection from an input variable, or write `$PTAH_SECRET_NAME` as the
value to read it from the environment when a statement runs. See
[settings profiles](../../databases/clickhouse/#settings-profiles) and
[named collections](../../databases/clickhouse/#named-collections).

## Next steps

- Need the supported blocks and types? [HCL schema reference](../../reference/hcl-schema/).
- Combining HCL with Go packages or other files? [Composite desired schema](../composite/).
- Coming from Atlas commands, not only Atlas files? [Atlas compatibility overview](../../atlas/overview/).
