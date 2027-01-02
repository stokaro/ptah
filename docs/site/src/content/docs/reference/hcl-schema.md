---
title: HCL schema reference
description: Atlas-compatible HCL schema subset and Ptah parity extensions.
type: reference
audience:
  - "all-users"
readerQuestion: "Which Atlas-compatible HCL schema constructs does Ptah accept?"
goal: "Look up the Atlas-compatible HCL schema constructs Ptah accepts."
sourceOfTruth:
  - "cmd"
  - "core"
  - "migration"
  - "internal/atlashcl"
  - "internal/atlashclrender"
generated: false
overlaps: []
disposition: keep
sourceMode: static-file-only
---

Ptah can read HCL schema files as desired schema input. The parser builds the
same schema IR as Go annotations and YAML schema files, then uses Ptah's normal
rendering and planning paths.

In a schema file, `print(value)` returns `value`. Only `ptah-compat` writes it
to standard output. Native commands and the MCP server keep schema output
out of JSON documents and protocol messages.

Ptah's HCL schema syntax includes a supported subset of Atlas HCL schema files
plus Ptah extensions for Go annotation parity. Ptah is an independent
implementation and is not affiliated with or endorsed by Ariga or Atlas.

## Command

```bash
ptah schema render --schema-file schema.hcl --dialect postgres
```

`--schema-file` accepts `.hcl` files for HCL schema input. Project
configuration in `atlas.hcl` is a different file type; see
[Atlas project config](../../atlas/project-config/).

All schema-file sources use the path boundary documented under
[Schema file paths](../native-commands/#schema-file-paths).

`ptah schema fmt [path ...]` rewrites `.hcl` schema files into HashiCorp
HCL's canonical layout, walking directory arguments recursively and printing
only the files that changed. `--check` reports non-canonical files without
rewriting them and exits non-zero, for CI formatting gates.

## Minimal schema

```hcl
schema "main" {}

table "users" {
  schema = schema.main

  column "id" {
    type = int
  }

  column "email" {
    type = varchar(255)
    null = false
  }

  primary_key {
    columns = [column.id]
  }

  index "idx_users_email" {
    unique  = true
    columns = [column.email]
  }
}
```

### The name of a schema

A `schema` block is known in the document by its label, and `name` says what the
schema is called in the database. One document can then describe every tenant:

```hcl
variable "tenant" {
  type = string
}

schema "tenant" {
  name = var.tenant
}

table "users" {
  schema = schema.tenant

  column "id" {
    type = int
  }
}
```

With `--var tenant=acme`, the table is `acme.users`. Every reference that writes
the label means that schema: the `schema` attribute, `table.tenant.users`,
`enum.tenant.mood`, and the first label of a block with two, such as
`table "tenant" "users"`.

A block without `name` declares the schema its label spells. A string, as in
`schema = "acme"`, names the schema itself and not a label. `name` must be a
string that is not empty.

A reference may name a `schema` block of another file of the same run:

- The files of a schema directory, the files given to one command, and the
  `paths` of one `hcl_schema` data source are one document. Blocks that give
  one label two names are refused.
- A data source with other `vars`, and each part of a `composite_schema`, is a
  document of its own. Its own block says what a label means. For a label it
  does not declare, the block of another document counts. A reference is refused
  when those blocks give the label two names.

The HCL that an external schema program prints is read alone: declare each
`schema` block it refers to in the same output.

### Characters in names

Unicode has two spellings for some letters: `é` is one character, U+00E9, or an
`e` followed by U+0301. They look the same, and a database takes them for two
names. Ptah reads and writes a name, a default or an expression with the
characters it has, so a file from `schema inspect` names the same objects as the
database.

A function that moves text, such as `join` or `format`, keeps the characters
too. One that reads them, such as `substr` or `urlescape`, works on the composed
form (Unicode NFC) and returns it.

An HCL file is UTF-8 text. If a name in the database is not, `schema inspect`
refuses to write the file and names the block. Use `--format sql` for such a
database. A default or a comment that is not UTF-8 is written with U+FFFD in
place of the other bytes, and a warning says which one.

### How many `schema` blocks a document may declare

A document may declare as many schemas as the run can reach. A run whose URL
names one schema — any SQLite URL, a PostgreSQL-family URL carrying
`search_path=<one name>`, a MySQL-family URL naming a database — reaches one,
and a document declaring more than one top-level `schema` block is refused
there rather than narrowed. The count is of blocks: repeating
`schema "main" {}` in two files of a schema directory is two.

This holds on the native commands, not only the compatibility binary:
`ptah schema inspect --schema-file two-schemas.hcl --dev-url sqlite://dv?mode=memory`
refuses, because narrowing a desired state to the scope and reporting success
is a wrong answer wherever it happens. Give the run a realm-scoped URL to
describe every schema the document declares. A desired state with no URL to be
scoped by — Go annotation roots, `ptah schema test` — is unaffected.

See
[the Atlas-compatible schema commands](../../atlas/schema-commands/#a-schema-limited-run-refuses-a-multi-schema-hcl-desired-state)
for the message and the flag it names.

For descending expression indexes, set `desc = true` in the `on` block.
On SQLite and PostgreSQL, Ptah also reads a trailing `DESC` in a call such as
`expr = "lower(name) DESC"` as the key direction.

## Supported object subset

| Object | Supported shape |
| --- | --- |
| `schema` | The label references name, the [`name`](#the-name-of-a-schema) of the schema when it differs from the label, and a comment. On MySQL and MariaDB also `charset` and `collate`. |
| `table` | Columns, keys, indexes, constraints, checks, row security, and Ptah `checks`, `custom`, `platform`, `api_name`, `openapi_name`, `graphql_name`, and `proto_name` extensions. An executable provider may claim the `platform` block of its engine, such as the YDB provider's `platform "ydb"` TTL; an `override` it does not read is refused. |
| `column` | Type, nullability, defaults, generated/identity metadata, comments, checks, and Ptah `enum`, `platform`, `api_name`, `openapi_name`, `graphql_name`, `proto_name`, `api_type`, and `api_expose` extensions. A ClickHouse column accepts `codec` and `ttl`; see [column codecs and column TTLs](../../databases/clickhouse/#column-codecs-and-column-ttls). |
| `primary_key` | `columns`; PostgreSQL also supports `include` and `without_overlaps` (with an optional `type = GIST`), and MySQL and MariaDB support `type = HASH`. A label names the key, as `primary_key "items_pk"`. Ptah refuses a label other than `PRIMARY` on MySQL and MariaDB, and every label on ClickHouse, because the server cannot give the key that name. |
| `index` | `columns`, `on { column = ... }`, `on { expr = ... }`, `desc`, `on { nulls_first = ... }` or `on { nulls_last = ... }`, `unique`, `type`, `where`, `comment`, PostgreSQL include/storage options, and Ptah `platform` blocks for provider-owned source properties, such as a ClickHouse data-skipping index's `type` and `granularity`. |
| `constraint` | Ptah block used when annotation metadata cannot fit the Atlas-native constraint blocks. See [the `constraint` block](#the-constraint-block). |
| `exclude` | PostgreSQL exclusion constraint inside a table. Set `name`, `using`, `elements` and an optional `condition`. |
| `publication` | PostgreSQL publication at the top level. |
| `partition_function` | SQL Server partition boundaries at the top level. |
| `partition_scheme` | SQL Server mapping from a partition function to filegroups at the top level. |
| `unique` | `columns`; PostgreSQL also supports `include`, `nulls_distinct` and `without_overlaps` (with an optional `type = GIST`). |
| `foreign_key` | `columns` and `ref_columns` can precede the columns they name. Optional keys are `on_delete`, `on_update`, `deferrable`, `initially`, `period` and `disabled`. The `deferrable` values `INITIALLY_DEFERRED` and `INITIALLY_IMMEDIATE` set `initially` too. A `period` key accepts only `NO_ACTION`. |
| `check` | `expr`, plus optional `disabled`. On MySQL use `enforced = false` for a `NOT ENFORCED` check. |
| `enum` | `values`, plus the `schema` that owns the type. Use `enum["order-status"]` or `enum["my schema"]["order-status"]` for names with punctuation or spaces. A PostgreSQL enum is created in that schema and a column declared against it is qualified with it. |
| `extension` | PostgreSQL installation `schema`, `if_not_exists`, `version`, and comments. |
| `role` | PostgreSQL role attributes, including `password`. |
| `permission` | PostgreSQL table, schema, sequence, function and procedure permissions. A routine is `for = function.<name>` or `procedure.<name>`, and an aggregate its name as a string, with its argument types in the Ptah attribute `args`, because PostgreSQL overloads a name by them. The Ptah `columns` attribute limits a privilege to columns of a table. |
| `revoke` | Ptah block: privileges a role must not hold, with `from`, `for`, `args`, `privileges`, `columns` and `comment`. A privilege both granted and revoked is refused; a grant beside a revoke of `ALL` on the same object means the role keeps that grant and nothing else. The Atlas community CLI has no such block and ignores it. |
| `default_privilege` | Ptah block: a PostgreSQL default privilege, with `for_role`, `schema`, `object_type`, `to`, `privileges`, `grantable`, `revoked` (privileges the grantee must not hold by default) and `comment`. Without `schema` it is the global default, which applies in every schema. |
| `function` | PostgreSQL metadata and raw body, with Atlas-style `arg` blocks or a Ptah raw `params` string. Its `set` holds the [routine's settings](#routine-settings). |
| `procedure` | The same shape as `function` without `return`, which a procedure does not have. Ptah block: the Atlas community CLI has no procedure block and ignores this one. |
| `aggregate` | PostgreSQL user-defined aggregate: `state_func`, `state_type`, and an `arg` block with a `type` for each argument. An ordered-set aggregate takes an `order_by` block for each aggregated argument. The other options are Ptah attributes, named as in the [Go annotation](../go-annotations/#ptahschemaaggregate). See [user-defined aggregates](../../databases/postgresql/#user-defined-aggregates). |
| `view` / `materialized` | SQL body plus schema and comments. Each view column takes only a name. Write `depends_on` as a list, such as `[view.v, table.t]`. Ptah rejects malformed references. MySQL and MariaDB views accept `security = DEFINER` or `security = INVOKER`. A `materialized` block accepts a ClickHouse `refresh` clause. |
| `trigger` | Trigger timing and every event its timing block sets (`insert`, `update`, `delete`, `truncate`), target, execution mode, function body, and comments. An `execute` block takes a `function` reference or `sql("name")` and an optional `args` list of strings. |
| `policy` | PostgreSQL RLS policy fields. |
| `row_policy` | ClickHouse `on`, `using`, `to`, and `as`. See [row policies](../../databases/clickhouse/#row-policies). |
| `settings_profile` | ClickHouse settings profile: a `setting` block with `value`, `min`, `max` and `writability` for each setting, `inherit`, and one of `to`, `to_all` and `to_all_except`. See [settings profiles](../../databases/clickhouse/#settings-profiles). |
| `named_collection` | ClickHouse named collection: an `item` block for each key, with `value` and an optional `overridable = ALLOW` or `DENY`. A value is a secret and never appears in a plan. See [named collections](../../databases/clickhouse/#named-collections). |
| `sequence` | PostgreSQL `type`, `start`, `increment`, `min_value`, `max_value`, `cache`, `cycle`, `owned_by`, and `if_not_exists`. |
| `domain` | PostgreSQL `type`, `collate`, `null`, `default`, `check`, and `check_name`. A domain with several constraints takes a `check "name" { expr = "..." }` sub-block for each. |
| `composite` | PostgreSQL composite type with ordered `field` sub-blocks, each with a `type` and an optional `collate`. |
| `range` | PostgreSQL `subtype`, `subtype_opclass`, `collation`, `canonical`, `subtype_diff`, and `multirange_type_name`. Writing one of the optional attributes as `""` says the range has none; omitting it says nothing about it, so a range that already carries one keeps it. |
| `hypertable` | TimescaleDB partitioning of the table the label names: `column`, and optionally `chunk_interval`, `if_not_exists` and the `schema` holding the table. The table may sit in another file of the schema directory; without a schema, the label names the one table of that name. |
| `continuous_aggregate` | TimescaleDB continuous aggregate: `as` for the `SELECT` it materializes, and optionally `materialized_only`, a comment and the `schema` holding it. |
| `synonym` | SQL Server or Oracle alias: `target`, plus the `schema` the alias lives in and a comment. |
| `extended_property` | SQL Server named value: `value`, and the object it is attached to as `schema`, `table` and `column`. |
| `coordination_node` | A block the [YDB provider](../../extend/providers/ydb/) claims: a YDB coordination node, with `schema` and the settings of the [`//ptah:schema:coordinationnode`](../../extend/providers/ydb/declarations/#ptahschemacoordinationnode) annotation as strings. Ptah reads it only when a command selects the provider. |
| `data` | A table reference with inline `rows` or a YAML `file` relative to the HCL file. Omit `keys` to use the table's primary key. See [row comparison modes](../../versioned/reference-data/#row-comparison-modes). |

On SQL Server, `primary_key` and `unique` blocks accept the boolean
`nonclustered` attribute. See
[key clustering](../../databases/sqlserver/#primary-key-and-unique-constraint-clustering).

A `check` block without a label takes the name `<table>_check`, then
`<table>_check_2` and on, and so does an entry of a table's `checks` list. Ptah
chose that name, so on an engine whose comparison knows how the server names an
unnamed CHECK, a CHECK the server named for the same condition answers for the
block. PostgreSQL names it `<table>_<column>_check`, and
`check { expr = "n > 0 AND n < 100" }` is synced with the CHECK
`accounts_n_check` that `CHECK (n > 0 AND n < 100)` creates.

`disabled = true` on a `check`, a `foreign_key`, or a `constraint` block of
type `CHECK` or `FOREIGN KEY` declares a SQL Server constraint the server keeps
and checks no row against, which a plan writes as
`ALTER TABLE ... NOCHECK CONSTRAINT`. `schema inspect` writes a constraint
block for a `CHECK` or foreign key that carries what its own block has no room
for, such as a comment, and writes the state there too. Another engine refuses the declaration.
See [checks and foreign keys the server does not check](../../databases/sqlserver/#checks-and-foreign-keys-the-server-does-not-check).

The YDB provider claims the `coordination_node` block and no attribute of a
`table` or an `index` block, so an HCL document declares no YDB table or index
setting.

Omitted YDB coordination nodes remain unmanaged unless the document explicitly
claims a complete namespace. Ptah exports that claim in a versioned
`// ptah:feature-coverage` header. Keep the header when editing the export;
incompatible model definitions and duplicate accounts are refused. The header
names the model by the identity the provider describes, so an export of one
provider release reads with the next while the model's definition is the
same. A header that names an earlier identity of the model, such as one the
YDB engine built into earlier Ptah releases exported, reads as the same claim
when the provider names that identity as a predecessor, as the YDB provider
does. See
[coordination nodes](https://github.com/stokaro/ptah-ydb-plugin#native-coordination-planning-and-execution) for declaration
and limit semantics.

The header belongs to HCL sources. Renaming the document to `.sql` does not
convert it; SQL source loading refuses this metadata instead of discarding it.

### The `constraint` block

For PostgreSQL, `ptah-compat schema inspect` writes ordinary checks as
`check` blocks and single-column unique constraints as named `unique`
blocks. Atlas reads both forms. If a constraint needs a Ptah `constraint`
block to retain its settings, the command warns that Atlas ignores it.
Review those constraints before using the file with Atlas.

An inspection writes a constraint as this Ptah block where the Atlas-native one
has no room for a part of it, such as the comment of a multi-column foreign key.
`type` names the kind, and the columns are strings:

```hcl
constraint "orders_customer_fk" {
  type            = "FOREIGN KEY"
  columns         = ["tenant_id", "customer_id"]
  foreign_table   = "customers"
  foreign_columns = ["tenant_id", "id"]
  deferrable      = true
  initially       = "deferred"
  comment         = "checked at commit"
}
```

It takes `deferrable` and `initially` as `foreign_key` does. `using` is refused
on a `UNIQUE`, `CHECK` or `FOREIGN KEY` constraint. On PostgreSQL it also takes
`without_overlaps` on a `PRIMARY KEY` or `UNIQUE` constraint and `period` on a
`FOREIGN KEY`.

## Default privileges

A `default_privilege` block takes no labels. `for_role` names the role that
creates objects, and `to` names the role that receives their default privileges.
Each accepts a role reference or a string. A dot inside a quoted role name
stays part of that name.

`privileges`, `grantable`, and `revoked` accept lists of strings or bare privilege
names. A scalar names one privilege. Variables, locals, and functions can supply
strings or lists of strings. Null values and non-string list elements are
refused. Every `grantable` entry must appear in `privileges`.

Blocks with the same grantor, schema, object type, and grantee combine their
privileges. A privilege with a grant option keeps that option when another
block grants it without one. Conflicting comments and declarations that both
grant and revoke a privilege are refused. An omitted `schema` means the global
default, even when the export names a default schema.

An export preserves an unread default ACL with a `ptah:not-described` header.
An unnamed limit covers the whole default privilege namespace. A named limit
uses a JSON tuple of grantor, schema, object type, and grantee. A tuple without
the grantee covers one ACL class; an empty grantor in that tuple means
CockroachDB's `FOR ALL ROLES`. An empty schema means global defaults.

```hcl
// ptah:not-described default_privilege "[\"owner\",\"app\",\"TABLES\",\"reader\"]"
```

Reading this source leaves that ACL unmanaged. The limit does not declare an
empty privilege list or authorize a revoke.

## API export metadata attributes

API export metadata is a Ptah HCL extension. All values are quoted strings:

| Attribute | Accepted on | Meaning |
| --- | --- | --- |
| `api_name` | `table`, `column` | Shared OpenAPI, GraphQL, and Protobuf name fallback. |
| `openapi_name` | `table`, `column` | Exact OpenAPI component key on a table or property key on a column. |
| `graphql_name` | `table`, `column` | GraphQL type-name stem on a table or exact field identifier on a column. |
| `proto_name` | `table`, `column` | Protobuf message-name stem on a table or exact lower-snake-case field name on a column. |
| `api_type` | `column` | Contract-only type override shared by all three targets. It must name a type Ptah maps or a declared enum. |
| `api_expose` | `column` | Contract exposure: `read`, `write`, `read-write`, or `none`. |

Names resolve from the target-specific attribute, then `api_name`, then the
database identity. Ptah singularizes and PascalCases GraphQL and Protobuf table
stems into final type/message names; it does not rewrite an invalid explicit
field identifier. Invalid target names and collisions fail before output.
These attributes affect OpenAPI, GraphQL, and Protobuf exports only; they do not
change DDL or migration planning.

Canonical HCL rendering includes every non-empty attribute above. Parsing the
rendered document and rendering it again must produce the same bytes, and OCI
schema artifacts use that canonical form. Native Ptah and the default
compatibility profile preserve the extension. Strict Atlas CE mode rejects a
schema carrying it rather than silently dropping it. See
[API schema export](../../schema/export/#names-in-the-contract) for
source-neutral examples and the target-specific behavior.

An `extended_property` block names its owner with plain strings rather than
block references, and the level it stops at is the scope it applies to. A block
with no `schema` is a database-scoped property; with a `schema` and no `table` it
applies to the schema; `table` adds the table and `column` the column. SQL Server
addresses each level by name — `@level1name = N'users'` — so a `table` without a
`schema`, or a `column` without a `table`, names nothing and is refused when the
document is read.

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

A `materialized` block accepts a ClickHouse `refresh` string:

```hcl
materialized "event_stats" {
  as      = "SELECT count() AS c FROM events"
  refresh = "EVERY 1 DAY OFFSET 2 HOUR RANDOMIZE FOR 30 MINUTE APPEND"
}
```

The clause supports `EVERY`, `AFTER`, `OFFSET`, `RANDOMIZE FOR`, `DEPENDS ON`,
and `APPEND`. Omitting `refresh` or writing `refresh = ""` declares no schedule.
Removing a schedule replaces the view and discards its stored rows. HCL export
preserves supported schedules and refuses schedules the catalog cannot capture.
The schedule applies only to ClickHouse; see its [refresh rules](../../databases/clickhouse/#views-and-materialized-views).

The shared `refresh_strategy` attribute is refused on presence, before its
expression is read. For PostgreSQL materialized views, run refreshes from your
own scheduler.

Every `schema "pg_catalog" {}` or `schema "information_schema" {}` block is an
explicit schema declaration, even when an extension also refers to it, and is
refused before SQL, including when comparison would otherwise report no changes.
To preserve an extension already installed in a
server-owned namespace without requesting `CREATE SCHEMA`, write the placement
as a string, for example `schema = "pg_catalog"`, and omit the schema block.
Ptah's generated HCL uses that spelling. CockroachDB likewise refuses its exact
`crdb_internal` namespace. Quoted lookalikes such as `schema "PG_CATALOG" {}`
or `schema "CRDB_INTERNAL" {}` remain user schemas.

A `schema` block with nothing in it declares the schema, so a plan on PostgreSQL,
CockroachDB, YugabyteDB or SQL Server creates it when the database lacks it. A plan
never creates the schema the connection resolved, and never drops a schema the
document does not mention.

The `extension.schema` attribute accepts an HCL string template or an exact
one-name schema traversal such as `schema.extensions` or
`schema["Extension Store"]`. A string template may evaluate declared variables;
a direct `var.*` traversal, another object namespace such as `table.*`, and an
over-qualified traversal such as `schema.extensions.extra` are refused instead
of being reinterpreted as schema names.

The two-label form `extension "extensions" "citext" {}` uses its first label
as the installation schema. If the block also carries a `schema` attribute,
that value must resolve exactly to the first label. An explicit empty value is
still present, so `schema = ""` conflicts with a nonempty schema label; on the
one-label form it explicitly selects the target's default schema.

Unsupported semantics fail explicitly. Ptah does not silently drop HCL objects
that it cannot represent in the schema IR. The Ptah `ops` index attribute
preserves a Go annotation operator class.

## Variables, locals, and expressions

The HCL files in a schema directory share declarations. A local may depend
on a later local, even in a call to `try` or `can`. Ptah rejects cycles.
A top-level attribute outside a block is an error in native Ptah. The
compatibility reader warns and ignores its value if the expression is valid.

A schema file may declare `variable` and `locals` blocks and read them back
through the `var.` and `local.` namespaces:

```hcl
variable "status" {
  type    = string
  default = "active"
}

locals {
  state_column = "state_${var.status}"
}

schema "app" {}

table "t" {
  schema = schema.app
  column "state" {
    type    = text
    default = var.status
    comment = local.state_column
  }
}
```

A `variable` block requires `type`, which is one of `bool`, `int`, `number`,
`string`, or a nested `list`, `map`, `set`, `object` or `tuple` type.
It accepts `default` and `description`. Each `validation` block evaluates its
boolean `condition` after overrides and reports `error_message` on failure.
A variable with no `default` needs a value from `--var`:

```bash
ptah-compat schema diff --dev-url "sqlite://file?mode=memory" \
  --from file://empty.hcl --to file://schema.hcl --var status=live
```

One `--var` occurrence carries comma-separated `name=value` assignments, and the
flag may be repeated. A variable that ends with no value fails with
`missing value for required variable "status"`. `--var` does not require an
`atlas.hcl`; when one is present it also supplies that file's variables.
`ptah schema test --schema-file schema.hcl --var status=live` applies the same
override before it provisions the throwaway database.

A single flag can supply a list of one element. Use `empty` on a collection,
`regexpescape` to quote pattern text, and `regexreplace` for substitutions.
The `yamlmerge` function merges YAML mappings recursively and appends lists.

A top-level object with `for_each` repeats once per item. Use `each.key` for
the index or key and `each.value` for the item. For example, a `permission`
block with `for_each = [table.t, table.u]` and `for = each.value` grants the
same privileges on both tables.

A `dynamic "<type>"` block repeats a nested block once per element of `for_each`:

```hcl
table "orders" {
  schema = schema.main
  column "price" { type = int }
  column "quantity" { type = int }
  dynamic "check" {
    for_each = { price = 0, quantity = 1 }
    iterator = limit
    labels   = ["${limit.key}_minimum"]
    content {
      expr = "${limit.key} >= ${limit.value}"
    }
  }
}
```

This declares the checks `price_minimum` and `quantity_minimum`. `labels` names the
generated block and `content` holds its body. Read the element as
`<iterator>.value` and its key or index as `<iterator>.key`. Without `iterator`, the
name is the block type, here `check`. The Atlas community CLI accepts a `dynamic`
block in a schema file and generates nothing from it.

Ptah limits nesting to 256 levels and evaluated locals to 4 MiB, including
collection entries. The diagnostic identifies the file and position.

Attribute values are evaluated. A function call resolves against
[the function set](#functions), a `var.` or `local.` reference resolves against the blocks above, and
an unresolved expression in a text attribute reports an error at its source
position. Boolean attributes treat `null` as omitted, including when a variable
or local supplies it. A conditional column reference such as
`var.by_state ? column.state : column.id` uses the resolved variable values to
select the column.

References such as `schema.app`, `column.state`, and `enum.status` identify
schema objects. Type expressions such as `text` or `varchar(255)` use the
selected dialect's type syntax, so `var.` references in a `type` are refused.
PostgreSQL accepts aliases such as
`character_varying(255)` and `day_to_second(4)`. SQLite accepts aliases such as
`double_precision` and `varying_character(255)`. ClickHouse type constructors
take HCL strings such as `DateTime64(3, "UTC")`, which render as SQL string
literals. Use `sql("...")` for verbatim SQL type text.

### Functions

An expression in a schema file can call these functions:

<!-- BEGIN GENERATED HCL FUNCTIONS -->
`abs`, `alltrue`, `can`, `ceil`, `chomp`, `chunklist`, `coalescelist`, `compact`, `concat`, `contains`, `csvdecode`, `distinct`, `element`, `empty`, `endswith`, `flatten`, `floor`, `format`, `formatdate`, `formatlist`, `indent`, `index`, `join`, `jsondecode`, `jsonencode`, `keys`, `length`, `log`, `lower`, `max`, `merge`, `min`, `parseint`, `pow`, `print`, `range`, `regex`, `regexall`, `regexpescape`, `regexreplace`, `replace`, `reverse`, `setintersection`, `setproduct`, `setsubtract`, `setunion`, `signum`, `slice`, `sort`, `split`, `startswith`, `strrev`, `substr`, `timeadd`, `title`, `tobool`, `tolist`, `tonumber`, `toset`, `tostring`, `trim`, `trimprefix`, `trimspace`, `trimsuffix`, `try`, `upper`, `urlescape`, `urlqueryset`, `urlsetpath`, `urluserinfo`, `values`, `yamldecode`, `yamlencode`, `yamlmerge`, `zipmap`
<!-- END GENERATED HCL FUNCTIONS -->

## Go annotation parity

Every schema semantic accepted by Ptah's Go annotation parser has an HCL
representation. Export may use Ptah-specific blocks and attributes when the
Atlas-compatible shape would lose information:

```hcl
schema "app" {}

enum "enum_user_status" {
  values = ["active", "disabled"]
}

table "users" {
  schema = schema.app
  checks = ["id > 0"]
  custom = "WITHOUT OIDS"

  column "status" {
    type = enum_user_status
    enum = ["active", "disabled"]
  }

  platform "mysql" {
    override "engine" {
      value = "InnoDB"
    }
  }

  exclude {
    name      = "users_no_overlap"
    using     = "gist"
    elements  = "id WITH ="
    condition = "id > 0"
  }
}

function "lookup_user" {
  params = "IN user_id BIGINT, OUT display_value DOUBLE PRECISION"
  return = "DOUBLE PRECISION"
  lang   = SQL
  as     = "SELECT user_id::double precision"
}

data {
  table = table.users
  keys  = ["id"]
  file  = "users.yaml"
}
```

The `file` path is relative to the HCL file and has to stay inside the project;
see [Reference data](../../versioned/reference-data/#declaring-managed-data).

Embedded Go annotations export as finalized concrete columns and foreign keys.
Go struct and field names are provenance rather than schema semantics and are
intentionally not written to HCL. A role password, or a password hash, is
never written: the export writes `password = "$PTAH_SECRET_PASSWORD_<ROLE>"`,
the variable the password is read from when the schema is applied (see
[Role passwords](../../databases/postgresql/#role-passwords)), and reports
that the value is not in the document. A cleanup of the Go annotations is
refused while one of them holds a password as a value, since it holds the only
copy; write the password as `$PTAH_SECRET_<NAME>` there first.

## PostgreSQL include columns

```hcl
table "users" {
  column "id" {
    type = int
  }

  column "covering" {
    type = int
  }

  primary_key {
    columns = [column.id]
    include = [column.covering]
  }

  index "idx_users_id" {
    columns = [column.id]
    include = [column.covering]
  }
}
```

Ptah preserves supported include columns through HCL parsing, SQL rendering,
SQL parsing, schema diffing, and database introspection paths where the dialect
supports the feature.

## Routine settings

A `function` or `procedure` takes `set`, an object of `name = value` pairs that
renders as the routine's `SET` clauses. PostgreSQL and YugabyteDB keep them in
`pg_proc.proconfig`. CockroachDB answers `unimplemented` to the clause.

Write each value as the catalog keeps it, which is the spelling `schema inspect`
exports. Ptah adds the quotes SQL needs, so this routine renders `SET TimeZone =
'Europe/Prague'`, `SET search_path = 'App', 'pg_temp'` and `SET work_mem = '8MB'`:

```hcl
function "local_zone" {
  schema   = schema.app
  lang     = SQL
  return   = text
  security = DEFINER
  as       = "SELECT current_setting('TimeZone')"
  set = {
    work_mem    = "8MB"
    TimeZone    = "Europe/Prague"
    search_path = "\"App\", pg_temp"
  }
}
```

`search_path`, `temp_tablespaces`, `local_preload_libraries`,
`session_preload_libraries` and `output_plugin_libraries` hold lists of names and follow the server's rules for a
list. A bare name is read in lower case. A name that keeps its case or holds a
comma goes in double quotes, so `search_path = "a, b"` names two schemas and
`search_path = "\"a, b\""` names one. A list the server cannot read is refused, and
so is a name in SQL's single quotes, such as `search_path = "'public'"`. Every
other setting's value is one string.

A plan compares what the server stores. A quoted setting name equals the plain one,
the order of the settings does not count, and a name set twice counts with its
last value.

## Procedures

A procedure is written as its own block, not as a `function` with no `return`:

```hcl
procedure "reap_accounts" {
  schema = schema.app
  lang   = "plpgsql"
  arg "before" {
    type = timestamptz
  }
  as = "BEGIN DELETE FROM accounts WHERE seen_at < before; END;"
}
```

The distinction is not presentational. A routine's kind decides the verb that
creates and drops it, and Ptah compares procedures against procedures and
functions against functions. A procedure described as a function is therefore a
different object from the one in the database: applying such a description drops
the procedure and creates a function in its place.

Declaring `return` inside a `procedure` block is an error. Every other attribute
is the one `function` takes.

The block is not dialect-specific: every catalog reader that distinguishes a
procedure describes one with it. Round-tripping a database's own description
back to it is a no-op, measured on PostgreSQL 17 and MySQL 9.7.2.

On the Atlas-compatible surface the block is emitted as well. The community CLI
has no procedure block, ignores the one it finds, and leaving it out would
withhold description without making any document more readable to it.

## Function bodies

Function bodies are stored as raw SQL text. Ptah does not parse the dialect
sub-language inside each function body. PostgreSQL,
MySQL, SQL Server, and other dialects have different procedural languages and
require dialect-specific parsers. Go-annotation export writes function, view,
materialized-view, and trigger bodies as opaque HCL strings and reports a
warning for each body. Because cleanup is destructive, any such warning prevents
`--cleanup-go-annotations` from publishing HCL or removing annotations.

Table features in HCL export stay attached by database schema and table name.
Changing the Go struct name does not change their placement.

Cleanup also refuses any recognized standalone Go directive that is attached at
an unsupported scope or did not produce a parsed schema object. The diagnostic
names the source file and line, and the operation leaves both the output and Go
sources unchanged. Near-prefix comments are not directives and are preserved.

## Unsupported constructs

Unsupported HCL constructs return errors rather than partial output. Treat these
errors as compatibility gaps. Check [Conformance](../../atlas/conformance/)
and [Atlas docs coverage](../../atlas/docs-coverage/) before deciding whether the
gap is already tracked.
