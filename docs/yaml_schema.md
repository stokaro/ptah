# YAML Schema Input

Ptah can generate SQL from a language-agnostic YAML schema file instead of
scanning Go source annotations. The YAML frontend builds the same
`schemamodel.Database` intermediate representation as Go annotations, then
runs the normal finalization, dependency ordering, AST conversion, and dialect
renderers.

Use YAML input when schema ownership should not depend on Go structs or when a
tool needs to generate a Ptah schema from another language.

## Generate SQL

```bash
go run ./cmd/ptah schema render --schema-file schema.yaml --dialect postgres
```

`--schema-file` accepts `.yaml`, `.yml`, `.hcl`, `.sql`, and `.dbml` files and is
repeatable. It can be combined with repeatable `--root-dir` values; Ptah merges
all inputs into one desired schema, deduplicates identical named objects, and
rejects conflicting definitions. If `--dialect` is omitted, Ptah renders every
supported dialect. This page documents Ptah's YAML format only.

The keys below that declare a YDB object or setting are claimed by the YDB
provider, stokaro/ptah-ydb-plugin. Ptah reads them only when a command selects
the provider; see
[YDB](site/src/content/docs/extend/providers/ydb.md).

Relative schema-file inputs are confined to the process working directory after
symbolic-link resolution; pass an absolute pathname for an intentional source
outside it.

## Minimal Example

```yaml
tables:
  users:
    columns:
      id:
        type: SERIAL
        primary: true
      email:
        type: VARCHAR(255)
        not_null: true
        unique: true
      email_lc:
        type: TEXT
        generated: lower(email)
        stored: true
    indexes:
      idx_users_email:
        fields: [email]
      idx_active_users_email:
        fields: [email]
        where: deleted_at IS NULL
```

This is equivalent to:

```go
//ptah:schema:table name="users"
type User struct {
    //ptah:schema:field name="id" type="SERIAL" primary="true"
    ID int64

    //ptah:schema:field name="email" type="VARCHAR(255)" not_null="true" unique="true"
    Email string

    //ptah:schema:field name="email_lc" type="TEXT" generated="lower(email)" stored="true"
    EmailLC string

    //ptah:schema:index name="idx_users_email" fields="email"
    _ int

    //ptah:schema:index name="idx_active_users_email" fields="email" where="deleted_at IS NULL"
    _ int
}
```

## Complete Shape

Top-level objects are maps. Their keys are used as default object names when a
`name` field is not provided.

```yaml
enums:
  account_status: [active, suspended]

extensions:
  pg_trgm:
    schema: extensions
    if_not_exists: true

functions:
  current_tenant:
    params: ""
    returns: TEXT
    language: SQL
    security: DEFINER
    volatility: STABLE
    body: SELECT current_setting('app.current_tenant_id')

roles:
  app_user:
    login: true
    inherit: false

grants:
  app_user_schema:
    role: app_user
    privilege: USAGE
    on_schema: public
  app_user_users:
    role: app_user
    privileges: [SELECT, INSERT, UPDATE, DELETE]
    on_table: users

default_privileges:
  owner_tables_to_app_user:
    for_role: app_owner
    schema: public
    object_type: TABLES
    grantee: app_user
    privileges: [SELECT, INSERT]
    grantable: [INSERT]

tables:
  tenants:
    columns:
      id: { type: SERIAL, primary: true }

  users:
    rls_enabled: true
    columns:
      id: { type: SERIAL, primary: true }
      tenant_id:
        type: INTEGER
        not_null: true
        foreign: tenants(id)
        foreign_key_name: fk_users_tenant
        on_delete: CASCADE
      status:
        type: account_status
        not_null: true
        default: active
      email:
        type: VARCHAR(255)
        not_null: true
        unique: true
        platform:
          mysql:
            type: VARCHAR(191)
      email_lc:
        type: TEXT
        generated: lower(email)
        stored: true
    indexes:
      idx_users_email:
        fields: [email]
        unique: true
      idx_active_users_email:
        fields: [email]
        where: deleted_at IS NULL
    constraints:
      chk_users_email:
        type: CHECK
        check: "position('@' in email) > 1"

rls_policies:
  users_tenant_isolation:
    table: users
    for: ALL
    to: app_user
    using: tenant_id = current_tenant()::INTEGER
```

## Tables

Each entry under `tables` declares one table.

| Key | Meaning |
|---|---|
| `name` | Database table name. Defaults to the map key. |
| `struct_name` | Internal goschema owner name. Defaults to the map key. |
| `api_name` | Shared OpenAPI, GraphQL, and Protobuf table-name fallback. |
| `openapi_name` | Exact OpenAPI component key for this table. |
| `graphql_name` | GraphQL type-name stem for this table. |
| `proto_name` | Protobuf message-name stem for this table. |
| `engine` | Table engine value used by dialects that support it. |
| `comment` | Table comment. |
| `primary_key` | Table-level primary key column list. Scalar comma-separated values and YAML sequences are both accepted. |
| `checks` | Table-level check expressions. |
| `custom_sql` | Custom SQL attached to the table. |
| `columns` / `fields` | Ordered column map. Use one or the other; duplicate names across both are rejected. |
| `indexes` | Ordered table-local index map. |
| `constraints` | Ordered table-local constraint map. |
| `column_families` | Ordered map of a YDB table's column families; see [Column families](https://docs.ptah.run/edge/extend/providers/ydb/declarations/#column-families). |
| `changefeeds` | Ordered map of a YDB table's changefeeds; see [Changefeeds](https://docs.ptah.run/edge/extend/providers/ydb/declarations/#changefeeds). |
| `rls_enabled` | Adds row-level security enablement for this table. |
| `platform` / `overrides` | Dialect-specific override map, for example `platform.mysql.type`. A row deletion policy sits here too; see [Row Deletion Policies](#row-deletion-policies). |
| `auto_partitioning_by_size`, `auto_partitioning_partition_size_mb`, `auto_partitioning_by_load`, `auto_partitioning_min_partitions_count`, `auto_partitioning_max_partitions_count`, `read_replicas_settings`, `key_bloom_filter`, `uniform_partitions`, `partition_at_keys` | A YDB row table's partitioning, read replicas, key bloom filter and starting partitions, with the values the `//ptah:schema:table` attributes of the same names take. Every other dialect refuses them. |

Table-local `columns`, `fields`, `indexes`, and `constraints` preserve YAML
author order. Top-level maps render deterministically by sorted key.

## Columns

Columns support the same information as field annotations:

| Key | Meaning |
|---|---|
| `name` | Database column name. Defaults to the column map key. |
| `field_name` | Internal goschema field name. Defaults to the column map key. |
| `api_name` | Shared OpenAPI, GraphQL, and Protobuf column-name fallback. |
| `openapi_name` | Exact OpenAPI property key for this column. |
| `graphql_name` | Exact GraphQL field identifier for this column. |
| `proto_name` | Exact lower-snake-case Protobuf field name for this column. |
| `api_type` | Contract-only type override shared by all three export targets. It must name a type Ptah maps or a declared enum. |
| `api_expose` | Contract exposure: `read`, `write`, `read-write`, or `none`. |
| `type` | SQL type or enum type name. |
| `nullable` | Explicit nullability. Columns are nullable by default. |
| `not_null` | Marks the column `NOT NULL`. |
| `primary` | Marks the column as a primary key. |
| `auto_increment` / `auto_inc` | Marks the column as auto-incrementing. |
| `identity_generation` | PostgreSQL identity mode: `ALWAYS` or `BY_DEFAULT`. Defaults to `BY_DEFAULT` when another identity key is set. |
| `identity_start` | Optional identity `START WITH` value; on YDB, the start of a Serial column's sequence. |
| `identity_increment` | Optional identity `INCREMENT BY` value; on YDB, the step of a Serial column's sequence. |
| `identity_options` | Raw PostgreSQL identity option clause. When set, it is rendered inside `AS IDENTITY (...)` instead of rebuilding options from `identity_start` and `identity_increment`. |
| `unique` | Marks the column unique. |
| `unique_expr` | Uniqueness over an expression. Not implemented; rendering refuses it rather than enforcing uniqueness on the column instead. |
| `generated` | Generated-column SQL expression. |
| `generated_kind` | Generated-column kind: `STORED` or `VIRTUAL`, and on ClickHouse `MATERIALIZED`, `ALIAS` or `EPHEMERAL`. Only ClickHouse's `EPHEMERAL` stands without `generated`; any other kind without an expression is refused. |
| `stored` | Convenience boolean for `generated_kind: STORED`. Ignored unless `generated` is set. |
| `default` | Literal default value. |
| `default_expr` | Default SQL expression, such as `NOW()`. |
| `foreign` | Foreign key reference in `table(column)` form. |
| `foreign_key_name` | Explicit foreign key constraint name. |
| `on_delete` / `on_update` | Foreign key actions. |
| `enum` | Inline enum values. Scalar comma-separated values and sequences are accepted. |
| `check` | Column check expression. |
| `check_name` | Explicit column check constraint name. |
| `comment` | Column comment. |
| `platform` / `overrides` | Dialect-specific overrides. |

Use one key from each pair on an entry. Columns accept `nullable` or
`not_null`. Indexes accept `fields` or `columns` and `where` or
`condition`. Functions accept `parameters` or `params`. Grants and
revokes accept `privilege` or `privileges`.

An explicit `default: ""` declares an empty string literal. Omitting `default`
or setting it to YAML `null` declares no literal default.

For PostgreSQL, Ptah plans generated-column expression changes with
`ALTER COLUMN ... SET EXPRESSION` only for PostgreSQL 17+ capability sets.
Older PostgreSQL targets receive an explicit manual migration warning instead
of an automatic destructive drop-and-recreate plan. The statement keeps the
column's kind, so a change between `STORED` and `VIRTUAL` on an existing
column is refused with an error that names the column.
`generated_kind: VIRTUAL` renders on PostgreSQL 18+ and CockroachDB, which
have the `virtual_generated_columns` capability, and is refused by name on
earlier PostgreSQL lines and on YugabyteDB.

If `enum` is provided and `type` is empty or `ENUM`, Ptah creates an enum named
`enum_<struct_name>_<field_name>` and uses that generated type for the column.

An enum sequence preserves each value, including a quoted empty string.
Quote `null` to use it as a string value. A comma-separated scalar trims
each value and skips empty parts.

API names resolve from the target-specific key, then `api_name`, then the
database name. GraphQL and Protobuf table values are stems that Ptah
singularizes and PascalCases into a type or message name; their column values
are exact field identifiers. API metadata changes generated OpenAPI, GraphQL,
and Protobuf contracts, not DDL or migration planning. Unknown keys, invalid
explicit target names, and per-target collisions fail before output. See
[`docs/site/src/content/docs/schema/export.mdx`](site/src/content/docs/schema/export.mdx)
for complete semantics and source-neutral examples.

PostgreSQL identity columns can be declared without using legacy `SERIAL`
types:

```yaml
tables:
  users:
    columns:
      id:
        type: INTEGER
        not_null: true
        identity_generation: BY_DEFAULT
        identity_start: 10
        identity_increment: 5
```

Use `identity_options` when you need additional PostgreSQL sequence options
such as `MINVALUE`, `MAXVALUE`, `CACHE`, or `NO CYCLE`.

## Indexes

To index a column, declare the index under `tables.<table>.indexes`.

Indexes can be table-local under `tables.<table>.indexes` or top-level under
`indexes`.

```yaml
indexes:
  idx_users_email:
    table: users
    fields: [email]
    unique: true
```

| Key | Meaning |
|---|---|
| `name` | Index name. Defaults to the map key. |
| `table` | Target table. Required for top-level indexes. |
| `fields` / `columns` | Indexed columns. Required. |
| `include` | Covered columns: `INCLUDE` on the PostgreSQL family, `COVER` on YDB. |
| `unique` | Emits a unique index. |
| `comment` | Index comment. |
| `type` | Dialect-specific index type. |
| `where` / `condition` | Partial-index condition where supported. `where` matches Atlas terminology. |
| `ops` | Operator or operator class string. |
| `platform` | Source properties grouped by target. ClickHouse reads `type` and `granularity` under `clickhouse` for a data-skipping index. |
| `auto_partitioning_by_size`, `auto_partitioning_partition_size_mb`, `auto_partitioning_by_load`, `auto_partitioning_min_partitions_count`, `auto_partitioning_max_partitions_count`, `read_replicas_settings` | A YDB global index's partitioning and read replicas, with the values the `//ptah:schema:index` attributes of the same names take. Every other dialect refuses them. |
| `distance`, `similarity`, `vector_type`, `vector_dimension`, `levels`, `clusters` | A YDB vector index's settings, with `type: vector_kmeans_tree` and the values the `//ptah:schema:index` attributes of the same names take. Every other dialect refuses them. |

## Row Deletion Policies

A Spanner row deletion policy sits in the table's `spanner` platform group and a
YDB TTL in its `ydb` group, and each engine's provider reads its own group. `row_deletion_column` is the column a row's age is
measured from, `row_deletion_interval` the interval after which a row is
deleted, and `row_deletion_unit`, on YDB only, the unit an integer column
counts. Each engine reads the interval in its own spelling, and another target
ignores both groups.

```yaml
tables:
  sessions:
    platform:
      spanner:
        row_deletion_column: created_at
        row_deletion_interval: 30 days
      ydb:
        row_deletion_column: created_at
        row_deletion_interval: P30D
    columns:
      id: { type: bigint, primary: true }
      created_at: { type: timestamptz }
```

## Constraints

Constraints can be table-local under `tables.<table>.constraints` or top-level
under `constraints`.

```yaml
constraints:
  fk_users_tenant:
    table: users
    type: FOREIGN KEY
    columns: [tenant_id]
    foreign_table: tenants
    foreign_column: id
    on_delete: CASCADE
```

Supported `type` values are `PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY` and `CHECK`.

| Type | Required keys |
|---|---|
| `PRIMARY KEY` | `columns` |
| `UNIQUE` | `columns` |
| `FOREIGN KEY` | `columns`, `foreign_table`, `foreign_column` |
| `CHECK` | `check` |

Top-level constraints also require `table`. The table is one the schema
declares, in this file or in another source of the same command, and it is
matched by its name as declared, letter case and schema included. A table
declared without a schema can also be named in the target's default schema,
such as `public.items` on PostgreSQL. A render, an apply, a diff and a
generated migration refuse a constraint whose table they do not find, before
writing SQL or changing the database. A `PRIMARY KEY` on MySQL and MariaDB accepts
`using: BTREE` or `using: HASH`; other common constraint types refuse `using`.

PostgreSQL exclusion constraints belong under the top-level `exclusions` map:

```yaml
tables:
  bookings:
    columns:
      room:
        type: INTEGER
exclusions:
  one_booking_per_room:
    table: bookings
    using: btree
    elements: room WITH =
    condition: room > 0
    deferrable: true
    initially: deferred
    comment: One positive room per booking
```

Each entry requires `table`, `using` and `elements`. The map key supplies the
constraint name unless `name` overrides it. Optional keys are `condition`,
`deferrable`, `initially`, `comment`, `requires`, `struct_name` and
`dialects`. `requires` lists extension names whose operator classes the
constraint needs. PostgreSQL plans a changed definition as a drop and creation
in one transaction; a comment-only change retains the constraint.

## Default Privileges

Each entry under `default_privileges` declares what a grantee receives on
objects a named role creates later, in a named schema or in every schema. The map key names the
entry in error messages and nothing else: a default privilege has no name, and
`for_role`, `schema`, `object_type` and `grantee` together identify it.

```yaml
default_privileges:
  owner_tables_to_app_user:
    for_role: app_owner
    schema: public
    object_type: TABLES
    grantee: app_user
    privileges: [SELECT, INSERT]
    grantable: [INSERT]
```

| Key | Meaning |
|---|---|
| `for_role` | Role whose newly created objects the privileges apply to. Required. |
| `schema` | Schema the default applies in. Left out, the entry is the global default, which applies in every schema. |
| `object_type` | `TABLES`, `SEQUENCES`, `FUNCTIONS`, or `TYPES`, and without a `schema` also `SCHEMAS` or `LARGE OBJECTS`. Required. |
| `grantee` | Role receiving the privileges. `PUBLIC` names every role. Required. |
| `privileges` | Privileges granted. Scalar comma-separated values and sequences are accepted. Required. |
| `grantable` | The subset of `privileges` carrying `WITH GRANT OPTION`. |
| `comment` | Default privilege comment. |
| `dialects` | Target dialects this entry belongs to. Written with no dialect in it, it is refused rather than read as every dialect. |

`for_role` is part of the identity rather than a decoration. PostgreSQL refuses
`ALTER DEFAULT PRIVILEGES` from a role that is not a member of the named
grantor, so two entries differing only in `for_role` declare two objects.

`grantable` is a subset of `privileges` rather than one boolean over the whole
entry, because PostgreSQL records grantability per privilege. The entry above
renders two statements, `SELECT` plainly and `INSERT` with the grant option,
and reading the database back reports the two rows those statements produced.
A `grantable` name that is not in `privileges` is refused while the document is
parsed: granting it would grant a privilege nobody asked for, and keeping it as
a flag on nothing would put a contradiction in the schema.

An entry without `schema` is the global default, `ALTER DEFAULT PRIVILEGES`
without `IN SCHEMA`. It applies in every schema of the database and starts from
the built-in default, so a `revoked` list can take a built-in privilege away,
such as `EXECUTE` on functions from `PUBLIC`.

## Schema Objects

YAML input supports these schema objects. Extensions, functions, RLS and
default privileges are PostgreSQL-specific. Roles and grants render on the
PostgreSQL family, ClickHouse and YDB, where a role is a user or a group.
Materialized views also render on ClickHouse; views and triggers are also
rendered for MySQL/MariaDB with dialect-specific trigger bodies.

- `extensions`: `name`, `schema`, `if_not_exists`, `version`, `comment`
- `functions`: `name`, `params` or `parameters`, `returns`, `language`,
  `security`, `volatility`, `body`, `comment`
- `views`: `name`, `body`, `with_check`, `options`, `owner`, `comment`.
  `with_check` is the view's check option: `true` or `cascaded` for `WITH CHECK
  OPTION`, `local` for `WITH LOCAL CHECK OPTION`, `false` for none. `options`
  is a list of PostgreSQL view options, each `name=value`, such as
  `security_invoker=true`. `owner` is the role that owns the view on the
  PostgreSQL family; without it the owner is not managed.
- `matviews`: `name`, `body`, `options`, `owner`, `comment`. `options` is a
  list of PostgreSQL storage parameters, such as `fillfactor=70`, and `owner`
  is the role that owns the materialized view, as for `views`.
- `triggers`: `name`, `table`, `timing`, `event`, `for`, `body`, `comment`
- `rls_enabled_tables` or `rls_enabled`: map of tables with optional `table`,
  `struct_name`, `comment` and `dialects`
- `rls_policies`: `name`, `table`, `for`, `to`, `using`, `with_check`,
  `comment` and `dialects`. Without `dialects`, or scoped to PostgreSQL,
  CockroachDB and YugabyteDB, an entry is PostgreSQL row-level security and
  is refused on any other target; scoped to SQL Server or ClickHouse it is
  that target's policy. A scope naming both families is refused.
- `roles`: `name`, `login`, `password`, `superuser`, `create_db`,
  `create_role`, `inherit`, `replication`, `comment`, on PostgreSQL `settings`
  and `reset_settings`, `member_of` and on YDB `group`. `member_of` lists the
  groups a role joins, each with optional membership options in parentheses,
  such as `readers(admin;inherit=false;set=true)`, where an option written
  alone is true and a value is exactly `true` or `false`; `member_of: []` states that
  the role belongs to no role, and a role without the key keeps the memberships
  the server holds. `settings` holds
  `name = value` pairs separated by semicolons, each value written in SQL, such
  as `"statement_timeout = '30s'; search_path = '$user', public"`;
  `reset_settings` names settings to take away, separated by commas. A setting
  neither key names is left as the server holds it. See
  [Role settings](site/src/content/docs/databases/postgresql.md#role-settings).
- `grants`: `role`, `privilege` or `privileges`, `on_table`, `on_schema`,
  `on_sequence`, `on_function`, `on_procedure`, `on_database` (YDB),
  `on_topic`, `on_coordination_node`, `on_secret`,
  `on_external_data_source`, `on_external_table`, `on_async_replication`,
  `on_transfer`, `on_streaming_query`, `on_resource_pool` (YDB),
  `with_option`, `comment`
- `default_privileges`: `for_role`, `schema`, `object_type`, `grantee`,
  `privileges`, `grantable`, `comment`, `dialects`
- `topics` (YDB only): `name`, `schema`, `min_active_partitions`,
  `max_active_partitions`, `auto_partitioning_strategy`,
  `auto_partitioning_up_utilization_percent`,
  `auto_partitioning_down_utilization_percent`,
  `auto_partitioning_stabilization_window`, `retention_period`,
  `partition_write_speed_bytes_per_second`, `partition_write_burst_bytes`,
  `supported_codecs`, and `consumers`, a map of consumer names to `important`,
  `read_from`, `supported_codecs` and `availability_period`
- `resource_pools` (YDB): keyed by name, `concurrent_query_limit`,
  `queue_size`, `database_load_cpu_threshold`,
  `query_memory_limit_percent_per_node`, `query_cpu_limit_percent_per_node`,
  `total_cpu_limit_percent_per_node`, `resource_weight`
- `resource_pool_classifiers` (YDB): keyed by name, `resource_pool`,
  `member_name`, `rank`
- `coordination_nodes` (YDB only): `name`, `schema`, `self_check_period`,
  `session_grace_period`, `read_consistency_mode`, `attach_consistency_mode`,
  `rate_limiter_counters_mode`
- `async_replications` (YDB only): `name`, `schema`, `connection_string`,
  `token_secret_name`, `token_secret_path`, `user`, `password_secret_name`,
  `password_secret_path`, `consistency_level`, `commit_interval`, and `items`,
  a list of `source` and `target` pairs
- `transfers` (YDB only): `name`, `schema`, `source`, `target`, `using`,
  `consumer`, `batch_size_bytes`, `flush_interval`, and the connection keys of
  `async_replications`
- `secrets`: YDB secrets, keyed by name, with `name`, `schema` and
  `value_env`, the environment variable the value comes from. A `value` key is
  refused, so a document never holds a secret's value. See
  [secrets](https://github.com/stokaro/ptah-ydb-plugin#secrets).
- `external_data_sources`: YDB external data sources, keyed by name, with
  `name`, `schema`, `source_type`, `location`, `auth_method` and `options`, a
  map of the statement's other options. See
  [external data sources](https://github.com/stokaro/ptah-ydb-plugin#external-data-sources-and-external-tables).
- `external_tables`: YDB external tables, keyed by name, with `name`,
  `schema`, `data_source`, `location`, `columns` (each a `name`, a `type` and
  `not_null`) and `options`.

`matviews` accepts no refresh strategy. Ptah does not refresh materialized
views: one is populated when it is created, a changed body is reconciled as a
drop and a create that populates it again, and it goes stale only when its
source data changes, which schema reconciliation cannot observe. A `matviews`
entry that declares `refresh_strategy` is refused while the document is parsed,
with the reason, on every dialect and whether or not a target has been chosen.
Refresh from your own scheduler. See [Materialized View Refresh](#materialized-view-refresh).

## Materialized View Refresh

A refresh is an operation, not schema state, so Ptah neither declares nor
performs one. What that means per family:

- PostgreSQL, CockroachDB, YugabyteDB: `REFRESH MATERIALIZED VIEW` is a
  statement someone runs, `CONCURRENTLY` is an option of that statement, and no
  catalog records a refresh policy. Ptah emits no such statement and reads
  back no such policy.
- ClickHouse: a materialized view maintains itself from inserts into its source.
  ClickHouse also has a scheduled form, `REFRESH EVERY|AFTER ...`, which the
  server owns and records. It is a ClickHouse setting of the view, declared
  with the Go annotation's `refresh` attribute. A YAML schema cannot state it,
  so Ptah keeps whatever schedule the server holds for a view the YAML schema
  declares, and plans no change to it.

## Validation

The parser is intentionally strict:

- Unknown YAML fields are rejected.
- Duplicate keys in ordered maps are rejected.
- Multiple YAML documents in one file are rejected.
- Top-level indexes and constraints must name their target table.
- Constraint types and required semantic fields are validated before SQL
  generation.
- A `default_privileges` entry must name its grantor, schema, object type,
  grantee and privileges, and every `grantable` name must be one of the
  privileges it grants.
