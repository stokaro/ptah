---
title: YAML Schema Reference
description: Ptah's strict YAML schema-file format.
type: reference
audience:
  - "all-users"
readerQuestion: "Which fields and values does Ptah's YAML schema format accept?"
goal: "Look up the fields and values accepted by Ptah's YAML schema format."
sourceOfTruth:
  - "cmd"
  - "core"
  - "migration"
  - "core/yamlschema"
generated: false
overlaps: []
disposition: keep
sourceMode: static-file-only
owns:
  - gopkg-core-yamlschema
---

Ptah YAML is a language-neutral desired-schema format. It feeds the same schema
IR as Go annotations and HCL schema files, then uses the normal Ptah
finalization, dependency ordering, planner, and renderer paths.

Use YAML when a project wants a compact Ptah-owned schema file without tying the
schema to Go structs or HCL syntax.

The keys below that declare a YDB object or setting are claimed by the
[YDB provider](../../extend/providers/ydb/). Ptah reads them only when a command
selects the provider.

## Command

```bash
ptah schema render --schema-file schema.yaml --dialect postgres
```

`--schema-file` accepts `.yaml`, `.yml`, `.hcl`, `.sql`, and `.dbml` inputs. This page
documents the YAML shape only. Relative inputs are confined to the process
working directory after symbolic-link resolution; use an absolute pathname for
an intentional source outside it, as detailed under [schema file paths](../native-commands/#schema-file-paths).

## Minimal schema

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
      deleted_at:
        type: TIMESTAMPTZ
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

## Materialized-view refresh schedules

For ClickHouse, a `matviews` entry accepts a `refresh` string:

```yaml
matviews:
  event_stats:
    body: SELECT count() AS c FROM events
    refresh: EVERY 1 DAY OFFSET 2 HOUR RANDOMIZE FOR 30 MINUTE APPEND
```

The clause supports `EVERY`, `AFTER`, `OFFSET`, `RANDOMIZE FOR`, `DEPENDS ON`,
and `APPEND`. Omitting `refresh` or writing `refresh: ""` declares no schedule.
Removing a schedule replaces the view and discards its stored rows. The
schedule applies only to ClickHouse; see its [refresh rules](../../databases/clickhouse/#views-and-materialized-views).

## View options and storage parameters

A `views` entry takes `options`, a list of PostgreSQL view options, and a
`matviews` entry takes `options`, a list of storage parameters, each
`name=value` as a routine's `settings` are:

```yaml
views:
  order_report:
    body: SELECT id, amount FROM orders
    options: [security_invoker=true, security_barrier]
matviews:
  order_totals:
    body: SELECT sum(amount) AS total FROM orders
    options: [fillfactor=70]
```

A bare name is `true`. The plan removes a storage parameter or a false option
the database holds and the entry leaves out, and [refuses to
remove](../../databases/postgresql/#a-security-option-the-declaration-leaves-out)
a security option the view holds on: write `security_invoker=false` for that. See
[View options and storage parameters](../../databases/postgresql/#view-options-and-storage-parameters).

## View owners

A `views` or `matviews` entry takes `owner`, the role that owns it, on the
PostgreSQL family:

```yaml
views:
  order_report:
    body: SELECT id, amount FROM orders
    owner: reporting
```

The value is the role's name as the server stores it, written as a string. An
entry without `owner` leaves the owner unmanaged. See [View and materialized
view owners](../../databases/postgresql/#view-and-materialized-view-owners).

## Top-level objects

Top-level objects are maps. Their keys are used as default object names when a
`name` field is not provided.

| Object | Purpose |
| --- | --- |
| `tables` | Tables, columns, indexes, constraints, checks, and table-local RLS enablement. |
| `indexes` | [Indexes](#indexes) on named tables. |
| `constraints` | [Constraints](#constraints) on named tables. |
| `exclusions` | [PostgreSQL exclusion constraints](#exclusion-constraints). |
| `rls_enabled_tables` / `rls_enabled` | Enable row-level security on named tables. |
| `enums` | Standalone enum types and values. |
| `extensions` | PostgreSQL extension declarations. |
| `functions` | PostgreSQL-style function metadata and SQL bodies. |
| `aggregates` | [PostgreSQL user-defined aggregates](#aggregates). |
| `views` | View definitions, with PostgreSQL `options` and `owner`, a check option in `with_check` (`true`, `cascaded`, `local`, or `false`), and MySQL/MariaDB `security` (`DEFINER` or `INVOKER`). |
| `matviews` | Materialized view definitions, with PostgreSQL storage parameters in `options`, a PostgreSQL `owner` and a ClickHouse `refresh` clause. |
| `triggers` | Trigger definitions. |
| `rls_policies` | Row-level security policies, with the attributes of `//ptah:schema:rls:policy`, `as` included. An entry and an `rls_enabled_tables` entry take `dialects`: without it, or scoped to the PostgreSQL family, it is PostgreSQL row-level security and other targets refuse it. An entry scoped to ClickHouse is refused. |
| `row_policies` | ClickHouse row policies, keyed by name, with the attributes of `//ptah:schema:rowpolicy`; `struct_name` may name the table instead. See [row policies](../../databases/clickhouse/#row-policies). |
| `settings_profiles` | [ClickHouse settings profiles](#clickhouse-settings-profiles-and-named-collections), keyed by name. |
| `named_collections` | [ClickHouse named collections](#clickhouse-settings-profiles-and-named-collections), keyed by name. |
| `roles` | Role declarations. `member_of` lists the groups a role joins, each optionally with membership options, such as `readers(admin;set=false)`; `member_of: []` states that the role belongs to no role, and a role without the key keeps the memberships the server holds. On YDB `group: true` declares a group. |
| `grants` | Permission grants with one target per entry. Use `on_table: app.t` for a table in a named schema. On YDB, `on_database: true` names the database, and `on_topic`, `on_secret` and the other keys of the Go annotation name a scheme object. A routine is `on_function` or `on_procedure` with its argument types, such as `purge(uuid)`. |
| `revokes` | Privileges a role must not hold, named like a grant: `role`, `privileges`, one target, and `comment`. A privilege both granted and revoked is refused; a grant beside a revoke of `ALL` on the same object means the role keeps that grant and nothing else. |
| `default_privileges` | PostgreSQL default privileges: what a grantee receives on objects a role creates later. |
| `topics` | YDB topics: the settings their annotation takes, and `consumers` keyed by name. See [Topics](https://github.com/stokaro/ptah-ydb-plugin#topics). |
| `streaming_queries` | YDB streaming queries, keyed by name: `schema`, `text`, `run`, `resource_pool` and `allow_state_reset`. See [streaming queries](https://github.com/stokaro/ptah-ydb-plugin#streaming-queries). |
| `resource_pools` | YDB resource pools, keyed by name, with the settings of `//ptah:schema:resourcepool`. See [resource pools](https://github.com/stokaro/ptah-ydb-plugin#resource-pools-and-classifiers). |
| `resource_pool_classifiers` | YDB resource pool classifiers, keyed by name, with `resource_pool`, `member_name` and `rank`. |
| `coordination_nodes` | YDB coordination nodes: `schema` and the settings of [`//ptah:schema:coordinationnode`](../../extend/providers/ydb/declarations/#ptahschemacoordinationnode). |
| `async_replications` | YDB async replications: the connection and consistency settings their annotation takes, and `items`, a list of `source` and `target` pairs. See [Async replications and transfers](https://github.com/stokaro/ptah-ydb-plugin#async-replications-and-transfers). |
| `transfers` | YDB transfers: `source`, `target`, `using` and the settings their annotation takes. |
| `secrets` | YDB secrets, each by its directory and the environment variable its value comes from; see [Secrets](../../extend/providers/ydb/declarations/#secrets). |
| `external_data_sources` | YDB external data sources; see [External data sources and tables](../../extend/providers/ydb/declarations/#external-data-sources-and-tables). |
| `external_tables` | YDB external tables over files in object storage; see [External data sources and tables](../../extend/providers/ydb/declarations/#external-data-sources-and-tables). |

Unknown keys fail. Ptah does not silently ignore fields that look meaningful but
are outside the supported schema.

### What this format has no key for

YAML cannot declare a SQL Server security policy. Setting `dialects` to
SQL Server on `rls_policies` does not create one. Use `row_policies` for
ClickHouse policies.

A sequence, a domain, a composite type and a range have no top-level key here,
and neither has a SQL Server synonym or extended property, nor a TimescaleDB
hypertable or continuous aggregate. **Silence about one of them is not a request to remove it**: a YAML
schema declaring one table, compared against a database holding one of each,
planned `DROP SEQUENCE`, `DROP DOMAIN` and both `DROP TYPE`s until this was
recorded. Loading a `.yaml` or `.yml` file now marks those families as not
described, so the comparison withholds the removal.

The two TimescaleDB objects are the ones whose silence looks like a complete
answer. The table IS in the document and only its partitioning is missing, so a
YAML description of a hypertable describes an ordinary table — replaying it
produces a table that is not partitioned, and a diff between the two reports no
difference. A continuous aggregate is worse: the hypertable underneath it is
described, so its absence reads as an object deliberately left out, and the drop
that would follow discards a materialization no rollback rebuilds.

The other formats keep their own answer. HCL **does** have a block for all
eight, so an HCL document that omits one is still asking for it to go; a `.sql`
document has the syntax for the first four and a Go schema for every one of
them. What a document can say is a property of its format, and each loader
records only its own limits.

## Fields by object

Each row lists the keys inside one entry. Use the top-level map key to
identify the entry. Where a `name` field is available it can supply the
database name. A `struct_name` identifies the model in the Go schema.

| Object | Fields |
| --- | --- |
| `enums` | `values`, `comment` |
| `functions` | `struct_name`, `name`, `parameters` or `params`, `returns`, `language`, `security`, `volatility`, `settings`, `body`, `comment` |
| `views` | `struct_name`, `name`, `body`, `with_check`, `security`, `options`, `owner`, `comment` |
| `matviews` | `struct_name`, `name`, `body`, `options`, `owner`, `comment` and ClickHouse `refresh`. Use [refresh schedules](#materialized-view-refresh-schedules) for ClickHouse. Ptah refuses `refresh_strategy`. |
| `triggers` | `struct_name`, `name`, `table`, `timing`, `event`, `for`, `when`, `old_table`, `new_table`, `body`, `comment` |
| `rls_enabled_tables` or `rls_enabled` | `struct_name`, `table`, `comment`, `dialects` |
| `rls_policies` | `struct_name`, `name`, `table`, `for`, `to`, `using`, `with_check`, `as`, `comment`, `dialects` |
| `row_policies` | `struct_name`, `name`, `table`, `using`, `to`, `as` |
| `settings_profiles` | `struct_name`, `name`, `settings`, `inherit`, `to`, `dialects` |
| `named_collections` | `struct_name`, `name`, `items`, `dialects` |
| `roles` | `struct_name`, `name`, `login`, `password`, `superuser`, `create_db`, `create_role`, `inherit`, `replication`, `comment`, `member_of`, YDB `group`, PostgreSQL `settings` and `reset_settings` |
| `grants` | `struct_name`, `role`, `privilege` or `privileges`, one target, `with_option`, `comment` |
| `revokes` | `struct_name`, `role`, `privilege` or `privileges`, one target, `comment` |

On SQLite and PostgreSQL, a trigger's `body` accepts statements with or
without a `BEGIN ... END` block. Ptah adds the block and the last semicolon
when needed. Separate statements inside the body with semicolons.

For a grant or revoke, choose one of `on_table`, `on_schema`, `on_sequence`,
`on_function`, `on_procedure` or `on_database`. YDB also accepts `on_topic`,
`on_coordination_node`, `on_secret`, `on_external_data_source`,
`on_external_table`, `on_async_replication`, `on_transfer`, `on_streaming_query`
and `on_resource_pool`.

### YDB objects

| Object | Fields |
| --- | --- |
| `topics` | `name`, `schema`, `min_active_partitions`, `max_active_partitions`, `auto_partitioning_strategy`, `auto_partitioning_up_utilization_percent`, `auto_partitioning_down_utilization_percent`, `auto_partitioning_stabilization_window` |
| Storage and consumers in `topics` | `retention_period`, `partition_write_speed_bytes_per_second`, `partition_write_burst_bytes`, `supported_codecs`, `consumers` |
| `consumers` inside a topic | `important`, `read_from`, `supported_codecs`, `availability_period` |
| `streaming_queries` | `schema`, `text`, `run`, `resource_pool`, `allow_state_reset` |
| `resource_pools` | `concurrent_query_limit`, `queue_size`, `database_load_cpu_threshold`, `query_memory_limit_percent_per_node`, `query_cpu_limit_percent_per_node`, `total_cpu_limit_percent_per_node`, `resource_weight` |
| `resource_pool_classifiers` | `resource_pool`, `member_name`, `rank` |
| `coordination_nodes` | `name`, `schema`, `self_check_period`, `session_grace_period`, `read_consistency_mode`, `attach_consistency_mode`, `rate_limiter_counters_mode` |
| `async_replications` | `name`, `schema`, `connection_string`, `token_secret_name`, `token_secret_path`, `user`, `password_secret_name`, `password_secret_path`, `consistency_level`, `commit_interval`, `items`. Each item takes `source` and `target`. |
| `transfers` | `name`, `schema`, `source`, `target`, `using`, `consumer`, `batch_size_bytes`, `flush_interval` and the connection settings of `async_replications` |
| `secrets` | `name`, `schema`, `value_env` |
| `external_data_sources` | `name`, `schema`, `source_type`, `location`, `auth_method`, `options` |
| `external_tables` | `name`, `schema`, `data_source`, `location`, `columns`, `options`. Each column takes `name`, `type` and `not_null`. |

## Extensions

Each entry under `extensions` declares one PostgreSQL extension. The map key is
the default extension name.

| Key | Meaning |
| --- | --- |
| `name` | Extension name. Defaults to the map key. |
| `schema` | PostgreSQL installation schema. Empty uses the target's default schema. |
| `if_not_exists` | Adds `IF NOT EXISTS` to creation SQL. |
| `version` | Requested extension version. |
| `comment` | Extension comment. |

```yaml
extensions:
  pgcrypto:
    schema: extensions
    if_not_exists: true
```

## Aggregates

Each entry under `aggregates` declares one user-defined aggregate on PostgreSQL
and YugabyteDB. The map key is the default name. Two overloads of one name need
two keys and the name in `name`. `params` is the argument list, and the other
keys are the options of
[`//ptah:schema:aggregate`](../go-annotations/#ptahschemaaggregate).

```yaml
aggregates:
  sum_of_squares:
    params: x double precision
    state_func: add_square
    state_type: double precision
    initial_value: "0"
    comment: Sum of the squares
```

A YAML schema describes every aggregate, so one it leaves out is dropped. See
[user-defined aggregates](../../databases/postgresql/#user-defined-aggregates).

## ClickHouse settings profiles and named collections

`settings_profiles` declares settings profiles. `settings` maps each setting to its
value, or to a mapping of `value`, `min`, `max` and `writability`. `inherit` is a
list of profiles, and `to` takes names, `ALL`, `ALL EXCEPT` names, or `NONE`.

`named_collections` declares named collections. `items` maps each key to its value,
or to a mapping of `value` and `overridable`. A value that starts with
`$PTAH_SECRET_` is read from the environment variable of that name.

```yaml
settings_profiles:
  analyst_limits:
    settings:
      max_memory_usage: {value: 10000000000, writability: CONST}
      max_threads: 8
    inherit: [base]
    to: analyst
named_collections:
  orders_db:
    items:
      host: orders.internal
      password: {value: $PTAH_SECRET_ORDERS_PASSWORD, overridable: false}
```

Both belong to the ClickHouse server, and one the schema leaves out is kept. See
[settings profiles](../../databases/clickhouse/#settings-profiles) and
[named collections](../../databases/clickhouse/#named-collections).

## Default privileges

Each entry under `default_privileges` declares one PostgreSQL default
privilege. The map key names the entry in error messages and nothing else: a
default privilege has no name of its own, and `for_role`, `schema`,
`object_type` and `grantee` together identify it.

| Key | Meaning |
| --- | --- |
| `for_role` | Role whose newly created objects the privileges apply to. Required. |
| `schema` | Schema the default applies in. Left out, the entry is the global default, which applies in every schema. |
| `object_type` | `TABLES`, `SEQUENCES`, `FUNCTIONS`, or `TYPES`, and without a `schema` also `SCHEMAS` or `LARGE OBJECTS`. Required. |
| `grantee` | Role receiving the privileges. `PUBLIC` names every role. Required. |
| `privileges` | Privileges granted, such as `SELECT`. Required unless `revoked` is set. |
| `grantable` | The subset of `privileges` carrying `WITH GRANT OPTION`. A name outside `privileges` is refused. |
| `revoked` | Privileges the grantee must not hold by default, such as `INSERT`; `ALL` names every privilege of the object type. A name also in `privileges` is refused. |
| `comment` | Default privilege comment. |
| `dialects` | Target dialects this entry belongs to. Written with no dialect in it, it is refused rather than read as every dialect. |

```yaml
default_privileges:
  owner_tables_to_reader:
    for_role: app_owner
    schema: public
    object_type: TABLES
    grantee: app_reader
    privileges: [SELECT, INSERT]
    grantable: [INSERT]
```

`grantable` is a subset rather than one boolean over the whole entry because
PostgreSQL records grantability per privilege. The entry above renders two
statements: `SELECT` plainly, and `INSERT` with the grant option. Reading the
database back reports the same two rows, so the comparison converges.

`revoked` is what a SQL schema file writes as `ALTER DEFAULT PRIVILEGES ...
REVOKE`. The comparison revokes each listed privilege wherever the database
holds it for that identity, whether or not the schema declares the role in
`for_role`. A database the schema creates has no schema-scoped default to
revoke, so a schema-scoped entry renders no statement of its own.

An entry without `schema` is the global default, `ALTER DEFAULT PRIVILEGES`
without `IN SCHEMA`. It starts from the built-in default, so its `revoked`
can take a built-in privilege away, and it renders as a statement even for a
database the schema creates:

```yaml
default_privileges:
  no_public_execute:
    for_role: app_owner
    object_type: FUNCTIONS
    grantee: PUBLIC
    revoked: [EXECUTE]
```

See [global default privileges](../../databases/postgresql/#global-default-privileges)
for how the comparison treats the built-in default.

## Tables

Each entry under `tables` declares one table.

| Key | Meaning |
| --- | --- |
| `schema` | Database schema that contains the table. |
| `name` | Database table name. Defaults to the map key. See [names with spaces](#names-with-spaces) for a name that begins or ends with white space. |
| `struct_name` | Internal Go-schema owner name. Defaults to the map key. |
| `api_name` | Shared OpenAPI, GraphQL, and Protobuf table-name fallback. |
| `openapi_name` | Exact OpenAPI component key for this table. |
| `graphql_name` | GraphQL type-name stem for this table. |
| `proto_name` | Protobuf message-name stem for this table. |
| `engine` | Table engine value for the MySQL family; a PostgreSQL-family target names it on a `skipped` comment instead. |
| `comment` | Table comment. |
| `primary_key` | Table-level primary key column list. |
| `primary_key_without_overlaps` | Applies `WITHOUT OVERLAPS` to the last `primary_key` column, a range or multirange (PostgreSQL 18). A boolean; written with no value it is refused. See [Temporal keys](../../databases/postgresql/#temporal-keys). |
| `checks` | One table-level check expression or a sequence of expressions. A scalar such as `status IN ('a','b')` stays one check. |
| `custom_sql` | Custom SQL attached to the table. |
| `columns` / `fields` | Ordered column map. Use one or the other. |
| `indexes` | Ordered table-local index map. |
| `constraints` | Ordered table-local constraint map. |
| `column_families` | Ordered map of a YDB table's column families; see [Column families](../../extend/providers/ydb/declarations/#column-families). |
| `changefeeds` | Ordered map of a YDB table's changefeeds; see [Changefeeds](../../extend/providers/ydb/declarations/#changefeeds). |
| `rls_enabled` | Enables row-level security for the table. |
| `platform` / `overrides` | Dialect-specific override map. A [Spanner row deletion policy](../../extend/providers/spanner/declarations/#row-deletion-policies) sits in its `spanner` group and a [YDB TTL](https://github.com/stokaro/ptah-ydb-plugin#ttl) in its `ydb` group, as `row_deletion_column`, `row_deletion_interval` and, on YDB, `row_deletion_unit`. |
| `auto_partitioning_by_size`, `auto_partitioning_partition_size_mb`, `auto_partitioning_by_load`, `auto_partitioning_min_partitions_count`, `auto_partitioning_max_partitions_count`, `read_replicas_settings`, `key_bloom_filter`, `uniform_partitions`, `partition_at_keys` | A YDB row table's [partitioning, read replicas and key bloom filter](https://github.com/stokaro/ptah-ydb-plugin#partitioning-settings-read-replicas-and-key-bloom-filter), with the values the annotation attributes of the same names take. Every other dialect refuses them. |

Table-local `columns`, `fields`, `indexes`, and `constraints` preserve YAML
author order. Top-level maps render deterministically by sorted key.

### Names with spaces

A table name written as one quoted identifier in double quotes keeps its bytes,
so `name: '" t"'` names the table ` t`. A bare name that begins or ends with
white space, such as `name: " t"`, is refused, in the `name` key and in the map
key alike, because a bare name loses the space and would name `t`. Brackets and
backticks are part of a bare name.

A schema a document names, under a table's `schema`, a grant's `on_schema`, an
extension or a default privilege, follows the same rule: `'" a"'` names the
schema ` a`, and a bare `" a"` is refused with
`schema name " a" begins or ends with white space, which a bare name loses`.

### Names with quote characters

A column, index, constraint, trigger or policy name is the name the database
stores. A double quote, backtick or bracket around it is part of the name:
`name: '"email"'` under `columns` declares a column named `"email"`, quotes
included, which is not the column `email`. Ptah quotes each name once when it
writes SQL, so the statement names exactly that column. Write `email` for the
column `email`.

### Names with dots

A table's schema, or its database on ClickHouse, goes in its `schema` key. A table
name in the map key or in `name` is refused when it holds a dot outside one quoted
identifier: `app.orders`, `'"app".orders'`, `app.` and `a.b.c` alike. A reference to
the table, such as a row policy's `table: app.orders`, reads `app.orders` as the
table `orders` in `app`, while the entry would create one table named `app.orders`.
Write `orders` as the key with `schema: app`, or keep the dot by writing the whole
name as one quoted identifier, `'"app.orders"'`.

## Columns

| Key | Meaning |
| --- | --- |
| `name` | Database column name. Defaults to the column key. |
| `field_name` | Internal Go-schema field name. Defaults to the column key. |
| `api_name` | Shared OpenAPI, GraphQL, and Protobuf column-name fallback. |
| `openapi_name` | Exact OpenAPI property key for this column. |
| `graphql_name` | Exact GraphQL field identifier for this column. |
| `proto_name` | Exact lower-snake-case Protobuf field name for this column. |
| `api_type` | Contract-only type override shared by all three export targets. It must name a type Ptah maps or a declared enum. |
| `api_expose` | Contract exposure: `read`, `write`, `read-write`, or `none`. |
| `type` | SQL type or enum type name. |
| `nullable` | Explicit nullability. |
| `not_null` | Marks the column `NOT NULL`. |
| `primary` | Marks the column as a primary key. |
| `auto_increment` / `auto_inc` | Marks the column as auto-incrementing. |
| `identity_generation` | PostgreSQL identity mode: `ALWAYS` or `BY_DEFAULT`. |
| `identity_start` | Identity `START WITH` value; on YDB, the start of a Serial column's sequence. |
| `identity_increment` | Identity `INCREMENT BY` value; on YDB, the step of a Serial column's sequence. |
| `identity_options` | Raw PostgreSQL identity option clause. |
| `unique` | Adds a unique constraint. |
| `unique_expr` | Uniqueness over an expression. Not implemented; rendering refuses it rather than enforcing uniqueness on the column instead. |
| `generated` | Generated-column SQL expression. |
| `generated_kind` | Generated-column kind: `STORED` or `VIRTUAL`, and on ClickHouse `MATERIALIZED`, `ALIAS` or `EPHEMERAL`. Only ClickHouse's `EPHEMERAL` stands without `generated`; any other kind without an expression is refused. |
| `stored` | Convenience boolean for `generated_kind: STORED`. Ignored unless `generated` is set. |
| `default` | Literal default value. |
| `default_expr` | Default SQL expression, such as `NOW()`. |
| `foreign` | Foreign key reference in `table(column)` form. A table written without a schema is read as the engine reads one in SQL: PostgreSQL, CockroachDB, YugabyteDB, SQL Server and Oracle read it in the session's default schema, so a key to a table of another schema names it, `app.users`. |
| `foreign_key_name` | Explicit foreign key constraint name. |
| `on_delete` / `on_update` | Foreign key actions. |
| `enum` | Inline enum values. |
| `check` | Column check expression. |
| `check_name` | Explicit column check constraint name. |
| `collate` | Collation for the column. |
| `comment` | Column comment. |
| `platform` / `overrides` | Dialect-specific overrides. |

Use one key from each pair on an entry. Columns accept `nullable` or
`not_null`. Indexes accept `fields` or `columns` and `where` or
`condition`. Functions accept `parameters` or `params`. Grants and
revokes accept `privilege` or `privileges`.

An explicit `default: ""` declares an empty string literal. Omitting `default`
or setting it to YAML `null` declares no literal default. On a text column a
literal default is a string: `default: now()` stores the five characters, and a
column whose default is the call `now()` is changed to the string.

If `enum` is provided and `type` is empty or `ENUM`, Ptah creates a generated
enum type name and uses that type for the column.

An enum value, in `enums` or in a column's `enum`, is data rather than a name,
so an item of a sequence keeps its bytes: `[happy, ' sad']` declares the value
` sad`, which PostgreSQL holds apart from `sad`. The one-line form
`'happy, sad'` is split at each comma, and the space around each part is
removed, so a single value that begins with a space needs the sequence form:
`[' sad']` declares ` sad`, and `enum: ' sad'` declares `sad`. A quoted
empty string in a sequence declares the empty value. The comma-separated form
skips empty parts. Quote `null` to use it as a string value.

Each value is declared once. Ptah refuses a value written twice when it
validates or plans the schema, and the message names the column or the enum
that holds it. On MySQL and MariaDB a trailing space does not count outside a
`binary` column, because the server stores both spellings as one value, so
`[ok, 'ok ']` is refused as `ok` written twice. Letter case under a
case-insensitive collation is left to the server, which refuses `[a, A]` with
Error 1291.

MySQL and MariaDB keep a leading space and remove the trailing spaces of a value
when they build the column, so `ENUM('ok ')` holds `ok`. A column of the
`binary` character set is the exception and keeps them. In any other column, a
value that ends in a space would never match the column, so on those engines
Ptah refuses it when it validates, renders or plans the schema. Declare `ok`,
or give the column the binary character set with `charset: binary` in its
`mysql` or `mariadb` platform group. A binary default of the table counts. A
binary default of the schema does not: a table that exists keeps its own
character set when the schema's default changes, and the declaration does not
say whether the table exists.

A member of a `SET` column type is read the same way, so
`type: "SET('a ', 'b')"` is refused too. A character set or a collation written
after the list is not part of the last value, so
`type: "ENUM('ok ') CHARACTER SET utf8mb4"` is refused as well. Reading a
database does not refuse such a value: `ptah db read` and `ptah schema inspect`
describe a binary column that holds `ok ` with its character set.

API names resolve from the target-specific key, then `api_name`, then the
database name. GraphQL and Protobuf table values are stems that Ptah
singularizes and PascalCases into a type or message name; their column values
are exact field identifiers. API metadata changes generated OpenAPI, GraphQL,
and Protobuf contracts, not DDL or migration planning. Unknown keys, invalid
explicit target names, and per-target collisions fail before output. See
[API schema export](../../schema/export/#names-in-the-contract) for complete
semantics and examples.

A column needs a name. An empty column key, or an explicit `name: ""`, fails
rendering on every dialect with `table "<name>" declares a column that has no
name`; PostgreSQL answers `zero-length delimited identifier` and the MySQL
family answers `Incorrect column name ''` for the DDL that used to be produced.

## Constraints

A constraint sits under `tables.<table>.constraints`, or under the top-level
`constraints` map with a `table` key.

| Key | Meaning |
| --- | --- |
| `name` | Constraint name. Defaults to the map key. |
| `table` | Target table. Required for a top-level constraint. A table declared without a schema is also named by its spelling in the default schema, such as `public.items` on PostgreSQL or `dbo.items` on SQL Server. |
| `type` | `PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY`, `CHECK`, or `ASSUME` on ClickHouse. Required. |
| `columns` | Local columns. Required for a key. |
| `check` | The condition of a `CHECK` or an `ASSUME`. |
| `using` | Access method of a MySQL-family `PRIMARY KEY`. |
| `foreign_table` | Referenced table of a foreign key. A table written without a schema is read as the engine reads one in SQL: PostgreSQL, CockroachDB, YugabyteDB, SQL Server and Oracle read it in the session's default schema, so a key to a table of another schema names it, `app.users`. |
| `foreign_column` | One referenced column, for a foreign key of one column; with more `columns` it is refused. |
| `foreign_columns` | Referenced columns of a composite foreign key, one for each of `columns`. Use it instead of `foreign_column`; the two together are refused. |
| `on_delete` / `on_update` | Foreign key actions. |
| `without_overlaps` | Applies `WITHOUT OVERLAPS` to the last column of a `PRIMARY KEY` or `UNIQUE` constraint, a range or multirange (PostgreSQL 18). Needs two or more columns and a boolean value; one written with no value is refused. |
| `period` | Applies `PERIOD` to the last referencing and the last referenced column of a `FOREIGN KEY` (PostgreSQL 18). Needs two or more columns on each side, no `on_delete` or `on_update` but `NO ACTION`, and a boolean value; one written with no value is refused. |
| `disabled` | Declares a `CHECK` or `FOREIGN KEY` the server keeps and checks no row against, which a plan writes as `NOCHECK CONSTRAINT` (SQL Server). Needs a name and a boolean value; one written with no value is refused. |
| `comment` | Constraint comment. |

A target whose capability set does not carry `disabled_constraints` refuses
`disabled`; see
[checks and foreign keys the server does not check](../../databases/sqlserver/#checks-and-foreign-keys-the-server-does-not-check).
A target whose capability set does not carry `temporal_keys` refuses
`without_overlaps` and `period`; see
[Temporal keys](../../databases/postgresql/#temporal-keys).

## Exclusion constraints

Each entry under `exclusions` describes one PostgreSQL exclusion constraint.
Name the table with `table` or `struct_name`. Use `elements` for the indexed
expressions and their comparison operators. An entry also accepts `name`,
`using`, `condition`, `deferrable`, `initially`, `comment`, `requires`
and `dialects`.

```yaml
tables:
  reservations:
    columns:
      slot: {type: tstzrange}
exclusions:
  no_overlap:
    table: reservations
    using: gist
    elements: "slot WITH &&"
```

## Indexes

To index a column, declare the index under `tables.<table>.indexes`.

An index sits under `tables.<table>.indexes`, or under the top-level `indexes`
map with a `table` key.

| Key | Meaning |
| --- | --- |
| `name` | Index name. Defaults to the map key. |
| `table` | Target table. Required for a top-level index. |
| `fields` / `columns` | Indexed columns. Required. |
| `include` | Covered columns: `INCLUDE` on the PostgreSQL family, `COVER` on YDB. |
| `unique` | Builds a unique index. |
| `type` | Dialect-specific index type; `async`, `vector_kmeans_tree`, `fulltext_plain` or `fulltext_relevance` on YDB. |
| Full-text analyzer attributes | YDB [full-text indexes](https://github.com/stokaro/ptah-ydb-plugin#vector-and-full-text-indexes). |
| `where` / `condition` | Partial-index condition where the target has one. |
| `ops` | Operator class. |
| `platform` | Source properties grouped by target. A selected provider decodes the keys it owns; ClickHouse reads `type` and `granularity` under `clickhouse` for a data-skipping index. |
| `comment` | Index comment. |
| `auto_partitioning_by_size`, `auto_partitioning_partition_size_mb`, `auto_partitioning_by_load`, `auto_partitioning_min_partitions_count`, `auto_partitioning_max_partitions_count`, `read_replicas_settings` | A YDB global index's [partitioning](https://github.com/stokaro/ptah-ydb-plugin#index-alteration), with the values the annotation attributes of the same names take. Every other dialect refuses them. |
| `distance`, `similarity`, `vector_type`, `vector_dimension`, `levels`, `clusters` | A YDB [vector index](https://github.com/stokaro/ptah-ydb-plugin#vector-and-full-text-indexes)'s settings, with the values the annotation attributes of the same names take. Every other dialect refuses them. |

## Platform overrides

Use `platform` when one dialect needs a different type or option:

```yaml
tables:
  users:
    columns:
      email:
        type: VARCHAR(255)
        not_null: true
        platform:
          mysql:
            type: VARCHAR(191)
```

Prefer overrides for real dialect differences. Do not use them to hide a schema
shape that the main IR cannot represent.

## Validate the file

Render before applying or generating migrations:

```bash
ptah schema render --schema-file schema.yaml --dialect postgres >/tmp/schema.sql
```

The rendered SQL is the proof that Ptah understood the schema and dialect.
