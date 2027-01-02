# Dialect capabilities

Ptah maps several real database targets onto shared implementations: MySQL and
MariaDB share one planner family; CockroachDB and YugabyteDB share the
PostgreSQL family with target-specific capability presets; SQL Server uses
its own T-SQL renderer and dbschema implementation while initially reusing the
closest generic planner path; and versions within a single dialect differ in
which DDL they accept. Instead of forking a new dialect for every variant,
capability-aware planners and renderers consult a **capability set** — a
validated, read-only set of `Capability` flags describing what the concrete
target accepts — and restrict or enable individual emissions accordingly
(issues #225/#226/#171).

Package: `core/platform/capability`.

## Cross-cutting artifact distribution

OCI artifact distribution is a cross-cutting Ptah capability, not a database
dialect capability key in `core/platform/capability`.

- **Bring-your-own OCI registry** — native migration and desired-schema push/pull against OCI-compliant registries, authenticated through the Docker credential store.
- **Reference semantics** — unqualified references resolve to `latest`; tags are movable; `@sha256:` digest pins are immutable; a `:tag@sha256:` reference is accepted and resolves by the digest while keeping the tag in the canonical form; pushes to any digest-carrying reference are rejected.
- **Direct migration consumption** — `ptah migrations up`, `status`, and `down` accept `oci://` through `--migrations-dir`. `--verify-sum` on those three verifies the *pulled* directory against the sum that traveled inside the artifact, so over a movable tag it proves internal consistency only, and each of the three prints the resolved digest together with the `@sha256:` reference that pins those exact bytes. Pinning that digest fixes which bytes a later pull gets; it does not establish who published them — see [Identity, integrity, and authenticity](./oci_registry.md#identity-integrity-and-authenticity) for the controls that do.
- **Integrity before publication** — `--verify-sum` on `ptah migrations push` requires the *local* directory to carry a sum and to match it before the upload. It is the same requirement on a different subject, and it publishes rather than consumes: the receipt reports the tags it wrote and the resulting digest as separate fields, and `--format reference` or `--format json` pins the manifest the push wrote, never a tag read back afterwards.
- **Direct schema consumption** — `ptah schema render`, `export`, `inspect`, `compare`, `drift`, `plan`, `apply` and `push`, and `ptah migrations plan` and `generate`, accept `oci://` through `--schema-file`, and every one of them exposes `--plain-http`.
- **Canonical desired schema** — schema publication emits exactly one lossless canonical `schema.hcl` and fails closed on managed data, lossy diagnostics, or unstable HCL round trips.
- **Deployment reporting** — successful, non-dry-run OCI-backed `migrations up` runs that add committed revisions attach a best-effort, redacted deployment report unless `--skip-report` is set. `--deployment-label` records the environment. No-op runs do not publish a report.
- **OCI referrers** — deployment, lint, and plan reports attach to exact source digests. Native Referrers API discovery is preferred; Ptah merges the standard tag-schema fallback with per-attachment durable tags for concurrent Ptah writers. `ptah oci referrers` lists direct descriptor metadata with type and output-format filters; `ptah oci fetch` downloads the payload of one report.
- **Atlas boundary** — Ptah does not implement the Atlas Cloud API. `ptah-compat migrate push` and `schema push` publish to the repository you configure, and `atlas://` references resolve against `PTAH_ATLAS_REGISTRY` or a `repo` block.

See [OCI Registry Artifacts](./oci_registry.md) for commands, authentication,
pinning, integrity, security, GHCR CI, and the Atlas-to-OCI concept mapping.

## Workflow capability: declarative database testing

Ptah also provides a product-level testing capability through
`ptah migrations test`, `ptah schema test`, and the exported
`migration/dbtest` package. It can migrate to selected versions, apply a desired
schema, load seed fixtures, execute SQL, and assert row counts, scalar values,
or expected errors against a disposable database.

This workflow is not a dialect capability key: it composes the existing
migrator, schema renderer, seeder, database connection, and shadow-database
lifecycle. It runs locally under the MIT license with no account requirement.
Atlas CE cannot run the corresponding migration or schema test commands; Atlas
keeps that testing framework in its proprietary feature set. See
[Declarative database testing](testing.md).

Desired-schema source format is independent of dialect capabilities. Go
annotations, YAML/HCL/SQL files, and external commands that emit SQL, HCL, or
YAML all resolve into Ptah's schema IR before capability-aware planning and
rendering begin.

## The model

Each layer below asks the same capability set a different question:

- **Intent (planner).** A planner configured with a capability set records
  intent on AST nodes — e.g. a MariaDB-preset planner sets `IfExists` on
  constraint drops because MariaDB accepts guarded drops.
- **Validity (renderer).** Capability-aware renderers check modifiers against
  *their own* target capability set and drop anything the target would reject —
  the `mysql` renderer strips `IF EXISTS` from constraint and index drops even
  if a stray intent flag reaches it. Some newer dialect surfaces, including the
  initial SQL Server renderer, still rely on planner/configuration boundaries
  for unsupported feature suppression unless the renderer-specific section below
  says a modifier is validated again.
- **Reading (parser).** The SQL parser asks `drop_index_if_exists` and
  `drop_constraint_if_exists` before it reads a MySQL-family `ALTER TABLE`
  guard, so a schema file may carry a guard only where the renderer would write
  one. The `mysql` parser refuses the guard, as MySQL does.

At the `Capabilities` type level the zero set is valid and reads as
"everything absent" (`Has` reports false for every key). The **planners** deliberately do NOT
treat nil as assume-nothing, though: a zero-value planner (`&mysql.Planner{}`,
`&postgres.Planner{}`) defaults to its dialect's current-line preset, so it
behaves exactly like `New()`. An assume-nothing planner would be a trap — it
would silently downgrade CHECK additions to warnings (turning a CHECK
modification into a destructive drop-without-re-add) and re-spell CHECK drops.
Restricting emissions is always an explicit choice: pass a legacy preset or a
composed set to `NewWithCapabilities`.

## Registry

Capability keys are a **curated registry** — `Validate()` rejects unknown keys,
so typos fail fast. Current registry:

<!-- BEGIN GENERATED CAPABILITY KEYS -->
| Capability | Meaning |
|---|---|
| `add_column_with_default` | a column added with a default fills that default into the rows the table already holds (YDB 26.1+) |
| `add_constraint_not_valid` | NOT VALID on an added constraint and VALIDATE CONSTRAINT to complete it (PostgreSQL family) |
| `advisory_locks` | PostgreSQL advisory lock functions |
| `alter_column_default` | ALTER TABLE sets and removes a column default in place (not SQLite; YDB 26.2+) |
| `alter_column_drop_not_null` | ALTER TABLE removes NOT NULL from an existing column in place (not SQLite) |
| `alter_column_set_not_null` | ALTER TABLE adds NOT NULL to an existing column in place (not SQLite before 3.53, ClickHouse 24.11+ without a DEFAULT, or YDB) |
| `alter_column_type` | ALTER TABLE changes a column's type in place (not SQLite or YDB) |
| `alter_generated_column_expression` | in-place ALTER COLUMN SET EXPRESSION for generated columns (PostgreSQL 17+) |
| `alter_table_algorithm_lock` | ALGORITHM= and LOCK= clauses on ALTER TABLE, which the server refuses when it cannot honor them (MySQL, MariaDB) |
| `async_indexes` | an index the server maintains asynchronously, YDB's GLOBAL ASYNC |
| `async_replication` | Ptah declares, reads and plans an async replication of another database's tables (YDB's CREATE ASYNC REPLICATION) |
| `backup_collections` | Ptah declares, reads and plans a backup collection (YDB's CREATE BACKUP COLLECTION; not modeled) |
| `catalog_check_constraint_table_name` | information_schema.CHECK_CONSTRAINTS carries TABLE_NAME (MariaDB only) |
| `catalog_default_privileges` | the catalog has pg_default_acl, the relation recording ALTER DEFAULT PRIVILEGES grants |
| `catalog_dependencies` | the catalog exposes pg_depend |
| `catalog_keep_sequence_grants` | the catalog reports a KEEP SEQUENCE grant (Oracle's *_TAB_PRIVS views) |
| `catalog_partitions` | the catalog has pg_inherits, which records partition parentage |
| `catalog_recursive_cte` | the server accepts a WITH RECURSIVE query that also reads the pg catalogs |
| `catalog_row_statistics` | the catalog exposes planner row-count statistics (pg_stat_all_tables) |
| `catalog_schema_privileges` | the catalog reports a system privilege granted on one schema (Oracle's DBA_SCHEMA_PRIVS) |
| `catalog_trigger_definitions` | the read takes a trigger's WHEN condition from the catalog: pg_get_triggerdef on the PostgreSQL wire, USER_TRIGGERS on Oracle |
| `catalog_vector_info` | the catalog reports a vector column's dimension, element format and storage form |
| `catalog_view_dependencies` | a catalog naming the tables a view reads (MySQL information_schema.VIEW_TABLE_USAGE) |
| `changefeed_schema_changes` | a changefeed writes a record for each schema change, SCHEMA_CHANGES (YDB 25.3 and later) |
| `changefeed_topic_auto_partitioning` | a changefeed's topic gains partitions as writes grow, TOPIC_AUTO_PARTITIONING (behind a flag on YDB 25.1) |
| `changefeed_user_sids` | a changefeed names the user of each change, USER_SIDS (YDB 26.1 and later) |
| `changefeeds` | Ptah declares, reads and plans a table's changefeeds and their topics' consumers (YDB's ADD CHANGEFEED) |
| `check_constraints` | the grammar has CHECK constraints at all, enforced or not (not YDB) |
| `check_constraints_enforced` | CHECK constraints are enforced, not parsed-and-ignored (MySQL 8.0.16+, MariaDB 10.2.1+, PostgreSQL) |
| `check_grant_statement` | a statement answering whether the connected account holds a privilege (ClickHouse CHECK GRANT) |
| `column_families` | Ptah declares, reads and changes a row table's column families and the columns each holds (YDB's FAMILY) |
| `column_family_cache_mode` | a column family takes CACHE_MODE, keeping its columns in memory (YDB 25.4 and later, behind a flag on 25.3) |
| `column_store_tables` | Ptah declares, reads and plans YDB column-oriented tables with hash partitioning |
| `comment_attributes` | the comments of a table, its columns and its indexes kept as user attributes of the table, written by Ptah's COMMENT ON (YDB) |
| `common_table_expressions` | a SELECT can open with a WITH clause naming subqueries (not YDB) |
| `composite_types` | CREATE TYPE ... AS (field type, ...) |
| `constraint_comments` | COMMENT ON CONSTRAINT ... ON a table, stored where obj_description reads it back |
| `continuous_aggregates` | TimescaleDB continuous aggregates: CREATE MATERIALIZED VIEW WITH (timescaledb.continuous) and the catalog that reads one back |
| `coordination_nodes` | Ptah declares, reads and plans YDB coordination nodes, through a statement of its own that its YDB connection runs |
| `correlated_subqueries` | a subquery can read a column of the query that contains it (not YDB, ClickHouse 24) |
| `create_index_concurrently` | CREATE [UNIQUE] INDEX CONCURRENTLY (PostgreSQL; a compatibility no-op on CockroachDB) |
| `create_index_statement` | a standalone CREATE INDEX statement (not YDB, which declares an index in CREATE TABLE or adds it with ALTER TABLE) |
| `create_or_replace_trigger` | single-statement trigger replacement (PostgreSQL/MariaDB CREATE OR REPLACE, SQL Server CREATE OR ALTER; not MySQL) |
| `create_or_replace_view` | a view's query is replaced in one statement: CREATE OR REPLACE VIEW, or SQL Server's CREATE OR ALTER VIEW (not SQLite or YDB) |
| `database_grants` | Ptah plans a privilege on the database itself (YDB's database root, the MySQL family's ON *) |
| `ddl_inside_transaction` | the server accepts a schema statement inside an explicit transaction, whether or not it rolls one back |
| `deferrable_constraints` | foreign keys declared DEFERRABLE, whose check can be postponed to the end of a transaction (PostgreSQL, YugabyteDB, SQLite) |
| `deferrable_keys` | PRIMARY KEY, UNIQUE and EXCLUDE constraints declared DEFERRABLE (PostgreSQL, and Oracle, which has no EXCLUDE) |
| `disabled_constraints` | CHECK constraints and foreign keys declared disabled, kept and not checked until enabled (SQL Server NOCHECK CONSTRAINT) |
| `document_type_defaults` | YDB's JsonDocument and DyNumber columns take a literal default (YDB 25.3 and later) |
| `domain_comments` | COMMENT ON DOMAIN, stored where obj_description reads it back |
| `domain_types` | CREATE DOMAIN: a base type carrying its own NOT NULL, DEFAULT and CHECK |
| `drop_check_clause` | dedicated ALTER TABLE ... DROP CHECK spelling (MySQL 8.0.16+; NOT MariaDB — verified live) |
| `drop_constraint_generic` | SQL-standard ALTER TABLE ... DROP CONSTRAINT for non-FK constraints (MySQL 8.0.19+, MariaDB, PostgreSQL) |
| `drop_constraint_if_exists` | IF EXISTS guard on constraint drops (MariaDB, PostgreSQL; rejected by MySQL) |
| `drop_index_concurrently` | DROP INDEX CONCURRENTLY (PostgreSQL; disabled on the PostgreSQL-compatible presets that do not emit CONCURRENTLY) |
| `drop_index_if_exists` | IF EXISTS guard on DROP INDEX (MariaDB 10.1.4+, PostgreSQL; rejected by MySQL) |
| `drop_stored_generated_expression` | ALTER COLUMN DROP EXPRESSION preserves the values of a stored generated column (PostgreSQL 13+) |
| `enum_custom_type` | enums are separate named types (PostgreSQL CREATE TYPE ... AS ENUM) |
| `enum_inline_column` | enums are inline column types (MySQL/MariaDB ENUM, ClickHouse Enum8/16) |
| `expression_defaults` | a column default may be an expression the server evaluates, not only a literal (MySQL 8.0.13+, MariaDB 10.2+; not YDB) |
| `extension_comments` | COMMENT ON EXTENSION, stored where obj_description reads it back |
| `external_data_source_secret_paths` | an external data source names a credential by a YDB secret's path, PASSWORD_SECRET_PATH (YDB 25.4 and later) |
| `external_data_sources` | Ptah declares, reads and plans YDB external data sources and external tables (behind a flag on every YDB line) |
| `external_object_replace` | CREATE OR REPLACE replaces an external data source or table in one statement (behind a flag on every YDB line) |
| `external_routine_languages` | a routine may be written in a language other than SQL, JavaScript on MySQL (8.2+) |
| `foreign_key_delete_column_list` | a column list on ON DELETE SET NULL or SET DEFAULT, limiting the action to those columns (PostgreSQL 15+ and YugabyteDB 2025+ only) |
| `foreign_key_match_full` | MATCH FULL on a foreign key, recorded by the server (the PostgreSQL family and MySQL; MariaDB and SQLite drop it) |
| `foreign_key_match_partial` | MATCH PARTIAL on a foreign key, recorded by the server (MySQL, which does not enforce it) |
| `foreign_key_names_per_table` | foreign key names scoped to a table instead of the database on MariaDB 12.1 and later |
| `foreign_keys` | declarative FOREIGN KEY constraints |
| `foreign_keys_create_backing_index` | the database creates the referenced-key backing index (Cloud Spanner) |
| `foreign_keys_require_indexed_reference` | foreign keys require the referenced columns as a full leftmost index prefix (MySQL before 8.4 and MariaDB) |
| `foreign_keys_require_unique_reference` | foreign keys require a declared unique referenced key |
| `full_text_indexes` | Ptah declares, reads and plans YDB fulltext_plain and fulltext_relevance indexes (behind a feature flag) |
| `function_comments` | COMMENT ON FUNCTION, stored where obj_description reads it back |
| `functions` | user-defined functions declared with a return type, a language, and a body |
| `generated_columns` | columns declared GENERATED ALWAYS AS (expr) STORED (PostgreSQL 12+, MySQL 5.7+, MariaDB 10.2+, SQLite 3.31+) |
| `group_principals` | a group is a principal of its own kind, made by CREATE GROUP and never able to log in (YDB) |
| `hypertables` | TimescaleDB hypertables: create_hypertable and the catalog that reads one back |
| `immediate_new_enum_value` | A transaction may create an enum, add a value and use that value before commit. |
| `index_comments` | COMMENT ON INDEX, stored apart from the index's definition where obj_description reads it back |
| `index_covering_columns` | Ptah renders an index's payload columns: INCLUDE on the PostgreSQL family and SQL Server, COVER on YDB |
| `index_include_spgist` | SP-GiST indexes with INCLUDE payload columns (PostgreSQL 14+) |
| `index_partitioning` | Ptah declares, reads and changes a global index's partitioning and read replicas (YDB's ALTER INDEX ... SET) |
| `index_rename` | Ptah plans an index whose name alone changed as a rename in place (YDB's RENAME INDEX) |
| `index_replacement` | an index dropped and added under one name in one ALTER TABLE statement (MySQL and MariaDB) |
| `indexed_column_conversion` | ALTER COLUMN ... TYPE ... USING converts a column a secondary index holds (PostgreSQL, YugabyteDB, CockroachDB 26.4+) |
| `inline_partitions` | Ptah declares, reads and changes a table's partitions inside its definition, and plans ADD, DROP and REORGANIZE PARTITION (MySQL and MariaDB PARTITION BY) |
| `instant_add_column_any_position` | a column added before existing ones (FIRST, AFTER) as an instant change rather than a table rebuild (MySQL 8.0.29+, MariaDB 10.4+) |
| `invisible_indexes` | an index the optimizer does not use: INVISIBLE on MySQL 8.0+, IGNORED on MariaDB 10.6+, NOT VISIBLE on CockroachDB |
| `key_bloom_filter` | Ptah declares, reads and changes whether a row table keeps a bloom filter of its keys (YDB's KEY_BLOOM_FILTER) |
| `key_column_conversion` | ALTER COLUMN ... TYPE ... USING converts a column of the primary key (PostgreSQL, YugabyteDB) |
| `local_bloom_indexes` | Ptah declares, reads and plans YDB column-table local Bloom indexes |
| `local_min_max_indexes` | Ptah declares, reads and plans YDB column-table local min-max indexes |
| `local_ngram_indexes` | Ptah declares, reads and plans YDB column-table local n-gram Bloom indexes |
| `maintain_privilege` | MAINTAIN is a table privilege and belongs to ALL on tables |
| `materialized_view_comments` | COMMENT ON MATERIALIZED VIEW, stored where obj_description reads it back |
| `materialized_view_options` | a materialized view's storage parameters: CREATE MATERIALIZED VIEW ... WITH (fillfactor, ...), ALTER MATERIALIZED VIEW ... SET and RESET, read back from pg_class.reloptions |
| `materialized_views` | CREATE MATERIALIZED VIEW: a view whose query result is stored |
| `migration_lock_timeout` | a migration can be bounded by a lock timeout, which limits how long a statement waits for a lock |
| `migration_statement_timeout` | a migration can be bounded by a statement timeout, which limits how long each statement runs |
| `named_not_null_constraints` | a NOT NULL constraint carries a name the catalog reports back (PostgreSQL 18+) |
| `no_backslash_escapes` | the MySQL-family session's sql_mode names NO_BACKSLASH_ESCAPES, so a string literal Ptah renders for that session keeps each backslash single (set from the session, never by a preset) |
| `non_equi_joins` | a JOIN condition can be any predicate, not only equalities between the joined inputs' columns (not YDB, ClickHouse 24) |
| `not_enforced_checks` | CHECK constraints declared NOT ENFORCED, kept and not checked (PostgreSQL 18+, MySQL 8.0.16+) |
| `not_enforced_foreign_keys` | foreign keys declared NOT ENFORCED, kept and not checked (PostgreSQL 18+) |
| `object_existence_guards` | IF NOT EXISTS on CREATE and IF EXISTS on DROP of a table, view or sequence (Oracle 23+; not T-SQL) |
| `offline_rebuilds_only` | the Oracle database rebuilds an index and moves a table offline alone, so ONLINE answers ORA-00439 (set from the connection, never by a preset) |
| `offset_without_limit` | a SELECT skips rows with a bare OFFSET n, without LIMIT or ROWS (the PostgreSQL family and ClickHouse) |
| `parameterized_decimal` | DECIMAL takes the precision and scale the declaration names (not YDB 25.1, which has Decimal(22,9) only) |
| `partitioning_options` | Ptah declares, reads and changes how a row table splits into partitions, and the partitions it starts with (YDB's AUTO_PARTITIONING_*, UNIFORM_PARTITIONS, PARTITION_AT_KEYS) |
| `policy_comments` | COMMENT ON POLICY, stored where obj_description reads it back |
| `postgres_catalog_functions` | obj_description reads a comment back out of the catalog |
| `primary_key_alterable` | ALTER TABLE changes an existing table's primary key in place (not ClickHouse, SQLite, Spanner or YDB) |
| `primary_key_required` | a table without a primary key is refused (YDB) |
| `procedure_comments` | COMMENT ON PROCEDURE, stored where obj_description reads it back |
| `procedures` | stored procedures: routines that return nothing and are invoked with CALL |
| `publication_generated_columns` | the publication setting publish_generated_columns (PostgreSQL 18+) |
| `publication_schemas` | a logical replication publication FOR TABLES IN SCHEMA, publishing every table of a schema (PostgreSQL 15+) |
| `range_types` | CREATE TYPE ... AS RANGE (SUBTYPE = ...) |
| `read_replicas` | Ptah declares, reads and changes a row table's read replicas (YDB's READ_REPLICAS_SETTINGS) |
| `refresh_dependency_database` | ALTER TABLE ... MODIFY REFRESH reads a dependency without a database as a view of the same database (ClickHouse 26.6+) |
| `relative_grant_paths` | GRANT and REVOKE resolve a single-name relative path against the YDB database root |
| `rename_column_clause` | ALTER TABLE ... RENAME COLUMN renames a column in place (SQLite 3.25+) |
| `rename_table` | ALTER TABLE ... RENAME TO renames a table in place, keeping its rows and indexes |
| `replication_secret_paths` | a replication or a transfer names a secret by its path, TOKEN_SECRET_PATH (YDB 25.4 and later) |
| `resource_pools` | Ptah declares, reads and plans resource pools and their classifiers (YDB's CREATE RESOURCE POOL, behind a flag) |
| `returning_clause` | INSERT, UPDATE and DELETE each return the rows they wrote through RETURNING (not MySQL, MariaDB, YDB 25.1 and 25.2) |
| `role_comments` | COMMENT ON ROLE, stored where shobj_description reads it back |
| `role_management` | named roles plus GRANT/REVOKE of object privileges (PostgreSQL family, ClickHouse, YDB users and groups) |
| `role_membership` | Ptah plans a declared membership of a role in another (GRANT role TO role, YDB's ALTER GROUP ... ADD USER) |
| `role_membership_admin` | a membership may carry WITH ADMIN OPTION (PostgreSQL, MySQL 8, ClickHouse) |
| `role_membership_inherit_set` | a membership carries INHERIT and SET options of its own (PostgreSQL 16 and later) |
| `routine_replacement_resets_definer` | Ptah's plan replaces a modified routine by DROP and CREATE, which makes the connected account its definer, unless only its data access, SQL SECURITY or COMMENT changes, which ALTER sets in place (MySQL, MariaDB) |
| `row_deletion_policy` | a table clause declaring an interval and a timestamp column after which the engine deletes a row (Spanner row deletion policy, YDB TTL) |
| `row_deletion_policy_epoch_column` | a row deletion policy may read an integer column counting seconds, milliseconds, microseconds or nanoseconds since the Unix epoch (YDB TTL ... AS SECONDS) |
| `row_level_security` | row-level security policies (PostgreSQL) |
| `row_level_ttl` | table storage parameters declaring a row-expiry policy (CockroachDB row-level TTL) |
| `schema_comments` | a comment stored against a schema rather than a table or column: COMMENT ON SCHEMA, or on SQL Server an extended property |
| `secondary_engine` | Ptah declares, reads and plans a table's secondary engine and the columns kept out of it (MySQL HeatWave's SECONDARY_ENGINE and NOT SECONDARY, 8.0.16 and later) |
| `secrets` | Ptah declares, reads and plans a YDB secret, whose value comes from an environment variable and is never read back (YDB's CREATE SECRET) |
| `sequence_comments` | COMMENT ON SEQUENCE, stored where obj_description reads it back |
| `sequence_start_counter_only` | CREATE SEQUENCE takes a name and a start counter and refuses the option clauses PostgreSQL takes beside them |
| `sequences` | database sequence objects (SERIAL/BIGSERIAL or explicit CREATE SEQUENCE support) |
| `serial_columns` | SERIAL column types fill the column from an implicit sequence (PostgreSQL serial, YDB Serial) |
| `serial_sequence_keeps_range` | the server keeps a 16- or 32-bit Serial's sequence within the column's range through ALTER SEQUENCE (not YDB) |
| `serial_sequence_options` | Ptah declares, reads and changes a Serial column's sequence start and increment (YDB's ALTER SEQUENCE) |
| `show_routine_privilege` | routine metadata requires the global SHOW_ROUTINE privilege (MySQL 8.0.20+) |
| `small_integer_defaults` | a 16-bit integer column takes a literal default (not YDB 25.1) |
| `sqlite_rename_table_updates_foreign_keys` | a SQLite table rename with legacy_alter_table off updates foreign keys even with enforcement off (SQLite 3.26+) |
| `standard_string_size` | the Oracle database runs with MAX_STRING_SIZE=STANDARD, which refuses a column COLLATE with ORA-43929 (set from the connection, never by a preset) |
| `stored_null_safe_comparison` | a key, TTL, skipping index, CHECK, column default or computed column may hold the null-safe comparison <=> or IS NOT DISTINCT FROM, and the table still takes rows (not ClickHouse before 25.10) |
| `stored_quoted_not` | a stored key, TTL, index, CHECK, column expression, view body, row-policy filter or mutation keeps a quoted name spelled not quoted (not ClickHouse before 26.11) |
| `streaming_queries` | Ptah declares, reads and plans a streaming query (YDB's CREATE STREAMING QUERY) |
| `temporal_keys` | temporal keys: WITHOUT OVERLAPS on a primary key or unique constraint and PERIOD on a foreign key (PostgreSQL 18+ only) |
| `tiered_ttl` | Ptah declares, reads and plans YDB column-table TTL tiers that move data to external storage |
| `topic_consumer_availability_period` | a topic consumer keeps unread records past the retention, availability_period (YDB 25.4 and later) |
| `topics` | Ptah declares, reads and plans a standalone topic and its consumers (YDB's CREATE TOPIC) |
| `transactional_ddl` | schema changes run inside a transaction that rolls back as a unit, which is what --tx-mode all needs |
| `transfers` | Ptah declares, reads and plans a transfer from a topic into a table through a lambda (YDB's CREATE TRANSFER) |
| `trigger_comments` | COMMENT ON TRIGGER, stored where obj_description reads it back |
| `triggers` | CREATE TRIGGER objects, which the inference outbox mode captures source changes with |
| `type_comments` | COMMENT ON TYPE for a composite, range or enum type, stored where obj_description reads it back |
| `unchecked_function_data_access` | the MySQL-family server accepts a NOT DETERMINISTIC function with CONTAINS SQL or MODIFIES SQL DATA: binary logging is off or log_bin_trust_function_creators is on (set from the server, never by a preset) |
| `unique_constraints` | UNIQUE accepted as a constraint rather than only as a unique index (false on Spanner and ClickHouse) |
| `unique_index_on_existing_table` | a unique index can be added to a table that already holds rows (not ClickHouse; behind a flag on YDB) |
| `unique_nulls_distinct_clause` | NULLS [NOT] DISTINCT accepted on a unique constraint or index (PostgreSQL 15+ and YugabyteDB 2025+ only) |
| `user_aggregates` | Ptah declares, reads and plans the aggregates of CREATE AGGREGATE, and replaces one in place with CREATE OR REPLACE AGGREGATE |
| `vector_bit_type` | a vector index takes bit vectors, vector_type = bit (YDB 26.1 and later) |
| `vector_index_maintained_on_write` | a vector index takes in the rows written after its build, so inference may write into an indexed generation (YDB 25.3 and later) |
| `vector_indexes` | Ptah declares, reads, plans and builds for inference a YDB vector index, GLOBAL USING vector_kmeans_tree (behind a flag on YDB 25.1) |
| `view_comments` | COMMENT ON VIEW, stored where Ptah's reader reads it back: obj_description, or a YDB view's attribute |
| `view_options` | a view's PostgreSQL options: CREATE VIEW ... WITH (security_invoker, security_barrier), ALTER VIEW ... SET and RESET, read back from pg_class.reloptions |
| `views` | standalone CREATE VIEW ... AS <query> objects |
| `virtual_generated_columns` | columns declared GENERATED ALWAYS AS (expr) VIRTUAL, computed when read (PostgreSQL 18+, CockroachDB, MySQL, MariaDB, SQLite, Oracle) |
| `wide_date_time_types` | YDB's 64-bit date and time types Date32, Datetime64, Timestamp64 and Interval64 (YDB 25.2 and later) |
| `workload_entities` | Ptah declares, reads and plans resources and workloads (ClickHouse's CREATE RESOURCE and CREATE WORKLOAD, 24.11 and later) |
| `xml_type` | PostgreSQL XML column type |
<!-- END GENERATED CAPABILITY KEYS -->

### Validation rules

`Capabilities.Validate()` enforces:

1. **Known keys only** — anything outside the registry is an error.
2. **Requirement edges** — an enabled capability with a disabled prerequisite
   is a contradiction (`drop_constraint_if_exists` without
   `drop_constraint_generic`: an `IF EXISTS` variant of a statement the target
   does not have). The object-kind keys carry the same rule: a refinement
   cannot outlive its object, so `materialized_views` requires `views` and
   `create_or_replace_trigger` requires `triggers`.
3. **Mutual exclusion groups** — at most one member of a group may be enabled
   (`enum_inline_column` vs `enum_custom_type`: a dialect models enums one way
   or the other).
4. **Foreign-key reference policy** — a target with `foreign_keys` enabled has
   exactly one referenced-key policy: declared unique key, full leftmost index
   prefix, or engine-managed backing index.

Presets are valid by construction (unit-tested); validate hand-built or
composed sets yourself.

### Values that are not booleans

Three capability values have no yes-or-no answer. `core/platform/capability/traits.go`
keeps them as a `Traits` value instead of flattening them into more flags, and
`capability.TraitsFor(dialect, caps)` resolves all three for a target.

| Value | Answers | Range |
|---|---|---|
| `identifier_limit` | The longest identifier the target accepts | A number with the unit it counts, or no modeled limit |
| `enum_modeling` | How the target spells an enumerated column type | `inline`, `named-type`, `unsupported` |
| `foreign_key_reference` | What the target requires of the columns a foreign key points at | `unique`, `indexed`, `backing-index`, `unsupported` |

The identifier limit is the value a boolean cannot carry, because the unit is
half the answer: 63 **bytes** for the PostgreSQL family (`postgres`,
`cockroachdb`, `yugabytedb`), 64 characters for MySQL and MariaDB, 128
characters for SQL Server, 128 bytes for Oracle, and no modeled limit for
ClickHouse and SQLite. PostgreSQL truncates at 63 bytes, so a 32-character accented name is
already over the limit while its rune count says it fits. As flags the limit
would need one key per length, and the unit would have nowhere to live at all.
`IdentifierLimit.Exceeds` is where the byte-versus-character rule is **defined**,
so a caller can ask the question instead of enforcing the limit by rune count.

Those numbers were a dialect switch inside `engine/builtin`'s foreign-key name
validation. The renderer now reads the limit from the capability model, which is
what makes the model load-bearing rather than decorative: it asks the question
instead of carrying its own copy of the switch.

`Exceeds` is not the only place the rule is **applied**. `engine/builtin` and
`dbschema.validateSQLServerIdentifierNames` consume it. `internal/schemaprep`
reads the same limit from the dialect descriptor
(`descriptor.Dialect.IdentifierLimit`): `foreignKeyNameFits` and
`foreignKeyNameWithSuffix` *truncate* a generated name to fit rather than
refusing it, and the truncation needs a budget in the limit's unit, which
`IdentifierLimit` does not expose today. Both read one declaration, so no
dialect switch is left to drift; giving `IdentifierLimit` unit-aware
truncation would let the two share one function, and until then a further
caller should ask `Exceeds` rather than add a copy.

The other two values are read off the boolean set rather than declared beside
it. `enum_inline_column` against `enum_custom_type`, and the three referenced-key
policy keys, are already mutually exclusive groups that `Validate()` polices —
the enum pair under an at-most-one rule, the policy keys under a stricter
exactly-one rule that fires whenever foreign keys are supported. Either way it is
a mode wearing two or three booleans, and reading it as one adds no claim: the
same preset produces the same answer, spelled as what it always meant. `unsupported` is a real answer in both — SQLite models enums
neither way, and ClickHouse has no declarative foreign keys — and differs from a
set that names no mode at all, which only a hand-built set produces and
`Validate()` rejects.

## Presets

<!-- BEGIN GENERATED PRESET MATRIX -->
| Capability | MySQLLegacy | MySQL80 | MySQL8013 | MySQL8016 | MySQL8019 | MySQL8020 | MySQL8029 | MySQL82 | MySQL84 | TiDB75 | MariaDBLegacy | MariaDB102 | MariaDB103 | MariaDB104 | MariaDB1052 | MariaDB1011 | MariaDB121 | Postgres11 | Postgres12 | Postgres13 | Postgres14 | Postgres15 | Postgres16 | Postgres17 | Postgres18 | ClickHouse24 | ClickHouse2411 | ClickHouse2510 | ClickHouse266 | ClickHouse2611 | CockroachDB23 | CockroachDB243 | CockroachDB25 | CockroachDB26 | CockroachDB263 | CockroachDB264 | YugabyteDB24 | YugabyteDB25 | SQLite324 | SQLite325 | SQLite326 | SQLite331 | SQLite352 | SQLite3 | SQLServer2022 | Oracle19 | Oracle21 | Oracle23 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `add_column_with_default` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `add_constraint_not_valid` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `advisory_locks` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `alter_column_default` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
| `alter_column_drop_not_null` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `alter_column_set_not_null` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `alter_column_type` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
| `alter_generated_column_expression` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `alter_table_algorithm_lock` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `async_indexes` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `async_replication` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `backup_collections` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `catalog_check_constraint_table_name` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `catalog_default_privileges` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `catalog_dependencies` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `catalog_keep_sequence_grants` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ |
| `catalog_partitions` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `catalog_recursive_cte` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `catalog_row_statistics` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `catalog_schema_privileges` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ |
| `catalog_trigger_definitions` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ |
| `catalog_vector_info` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ |
| `catalog_view_dependencies` | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ |
| `changefeed_schema_changes` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `changefeed_topic_auto_partitioning` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `changefeed_user_sids` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `changefeeds` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `check_constraints` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `check_constraints_enforced` | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `check_grant_statement` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `column_families` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `column_family_cache_mode` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `column_store_tables` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `comment_attributes` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `common_table_expressions` | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `composite_types` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ |
| `constraint_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `continuous_aggregates` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `coordination_nodes` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `correlated_subqueries` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `create_index_concurrently` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `create_index_statement` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `create_or_replace_trigger` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
| `create_or_replace_view` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
| `database_grants` | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `ddl_inside_transaction` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `deferrable_constraints` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ |
| `deferrable_keys` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ |
| `disabled_constraints` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ |
| `document_type_defaults` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `domain_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `domain_types` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ |
| `drop_check_clause` | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `drop_constraint_generic` | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
| `drop_constraint_if_exists` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ |
| `drop_index_concurrently` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `drop_index_if_exists` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ✅ |
| `drop_stored_generated_expression` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `enum_custom_type` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `enum_inline_column` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `expression_defaults` | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `extension_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `external_data_source_secret_paths` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `external_data_sources` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `external_object_replace` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `external_routine_languages` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `foreign_key_delete_column_list` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `foreign_key_match_full` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `foreign_key_match_partial` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `foreign_key_names_per_table` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `foreign_keys` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `foreign_keys_create_backing_index` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `foreign_keys_require_indexed_reference` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `foreign_keys_require_unique_reference` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `full_text_indexes` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `function_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `functions` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
| `generated_columns` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ |
| `group_principals` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `hypertables` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `immediate_new_enum_value` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `index_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `index_covering_columns` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ |
| `index_include_spgist` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `index_partitioning` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `index_rename` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `index_replacement` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `indexed_column_conversion` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `inline_partitions` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `instant_add_column_any_position` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `invisible_indexes` | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `key_bloom_filter` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `key_column_conversion` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `local_bloom_indexes` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `local_min_max_indexes` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `local_ngram_indexes` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `maintain_privilege` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `materialized_view_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `materialized_view_options` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `materialized_views` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ |
| `migration_lock_timeout` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `migration_statement_timeout` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `named_not_null_constraints` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `no_backslash_escapes` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `non_equi_joins` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `not_enforced_checks` | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `not_enforced_foreign_keys` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `object_existence_guards` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ✅ |
| `offline_rebuilds_only` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `offset_without_limit` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `parameterized_decimal` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
| `partitioning_options` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `policy_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `postgres_catalog_functions` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `primary_key_alterable` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
| `primary_key_required` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `procedure_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `procedures` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
| `publication_generated_columns` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `publication_schemas` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `range_types` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `read_replicas` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `refresh_dependency_database` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `relative_grant_paths` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `rename_column_clause` | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ |
| `rename_table` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ |
| `replication_secret_paths` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `resource_pools` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `returning_clause` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ |
| `role_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `role_management` | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
| `role_membership` | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
| `role_membership_admin` | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ |
| `role_membership_inherit_set` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `routine_replacement_resets_definer` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `row_deletion_policy` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `row_deletion_policy_epoch_column` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `row_level_security` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ |
| `row_level_ttl` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `schema_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ |
| `secondary_engine` | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `secrets` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `sequence_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `sequence_start_counter_only` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `sequences` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
| `serial_columns` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `serial_sequence_keeps_range` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `serial_sequence_options` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `show_routine_privilege` | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `small_integer_defaults` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `sqlite_rename_table_updates_foreign_keys` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ |
| `standard_string_size` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `stored_null_safe_comparison` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `stored_quoted_not` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `streaming_queries` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `temporal_keys` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `tiered_ttl` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `topic_consumer_availability_period` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `topics` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `transactional_ddl` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ |
| `transfers` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `trigger_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `triggers` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `type_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `unchecked_function_data_access` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `unique_constraints` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `unique_index_on_existing_table` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `unique_nulls_distinct_clause` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `user_aggregates` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `vector_bit_type` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `vector_index_maintained_on_write` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `vector_indexes` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `view_comments` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `view_options` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `views` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `virtual_generated_columns` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ |
| `wide_date_time_types` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `workload_entities` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ |
| `xml_type` | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ | ✅ | ✅ | ✅ |
<!-- END GENERATED PRESET MATRIX -->

### Version ladders

A server version receives the preset of the newest step at or below it. This table
lists the steps of each built-in dialect and the keys that change at each step. A
minus sign marks a key the step takes away. The second table lists the release
lines a dialect matches exactly. A dash there means that the dialect matches by its
steps and keeps no such list.

<!-- BEGIN GENERATED VERSION LADDERS -->
| Dialect | From version | Preset | Keys that change |
|---|---|---|---|
| `postgres` | older | `Postgres11()` | — |
| `postgres` | 12 | `Postgres12()` | `generated_columns`, `user_aggregates` |
| `postgres` | 13 | `Postgres13()` | `drop_stored_generated_expression` |
| `postgres` | 14 | `Postgres14()` | `create_or_replace_trigger`, `index_include_spgist` |
| `postgres` | 15 | `Postgres15()` | `foreign_key_delete_column_list`, `publication_schemas`, `unique_nulls_distinct_clause` |
| `postgres` | 16 | `Postgres16()` | `role_membership_inherit_set` |
| `postgres` | 17 | `Postgres17()` | `alter_generated_column_expression`, `immediate_new_enum_value`, `maintain_privilege` |
| `postgres` | 18 | `Postgres18()` | `named_not_null_constraints`, `not_enforced_checks`, `not_enforced_foreign_keys`, `publication_generated_columns`, `temporal_keys`, `virtual_generated_columns` |
| `postgres` | 19 | `Postgres18()` | — |
| `mysql` | older | `MySQLLegacy()` | — |
| `mysql` | 8.0 | `MySQL80()` | `database_grants`, `invisible_indexes`, `rename_column_clause`, `role_management`, `role_membership`, `role_membership_admin` |
| `mysql` | 8.0.13 | `MySQL8013()` | `catalog_view_dependencies`, `common_table_expressions`, `expression_defaults` |
| `mysql` | 8.0.16 | `MySQL8016()` | `check_constraints_enforced`, `drop_check_clause`, `not_enforced_checks`, `secondary_engine` |
| `mysql` | 8.0.19 | `MySQL8019()` | `drop_constraint_generic` |
| `mysql` | 8.0.20 | `MySQL8020()` | `show_routine_privilege` |
| `mysql` | 8.0.29 | `MySQL8029()` | `instant_add_column_any_position` |
| `mysql` | 8.2 | `MySQL82()` | `external_routine_languages` |
| `mysql` | 8.4 | `MySQL84()` | −`foreign_keys_require_indexed_reference`, `foreign_keys_require_unique_reference` |
| `mariadb` | older | `MariaDBLegacy()` | — |
| `mariadb` | 10.2 | `MariaDB102()` | `check_constraints_enforced`, `common_table_expressions`, `create_or_replace_trigger`, `drop_constraint_generic`, `drop_constraint_if_exists`, `drop_index_if_exists`, `expression_defaults` |
| `mariadb` | 10.3 | `MariaDB103()` | `sequences` |
| `mariadb` | 10.4 | `MariaDB104()` | `instant_add_column_any_position` |
| `mariadb` | 10.5.2 | `MariaDB1052()` | `rename_column_clause` |
| `mariadb` | 10.6 | `MariaDB1011()` | `invisible_indexes` |
| `mariadb` | 12.1 | `MariaDB121()` | `foreign_key_names_per_table` |
| `clickhouse` | older | `ClickHouse24()` | — |
| `clickhouse` | 24.11 | `ClickHouse2411()` | −`alter_column_set_not_null`, `check_grant_statement`, `correlated_subqueries`, `non_equi_joins`, `workload_entities` |
| `clickhouse` | 25.10 | `ClickHouse2510()` | `stored_null_safe_comparison` |
| `clickhouse` | 26.6 | `ClickHouse266()` | `refresh_dependency_database` |
| `clickhouse` | 26.11 | `ClickHouse2611()` | `stored_quoted_not` |
| `sqlite` | older | `SQLite324()` | — |
| `sqlite` | 3.25 | `SQLite325()` | `rename_column_clause` |
| `sqlite` | 3.26 | `SQLite326()` | `sqlite_rename_table_updates_foreign_keys` |
| `sqlite` | 3.31 | `SQLite331()` | `generated_columns`, `virtual_generated_columns` |
| `sqlite` | 3.35 | `SQLite352()` | `returning_clause` |
| `sqlite` | 3.53 | `SQLite3()` | `alter_column_drop_not_null`, `alter_column_set_not_null` |
| `sqlserver` | every version | `SQLServer2022()` | — |
| `cockroachdb` | older | `CockroachDB23()` | — |
| `cockroachdb` | 24.3 | `CockroachDB243()` | `triggers` |
| `cockroachdb` | 25 | `CockroachDB25()` | −`transactional_ddl` |
| `cockroachdb` | 26.2 | `CockroachDB26()` | `catalog_trigger_definitions`, `create_or_replace_trigger`, `drop_constraint_generic`, `drop_constraint_if_exists`, `view_options` |
| `cockroachdb` | 26.3 | `CockroachDB263()` | `domain_types`, `function_comments`, `procedure_comments`, `sequence_comments`, `view_comments` |
| `cockroachdb` | 26.4 | `CockroachDB264()` | `indexed_column_conversion` |
| `yugabytedb` | older | `YugabyteDB24()` | — |
| `yugabytedb` | 2025 | `YugabyteDB25()` | `advisory_locks`, `create_or_replace_trigger`, `foreign_key_delete_column_list`, `generated_columns`, `unique_nulls_distinct_clause` |
| `oracle` | older | `Oracle19()` | — |
| `oracle` | 21 | `Oracle21()` | — |
| `oracle` | 23 | `Oracle23()` | `catalog_keep_sequence_grants`, `catalog_schema_privileges`, `catalog_vector_info`, `domain_types`, `drop_index_if_exists`, `object_existence_guards` |

| Dialect | Measured lines | Newest measured line |
|---|---|---|
| `postgres` | each major from 13 | 19 |
| `mysql` | 8.4, 9.7, 26.7, 26.10 | 26.10 |
| `mariadb` | 10.11, 11.4, 11.8, 12.3 | 12.3 |
| `clickhouse` | 24.10, 25.8, 26.3, 26.7, 26.8, 26.9, 26.10, 26.11, 26.12 | 26.12 |
| `sqlite` | — | — |
| `sqlserver` | 15.0, 16.0, 17.0 | 17.0 |
| `cockroachdb` | 25.4, 26.2, 26.3, 26.4 | 26.4 |
| `yugabytedb` | 2024.2, 2025.2, 2026.1 | 2026.1 |
| `oracle` | 19.3, 21.3, 23.26 | 23.26 |
<!-- END GENERATED VERSION LADDERS -->

Every ladder is data. A dialect's descriptor, in
`internal/builtindialects/<engine>.go` for a built-in engine, names its default
preset, the scheme its version string is read with, the steps of its ladder
and its measured lines, and `capability.Resolver` reads them without naming an
engine. Moving a line onto a different preset is an edit to that descriptor,
beside the preset the line deserves.

A preset that covers a newer line than the one it is named after is making a
claim about a server, so the evidence for those claims is kept in the tree
rather than in a commit message.
`core/platform/capability/capability_measured_lines_test.go` holds PostgreSQL
18, MySQL 26 and MariaDB 12 against the servers they were read from, one row
per registry key, recording the statement that decided each key and the
server's verdict. It also separates keys the probe actually asked about from
keys carried over from the line below, because a carried row is not a
measurement of the newer line.

Each entry names the probe run's per-cell artifact. GitHub Actions retains
those artifacts for seven days, so a reader can fetch the supporting transcript
only during that window. The checked-in statement and verdict are the durable
record; rerun the capability matrix to produce a fresh transcript after the
artifact expires.

Both spellings of a CockroachDB version reach its ladder: the banner
`CockroachDB CCL v25.4.5` and the dotted `25.4.5` resolve identically. The step
between `YugabyteDB24()` and `YugabyteDB25()` is the PostgreSQL 11 to 15 engine
swap. Spanner's PostgreSQL interface has no preset here: its provider states
the capabilities of the server it connects to.

`SQLServer2022()` covers Ptah's portable SQL Server/Azure SQL subset: schemas,
tables, `IDENTITY`, enforced CHECK/UNIQUE/FK constraints, basic indexes,
raw-SQL view/trigger rendering, `XML` columns, standalone sequences, and
row-level security in the shape T-SQL has a form for. Drift-safe normalization
for SQL Server-specific view, trigger, and index metadata is outside it.

Filegroups with their data files, partition functions and partition schemes
take no capability key: only SQL Server has them, so their owner binds each
declaration to SQL Server, and a schema rendered or planned for another target
leaves them out. So does the placement of a table or an index on a filegroup
or a scheme, `ON [fg]` or `ON [ps]` with its partitioning column; see the
[SQL Server page](site/src/content/docs/databases/sqlserver.md#table-and-index-placement).

YDB has no preset here. The [YDB provider](site/src/content/docs/extend/providers/ydb.md)
declares its own release lines and reports each session's capabilities,
including the keys a cluster's feature flags decide.

### Saturation: servers newer than the newest measured line

Every version ladder above ends in an open-topped arm, so a server newer than
anything Ptah measured still resolves to the newest preset in its dialect. That
is a stand-in, not a match: whatever the newer release gained or lost is
unmodeled.

The preset such a server receives is byte-identical to `ForDialect`'s, which is
exactly what `ForServerVersionResult`'s boolean means by "no version-specific
preset could be selected". So the boolean is `false` there:

```go
caps, versionSpecific := capability.ForServerVersionResult("mysql", "99.0")
// caps            == capability.MySQL84() == capability.ForDialect("mysql")
// versionSpecific == false   (99.x ran off the top of the ladder)
```

`ResolveServerVersion` separates saturation from the other fallbacks — a
version that could not be parsed and an unmeasured major/minor gap below the
ceiling — and names the newest line the resolver has measured:

```go
resolution := capability.ResolveServerVersion("mysql", "99.0")
// resolution.Capabilities    == capability.MySQL84()
// resolution.VersionSpecific == false   (the dialect default was used)
// resolution.Saturated       == true    (99.x is past the newest measured line)
// resolution.NewestMeasured  == "26.10"
// resolution.Recognized      == true    (99.0 is a version, just an unmeasured one)
```

`Saturated` and `VersionSpecific` are never both true.

A version saturates above the newest measured line of its dialect, which
[the ladder table](#version-ladders) lists. A dialect with a list of measured
lines matches exact major/minor lines: an unmeasured sibling such as MySQL 26.6,
MariaDB 12.2, or CockroachDB 26.1 is not reported as a line-specific match. The
resolver uses a conservative preset between measured lines.
A PostgreSQL major from 13 through the newest measured one is a line-specific
match. An older one is not: it receives the preset its step names. `ptah db
capabilities` says so for a live server, and a command that takes
`--server-version` says so for the version it was given.

Raising one of those numbers is the deliberate act of claiming a newer server
line behaves like the preset it lands on. Do it in the change that measures
that line — never as a side effect of bumping a container tag.

Saturation is only defined where the ladder names a newest measured line. SQLite
names none, so it reports `VersionSpecific=true` with an empty `NewestMeasured`: a
version did select a step, and the matrix declares one SQLite cell with no server
behind it.

An unreadable SQLite version takes the oldest step, because the conservative
direction for a rendered file is the one whose statements the older engine also
accepts. Below 3.25 a column rename is a rebuild of the table, which is a different
plan than the statement describes.

YugabyteDB's step at the 2025 line is an engine swap rather than a feature
release: 2024.2 reports `PostgreSQL 11.2-YB-2024.2.4.0-b0` and 2025.1 reports
`PostgreSQL 15.12-YB-2025.1.0.0-b0`. The number the ladder climbs is the one AFTER
the `-YB-` marker. The banner opens with the PostgreSQL compatibility version, so
the shared parse would read 11.2 and place a 2024 server below every declared
line. A string with no marker therefore selects no line at all and takes the
conservative step rather than spending a number that belongs to a different
product.

SQL Server has one preset for every version, as a measured result rather than an
omission. Every registered key with a T-SQL shape was asked of the release lines
Microsoft supports, and all of them answered identically, so a step would refine
nothing. Its measured lines still decide whether a version is reported as
measured.

`dbschema.ConnectToDatabase` records a saturated resolution at `DEBUG`, naming
the dialect, the server version, and the line it was planned as; an unparseable
version is recorded at `DEBUG` too. Neither reaches a default run's stderr, and
that is deliberate: the CLI's default logger keeps `WARN` and above so that a
clean run emits nothing, and connecting to a supported server is a clean run.
The first connection after a vendor publishes an unmeasured major can saturate,
so a warning would be noise on every command against that server rather than a
diagnostic. Use `--log-level debug` to see it, or read `Saturated` and
`NewestMeasured` from `ResolveServerVersion` directly.

### Recognized: a string that named no server

Silent degradation is correct for a banner read from a live `SELECT version()`
— a server does not typo its own name — and wrong for a string a person typed.
`Recognized` is the field that tells the two apart, and it exists because the
other three cannot:

```go
capability.ResolveServerVersion("postgres", "not-a-version")
// VersionSpecific == false, Saturated == false, NewestMeasured == ""
capability.ResolveServerVersion("mysql", "8.0.42")
// VersionSpecific == false, Saturated == false, NewestMeasured == "26.10"
```

Neither version is reported as line-specific, and they are opposite answers to the
only question an operator's input raises: the first string was ignored, and the
second is a version that selected a preset on a line nobody measured. `Recognized`
is `false` only for the first.

`Recognized == false` implies `VersionSpecific == false`, so a caller holding
operator input reads this field alone and refuses. A caller holding a live
banner should keep ignoring it.

`ptah sql lint`, `ptah schema render` and `ptah schema diff` are those callers. All three refuse an
unrecognized value and never report it as the version they planned against; a
recognized value that did not select an exact measured release line is applied
and announced, on stderr as a warning line and — on `sql lint --format json` —
as `version_note`. Silence is reserved for an exact measured-line match. This is criterion 6 of issue #916
for those commands; every surface that reads a live `SELECT version()` banner
still degrades silently by design, because a server does not typo its own name.

`schema diff` differs from the other two in where its dialect comes from: it
has no `--dialect`, taking the dialect from `--dev-url` or from a source URL, so
the version is resolved inside the diff rather than at the flag. The refusal and
the warning are the same, and they still arrive before a migration-directory
source is replayed into the dev database.

All three also refuse a version that names a **different server product** than
the dialect it was supplied with. A live connection resolves that contradiction in
favor of the string — MariaDB announces itself over the MySQL protocol and
CockroachDB over the PostgreSQL one — and between two values a person typed it
is a silent contradiction instead: `--dialect mysql --server-version
10.11.6-MariaDB` rendered MySQL DDL against MariaDB capabilities at exit `0`
where the same command without a version exited `2`. `capability.BannerPlatform`
answers which product a string names, which is what makes the contradiction
observable at all; `internal/servertarget` reads it and refuses. A banner naming
the dialect it was given with still resolves.

`BannerPlatform` is the only reader of product tokens in the tree —
`ResolveServerVersion` dispatches on it and `dbschema`'s wire-dialect detection
reads it, because a second copy is how a live connection and an offline
resolution come to disagree about which server a banner describes. The tokens
themselves are data: each dialect's descriptor lists its `BannerTokens`, in
`internal/builtindialects/<engine>.go` for a built-in engine. Within the
PostgreSQL wire family the order is load-bearing: YugabyteDB reports
`PostgreSQL 11.2-YB-…`, so the members of a family are tried before its head,
and families in the registry order of their heads. Checking PostgreSQL first
would plan YugabyteDB as PostgreSQL.

Spanner's banner is not a dialect's. Spanner is served only by its executable
provider, and the official-plugin catalog (`internal/providercatalog`) carries
the token its PostgreSQL interface may report. A `postgres://` connection whose
banner carries it is refused with the structured diagnostic
`provider_engine_identified` before anything is read, and a typed
`--server-version` carrying it is refused as naming another server. Neither is
ever planned as PostgreSQL.

A product carries tokens when the **server's own version surface names it**,
because that string is the only evidence the refusal can act on. Seven of the
nine built-in dialects qualify:

| dialect | surface that names the product |
| --- | --- |
| `postgres` | `SELECT version()` — `PostgreSQL 16.3 (Debian …)` |
| `mariadb` | `SELECT VERSION()` — `10.11.6-MariaDB-…`, including the `5.5.5-` replication prefix |
| `cockroachdb` | `SELECT version()` — `CockroachDB CCL v25.4.5 …` |
| `yugabytedb` | `SELECT version()` — `PostgreSQL 15.12-YB-…` |
| `sqlserver` | `@@VERSION` — `Microsoft SQL Server 2025 (RTM-CU7) … - 17.0.4065.4 …` |
| `clickhouse` | `system.build_options` `VERSION_FULL` — `ClickHouse 26.7.3.19` |
| `oracle` | the `v$version` banner — `Oracle AI Database 26ai Free Release 23.26.2.0.0 …` |

`mysql` and `sqlite` are deliberately absent. Measured, a live `mysql:9.7`
answers `SELECT VERSION()` with `9.7.2`, and `sqlite_version()` answers a bare
dotted version. Neither server names its own product anywhere a version string
is read, so `BannerPlatform` correctly returns `""` for both. A token would have
to come from a client banner instead, and the MySQL client's is shared with
MariaDB's (`mysql  Ver 15.1 Distrib 10.11.6-MariaDB`), so it names no server.

SQL Server is the entry with teeth. `@@VERSION` opens with the marketing year,
so a resolver that reads the first number out of it reads `2025`; without the
token, `ptah schema render --dialect postgres --server-version '<that banner>'`
exits `0` and announces that it planned a PostgreSQL saturated past release line
`19.x`. The token claims the banner for its own product first, and the number
`ResolveServerVersion` then spends is the one after the dash — `17.0.4075.5`,
which is the release line, rather than `2025`, which is the year on the box.

A banner naming **only** PostgreSQL names the family and not the product, so it
does not displace a declared dialect already in that family. CockroachDB and
YugabyteDB both speak this wire protocol, and a deployment of either may report
a banner carrying no token of its own.

The PostgreSQL-wire connector (`internal/connector/pgconnect`) answers that case
by keeping the dialect the operator connected with, and `ResolveServerVersion` keeps that dialect's preset for the
same reason: claiming the banner there would replace a member's preset with a
PostgreSQL line. The two readers are held to one answer by
`dbschema.TestWireDialectDetectionAgreesWithTheCapabilityResolver`.

The offline flags are stricter than the live path here, deliberately: a
PostgreSQL banner typed alongside `--dialect cockroachdb` is two values naming
two servers with nothing to prefer between them, so `internal/servertarget`
refuses it even though a live CockroachDB reporting the same banner keeps its
own preset.

All three spell it `--server-version`, and none of them spells it `--version`:
on a CLI that is conventionally the program's own version, and `ptah --version`
prints one. `internal/cli/internal/serverversion` registers the flag and marks it with one
annotation, so `internal/cli/root`'s flag-surface walk can tell it from the two
`--version` flags on the same command tree that mean something else entirely —
`migrations checkpoint --version` names a checkpoint and `schema push
--version` names an artifact tag. The annotation is what the walk reads, so a
command counts because it opted into the contract and never because of how the
flag is spelled.

### Composition

```go
caps := capability.MariaDB1011().With(capability.DropIndexIfExists, false)
if err := caps.Validate(); err != nil { /* reject configuration */ }
planner := mysql.NewWithCapabilities(caps)
```

A set never changes once made: `With` returns a new set, presets are shared
rather than copied, and a set passed to a planner or a renderer is kept as it
is, since no holder can change it. `capability.Of` makes a set from a
`map[Capability]bool` and copies the map, `Map` hands back a copy the caller
owns, and `All` iterates the answered keys in order.

`capability.IndexIncludeSPGiST` distinguishes PostgreSQL 14 and newer from
PostgreSQL 12–13 when rendering `SPGIST` indexes with `INCLUDE` payload
columns. Whole-schema and direct-AST rendering consume the same resolved key,
so a PostgreSQL 13 connection refuses that syntax before emitting SQL.

### Resolving a preset

- `capability.DefaultDialects()` — normalized dialect names with a default
  preset. Use this when a guard or UI needs to cover every dialect Ptah routes
  through `ForDialect` without maintaining a second list.
- `capability.ForDialect("mariadb")` — default preset for a dialect name
  (aliases like `pgx`/`postgresql`, `crdb`/`cockroachdb`,
  and `ysql`/`yugabytedb` normalize first). Used by
  `GetPlanner` and the renderers.
- `capability.ResolveServerVersion("mysql", version)` — the full answer:
  the preset plus `VersionSpecific`, `Saturated`, `NewestMeasured`,
  `Recognized`, and `ResolvedDialect`. Callers acting on a version string a
  person supplied must use this and refuse `Recognized == false`;
  `ForServerVersion` throws that signal away and cannot report it. Do not key
  the product-contradiction refusal on `ResolvedDialect`: it names the ladder
  the preset came from, not the product the string names, and the two disagree
  for exactly the case the commands refuse. Measured,
  `ResolveServerVersion("cockroachdb", "PostgreSQL 16.3")` reports
  `ResolvedDialect == "cockroachdb"` — correctly, because a live CockroachDB
  may report that banner and must keep its own preset — while
  `ptah schema render --dialect cockroachdb --server-version 'PostgreSQL 16.3'`
  exits `2`. YugabyteDB behaves the same way. A caller comparing
  `ResolvedDialect` therefore accepts input the commands reject.
- `capability.BannerPlatform(version)` — which product a version string names,
  or `""` when it names none. This is the question operator input raises:
  compare it with `platform.NormalizeDialect(dialect)` and refuse when it is
  non-empty and different from that. Both halves carry weight. The empty answer
  is not a mismatch — `"8.0.42"` names a version and no product, and
  `--dialect mysql --server-version 8.0.42` exits `0`. And the comparison is
  against the normalized name, because no alias ever appears in the answer:
  `BannerPlatform("CockroachDB CCL v25.4.0")` returns `cockroachdb`, which a
  check against a raw `crdb` would refuse even though
  `--dialect crdb --server-version 'CockroachDB CCL v25.4.0'` exits `0`.
  `internal/servertarget.Resolve` is those two refusals, and it is what both
  `ptah sql lint`, `ptah schema render` and `ptah schema diff` call.
- `capability.ForServerVersion("mysql", version)` — refine using a live
  `SELECT version()` string. Recognizes shapes like `8.0.42-log`,
  `10.11.6-MariaDB-…`, the `5.5.5-10.11.6-MariaDB` replication-protocol prefix
  (MariaDB over the mysql driver resolves to the MariaDB preset), and
  `PostgreSQL 16.3 (…)`. PostgreSQL-wire banners containing `CockroachDB` or
  `YugabyteDB`/`Yugabyte` resolve to their distributed-SQL presets, and a `Microsoft SQL Server …` or `ClickHouse …` banner resolves to
  the ladder of that product. Whenever the resolution reports
  `Recognized == false`, the preset it carries is the default of the dialect
  named by `ResolvedDialect`, never some other engine's.
  `dbschema.ConnectToDatabase` stores this resolved set in
  `conn.Info().Capabilities`, and live migration generation passes that same
  set through planning, rendering, and safety assessment. Root MySQL 8.4+
  connections keep the conservative unique-key policy because a session value
  sampled through a pool may not belong to the session that executes the SQL.
  `DatabaseConnection.WithSession` reads
  `restrict_fk_on_non_standard_key` on its pinned physical connection before
  invoking the callback: `ON` keeps the unique-key policy, while `OFF` selects
  the indexed-left-prefix policy for planning and execution on that same
  session.

Offline SQL generation has no server banner to inspect. Factories such as
`engine.Runtime.MigrationPlanner`, `builtin.NewRenderer`, and
`planner.GenerateSchemaDiffSQLStatements` therefore use `ForDialect`, which is
the current-version default for the normalized dialect. Use the
`...WithCapabilities` variants when a caller has a live `DBInfo.Capabilities`
value or wants to pin a specific server version in tests/CI.

`ptah schema render --server-version` and `ptah schema diff --server-version`
are the command-line spellings of that pin, and the default they correct is not
a theoretical one.

On `schema diff` the sharpest case is a changed generated-column expression.
`ALTER COLUMN … SET EXPRESSION` arrived in PostgreSQL 17, and every version from
14 is still supported, so an unpinned diff emits

```sql
ALTER TABLE "t" ALTER COLUMN "b" SET EXPRESSION AS (a * 3);
```

which a PostgreSQL 16 server rejects outright. `--server-version 16` plans the
answer that server can act on instead:

```sql
-- WARNING: Generated column t.b changed, but ALTER COLUMN SET EXPRESSION requires target capability alter_generated_column_expression, unavailable on this target (PostgreSQL added it in 17); manual migration required.
```

The refusal names the capability, not the version, because the version is only
one of the ways to reach it: a PostgreSQL-compatible engine, a managed provider
that withholds the statement, or a preset composed with
`.With(capability.AlterGeneratedColumnExpression, false)` all land on the same
plan while reporting a version number that explains nothing. The release that
added the statement stays in the sentence as the reason the capability is
absent here.

The expression is one change of the column. Its other changes in the same
plan, such as a `NOT NULL` it gains, a new name for that constraint or a new
type, are planned whether or not the target can change the expression in place.
CockroachDB and YugabyteDB take the `SET NOT NULL` on a stored generated column
beside the warning; neither keeps a `NOT NULL` constraint's name, so a named one
is refused there before the plan.

`--server-version 17` still emits the `ALTER`, so pinning selects a plan rather
than degrading every one. `ForDialect("mysql")`
answers `MySQL84()`, which sets `foreign_keys_require_unique_reference`, so a
foreign key onto a plain-indexed column is refused at exit `2` while MySQL 8.0
— and `--dialect mariadb`, at exit `0` — accept it. Passing
`--server-version 8.0.42` selects `MySQL8029()` and the same schema renders;
`--server-version 8.4.0` still refuses it, which is the correct answer for that
server. The flag requires `--dialect`, because without one the command renders
every supported target in a single pass and one server version does not
describe nine engines.

## Declared release lines

This is the version matrix, and it is the declared set: the line, the capability
preset it claims, how much testing stands behind that claim, and whether the
capability probe measures it against a live server. Declared is not the same as
usable. A release line absent from the table still connects, still resolves
capabilities, and still performs the operations those capabilities allow.

It is generated from `internal/capabilityprobe/cells.go`, which is the only
place a release line is declared. The tiered pipeline of stokaro/ptah#1341
reads the same declaration, so the workflow files carry no list of versions and
`scripts/check-docsync.sh` fails the build when this table drifts from
the declaration it was generated from.

Four columns need reading carefully.

**Support** is how much testing stands behind the line — `certified`,
`legacy-tested`, `best-effort`, or `known-incompatible` — and it claims
something about this repository's continuous integration rather than about the
server in front of you. [Support is a separate question from
capability](#support-is-a-separate-question-from-capability), further down, says
what each level does and does not promise.

**Refinement** says how a server on the line reaches its preset.
`version-ladder` means the parsed version selects the arm that answers, so an
observation belongs to that line alone. `measured-release-line` means the
resolver still matches an engine banner, but this line has been measured
directly. `banner-substring` and `dialect-default` mean every release of the
engine receives the same set, so an observation on one release cannot be
credited to one line rather than its siblings.

**Tag names the line** answers the scoping rule: the matrix pins a line and
resolves its newest patch rather than freezing a patch that goes stale when the
vendor ships another. `postgres:17` is a registry line tag and CockroachDB
publishes `latest-v<line>` aliases. YugabyteDB publishes neither form, so the
CI driver queries Docker Hub for the highest numeric tag under the declared
line immediately before Docker runs. The SQL Server tags name a marketing year
where the matrix line is the product version; a `no` records that mismatch.

**Probed by tier 2** is whether the capability probe covers the line at all. A
line is probed when a container reproduces it and the probe has a statement
table for its dialect; both halves are derived, so adding a ClickHouse plan
turns four skipped cells into four probed ones with no workflow edit.

It says nothing about WHEN. The tier 2 fan-out is one job per cell with a
container each, and it does not run on a pull request by default — it runs
nightly, from the workflow's Run button, or when somebody comments
`/capability-matrix` on the pull request, optionally naming dialects or cells
(stokaro/ptah#2185).

<!-- BEGIN GENERATED VERSION MATRIX -->
| Dialect | Release line | Support | Capability preset | Refinement | Container image | Tag names the line | Probed by tier 2 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `postgres` | 19 | certified | `Postgres18` | version-ladder | `postgres:19` | yes | yes |
| `postgres` | 18 | certified | `Postgres18` | version-ladder | `postgres:18` | yes | yes |
| `postgres` | 17 | certified | `Postgres17` | version-ladder | `postgres:17` | yes | yes |
| `postgres` | 16 | certified | `Postgres16` | version-ladder | `postgres:16` | yes | yes |
| `postgres` | 15 | certified | `Postgres15` | version-ladder | `postgres:15` | yes | yes |
| `postgres` | 13 | legacy-tested | `Postgres13` | version-ladder | `postgres:13` | yes | yes |
| `mysql` | 26.10 | certified | `MySQL84` | version-ladder | `mysql:26.10` | yes | yes |
| `mysql` | 9.7 | certified | `MySQL84` | version-ladder | `mysql:9.7` | yes | yes |
| `mysql` | 8.4 | certified | `MySQL84` | version-ladder | `mysql:8.4` | yes | yes |
| `mariadb` | 12.3 | certified | `MariaDB121` | version-ladder | `mariadb:12.3` | yes | yes |
| `mariadb` | 11.8 | certified | `MariaDB1011` | version-ladder | `mariadb:11.8` | yes | yes |
| `mariadb` | 11.4 | certified | `MariaDB1011` | version-ladder | `mariadb:11.4` | yes | yes |
| `mariadb` | 10.11 | certified | `MariaDB1011` | version-ladder | `mariadb:10.11` | yes | yes |
| `clickhouse` | 26.12 | certified | `ClickHouse2611` | version-ladder | `clickhouse/clickhouse-server:26.12` | yes | yes |
| `clickhouse` | 26.11 | certified | `ClickHouse2611` | version-ladder | `clickhouse/clickhouse-server:26.11` | yes | yes |
| `clickhouse` | 26.10 | certified | `ClickHouse266` | version-ladder | `clickhouse/clickhouse-server:26.10` | yes | yes |
| `clickhouse` | 26.8 | certified | `ClickHouse266` | version-ladder | `clickhouse/clickhouse-server:26.8` | yes | yes |
| `clickhouse` | 26.3 | certified | `ClickHouse2510` | version-ladder | `clickhouse/clickhouse-server:26.3` | yes | yes |
| `clickhouse` | 24.10 | legacy-tested | `ClickHouse24` | version-ladder | `clickhouse/clickhouse-server:24.10` | yes | yes |
| `sqlserver` | 17.0 (SQL Server 2025) | certified | `SQLServer2022` | version-ladder | `mcr.microsoft.com/mssql/server:2025-latest` | no | yes |
| `sqlserver` | 16.0 (SQL Server 2022) | certified | `SQLServer2022` | version-ladder | `mcr.microsoft.com/mssql/server:2022-latest` | no | yes |
| `sqlserver` | 15.0 (SQL Server 2019) | certified | `SQLServer2022` | version-ladder | `mcr.microsoft.com/mssql/server:2019-latest` | no | yes |
| `oracle` | 23 | certified | `Oracle23` | version-ladder | `gvenzl/oracle-free:slim` | no | yes |
| `oracle` | 19 (Oracle 19c) | certified | `Oracle19` | version-ladder | `container-registry.oracle.com/database/enterprise:19.3.0.0` | no | yes |
| `cockroachdb` | 26.4 | certified | `CockroachDB264` | version-ladder | `cockroachdb/cockroach:v26.4.3` | no | yes |
| `cockroachdb` | 26.3 | certified | `CockroachDB263` | version-ladder | `cockroachdb/cockroach:latest-v26.3` | yes | yes |
| `cockroachdb` | 26.2 | certified | `CockroachDB26` | version-ladder | `cockroachdb/cockroach:latest-v26.2` | yes | yes |
| `cockroachdb` | 25.4 | certified | `CockroachDB25` | version-ladder | `cockroachdb/cockroach:latest-v25.4` | yes | yes |
| `yugabytedb` | 2026.1 | certified | `YugabyteDB25` | measured-release-line | `yugabytedb/yugabyte:2026.1` | yes | yes |
| `yugabytedb` | 2025.2 | certified | `YugabyteDB25` | measured-release-line | `yugabytedb/yugabyte:2025.2` | yes | yes |
| `sqlite` | 3 | certified | `SQLite3` | version-ladder | none | n/a | yes |
| `postgres` | 14 | best-effort | `Postgres14` | version-ladder | `postgres:14` | yes | no: upstream support ended on 2026-11-12 (endoflife.date/postgresql) |
| `mysql` | 26.7 | best-effort | `MySQL84` | version-ladder | `mysql:26.7` | yes | no: upstream support ended on 2026-10-20 (endoflife.date/mysql) |
| `clickhouse` | 26.9 | best-effort | `ClickHouse266` | version-ladder | `clickhouse/clickhouse-server:26.9` | yes | no: upstream support ended on 2026-12-19 (endoflife.date/clickhouse) |
| `clickhouse` | 26.7 | best-effort | `ClickHouse266` | version-ladder | `clickhouse/clickhouse-server:26.7` | yes | no: upstream support ended on 2026-10-24 (endoflife.date/clickhouse) |
| `clickhouse` | 25.8 | best-effort | `ClickHouse2411` | version-ladder | `clickhouse/clickhouse-server:25.8` | yes | no: upstream support ended on 2026-08-29 (endoflife.date/clickhouse) |
| `oracle` | 21 | best-effort | `Oracle21` | version-ladder | `gvenzl/oracle-xe:21-slim` | no | no: an Oracle Innovation Release, not a long-term release, with no extended support (stokaro/ptah#6600) |
| `yugabytedb` | 2024.2 | best-effort | `YugabyteDB24` | version-ladder | `yugabytedb/yugabyte:2024.2` | yes | no: upstream support ended on 2026-12-09 (docs.yugabyte.com/stable/releases/ybdb-releases) |
<!-- END GENERATED VERSION MATRIX -->

Which versions are supported is the vendors' answer, not Ptah's, and the
sources are recorded next to each block of cells in
`internal/capabilityprobe/cells.go`. PostgreSQL does not label releases LTS: it
ships major versions with a five-year window and minor releases inside them, so
the reading here is the newest patch of each still-supported major line. The
`postgres` 13 cell is past that window and exists only because Ptah still ships
a `Postgres13` preset, and a preset with no cell is a claim nothing here can
measure.

Every currently runnable line names a measured preset. A newly declared line
without one fails the `preset coverage` job instead of borrowing the dialect
default and turning green through saturation; stokaro/ptah#916 tracks the
remaining resolver refinement work.

### Support is a separate question from capability

The `Support` column states what this repository's continuous integration
covers. It is not a statement about the server in front of you, and upstream
end-of-life is not Ptah incompatibility: no code here consults a support level
to decide whether an operation may proceed. When the vendor retires a line,
the daily job proposes `best-effort` and stops the probe once the change
merges. Maintainers can choose `legacy-tested` if CI still tests the line.
The preset and dialect stay available. A release line the table does
not declare at all resolves to `best-effort` at runtime — capabilities are
resolved for it and it is not refused.

The generated matrix above is the only release-line classification in this
document. Concrete examples, the current census, and the definitions of each
level live on the reader-facing
[Database support matrix](./site/src/content/docs/databases/support-matrix.md),
which is generated from the same declaration and checked for authored copies of
those facts.

`ptah db capabilities --db-url <url>` reports the resolved profile of one live
server: the preset, how that preset was reached, the support level and release
line with the reason for it, the non-boolean values above, and every capability
key with its value there. It answers "why did Ptah do that against this server"
by asking the resolver documented on this page rather than a second copy of it,
and it executes no DDL and modifies no schema object. Connecting is still
connecting: a `sqlite://` URL naming a file that does not exist creates that
file, exactly as any other command reaching the same URL would.

## Current consumers

- **Executable providers.** A provider reports the capabilities of each session
  it opens, and the host validates them like a preset. A provider that offers
  `units.statement-timeout` carries `migration_statement_timeout` on its
  sessions unless it states the key itself: the host sends the timeout with
  each unit, and the provider stops the unit. It carries no
  `migration_lock_timeout`, so a migration's lock timeout is refused. When the
  provider splits migration bodies (`units.migration-split`),
  `transactional_ddl` decides the transaction mode: without it `file` runs as
  `none` and `all` is refused, and with it a body holding a unit that runs
  outside a transaction is refused under `file` and `all`. The
  provider's row typing and row write rendering (`data.type-rows`,
  `data.render-writes`) receive the target's capabilities with each request,
  because they decide the type a declared column lands on and the statement a
  write takes. The query
  builder renders for a provider engine with the capability facts the engine's
  query dialect declares (`default_capabilities`) when its caller names no
  target; a key the declaration leaves out is unknown, and the clause it gates
  is refused.
- **Foreign key rendering.** Schema rendering validates every foreign key
  before producing statements, including owner/target tables, local and
  referenced columns, compatible column types, duplicate columns and names,
  referential actions, and the target's referenced-key policy. Targets other
  than SQLite create tables first and add foreign keys in a second phase, so
  circular and composite cycles are executable. SQLite keeps constraints
  inline and accepts a standalone unique index as a candidate key when it has
  no `WHERE` clause and every key is a bare column; a key with an expression or
  a `COLLATE` does not qualify. MySQL before 8.4 and MariaDB accept a full leftmost BTREE
  index prefix on InnoDB tables; FULLTEXT, SPATIAL, HASH, parser-backed, prefix,
  and expression indexes do not qualify. The portable MySQL-family path also
  emits `ENGINE=InnoDB` explicitly for every table participating in a foreign
  key when no engine was declared, so the session default cannot silently
  disable referential integrity. It
  rejects MariaDB generated FK columns, MySQL virtual generated FK columns,
  invalid actions on MySQL stored generated columns, and mismatched signedness,
  character sets, or collations. `SET NULL` requires every affected local
  column to be nullable. Explicit foreign-key names must fit the target's
  identifier limit: 63 bytes for the PostgreSQL family, 64 characters for the
  MySQL family, 128 characters for SQL Server, and 128 bytes for Oracle.
  Generated names
  are shortened deterministically before collision checks. Standards-oriented targets require a declared candidate key.
  A disabled `foreign_keys` capability
  or any invalid constraint fails the complete render instead of omitting the
  constraint or returning partial DDL. SQL Server also rejects cycles and
  multiple paths for cascading actions before SQL emission.
- **Constraint drops (MySQL family).** The MariaDB-preset planner requests
  `IF EXISTS` on `DROP CONSTRAINT` / `DROP FOREIGN KEY`; the mariadb renderer
  honors it, the mysql renderer strips it. On MySQL the exactly-once drop
  ownership from #207 remains the only idempotency mechanism — the guard is
  belt-and-braces on MariaDB, never a substitute.
- **`DROP CHECK` spelling.** A planner whose target lacks
  `drop_constraint_generic` (MySQL 8.0.16–8.0.18) requests
  `ALTER TABLE … DROP CHECK <name>` for CHECK removals; the renderer resolves
  the spelling against **its** target too, so the request degrades to the
  generic clause on MariaDB, which has no `DROP CHECK` at all (verified live).
  The MySQL planner also requests it where another constraint of the table has
  the name of the CHECK. MySQL keeps the names of foreign keys, CHECKs and keys
  apart, and answers `DROP CONSTRAINT` with Error 3939 there (measured on 26.10).
  MariaDB column-level CHECKs are removed or changed by `MODIFY COLUMN`;
  `DROP CONSTRAINT` applies to table-level CHECKs and fails on column-level ones.
  A CHECK removal with no valid spelling at all (`MySQLLegacy`) degrades to a
  loud WARNING comment.
- **UNIQUE removals use `DROP INDEX`** (#195). Every MySQL-family preset
  renders `ALTER TABLE … DROP INDEX <name>` for a UNIQUE constraint removal —
  the one spelling valid on every version (verified live on MySQL 9.7 and
  MariaDB 10.11), unlike the generic clause (8.0.19+ only). MariaDB guards it
  with `IF EXISTS` (also verified live, idempotent on absent indexes); the
  mysql renderer strips the guard.
- **CHECK adds on non-enforcing targets.** A target without
  `check_constraints_enforced` gets a loud `WARNING` comment instead of an
  `ADD CONSTRAINT … CHECK` the server would silently ignore. This covers the
  ALTER-time constraint paths (table-level and synthesized field-level);
  column-level `CHECK` clauses inside `CREATE TABLE` / `ADD COLUMN` remain
  emitted — they are valid, parsed-and-ignored syntax on such targets, exactly
  MySQL's own historical behavior.
- **`DROP INDEX` guard.** Intent is planner-side and capability-gated (the
  MariaDB preset requests it, the MySQL preset does not), and the renderer
  validates it again — so the capability is a real knob on both layers.
- **`CREATE INDEX CONCURRENTLY` (postgres).**
  `postgres.New().WithConcurrentIndexes()` emits `CONCURRENTLY` for new
  indexes **only** when the capability is present. It is a policy opt-in
  because concurrent builds cannot run inside a transaction block. The
  high-level migration generator uses the same capability to emit
  `CREATE INDEX CONCURRENTLY` plus `-- +ptah no_transaction` for new indexes on
  populated existing PostgreSQL tables; a capability-less target
  (CockroachDB-style preset, #171) keeps plain `CREATE INDEX` regardless of
  policy.
- **Provider requirements in `ptah sql lint`.** A provider that judges
  `lint.statement-facts` names the capability key each statement needs, and
  `sql lint` compares it with the target's capabilities: a key the target
  answers false is capability/missing. Ptah declares release lines only for its own
  engines, so on another engine no key is answered offline, and a requirement
  is reported as unexamined (coverage/unanalyzed-statements) rather than as unavailable.
- **Distributed-SQL PostgreSQL-family adapters (#171).**
  `platform.CockroachDB` and `platform.YugabyteDB`
  normalize as distinct dialects but reuse the PostgreSQL planner, renderer,
  reader, and writer with capability presets:
  CockroachDB disables `CREATE INDEX CONCURRENTLY`, `DROP INDEX CONCURRENTLY`,
  `XML`, and advisory locks; live CockroachDB v26.2.5 accepts roles, grants,
  row-level security, standalone sequences, and `SERIAL` columns. YugabyteDB
  enables `CREATE INDEX CONCURRENTLY`, roles, grants, row-level security,
  standalone sequences, `XML`, and advisory locks on the measured 2026.1 line;
  only `DROP INDEX CONCURRENTLY` remains disabled. Bidirectional generation
  therefore keeps a concurrent YugabyteDB create and uses ordinary `DROP INDEX`
  for its rollback; only the forward file requires no-transaction execution.
  The `advisory_locks` probe reserves a random key with `pg_try_advisory_lock`.
  It calls `pg_advisory_lock` on the same session and releases each acquisition.
  CockroachDB accepts the reservation and unlock calls but rejects `pg_advisory_lock`.

  CockroachDB and YugabyteDB integration coverage uses opt-in common-subset
  scenarios that run against live OSS containers in CI. The distributed-SQL
  reader gate also seeds table, index, view, materialized view, sequence, and
  row-level security policy objects and then exercises `ptah db read`,
  `ptah-compat schema inspect`, and the shared pgx reader so one broken catalog
  query cannot be hidden by a later broad integration step. Spanner's
  PostgreSQL interface is not one of these adapters: its executable provider
  serves it.
- **Object kinds across the PostgreSQL family (#929).** One planner and one
  renderer serve PostgreSQL, CockroachDB, and YugabyteDB, so the `views`,
  `materialized_views`, `functions`, and `triggers` keys are what lets one
  member of that family refuse an object kind. A refused object is not dropped
  in silence — the renderer writes a line such as
  `-- <DIALECT>: trigger users_touch is not supported by this target; skipped.`
  in its place, and because `schema render` and the apply planner both pass
  through that renderer, the two commands say the same thing about the same
  object. Every row of these four keys was measured against a live server of
  that engine.
- **Stored functions outside the PostgreSQL family (#929).** `functions` is the
  worked example of the rule the key's own doc comment states: it describes
  Ptah's generator, not the engine's brochure, so a preset may claim it only
  where a path emits, reads back **and** plans the object. All three of MySQL,
  MariaDB and SQL Server declared it while nothing implemented it, and
  `ptah schema render --dialect mysql` answered a declared function with
  `-- CREATE FUNCTION f1 not supported in MySQL` — a claim about the server that
  the server contradicts.

  MySQL and MariaDB now have all three parts. The renderer emits the engine's
  own spelling; the reader reads `information_schema.ROUTINES` and
  `information_schema.PARAMETERS`; and the MySQL-family planner gates on this
  key instead of listing functions as an object it cannot host.

  **One node renders one statement.** A modified function still needs the
  drop-then-create pair, because MySQL 26.7.0 refuses
  `CREATE OR REPLACE FUNCTION` with Error 1064, but the drop is a separate node
  the planner emits rather than a line the CREATE visitor prefixes. Putting both
  in one visitor put two statements in one element of
  `GetOrderedCreateStatements`, and the compatibility dev-database path passes
  each element to `ExecuteSQL` unchanged over a DSN that does not enable
  go-sql-driver's `multiStatements`; materializing any desired schema containing
  a function failed with Error 1064 on both engines. An *added* function gets no
  drop at all.

  **Volatility survives a read.** A characteristic is always emitted, because
  with binary logging on and `log_bin_trust_function_creators` off — the pinned
  image's own defaults — a function carrying none of `DETERMINISTIC`, `NO SQL`
  or `READS SQL DATA` is refused with Error 1418. Measured across all fifteen
  combinations of the two axes on MySQL 26.7.0, exactly six
  (`IS_DETERMINISTIC`, `SQL_DATA_ACCESS`) cells survive, and only two of them
  are `NOT DETERMINISTIC`: `NO SQL` and `READS SQL DATA`. So the three
  volatilities take three distinct cells — `IMMUTABLE` → `DETERMINISTIC`,
  `STABLE` → `NOT DETERMINISTIC NO SQL`, `VOLATILE` → `READS SQL DATA` — and the
  reader recovers the value from both columns. They used to share one clause, so
  a declared `STABLE` function read back as `VOLATILE` and planned the same
  destructive replacement on every apply, forever. `SQL_DATA_ACCESS` is advisory
  rather than enforced, which is what makes it usable as the encoding channel
  and is also its cost: a `STABLE` routine's catalog row says `NO SQL` whatever
  its body reads. A data access the volatility does not imply, such as
  `DETERMINISTIC NO SQL` or a procedure's `MODIFIES SQL DATA`, is read into the
  routine's `DataAccess` (the `data_access` annotation attribute) and written
  back beside the deterministic flag, so a routine created again holds the cell
  it was read from. A declaration that states no data access leaves the
  server's: a bare `CREATE PROCEDURE` is stored `CONTAINS SQL`, and HCL carries
  no data access, so neither is planned again for it. `NOT DETERMINISTIC
  CONTAINS SQL` and `NOT DETERMINISTIC MODIFIES SQL DATA` are refused with
  Error 1418 by a server with binary logging on and
  `log_bin_trust_function_creators` off, for an account with `SUPER` too
  (measured on MySQL 26.10 and MariaDB 12.3). The connector reads both
  settings and sets `unchecked_function_data_access` where the server accepts
  the pair, and a plan applied there creates the function with it. A plan for
  any other server, and every migration file and saved plan, writes such a
  function `READS SQL DATA` with a `-- WARNING:` comment and a warning on
  stderr, and does not plan it again while the server holds `READS SQL DATA`
  or the stated pair. A `STABLE` routine with a data access other than
  `NO SQL`, and a `VOLATILE` one with `NO SQL`, have no cell and are refused.

  **What cannot be represented is refused, not dropped.** A security mode that
  is neither `DEFINER` nor `INVOKER` used to render no clause at all, so the
  server applied its `DEFINER` default and every later comparison reported
  `security: DEFINER -> INVKOER` — an operator who asked for invoker rights got
  definer rights and a permanent diff. It is an error now, raised before the
  leading drop is planned. An unknown volatility is refused the same way, and so
  are two type spellings whose catalog form the declaration alone does not
  decide: `REAL` reads back as `double` or `float` depending on whether the
  connection's `sql_mode` includes `REAL_AS_FLOAT` (measured both ways on MySQL
  26.7.0, while `DOUBLE`, `DOUBLE PRECISION` and `FLOAT` are mode-independent),
  and the `NATIONAL`/`NCHAR`/`NVARCHAR` spellings report the SAME
  `DTD_IDENTIFIER` as the plain ones and differ only in `CHARACTER_SET_NAME`
  (`utf8mb3` against `utf8mb4`), a column this comparison does not read. A third
  is `ZEROFILL` written without a display width: the width is what `ZEROFILL`
  pads to, and both engines substitute their own default — `INT ZEROFILL` is
  reported as `int(10) unsigned zerofill` — which the declaration cannot
  predict. Written *with* a width it round-trips exactly, so that width is kept
  rather than stripped as an integer display width would be. All of these are
  refused rather than merely left out of the synonym table, because leaving a
  spelling unfolded keeps it on the desired side against a different catalog
  spelling — permanent drift, the failure this whole section is about.

  **A replacement's two halves travel together.** A modification is planned as
  DROP followed by CREATE, and the DROP is planned only when the CREATE will
  actually render DDL. When it was planned unconditionally, a desired
  declaration whose language this target cannot run produced an executable drop
  in front of a CREATE the renderer answered with a comment: `schema apply`
  deleted the live routine, created nothing, and reported success. Measured on
  MySQL 26.7.0 and MariaDB 12.3.2, zero rows in `information_schema.ROUTINES`
  afterwards. The predicate the renderer and the planner share lives in one
  place so the two cannot drift apart again.

  **A foreign definer is not adopted silently.** MySQL and MariaDB execute a
  `SQL SECURITY DEFINER` routine as its catalog `DEFINER`, not necessarily as
  the account connected to Ptah. The reader captures both that owner and
  `CURRENT_USER()`. If a modified routine would be dropped and recreated by a
  different account, comparison refuses before any migration SQL is planned.
  Connect as the existing definer, declare `SQL SECURITY INVOKER` explicitly,
  or leave the foreign routine unchanged. A routine that states no security
  mode is a definer routine on these engines, as one created by hand is, and is
  refused the same way. Missing ownership facts also fail closed for a modified
  definer routine. The refusal follows
  `routine_replacement_resets_definer`, which names the targets where Ptah's
  plan replaces a routine by DROP and CREATE, not the dialect.

  What is generated also depends on the declared `language`, not on the target
  alone. MariaDB runs one routine language, SQL, and MySQL runs SQL and
  JavaScript, as the `ExternalLanguages` of its descriptor's routine grammar
  state. A server older than MySQL 8.2 refuses a routine in JavaScript, and
  `external_routine_languages` refuses such a routine there before the plan
  runs. A function declared `language="plpgsql"` is PostgreSQL procedural code
  that no envelope makes runnable on either — `RETURNS VOID ... BEGIN PERFORM set_config(...); END;`
  is Error 1064 on MySQL 26.7.0 at the return type, before the body is parsed.
  Such a declaration gets a named skip comment. A function whose body the target
  can run still gets real DDL. That distinction is the point: skipping every
  function would be `-- CREATE FUNCTION f1 not supported in MySQL` in a new
  spelling, and would make this key vacuous again.

  It is a skip rather than a refusal because Ptah cannot yet say which targets a
  declared object belongs to. `//ptah:schema:function` accepts `name`, `params`,
  `returns`, `language`, `security`, `volatility`, `body` and `comment`, and
  `platform.<dialect>.<key>` overrides are granted to exactly three directives —
  field, embedded and table — none of which is a function. An unknown attribute
  is a parse error, so there is no spelling for "this object is PostgreSQL's".
  Refusing here would therefore make one schema applied across postgres, mysql
  and mariadb impossible, and the only alternative available today is `exclude`
  in `ptah.yaml`, which is an operator-side filter at invocation rather than a
  property of the declaration.

  Only a declared language reaches the skip. A routine that declares none is in
  the target's own language: SQL on MySQL, MariaDB and SQL Server, PL/SQL on
  Oracle and plpgsql on PostgreSQL. A comparison reads it in that language, and
  the renderer generates it. An Atlas HCL `procedure` block has no attribute
  for a language, so this is what lets one be created on these engines at all.
  The skip comment names the one word that settles a declaration in the wrong
  language: `language="sql"`, or no language.

  **Routine identity is the engine's, not the table rules'.** Stored-routine
  names are case-insensitive on both engines — with `foo` in the catalog,
  `SELECT Foo(1)` resolves to it and `CREATE FUNCTION BAR` is Error 1304 while
  `bar` exists — and that is independent of the `TableNames` comparison the
  identifier semantics carry. Keying routines by exact spelling made live `foo`
  and desired `Foo` two objects: the diff carried an addition *and* a removal,
  and a successful apply left the database with no function at all. The
  declaration check uses that same identity, so two functions declared as `Foo`
  and `foo` are refused rather than silently reduced to one — while they were
  folded only for comparison and keyed exactly for duplicate detection, the two
  disagreed, and the disagreement discarded a declaration: measured on both
  engines, two declared functions produced one planned statement and one row in
  `information_schema.ROUTINES` after an apply that exited 0. The check is
  dialect-aware rather than part of the shared duplicate-definition validator,
  because PostgreSQL routine names *are* case-sensitive and both spellings are
  legitimate there. Routine
  types are likewise normalized on both sides, because the engines resolve
  synonyms themselves: a declared `INTEGER` is reported as `int`, and the two
  engines further disagree with each other about the legacy display width
  (`int` on MySQL, `int(11)` on MariaDB). Parameter rows are restricted to
  `ROUTINE_TYPE = 'FUNCTION'`, since a procedure of the same name shares the
  function's `SPECIFIC_NAME` and an unrestricted read appends its arguments to
  the function's signature.

  Stored-function DDL is never transactional on these engines. Measured on
  MySQL 26.7.0, `CREATE FUNCTION` inside `START TRANSACTION` survives a
  `ROLLBACK` — it commits implicitly — while an `INSERT` in the same shape rolls
  back. A generated function therefore cannot be grouped into a file-level
  transaction and have that transaction mean anything, which is what the
  migrator's transaction witness refuses.

  One MySQL deployment shape refuses stored functions regardless of what Ptah
  renders, and it is a **privilege** condition rather than a capability one.
  With binary logging enabled and `log_bin_trust_function_creators` off, MySQL
  applies two gates in sequence: a function declaring no characteristic is
  refused with Error 1418, and once it declares one, a connected user without
  the `SUPER` privilege is refused with Error 1419. The renderer answers the
  first; nothing it can emit answers the second. The remedy belongs to the
  operator — grant `SUPER` to the migrating user, run the migration as a user
  that holds it, or do not declare functions for that target — so Ptah replaces
  MySQL's own wording with a message that says exactly that instead of
  forwarding a server error code.

  `functions` stays `true` for the MySQL presets. The key answers "does a Ptah
  path emit, read back and plan this object", and all three exist and are
  proven by a live round trip; it does not answer "may the account you happen to
  be connected as run the statement". No capability key does — a `GRANT` can
  refuse a view or a table as readily — and the presets are resolved from
  the server version, not from the connected user's grants. MySQL with binary
  logging off, and MySQL with binary logging on and a provisioned migrating
  user, both create functions normally.

  Note that `log_bin_trust_function_creators` is the variable MySQL's own error
  text calls "the less safe" option, and measured on MySQL 26.7.0 it removes the
  characteristic gate as well: a function declaring nothing at all is accepted
  with it on. It is not a recommendation here, and Ptah's diagnostic does not
  offer it as one.

  SQL Server declares `true`, for functions and procedures alike.
  `sys.parameters` reports the argument list and the return type as rows, so
  the body and explicit `INLINE` settings come out of
  `sys.sql_modules.definition`, which holds the whole `CREATE` statement. The body starts at the `AS` that opens it, not at
  the `AS` of an `EXECUTE AS` clause or of a parameter written `@a AS INT`.
  A function may omit the body-opening `AS`.
  The principal a routine runs as is read from
  `sys.sql_modules.execute_as_principal_id`, which is `NULL` for `EXECUTE AS
  CALLER`, -2 for `EXECUTE AS OWNER` and the user's id for `EXECUTE AS
  'name'` (measured on SQL Server 2025 RTM-CU9). The first two are the
  routine's security mode, `INVOKER` and `DEFINER`. A named user is a
  `DEFINER` routine whose principal the SQL Server owner keeps in its routine
  options facet, beside `SCHEMABINDING`, `RETURNS NULL ON NULL INPUT` and
  `RECOMPILE`, which `is_schema_bound`, `null_on_null_input` and
  `is_recompiled` report. A comparison sees a change of any of them, and a plan
  writes it. A routine created `WITH ENCRYPTION`, `NATIVE_COMPILATION` or
  an explicit `INLINE` setting is refused by name when the database is read.
  The reader reports every routine `VOLATILE`: SQL Server's determinism verdict follows
  from the body and `SCHEMABINDING`, and no clause states it.
- **One answer shape for every safely skippable object kind (#929).**
  `sequences`, `role_management`, and `row_level_security` use the same named
  skip when a PostgreSQL-family capability set disables them: a role, grant,
  sequence, row-level security enablement, or policy is written as a named
  `-- <DIALECT>: ... skipped.` diagnostic instead of being dropped from a plan
  in silence. No built-in preset disables them: CockroachDB v26.2.5 and
  YugabyteDB 2026.1 accept all three categories. MySQL and MariaDB roles are deliberately different:
  complete-schema validation and rendering fail before SQL because Ptah cannot
  read or converge their role state, so a comment-only success would lose an
  authored security declaration. Printed plans keep safe skip diagnostics; the
  apply execution path drops comment-only statements before target or
  dev-database execution.
- **Every declared object reaches a renderer (#929 item 5).** Whether an object
  kind is converted at all is not decided by the dialect name. Every sequence,
  domain, composite type, range, role, function, view, materialized view,
  trigger, grant and row-level security declaration in a schema becomes an AST
  node for every target, and the target's renderer answers with a statement, a
  supported equivalent, a named skip, or a fail-closed error when continuing
  would lose state. Deleting the node before rendering was the previous
  behavior and it left nothing to report the deletion —
  `ptah schema render` dropped a declared sequence, domain, role or function on
  clickhouse, mysql, mariadb, sqlserver and sqlite and exited 0 with no comment
  and no warning. A diagnostic naming a target that cannot host the object
  states what Ptah generates rather than what the engine can do.
  ClickHouse roles and grants have since left that list: they are planned,
  rendered, read back and diffed as statements (#1025, below), so the diagnostic
  they used to receive is now reserved for the kinds ClickHouse has no concept
  of.
- **ClickHouse roles and grants (#1025).** `ClickHouse24()` sets
  `role_management`. A declared role and a database- or table-scoped grant are
  planned, applied, read back from `system.roles` and `system.grants`, and
  compared to zero difference on the next run. The renderer emits
  `CREATE ROLE IF NOT EXISTS`,
  `GRANT <privileges> ON <scope> TO <role> [WITH GRANT OPTION]`,
  `REVOKE [GRANT OPTION FOR ]<privileges> ON <scope> FROM <role>`, and
  `DROP ROLE IF EXISTS` for a source that spells one out; the planner
  emits roles before grants, because a grant to a role the server does not know
  fails with `Code: 511 ... (UNKNOWN_ROLE)`, and revokes before grants, because
  the server absorbs a narrower grant into a broader one.

  The key is the same key PostgreSQL carries, and it promises a round trip
  rather than a vocabulary. ClickHouse's spelling is its own: `ALTER ROLE` is
  refused, since `system.roles` is `(name, id, storage)` and a role has no
  attribute to alter. Of ClickHouse's access control Ptah manages **roles, grants,
  row policies, settings profiles and the memberships of a role in a role only**.
  Settings profiles and named collections exist on every supported release line, so
  no capability key names them. Users and therefore all of
  their credentials, a role granted to a user, quotas,
  column-scoped grants, and wildcard and global (`*.*`) scopes are outside it. `system.users` is never queried, so no
  credential reaches a description, a plan, or a log.

  Five refusals are the surprising part, and `internal/clickhouserbac` states
  each one before a server is touched:

  - A declared `password`, `login`, `superuser`, `createdb`, `createrole` or
    `replication` is refused rather than dropped. Dropping a password would
    leave an operator believing a credential was set on an object that cannot
    hold one.
  - Declaring the same privilege on both `db.*` and `db.t` is refused. The
    server records only the broader row, in either order, so the narrower grant
    reads as missing on every inspection and the plan re-issues it forever.
  - A grant scope must be written `database.table`. An unqualified table is
    refused because a render is offline and has no current database to resolve
    it against, and resolving an access-control decision against the wrong
    database is not a formatting mistake. A trailing dot is refused too, rather
    than read as the whole database.
  - A grant must name a role the same schema declares. ClickHouse resolves a
    grantee across users and roles with no syntax to choose, so an undeclared
    name either fails at `Code: 511 (UNKNOWN_ROLE)` partway through a migration
    or lands on a USER of that name — where the reader's `user_name IS NULL`
    filter never sees it again, the plan re-issues it forever, and a real
    account holds a privilege nobody declared for it.
  - A privilege name the server REWRITES is refused: `ALL`, `CREATE`, `DROP`,
    `SYSTEM`, `SYSTEM FLUSH`, `ACCESS MANAGEMENT`, `SHOW ACCESS`,
    `SHOW FILESYSTEM CACHES`, and `SHOW` and `ALTER` at table scope. Measured
    per scope on both declared lines: `GRANT ALL` records 45 rows on 26.7 and 39
    on 24.10, `GRANT SHOW ACCESS` is stored as `SHOW ROW POLICIES`, and
    `GRANT SHOW FILESYSTEM CACHES` is accepted and stored nowhere at all. The
    group names that DO read back as written stay declarable, and a name the
    server itself refuses needs no gate here.

  Some live shapes are handled rather than assumed away. A managed role
  carrying a partial revoke — a `GRANT` with an exception, which Ptah's model
  cannot express — fails the comparison instead of comparing equal and reporting
  convergence. So does a managed role holding a grant on a name prefix, such as
  `db.logs_*`, which a REVOKE by that name would not take away. Roles are never dropped: `RolesRemoved` is reported as a named
  comment, because a ClickHouse role is server-wide and may carry grants no
  declared schema describes. For the same reason a read describes only the roles
  the described grants name, and leaves roles whose `storage` is `users_xml` out
  entirely, since SQL does not own them. And an account that may not read the
  access catalog — measured, an account holding only `SELECT`, `SHOW TABLES` and
  `SHOW COLUMNS` is answered `Code: 497 (ACCESS_DENIED)` by both — still gets
  the rest of its schema: the read records `coverage.Role` as not described, so
  comparison withholds every declared role rather than planning a `CREATE ROLE`
  it could not verify. Failing the whole read would have broken reading a
  ClickHouse schema that declares no role at all, a capability this preset had
  no right to remove.

  Two limitations to plan around. ClickHouse RBAC statements carry no
  `ON CLUSTER` clause, so on a cluster they affect the connected replica only;
  Ptah does not model cluster propagation. And a ClickHouse role is not scoped
  to a database, so a role created by a dev or throwaway workflow outlives the
  database that workflow drops.
- **CockroachDB row-level TTL (#1027).** `CockroachDB23()` and the per-line
  presets derived from it set `row_level_ttl`. It is the only key in the
  registry that a CockroachDB preset turns ON rather than off, and the only one
  that is true on a PostgreSQL-compatible engine and false on PostgreSQL itself,
  so a reader meeting it should not assume the usual polarity.

  A declared policy is planned, applied, read back from `pg_class.reloptions`,
  and compared to zero difference on the next run. `CREATE TABLE ... WITH (...)`
  carries a new policy, `ALTER TABLE ... SET (...)` changes one, and
  `ALTER TABLE ... RESET (ttl)` removes the whole configuration in one
  statement. Measured on both declared lines, `SET` replaces only the parameters
  it names, so a declaration that stops naming one has its `RESET` planned
  explicitly.

  What the key promises is the surface the CockroachDB owner
  (`dialect/cockroachdb/crdbschema`) models, not every
  parameter the engine spells, and that boundary is the interesting part. Nine
  parameters read back from the catalog exactly as written. `ttl_expire_after`
  does not — the server canonicalizes the interval, so `'72 hours'` is stored as
  `'72:00:00'` — and is compared by the interval it DENOTES instead, through
  `internal/crdbinterval` (#1605). That is deliberately not a canonicalizer:
  predicting the stored spelling would mean re-implementing PostgreSQL's
  interval rendering and keeping it right forever, while reading both sides into
  a (months, days, microseconds) triple only has to agree with the server about
  what an interval MEANS. The three fields stay apart, because the server keeps
  them apart: a month is not thirty days.

  `ttl_row_stats_poll_interval` is compared the same way, by the duration it
  denotes (#1721); a value below one second, which the server stores nowhere at
  all, is refused. `ttl` itself is refused by name, because it is derived.
  A declaration names the parameters as `platform.cockroachdb.` properties, and
  the policy travels as a table facet the CockroachDB owner compares, plans and
  reverses (#4140).

  `ttl_expire_after` also adds a hidden `crdb_internal_expiration` column, so the
  CockroachDB column read now excludes hidden columns. That closes an older leak
  as well: a table declaring no primary key gets a hidden `rowid`, and
  `ptah db read` described it as a third column of a two-column table long
  before row-level TTL existed. The filter is capability-gated because
  `attishidden` is a CockroachDB column; PostgreSQL and YugabyteDB have neither
  it nor `information_schema.columns.is_hidden`.

  The constraint read leaves out a constraint whose every column is hidden, for
  the same reason: a description cannot hold it without the column. The keyless
  table's key over `rowid`, `<table>_pkey`, is the case that matters. Described,
  it would make every comparison plan `DROP CONSTRAINT <table>_pkey`, which
  CockroachDB refuses.

  A key or index built `USING HASH` spans the declared columns and a hidden
  shard column, such as `crdb_internal_id_shard_16`. It is described over the
  declared columns, so the description applies, and the bucket count the server
  prints is kept beside it. No schema source can declare `USING HASH`, so a
  description applied to another database builds the key unsharded, and a diff
  between the two reports no difference. `ptah db read` and `schema inspect`
  name each one on stderr:

  ```text
  note: 1 CockroachDB key or index built USING HASH is described without it,
  because no schema source can declare hash sharding; a description applied to
  another database builds it unsharded, and a diff between the two reports no
  difference: orders.orders_pkey (16 buckets).
  ```

  Two refusals are about values rather than names. A zero or negative knob is
  refused because the server rejects the negative one and accepts zero while
  storing the parameter nowhere, so neither reads back. A `false` boolean
  normalizes to "not declared", because on the server those are the same state:
  `ttl_pause = false` is stored nowhere and setting it erases an existing
  `true` exactly as a reset does.

  The dialect gate is Ptah's rather than the server's, deliberately. PostgreSQL
  18.4 answers `unrecognized parameter "ttl_expiration_expression"` on its own,
  but YugabyteDB 2026.1 answers `WARNING: storage parameter
  ttl_expiration_expression is unsupported, ignoring` before its error — and an
  engine that IGNORES a retention policy would accept the statement and never
  apply it, leaving an operator believing rows expire when they do not.

- **SQLite native DDL (#148).**
  `SQLite3()` enables enforced CHECK constraints, foreign keys, and
  `DROP INDEX IF EXISTS`. It deliberately leaves generic constraint drops and
  CHECK-drop spelling disabled because SQLite cannot add, drop, or modify
  table constraints in place; those operations require a table rebuild plan.
  The SQLite planner emits native `CREATE TABLE`, `ALTER TABLE ... ADD COLUMN`,
  table rebuilds for the changes `ALTER TABLE` cannot express, indexes, views,
  triggers and drops, and refuses the few changes no rebuild can make safely.
- **Trigger replacement (#158).** Planners mark modified triggers as replacement
  intent. Renderers emit `CREATE OR REPLACE TRIGGER` only when
  `create_or_replace_trigger` is present. PostgreSQL 14+ and MariaDB use
  `CREATE OR REPLACE TRIGGER`; SQL Server uses `CREATE OR ALTER TRIGGER`.
  Targets without it use an explicit drop/create sequence. MySQL and MariaDB
  run the triggers of one table, timing and event in a stored order, and a
  trigger created again runs after the others. Where the desired schema states
  the order, as a schema read from `ACTION_ORDER` does, a plan writes `FOLLOWS`
  and creates every later trigger of the group again, in order. The derived
  rollback does the same for the order before the change. An SQL schema file
  states the order of a group it writes `FOLLOWS` or `PRECEDES` in. A trigger
  follows only a trigger the comparison sees: under `--exclude` or `--include`,
  the nearest one before it that the selection keeps, or none.
- **SQL Server subset (#149).**
  `SQLServer2022()` enables generic constraint drops, enforced CHECK
  constraints, foreign keys, XML, standalone sequences, and single-statement
  trigger replacement. It leaves the enum capabilities disabled because Ptah
  models SQL Server enums as `NVARCHAR(255)` plus `CHECK` constraints. Raw view and trigger definitions can
  be rendered, but SQL Server catalog readback is not yet normalized enough for
  full drift-safe round trips. The preset has `DROP INDEX IF EXISTS` and `DROP
  CONSTRAINT IF EXISTS`.
