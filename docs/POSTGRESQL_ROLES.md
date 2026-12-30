# PostgreSQL Role Management with Ptah

This document describes how to use Ptah's PostgreSQL role and privilege management features to create roles and manage object grants through Go struct annotations.

## Overview

Ptah supports PostgreSQL role creation and privilege management through the `//ptah:schema:role` and `//ptah:schema:grant` annotations. This allows you to define database roles and the privileges they need alongside your entity definitions, ensuring that access control is managed as part of your schema migrations.

## Basic Role Definition

Define roles using the `//ptah:schema:role` annotation:

```go
package entities

// Define basic application roles
//ptah:schema:role name="app_user" login="true" comment="Application user role"
//ptah:schema:role name="admin_user" login="true" superuser="true" comment="Administrator role"
//ptah:schema:role name="readonly_user" login="true" comment="Read-only user role"
type UserRoles struct {
    // This struct serves as a container for role annotations
}
```

## Role Attributes

The following attributes are supported for PostgreSQL roles:

### Required Attributes

- `name`: The name of the role (required)

### Optional Attributes

- `login`: Whether the role can login (default: `false`)
- `password` specifies the login credential. See [Role passwords](site/src/content/docs/databases/postgresql.md#role-passwords).
- `dialects` limits the declaration to the named dialects.
- `member_of` lists the roles to join. An explicit list can revoke omitted
  memberships in other declared roles. Omit the attribute to keep existing
  memberships. See [Role memberships](site/src/content/docs/databases/postgresql.md#role-memberships).
- `superuser`: Whether the role has superuser privileges (default: `false`)
- `createdb` or `create_db`: Whether the role can create databases (default: `false`)
- `createrole` or `create_role`: Whether the role can create other roles (default: `false`)
- `inherit`: Whether the role inherits privileges from granted roles (default: `true`)
- `replication`: Whether the role can initiate streaming replication (default: `false`)
- `comment`: Optional comment describing the role
- `settings`: Configuration defaults the role logs in with, `name = value`
  separated by semicolons, each value written in SQL:
  `settings="statement_timeout = '30s'; search_path = '$user', public"`
- `reset_settings`: Settings to take away from the role, separated by commas:
  `reset_settings="work_mem, app.tenant"`

See [Role Settings](#role-settings) for what Ptah manages and what it leaves
alone.

A boolean attribute takes exactly `true` or `false`, and its bare name means
`true`: `login createdb` is `login="true" createdb="true"`. Any other value,
`TRUE`, `yes` or an empty one included, is refused.

## Grant Definition

Define table and schema privileges using the `//ptah:schema:grant` annotation:

```go
package entities

//ptah:schema:role name="app_reader" inherit="true" comment="Application read-only role"
//ptah:schema:role name="app_writer" inherit="true" comment="Application write role"
//ptah:schema:grant role="app_reader" privilege="USAGE" on_schema="public"
//ptah:schema:grant role="app_writer" privilege="USAGE" on_schema="public"
//ptah:schema:grant role="app_reader" privilege="SELECT" on_table="users"
//ptah:schema:grant role="app_writer" privilege="SELECT,INSERT,UPDATE,DELETE" on_table="users"
type AccessControl struct{}
```

### Grant Attributes

- `role`: Role receiving the privilege
- `privilege` or `privileges`: One privilege or a comma-separated privilege list
- `on_table`: Target table for table privileges
- `on_schema`: Target schema for schema privileges such as `USAGE`
- `on_sequence`: Target sequence for sequence privileges (`USAGE`, `SELECT`, `UPDATE`)
- `on_function` selects a function by signature, such as `purge(uuid)`.
- `on_procedure` selects a procedure by signature, such as `archive(uuid)`.
- `columns` limits a table grant to a comma-separated list of columns.
- `dialects` limits the grant to the named dialects.
- `with_option` or `grant_option` emits `WITH GRANT OPTION` (default `false`). A
  bare `with_option` means `true`
- `comment`: Optional comment describing the grant

Choose one target per grant. Table grants are compared at the individual privilege level, so `privilege="SELECT,INSERT"` round-trips with PostgreSQL introspection, which reports one row per privilege.

### Sequence grants

Grant privileges on a standalone sequence (see the [sequences guide](./sequences.md)) with `on_sequence`. The valid sequence privileges are `USAGE`, `SELECT`, and `UPDATE`:

```go
//ptah:schema:sequence name="order_number_seq" start="1000"
type OrderNumberSeq struct{}

//ptah:schema:grant role="app_writer" privilege="USAGE,SELECT" on_sequence="order_number_seq"
type AccessControl struct{}
```

This renders `GRANT USAGE, SELECT ON SEQUENCE "order_number_seq" TO "app_writer";`.

`ptah introspect` describes a grant on a standalone sequence with `on_sequence` as well, so the package it writes compares equal to the database it was read from.

The sequence a `SERIAL` or identity column owns takes grants the same way. It is not declared, so name it `<table>_<column>_seq`, the name the column gives it:

```go
//ptah:schema:grant role="app_writer" privilege="USAGE" on_sequence="orders_id_seq"
type OrderSequenceAccess struct{}
```

Ptah reads that grant back and compares it like any other, so it is planned only when the database lacks it. The grant belongs to the column: after the table or the column is renamed, the database keeps the sequence's old name, and Ptah still matches the grant, under either name, and plans it under the name the database holds.

## Advanced Role Configurations

### Service Roles

```go
// Service role with database creation privileges
//ptah:schema:role name="service_user" login="true" createdb="true" comment="Service user for automated processes"

// Backup role with replication privileges
//ptah:schema:role name="backup_user" login="true" replication="true" comment="Backup user for replication"

// API role with restricted inheritance
//ptah:schema:role name="api_user" login="true" inherit="false" comment="API user with restricted privileges"
```

### Administrative Roles

```go
// Database administrator with full privileges
//ptah:schema:role name="dba_user" login="true" superuser="true" createdb="true" createrole="true" comment="Database administrator"

// Schema manager with role creation privileges
//ptah:schema:role name="schema_manager" login="true" createrole="true" comment="Schema management role"
```

## Generated SQL

Ptah generates appropriate PostgreSQL SQL statements for role management:

### CREATE ROLE Statements

```sql
CREATE ROLE "app_user" WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT NOREPLICATION;
COMMENT ON ROLE "app_user" IS 'Application user role';
```

PostgreSQL has no `CREATE ROLE IF NOT EXISTS`. Applying generated SQL to a
target that already has the role deliberately fails, instead of suppressing the
collision and applying later comments or grants to a role whose security
attributes Ptah did not create.

One path is deliberately different, and it is not an apply: evaluating a schema
file or a migration directory on a `--dev-url` dev database. That database is
reset before the state is materialized on it, but resetting a database does not
clear the server's roles, so a role the server already has cannot be created
there and its `CREATE ROLE` would fail every time. The dev materialization
leaves such a role exactly as the server has it — it never alters it — and
names the ones it skipped on standard error. A role the server does not have is
still created. That is what makes an inspected description replayable into a
clean sibling database on the same server (issue #1267).

Reading a database no longer produces a cluster-role dump. `ptah db read` and
`ptah-compat schema inspect` describe only the roles the schemas being read use
— a role that holds a privilege on a relation, a column or a routine in them
or on one of the schemas, a role that granted one, a role a default privilege
in them names, or a role a row-level security policy names — and
report on standard error how many managed roles they left out. Comparison is
unaffected: a role that exists anywhere in the cluster is never planned as a
`CREATE ROLE`, described or not. Set `PTAH_POSTGRES_INSPECT_ALL_ROLES=1` to
describe every role Ptah manages on the server, which is what you want when the
output is meant to reproduce a cluster's roles somewhere else; apply that output
to a clean target, or reconcile existing roles explicitly before applying it.

### Reserved Role Names

Ptah manages neither the reserved `pg_` roles nor the bootstrap `postgres`
superuser, in either direction: neither read describes them and neither is ever
compared. A desired schema declaring one would therefore be compared against
nothing, read as absent, and planned as a `CREATE ROLE` the server rejects.
Ptah refuses the declaration instead, before anything is compared or planned,
on both the compare path and the generate path, naming the role and the rule:

```text
Error: compare database schema: invalid schema diff: desired schema declares reserved PostgreSQL role "pg_monitor" (PostgreSQL reserves the "pg_" prefix for system roles and refuses CREATE ROLE at SQLSTATE 42939); Ptah manages reserved roles in neither direction, so the declaration is compared against nothing and would be planned as a CREATE ROLE the server refuses; rename the role, or set PTAH_ALLOW_RESERVED_ROLE_NAMES=1 to plan it anyway
```

Both spellings are covered, and they fail for different reasons: `postgres`
because the role already exists (SQLSTATE 42710), and any `pg_` name because
the prefix is reserved (SQLSTATE 42939). The prefix is matched literally, so
`pgbouncer`, `pgadmin` and `pgpool` are ordinary roles and are planned as
before, and so is an uppercase `PG_` name, which PostgreSQL also accepts.

Set `PTAH_ALLOW_RESERVED_ROLE_NAMES=1` to plan the declaration anyway, which is
what Ptah did before the refusal existed. That is not a curiosity: measured on
PostgreSQL 17.10, a cluster bootstrapped as `admin` rather than `postgres`
accepts `CREATE ROLE "postgres"` and the role appears in `pg_roles`. The
variable decides only whether Ptah refuses first or the server does; it changes
neither read, so a `pg_` name still fails at the server whatever it is set to.

Both variables on this page are booleans and read the same way: leaving one
unset selects the default described here, a valid boolean is honored, and
anything else — an exported empty value included — fails the command before it
reads or compares anything, naming the variable and the value. A malformed value
is refused even on a run that declares no reserved role at all. The accepted
spellings are documented once, in
[Configuration](site/src/content/docs/reference/configuration.mdx).

### Role Modifications

When role attributes change between migrations, Ptah generates ALTER ROLE statements:

```sql
-- Enable database creation for existing role
ALTER ROLE "service_user" CREATEDB;

-- Change login capability
ALTER ROLE "api_user" NOLOGIN;

-- Update password: the statement names the variable it is read from
ALTER ROLE "app_user" PASSWORD $PTAH_SECRET_PASSWORD_APP_USER;
```

SQL and Atlas HCL can set `BYPASSRLS`, `CONNECTION LIMIT` and
`VALID UNTIL`. See [Role access](site/src/content/docs/databases/postgresql.md#role-access)
for the scope of each attribute and the `RLS01` warning.

### Role Settings

A role's settings are the defaults `ALTER ROLE ... SET` stores for it in every
database. Ptah manages only the settings a declaration names: a value plans
`ALTER ROLE ... SET` when the server holds another one or none, a name in
`reset_settings` plans `ALTER ROLE ... RESET` when the server holds it, and a
setting the declaration leaves out is never touched. Ptah never writes
`RESET ALL`.

```go
//ptah:schema:role name="app_reader" login="true" settings="statement_timeout = '30s'; search_path = '$user', public" reset_settings="work_mem"
type AppReader struct{}
```

```sql
ALTER ROLE "app_reader" SET "search_path" = '$user', public;
ALTER ROLE "app_reader" SET "statement_timeout" = '30s';
```

A SQL schema file declares the same settings with `ALTER ROLE app_reader SET
statement_timeout = '30s';` and `ALTER ROLE app_reader RESET work_mem;`, and a
YAML role entry with the `settings` and `reset_settings` keys. Atlas HCL has no
attribute for them, so a role read from HCL leaves its settings unmanaged.

A setting takes effect when a session logs in as the role. Open sessions keep
the values they started with, and `SET ROLE` loads none of them. `ALTER ROLE
... IN DATABASE`, `ALTER ROLE ALL`, `SET ... FROM CURRENT` and `RESET ALL` are
refused when the schema is read. A default the server stores for one database
or for every role is reported as left out when the database is read, and
nothing is planned for it. The
[PostgreSQL page](site/src/content/docs/databases/postgresql.md#role-settings)
has the details.

### GRANT and REVOKE Statements

When grants are added or removed for managed roles, Ptah generates `GRANT` and `REVOKE` statements:

```sql
GRANT USAGE ON SCHEMA "public" TO "app_reader";
GRANT SELECT ON TABLE "users" TO "app_reader";
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE "users" TO "app_writer";

REVOKE DELETE ON TABLE "users" FROM "app_writer";
```

For a live PostgreSQL plan, Ptah refuses to revoke a privilege or grant option
when its grantor differs from the connected role. PostgreSQL may accept that
`REVOKE` without removing the privilege. A superuser can revoke a grant made
by the object's owner because PostgreSQL runs its `REVOKE` as that owner.
For another grantor, connect as the named grantor and generate a new plan.

### Role Removal

Roles are not automatically dropped when they disappear from the target schema. Role removal is deliberately manual because roles may be shared with DBAs, infrastructure, or other applications. Grant removal is narrower: Ptah only emits `REVOKE` for privileges attached to roles that are still declared in the target schema, and for privileges a revoke declaration (`REVOKE` in a SQL schema file, `//ptah:schema:revoke`, or an HCL `revoke` block) names.

## Integration with RLS Policies

Roles can be referenced in Row-Level Security policies:

```go
// Define roles first
//ptah:schema:role name="tenant_user" login="true" comment="Multi-tenant user role"
//ptah:schema:role name="admin_user" login="true" superuser="true" comment="Administrator role"
//ptah:schema:grant role="tenant_user" privilege="USAGE" on_schema="public"
//ptah:schema:grant role="tenant_user" privilege="SELECT,INSERT,UPDATE,DELETE" on_table="users"

// Use roles in RLS policies
//ptah:schema:rls:policy name="tenant_isolation" table="users" for="ALL" to="tenant_user" using="tenant_id = current_user_tenant_id()" comment="Tenant isolation policy"
//ptah:schema:rls:policy name="admin_access" table="users" for="ALL" to="admin_user" using="true" comment="Admin full access policy"
```

## Best Practices

### 1. Role Naming

Use descriptive names that clearly indicate the role's purpose:

```go
//ptah:schema:role name="app_readonly" login="true" comment="Application read-only access"
//ptah:schema:role name="app_readwrite" login="true" comment="Application read-write access"
//ptah:schema:role name="app_admin" login="true" superuser="true" comment="Application administrator"
```

### 2. Principle of Least Privilege

Grant only the minimum privileges required:

```go
// Good: Specific privileges for specific purposes
//ptah:schema:role name="backup_service" login="true" replication="true" comment="Backup service role"
//ptah:schema:grant role="analytics_reader" privilege="SELECT" on_table="events"

// Avoid: Unnecessary superuser privileges
//ptah:schema:role name="backup_service" login="true" superuser="true" comment="Backup service role"
```

### 3. Documentation

Always include meaningful comments:

```go
//ptah:schema:role name="analytics_reader" login="true" comment="Read-only access for analytics and reporting"
//ptah:schema:role name="etl_processor" login="true" createdb="true" comment="ETL process role with database creation for temporary schemas"
```

### 4. Password Management

Avoid hardcoding passwords in annotations. Name the environment variable the
password is read from instead, or leave the password out and set it outside
Ptah:

```go
// The password comes from PTAH_SECRET_APP_USER_PASSWORD when the statement runs
//ptah:schema:role name="app_user" login="true" password="$PTAH_SECRET_APP_USER_PASSWORD"
```

## Cross-Database Compatibility

Role annotations use PostgreSQL-shaped semantics. MySQL and MariaDB both host
roles, but Ptah does not yet read or compare their role model, so rendering or
applying a schema with role definitions to either target fails before SQL. Use
a target-specific desired schema and manage roles outside Ptah for those
targets instead of relying on the definitions to be ignored.

## Migration Behavior

### Role Creation Order

Roles are created early in the migration process, before functions and RLS policies that might reference them.

### Role Modification

When role attributes change, Ptah generates appropriate ALTER ROLE statements to update the existing roles.

### Role Removal

**Important**: Ptah does NOT automatically remove roles that exist in the database but are not defined in your schema. This is a safety feature to prevent accidental removal of roles that may have been created by DBAs, other applications, or infrastructure setup.

If you need to remove a role, you must do so manually:

```sql
-- Manual role removal (only when you're certain it's safe)
DROP ROLE IF EXISTS old_service_role;
```

### Dependency Management

Ptah automatically handles dependencies between roles and other database objects:

1. Roles are created before functions and policies that reference them
2. Role attributes are modified when changes are detected
3. Grants are emitted after roles and target objects exist
4. Removed grants for managed roles are revoked before replacement grants are added
5. Memberships a role gains are granted before the ones it loses are revoked,
   except one that would close a loop of memberships with a revoked one, which
   is granted after that revoke
6. Roles are never automatically dropped (manual removal required for safety)

## Password Security

Ptah never prints a declared password or password hash. Every statement that
sets one names an environment variable where the password would stand:
`PTAH_SECRET_PASSWORD_` followed by the role's name in upper case, or the
`$PTAH_SECRET_...` variable a `password` attribute names itself. A plan, a saved
plan, a generated migration file and an error show the variable:

```sql
CREATE ROLE "app_user" WITH LOGIN PASSWORD $PTAH_SECRET_PASSWORD_APP_USER NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT NOREPLICATION;
```

`ptah schema apply` that plans from the schema and applies in one run sends
the declared password. `ptah schema apply --plan` and `ptah migrations up` read
the variable, so export it on the machine that runs them. PostgreSQL takes a
password hash, such as `SCRAM-SHA-256$4096:salt$hash:signature`, in the same
clause, and a hash is handled the same way. See
[Role passwords](site/src/content/docs/databases/postgresql.md#role-passwords).

## Testing

Use the integration test framework to verify role functionality:

```bash
# Test PostgreSQL role scenarios
docker compose --profile test run --rm ptah-tester --scenarios=dynamic_roles_basic,dynamic_roles_advanced --databases=postgres

# Test cross-database compatibility
docker compose --profile test run --rm ptah-tester --scenarios=dynamic_roles_cross_database
```

## Troubleshooting

### Common Issues

1. **Role already exists**. A live comparison skips a matching role and plans
   changes for differing attributes. A generated file contains `CREATE ROLE`
   and fails if the name already exists. Compare against the target first.
2. **Permission denied**: Ensure the migration user has sufficient privileges to create roles
3. **Role dependencies**: Check that roles are not referenced by other database objects before removal

### Debugging

Enable verbose logging to see generated SQL statements:

```bash
# Run with verbose output to see role creation SQL
docker compose --profile test run --rm ptah-tester --verbose --scenarios=dynamic_roles_basic
```

## Examples

See the integration test fixtures for complete examples:

- `integration/internal/fixtures/entities/016-roles/`: Basic role definitions
- `integration/internal/fixtures/entities/017-roles-advanced/`: Advanced role configurations

These examples demonstrate real-world usage patterns and can serve as templates for your own role definitions.
