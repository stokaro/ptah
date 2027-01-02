# Ptah Migrator

The Ptah Migrator provides versioned database migration capabilities with up/down directions, inspired by the PostgreSQL migrations from the registry package but adapted for the Ptah ecosystem.

## Features

- **Versioned Migrations**: Each migration has a unique version number and description
- **Up/Down Migrations**: Support for both applying and rolling back migrations
- **Transaction Safety**: Global and per-file modes resolve before a migration changes schema or revision state
- **SQL File Support**: Migrations can be defined as SQL files
- **Go Function Support**: Migrations can also be defined as Go functions for complex logic
- **Multiple Database Support**: Runs through Ptah's `dbschema` connections, with migrator-specific handling for PostgreSQL, CockroachDB, YugabyteDB, MySQL, MariaDB, SQL Server, SQLite, ClickHouse and Oracle, and for the engines executable providers serve, such as YDB and Spanner
- **Dry Run Mode**: Preview what migrations would do without actually applying them
- **Migration Status**: Check current migration state and pending migrations
- **Configurable Migration State**: Store migration history in a custom schema/table

## Migration File Structure

Migrations are stored with the following naming convention:

```text
NNNNNNNNNN_description.up.sql    # Up migration
NNNNNNNNNN_description.down.sql  # Down migration
```

Where:
- `NNNNNNNNNN` is a 10-digit version number (e.g., `0000000001`)
- `description` is a snake_case description of the migration
- Each migration must have both `.up.sql` and `.down.sql` files

`NewFSMigrationProvider` and `NewFSMigrator` load repeatable migrations by
default in the Ptah format. Each `R__<identity>.sql` file has no version
or down half. `MigrateUpWithOptions` runs it after the versioned migrations
and again whenever its content changes. Pass `WithoutRepeatableMigrations()`
to work with versioned files alone. The record of each sits in a table beside the
revision table, `<revision table>_repeatable`. The user guide,
[Repeatable migrations](../../docs/site/src/content/docs/versioned/repeatable.md),
lists the engines they run on.

`WithMigrationsTable` keeps an explicit table name across changes of
revision format. Only an unnamed table follows the format default. A
migrator derived for another schema or table maintains its own migration
log. An unknown `WithExecOrder` or `WithRevisionTableFormat` value fails
before the run accesses the database. The empty string selects the default.

### Filesystem Requirements

`NewFSMigrator` and `NewFSMigrationProvider` take an `fs.FS` whose root holds the migration files. Preparing that filesystem is the caller's job:

For embedded migrations, peel off the subdirectory they live in so the files sit at the root of the filesystem the migrator reads:

```go
//go:embed migrations/*.sql
var embedded embed.FS

func newMigrator(conn *dbschema.DatabaseConnection) (*migrator.Migrator, error) {
    migrationsFS, err := fs.Sub(embedded, "migrations")
    if err != nil {
        return nil, err
    }
    return migrator.NewFSMigrator(conn, migrationsFS)
}
```

A directory on disk needs no `fs.Sub`, because `os.DirFS` is already rooted at it:

```go
m, err := migrator.NewFSMigrator(conn, os.DirFS("/path/to/migrations"))
```

`NewFSMigrator` builds the provider and the migrator in one call. To load the migrations without building a migrator, or to configure the migrator separately, use the provider directly:

```go
provider, err := migrator.NewFSMigrationProvider(os.DirFS("/path/to/migrations"))
if err != nil {
    return err
}
m := migrator.NewMigrator(conn, provider)
```

Migrations that are not files at all are registered in memory:

```go
provider := migrator.NewRegisteredMigrationProvider()
provider.Register(migrator.CreateMigrationFromSQL(
    1,
    "Create users table",
    "CREATE TABLE users (id SERIAL PRIMARY KEY);",
    "DROP TABLE users;",
))
m := migrator.NewMigrator(conn, provider)
```

Register each version once, starting at 1 or higher. The registered
provider sorts migrations by version. A custom provider must return
non-nil migrations in ascending order. Supply the function for each
direction you intend to run. Ptah checks the selected migrations before
it runs the first one.

### Example Migration Files

**0000000001_create_users_table.up.sql:**
```sql
CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    email VARCHAR(255) NOT NULL UNIQUE,
    name VARCHAR(255) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_users_email ON users(email);
```

**0000000001_create_users_table.down.sql:**
```sql
DROP INDEX IF EXISTS idx_users_email;
DROP TABLE IF EXISTS users;
```

## Command Line Interface

Migration directory commands use `--dir-format=auto` by default.

Auto mode prefers Ptah paired files (`NNNNNNNNNN_description.up.sql` and
`NNNNNNNNNN_description.down.sql`) when they are present, and otherwise
accepts Atlas-style timestamp files such as `20220318104614_team_A.sql` or
`20240112070806.sql`, plus numeric migration names produced by Atlas importers
such as `1_initial.sql`, `2.sql`, `1_initial.up.sql`, `1_initial.down.sql`,
and `1.my.sql`.

Use `--dir-format=ptah` or `--dir-format=atlas` on `migrations up`,
`migrations down`, `migrations status`, `migrations hash`, and `migrations
validate` when detection should be explicit. Ordinary Atlas and imported
single SQL files are forward migrations. Imported `.down.sql` files are paired
with their matching `.up.sql` version for rollback.

Atlas txtar files can also embed a `down.sql` section that Ptah executes
during rollback:

```sql
-- atlas:txtar

-- migration.sql --
INSERT INTO users (id, name) VALUES (1, 'Alice');

-- down.sql --
DELETE FROM users WHERE id = 1;
```

For Atlas txtar migrations, Ptah executes only the `migration.sql` section for
`migrations up` and only the `down.sql` section for `migrations down`. A
`checks.sql` and `checks/*.sql` sections are pre-migration gates, matching
Atlas semantics:

- Each statement must be a top-level `SELECT` that returns exactly one column
  and one row containing a truthy scalar.
- Assertions run on a dedicated physical session that Ptah discards afterward.
  Transaction-capable drivers always roll back; ClickHouse uses the disposable
  session directly because its driver does not implement transactions.
  PostgreSQL-family and MySQL-family drivers also request database-enforced
  read-only mode.
- A failing assertion aborts the migration before any `migration.sql`
  statement runs, through the same machinery as `-- +ptah check` directives
  (see `docs/pre-migration-checks.md`).
- Assertions in one check file use all-of semantics by default. A file-level
  `-- atlas:assert oneof` directive requires at least one assertion in that
  file to pass; an empty `oneof` file fails closed.
- Assertion SQL is preserved through execution. Dialect-aware splitting handles
  PostgreSQL `E'...'` strings and MySQL/MariaDB comment boundaries and active
  block comments without changing query semantics. Numeric prefixes shorter
  than five digits remain executable SQL rather than version guards.
- Executable-comment bodies are expanded for validation, and version guards use
  the connected server version. The effective SQL must remain one top-level
  `SELECT`; hidden delimiters and non-`SELECT` effective bodies fail closed.
- `--skip-checks` on `migrations up` bypasses txtar checks too, and
  `--tx-mode all` refuses checked files exactly as it refuses
  `-- +ptah check` files.

Other embedded txtar files, such as `schema.sql`, are ignored by the migrator;
ordinary SQL comments that look like `-- keep this comment --` remain
comments, not txtar section boundaries. Ptah's txtar support is intentionally
limited to Atlas SQL migration containers and is not a general-purpose txtar
parser.

Atlas-format SQL template migrations are rendered with Go `text/template`
before execution and linting. Root versioned files such as `1.sql` and `2.sql`
are executable migrations; shared template files in subdirectories can define
helpers such as `{{ define "shared/users" }}` and are not executed as standalone
migrations. The template data object exposes `.Env`; CLI commands set it with
`--atlas-env`, and programmatic callers can pass `WithAtlasTemplateData`.

`--dir-format` controls only migration-file discovery. To continue a database
that already uses Atlas's runtime history table, pass `--revision-format
atlas` on the CLI or `WithRevisionTableFormat(RevisionTableFormatAtlas)` in
Go.

Atlas revision mode uses `atlas_schema_revisions` by default, stores string
migration versions, reads the Atlas `applied`/`total` and `error` state
fields, and writes the Atlas `hash` value from `atlas.sum` when it is
available. A revision identity can be an exact opaque token separate from the
numeric execution-order key. `WithAtlasRevisionVersions` supplies that mapping;
a present empty value is an owned empty identity, not a numeric fallback. A
non-nil map also selects exact-history mode: mappings may include squashed
history, and a persisted identity whose source file has since been removed
remains readable at a history-only runtime without becoming pending work. The
persisted exact key still participates in source-order checks. Only migrations
loaded from the filesystem own pending work.

`MigrationStatus` JSON includes `current_version_key` whenever an exact current
identity is present, including the empty identity. It omits the member for an
ordinary numeric status without an exact key. JSON round trips preserve that
presence distinction through `CurrentVersionKeySet` without serializing the
presence bit as a separate member. The presence bit is authoritative: a stale
key value with the bit unset remains absent from JSON.

Before migration SQL, Atlas revision mode checks the complete mapped identity
set against the configured version-column collation. A table that treats two
distinct source tokens as equal is refused. Ptah-created MySQL, MariaDB, and SQL
Server Atlas tables use binary version collations so case-distinct tokens remain
addressable.

Successful rows created by migration execution use the migration filename
description and store empty `error` and `error_stmt` values. Ordinary rows use
the generic `Ptah` operator value; a mapped exact source identity uses
`Ptah/source-identity`, so compatibility recovery can distinguish a numeric
source token from an internal order key written by an older Ptah build.

`WithAtlasRevisionTypes` can preserve source-format metadata lost during
conversion. The Atlas compatibility adapter marks a surviving Flyway baseline
with the combined baseline-and-applied bits, which distinguishes an
already-settled baseline from an older versioned migration carrying the same
exact token. The combined value still renders as `applied` and does not create
the implicit lower-history boundary of a pure baseline row. A metadata-only set
adds the manually-set bit to that marker; it renders as `manually set` while
retaining the settled-baseline discriminator.

When `BaselineWithOptions` selects one of those source baselines, the revision
keeps Atlas's pure baseline type and records `Ptah/source-baseline` in
`operator_version`. That marker proves which source the boundary selected.
Baselining an ordinary mapped source migration keeps the source-identity marker,
not the source-baseline marker, so a same-token baseline introduced later is
still ambiguous rather than skipped.

`WithAtlasRepeatableVersions` preserves which converted order keys came from
source repeatables when conversion renders ordinary numeric Atlas filenames.
The role is explicit rather than inferred from the revision identity because a
source versioned migration and a repeatable can both own an exact empty token.

Without exact-history mode, dot-prefixed versions are Atlas metadata and stay
out of version, status, and pending calculations. In exact-history mode,
Flyway's `.foo` remains a migration after a baseline squashes it or its source
file is removed. The measured `.atlas_cloud_identifier` row written by Atlas
`migrate down` remains excluded and is never rewritten or deleted.

Ptah records a coherent timing interval for executed SQL: `executed_at` is the
migration lifecycle start and `execution_time` is the full elapsed duration in
nanoseconds. Failed rows preserve their execution diagnostics. Metadata-only
baseline, set, and force operations record their write timestamp with zero
duration, or preserve existing timing metadata when updating a row.

Atlas CE can read these values, but exact dynamic timing equality is not
claimed: Atlas CE v1.2.0 can persist a near-final timestamp and
write-order-dependent duration. On PostgreSQL-family databases, Ptah creates
the Atlas-compatible `executed_at TIMESTAMPTZ` column. Custom
`--migrations-schema` / `--migrations-table` values still override the
metadata table location.

If an Atlas migration does not provide `down.sql`, the migrator returns an
`AtlasDownMissingError`: it runs the rollback a file states and derives none.
The commands add that part. `ptah migrations down --plan --shadow-db` and
`ptah-compat migrate down --plan --dev-url` derive the rollback from the
difference between the database and the schema of the target version.
The migrator validates the complete rollback selection before execution, so a
missing down body leaves schema and revision state unchanged. This is distinct
from transaction rollback on a failed migration: transaction rollback undoes
an in-progress failure, Ptah paired `.down.sql` files and Atlas txtar
`down.sql` sections revert already-applied migrations, and a derived rollback
reverts the schema without them.

`-- +ptah` directives inside `migration.sql` and `down.sql` are parsed per
section for timeout, validation, and transaction handling. `no_transaction`
applies only to the direction whose SQL section contains it, so a
non-transactional `down.sql` does not force `migration.sql` to run outside a
transaction. Atlas `-- atlas:txmode file` and `-- atlas:txmode none` comments
are accepted in each section. A file-level `all` value is invalid.

Ptah requires `-- atlas:txtar` to be the first non-empty line. A transaction
mode before that marker is rejected instead of reclassifying the archive as
plain SQL, which could otherwise execute both `migration.sql` and `down.sql`
during apply. Unknown txtar file sections do not contribute SQL or transaction
metadata.

### Migrate Up
Apply all pending migrations:
```bash
go run ./cmd/ptah migrations up --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations
```

With dry run:
```bash
go run ./cmd/ptah migrations up --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --dry-run
```

Dry-run reads existing revision metadata and selects only pending migrations.
When the metadata table is absent, it models an empty revision history without
creating the table. It reads the legacy three-column Ptah revision layout
without adding the newer state and checksum columns. A table containing only a
subset of the current revision columns fails with an explicit layout diagnostic
and remains unchanged. For the current revision layout, dry-run still enforces
dirty-state and checksum validation. It enforces execution-order,
transaction-mode, checkpoint, and down-body validation for both current and
legacy revision layouts.

Allow applying a migration whose version is below the current high-water mark:
```bash
go run ./cmd/ptah migrations up --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --exec-order non-linear
```

With a custom migration state table:
```bash
go run ./cmd/ptah migrations up --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --migrations-schema infra --migrations-table ptah_migrations
```

With an Atlas-style versioned migration directory:
```bash
go run ./cmd/ptah migrations up --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --dir-format atlas
```

Continue an Atlas-managed database using `atlas_schema_revisions`:
```bash
go run ./cmd/ptah migrations up --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --dir-format atlas --revision-format atlas
```

### Migrate Down
Roll back to a specific version:
```bash
go run ./cmd/ptah migrations down --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --target 5
```

With confirmation skip (dangerous!):
```bash
go run ./cmd/ptah migrations down --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --target 5 --confirm
```

With a custom migration state table:
```bash
go run ./cmd/ptah migrations down --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --target 5 --migrations-schema infra --migrations-table ptah_migrations
```

### Migration Status
Check current migration status:
```bash
go run ./cmd/ptah migrations status --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations
```

Verbose output:
```bash
go run ./cmd/ptah migrations status --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --verbose
```

JSON output:
```bash
go run ./cmd/ptah migrations status --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --format json
```

With a custom migration state table:
```bash
go run ./cmd/ptah migrations status --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --migrations-schema infra --migrations-table ptah_migrations
```

With an Atlas-style versioned migration directory:
```bash
go run ./cmd/ptah migrations status --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --dir-format atlas
```

Check an Atlas-managed revisions table:
```bash
go run ./cmd/ptah migrations status --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --dir-format atlas --revision-format atlas
```

## Observability

The migrator exposes a small observer interface for tracing and metrics without
binding the core package to a specific telemetry backend. Programmatic callers
can pass `WithObserver` to receive migration spans, counters, and duration
measurements. The built-in no-op observer keeps existing library usage silent
unless a caller explicitly opts in.

CLI migration commands add observability flags on top of this API:

```bash
ptah migrations up --log-format json --log-level debug --metrics-addr :9090
```

Text logging preserves the traditional human output. JSON logging emits
structured log records with a `correlation_id` so automation can parse stdout.
When `--metrics-addr` is set, Ptah serves Prometheus text metrics on
`/metrics`.

OpenTelemetry tracing needs a `ptah` built with `-tags observability`. Release
builds leave the tag out, so they do not link the OTLP exporter. A tagged build
exports the observer's spans over OTLP/HTTP when `OTEL_EXPORTER_OTLP_ENDPOINT`
or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is set, and logs a failed export at
`warn`. [Trace migration runs](../../docs/site/src/content/docs/operate/trace-migrations.md)
covers the build, the variables and the spans.

## API Overview

The migrator package provides a clean, modular API with the following key components:

### Core Types

- **`Migrator`**: Main migration engine that executes migrations
- **`Migration`**: Represents a single database migration with up/down functions
- **`MigrationProvider`**: Interface for providing migrations to the migrator
- **`MigrationFunc`**: Function type for migration operations
- **`MigrationStatus`**: Represents the current state of migrations

### Execution Order Policy

Ptah derives pending migrations from the applied version set, not from `MAX(version)`.
This catches an ordinary branch merge race: migration `5` may already be applied while
a later-merged migration `3` is present on disk but missing from the database.

The default policy is `linear`, which fails loudly when a pending version is below the
current high-water mark. Use `WithExecOrder(migrator.ExecOrderNonLinear)` or
`--exec-order=non-linear` to apply the missing migration in version order. Use
`linear-skip` only when you intentionally want to leave those versions unapplied; Ptah
logs a warning for each skipped version and `migrations status` continues to report it as
pending and out of order.

For an Atlas-format directory, revision hashes keep the cumulative `atlas.sum`
encoding. Verification projects that chain from applied migrations, so adding
an earlier pending migration does not make an unchanged later file look edited.
After a non-linear insertion succeeds, the migrator reconciles clean applied
rows under the migration lock. It computes the full update set before writing
and commits transaction-capable databases as one transaction. A failed update
therefore leaves every affected hash on the prior chain, and a later run can
retry the whole reconciliation. Dry runs and failed migrations leave those
rows unchanged.

ClickHouse has no multi-statement transaction through its configured driver.
The migrator permits one synchronous checksum mutation, but refuses a
reconciliation that needs two or more row updates before changing either row.

### Migration Providers

- **`RegisteredMigrationProvider`**: In-memory provider for programmatically registered migrations
- **`FSMigrationProvider`**: Filesystem-based provider that loads migrations from SQL files

### Factory Functions

- **`NewMigrator(conn, provider)`**: Creates a migrator with a custom provider
- **`NewFSMigrator(conn, fsys)`**: Creates a migrator that loads migrations from a filesystem
- **`NewRegisteredMigrationProvider(migrations...)`**: Creates an in-memory migration provider
- **`WithMigrationsTable(schema, table)`**: Configures the migration history table
- **`WithExecOrder(policy)`**: Configures out-of-order migration handling
- **`WithMigrationDirFormat(format)`**: Selects `auto`, `ptah`, or `atlas` filesystem discovery
- **`WithAtlasTemplateData(data)`**: Supplies data, including `.Env`, for Atlas SQL template migrations
- **`WithAtlasRevisionVersions(versions)`**: Maps numeric execution-order keys to exact Atlas revision identities; a present empty value is exact, and a non-nil map keeps squashed or source-removed history readable without creating pending migrations
- **`WithAtlasRevisionVersionComparator(compare)`**: Supplies the source format's relationship between a retired exact identity and the selected target during metadata-only set operations; each `AtlasRevisionOrderIdentity` carries the exact key, Atlas row type, operator marker, and provider-owned repeatable role, and an unavailable comparison fails closed before metadata changes
- **`WithAtlasRevisionTypes(types)`**: Preserves source-format Atlas revision metadata, such as the surviving Flyway baseline marker, across filename conversion
- **`WithAtlasRepeatableVersions(versions)`**: Preserves the repeatable role for converted numeric Atlas filenames without inferring it from an empty revision identity
- **`WithoutRepeatableMigrations()`** reads only versioned migrations.
- **`WithRepeatableMigrations()`** restores the Ptah default. It loads `R__<identity>.sql` repeatable migrations from a directory read in the Ptah format; an up run executes the new and changed ones after the versioned migrations, under the same lock, and status reports each in `MigrationStatus.Repeatables`
- **`WithStatementInterceptor(interceptor)`**: Lets an external executor take over selected statements
- **`WithStatementValidator(validator)`**: Validates every statement of every migration a run selected before the run executes its first statement
- **`WithStatementObserver(observer)`**: Reports each statement after successful execution without replacing the execution path
- **`WithRevisionTableFormat(format)`**: Selects Ptah's native `schema_migrations` layout or the Atlas-compatible `atlas_schema_revisions` layout; both retain Ptah's recoverable dirty-state protection
- **`MigrateUpWithOptions(ctx, opts)`**: Applies the selected up plan; `AllowDirty` authorizes a verified retry only while the current provider still owns the dirty exact identity and body, so a dirty source-retired history row remains blocking
- **`Baseline(ctx, version)` / `BaselineWithOptions(ctx, opts)`**: Records provider migrations without executing their SQL bodies; Atlas metadata records only the exact baseline revision
- **`SetAtlasRevision(ctx, version)`**: Moves Atlas metadata to an exact version and returns numeric order keys, exact revision identities, and descriptions as `AtlasRevisionChange` entries in an `AtlasRevisionSetResult`; it preserves clean rows through the target, adds missing manually-set rows, converts dirty rows to the combined applied and manually-set type without discarding diagnostics, and removes source-retired exact identities only when the configured source comparator places them above the selected target
- **`GetMigrationStatusSnapshot(ctx)`**: Returns migration status and the exact revision rows used to derive it from one metadata query

## Programmatic Usage

### Basic Migration Execution

```go
package main

import (
    "context"
    "os"
    "time"

    "ptah.run/dbschema"
    "ptah.run/migration/migrator"
)

func main() {
    // Connect to database. Supply a context so the initial Ping cannot block
    // indefinitely on a stuck host.
    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    conn, err := dbschema.ConnectToDatabase(ctx, "postgres://user:pass@localhost/db")
    if err != nil {
        panic(err)
    }
    defer dbschema.CloseAndWarn(conn)

    // Create filesystem from migrations directory
    migrationsFS := os.DirFS("/path/to/migrations")

    // Create migrator from filesystem
    m, err := migrator.NewFSMigrator(conn, migrationsFS)
    if err != nil {
        panic(err)
    }

    // Run all pending migrations
    err = m.MigrateUp(context.Background())
    if err != nil {
        panic(err)
    }
}
```

### Custom Migration Registration

```go
import (
    "context"
    "os"
    "ptah.run/dbschema"
    "ptah.run/migration/migrator"
)

// Option 1: Create migrator with registered migrations
provider := migrator.NewRegisteredMigrationProvider()
m := migrator.NewMigrator(conn, provider)

// Register a Go-based migration
upFunc := func(ctx context.Context, conn *dbschema.DatabaseConnection) error {
    return conn.Writer().ExecuteSQL(ctx, "CREATE TABLE test (id SERIAL PRIMARY KEY)")
}

downFunc := func(ctx context.Context, conn *dbschema.DatabaseConnection) error {
    return conn.Writer().ExecuteSQL(ctx, "DROP TABLE test")
}

migration := &migrator.Migration{
    Version:     1001,
    Description: "Create test table",
    Up:          upFunc,
    Down:        downFunc,
}
provider.Register(migration)

// Option 2: Create migrator from filesystem
customFS := os.DirFS("/custom/path")
m, err := migrator.NewFSMigrator(conn, customFS)

// Option 3: Create migration from SQL strings
sqlMigration := migrator.CreateMigrationFromSQL(
    1002,
    "Add users table",
    "CREATE TABLE users (id SERIAL PRIMARY KEY, name VARCHAR(255));",
    "DROP TABLE users;",
)
provider.Register(sqlMigration)
```

### Observing Executed Statements

Use a statement observer for auditing, metrics, or consumer-controlled replay
analysis that must follow the real migration execution path. The callback runs
after each statement succeeds, including statements handled by a configured
`StatementInterceptor`.

```go
observer := migrator.StatementObserverFunc(func(
    _ context.Context,
    event migrator.StatementEvent,
) error {
    log.Printf(
        "executed migration statement %d/%d from %s",
        event.Index,
        event.Total,
        event.SourcePath,
    )
    return nil
})

provider, err := migrator.NewFSMigrationProvider(
    os.DirFS("/path/to/migrations"),
    migrator.WithStatementObserver(observer),
)
if err != nil {
    panic(err)
}
```

### Validating statements before execution

Use a statement validator when an embedder must reject SQL that can escape a
disposable database or is unsupported by its execution policy. A run splits and
validates every statement of every migration it selected before it executes the
first, and each migration again before its own first statement. A rejected
statement in a later migration therefore leaves the whole run untouched. The
validator is asked twice, so it must answer from the statement alone.

```go
provider, err := migrator.NewFSMigrationProvider(
    os.DirFS("/path/to/migrations"),
    migrator.WithStatementValidator(replayGuard),
)
if err != nil {
    panic(err)
}
```

`replayGuard` implements `migrator.StatementValidator`. The validator observes
SQL only; combine it with `WithStatementInterceptor` when accepted statements
may be executed by an external tool.

`StatementEvent.Directives` is an event-local copy. An observer must not
modify migration execution. A database-aware observer may capture a connection
owned by its consumer, but that consumer is responsible for transaction
visibility. Returning an error stops the migration with a
`StatementObservationError`; its event preserves the source path, statement
ordinal, and statement text and records the already-executed statement in
dirty-migration progress.

### Migration Status Checking

```go
// Create migrator from filesystem
migrationsFS := os.DirFS("/path/to/migrations")
m, err := migrator.NewFSMigrator(conn, migrationsFS)
if err != nil {
    panic(err)
}

status, err := m.GetMigrationStatus(context.Background())
if err != nil {
    panic(err)
}

fmt.Printf("Current version: %d\n", status.CurrentVersion)
fmt.Printf("Pending migrations: %d\n", len(status.PendingMigrations))

if status.HasPendingChanges {
    fmt.Println("Database needs migration!")
}
```

### Brownfield Baseline

Use baseline mode when the target database schema already exists and should
become managed by Ptah from this point forward. Baseline writes migration
metadata only; it does not execute the migration bodies.

```go
provider, err := migrator.NewFSMigrationProvider(os.DirFS("/path/to/migrations"))
if err != nil {
    panic(err)
}

m := migrator.NewMigrator(conn, provider).
    WithMigrationsTable("infra", "ptah_migrations")

err = m.BaselineWithOptions(context.Background(), migrator.BaselineOptions{
    Version: 20260718120000,
})
if err != nil {
    panic(err)
}
```

`BaselineWithOptions` refuses to write when the metadata table already contains
rows unless `Force` is set. `Force` can fill or update metadata at or below the
baseline version, but it refuses to rewrite history when rows above that version
already exist. The CLI `migrations baseline` adds pre-flight schema verification:
with `--shadow-db`, it replays baselined migrations on a disposable database and
compares the result to the target; without `--shadow-db`, it uses the weaker
entity drift check against `--root-dir`.

## Migration Table

The migrator automatically creates a `schema_migrations` table to track applied migrations:

```sql
CREATE TABLE schema_migrations (
    version BIGINT PRIMARY KEY,
    description TEXT NOT NULL,
    applied_at TIMESTAMP NOT NULL,
    state VARCHAR(32) NOT NULL DEFAULT 'applied',
    applied INTEGER NOT NULL DEFAULT 1,
    total INTEGER NOT NULL DEFAULT 1,
    error TEXT NULL,
    error_stmt TEXT NULL,
    execution_time_ms BIGINT NOT NULL DEFAULT 0,
    checksum VARCHAR(64) NOT NULL DEFAULT ''
);
```

Rows are written as `pending` before migration SQL executes, then marked
`applied` after success. Failed or interrupted runs leave a dirty row with
statement progress and error details; later migration operations refuse to
continue until `RepairMigration` or the `migrations repair` CLI resolves it.
Applied Ptah migrations store an up-SQL checksum. Atlas-format migrations store
the cumulative `atlas.sum` value in either revision-table layout. Both encodings
detect an edited already-applied migration before new work starts; the Atlas
verification path also distinguishes an unchanged file whose chain position
moved because an earlier pending migration was inserted.

A row written while rolling back stores its direction alongside the state, as
`pending:down` or `failed:down`. The `state` column is free-form text and is
only ever compared against `'applied'` in SQL, so the suffix needs no DDL and
changes no predicate; an up-direction row is stored with exactly the bytes it
has always been stored with, and a row written before directions were recorded
reads as an up row. `MigrationRevision.Direction` reports the decoded value
while `MigrationRevision.State` keeps reporting `pending` or `failed`.
`RepairMigration` follows the direction: `ResumeFrom` runs the remaining
statements of the body that failed, and a rollback that reaches its last
statement has its revision deleted rather than recorded applied.

Atlas-format rows carry the same rollback direction as `Ptah/down` in the
existing `operator_version` column. This preserves the Atlas table schema while
keeping a failed or not-yet-deleted rollback dirty and recoverable.

## Best Practices

1. **Always create both up and down migrations**: Every migration should be reversible
2. **Use descriptive names**: Make migration purposes clear from the filename
3. **Keep migrations small**: Each migration should make one focused change
4. **Test migrations**: Always test both up and down migrations before deploying
5. **Know which transaction mode you are in**: by default (`file`) each migration
   runs in its own transaction, but that is a default and not a guarantee —
   `--tx-mode=none` creates none, a file may opt out of its own, and on MySQL and
   MariaDB DDL can commit server-side regardless. See
   [Transaction Modes](#transaction-modes) before relying on a rollback
6. **Backup before rollbacks**: Down migrations can cause data loss
7. **Handle out-of-order files deliberately**: Use the default `linear` policy in CI so
   a migration merged below the current version cannot be skipped silently
8. **Use production timeouts**: Run production DDL with `--lock-timeout 3s --statement-timeout 30s` so hot-table locks and runaway statements fail fast
9. **Version numbers**: Use sequential version numbers or timestamps

### Migration Advisory Locks

PostgreSQL, YugabyteDB 2025.1 and later, MySQL, MariaDB, SQL Server, Oracle and YDB
migrators acquire a session-level lock around the planning and apply window for `MigrateUp`,
`MigrateDown`, `MigrateDownTo`, `MigrateTo`, and `RepairMigration`. Repair holds
the lock across revision inspection, resumed SQL, safety checks, and its final
metadata write. This prevents concurrent runners from acting on the same
migration state.

YugabyteDB 2024.x is refused before migration work because its server cannot
take this lock. On Oracle the lock is a row in the table `ptah_locks`. A session of
its own holds it, because a commit in the session of the run would give it back.
YDB has no SQL advisory lock, so there the lock is an
exclusive, ephemeral semaphore on the coordination node `ptah_locks` at the
database root, which Ptah creates on first use. A coordination session of its
own holds it, so the server can take it away while the run goes on; the
migrator asks for the lock before each statement and before each commit, and a
run that lost it stops there, writes nothing more to the revision table and
fails with the loss. A failed release is the run's failure too.

By default the migrator waits until the lock is available. Use
`WithMigrationLockName` to coordinate on a custom lock name, and use
`WithMigrationLockTimeout` or the CLI `--migration-lock-timeout` flag to bound
that wait. Timed-out callers receive a typed error that can be detected with
`migrator.IsMigrationLockTimeout`.

### Per-Migration Timeouts

Set CLI defaults for every pending migration:

```bash
go run ./cmd/ptah migrations up --db-url postgres://user:pass@localhost/db --migrations-dir /path/to/migrations --lock-timeout 3s --statement-timeout 30s --migration-lock-timeout 30s
```

Override those defaults in a specific migration file with top-of-file directives:

```sql
-- +ptah lock_timeout=3s
-- +ptah statement_timeout=30s

ALTER TABLE users ADD COLUMN email TEXT;
```

The header follows the target database's line-comment grammar, read from the
same lexer options the file's statements are split with rather than from a
separate list of dialects. A leading `#` comment therefore stays in the header
wherever that reader treats it as a comment — every supported target except SQL
Server, whose options disable hash comments — so it does not hide the timeout
directives that follow it. Until a connection exists the dialect is unresolved,
and the header is read the widest way any target would, so loading a file never
refuses a correctly placed directive as misplaced. The migrator resolves the
effective timeouts with the execution dialect before validation and execution.

The same grammar decides where a `--` comment begins. MySQL and MariaDB start
one only when a whitespace or control character follows the second dash, so a
`-- ` separator line stays in the header — including its `-- \r\n` form and a
`--` line carrying nothing but its line terminator — while `--x`, which those
two read as SQL rather than as a comment, ends the header there.

PostgreSQL runs `SET LOCAL lock_timeout` and `SET LOCAL statement_timeout` inside the migration transaction. MySQL and MariaDB set a lock timeout as `SET SESSION innodb_lock_wait_timeout`, which bounds a wait for a row lock, and `SET SESSION lock_wait_timeout`, which bounds the metadata-lock wait every DDL statement and `LOCK TABLES` makes; both are restored afterwards. Statement timeouts use MySQL `max_execution_time` and MariaDB `max_statement_time`.

### Transaction Modes

`WithTransactionMode` and `ptah migrations up --tx-mode` accept the
Atlas-compatible values:

- `file` wraps each pending migration file in its own transaction unless the
  file selects `none`.
- `all` wraps the pending migration SQL bodies in one transaction. It is
  limited to dialects where Ptah can safely run DDL transactionally and rejects
  every explicit file mode, migration timeout, and pre-migration check in the
  selected batch.
- `none` applies pending migrations without creating migration transactions
  unless a file explicitly selects `file`. A file that restores its own
  transaction may use migration timeouts. Failed non-transactional runs record
  statement-level dirty progress.

Atlas file modes use a leading line-comment header. A blank line after the
header is accepted but not required:

```sql
-- atlas:txmode file
ALTER TABLE users ADD COLUMN email TEXT;
```

Only `file` and `none` are valid file values. Unknown and duplicate values fail
before the affected migration body or revision row changes. Global `all`
validates the complete selected batch before opening its transaction; global
`file` and `none` validate each selected file when execution reaches it.

MySQL and MariaDB support `file` and `none`, but not `all`. Their DDL may commit
the server transaction even though Ptah did not request a commit. In `file`
mode, Ptah therefore updates the revision row before and after each statement
on the same physical transaction as the migration body. A server-side implicit
commit makes the matching progress witness durable; an ordinary rollback
removes both transactional DML and its witness. A retry skips only the verified
durable prefix and replays safe session settings from that prefix on a newly
pinned session before continuing.

Temporary tables remain available in `file` mode, to the migrations after the
one that creates them in the same run. Creating one does not make permanent
InnoDB work durable by itself, and Ptah discards the run's physical session
when the run ends, so a temporary table or nontransactional temporary table
data cannot leak into the retry. If a later implicit commit makes a prefix
containing a temporary object durable, automatic resume refuses that prefix
because the object cannot be reconstructed safely.

The configured migration metadata table name is reserved. Before reading or
writing revision metadata, Ptah refuses and discards a pinned MySQL-family
session that already contains a same-named temporary table. It also rejects
migration statements that directly reference the metadata relation. This
prevents a temporary table from shadowing the permanent InnoDB witness,
including through a schema-qualified name.

In `none` mode, MySQL and MariaDB keep revision bookkeeping on a separate
checked metadata session while the migration body runs on the run's session.
Body-local temporary objects therefore cannot shadow revision bookkeeping,
while nontransactional progress is still recorded durably.

The witness requires InnoDB for revision metadata, the session default, and
every existing base table in the selected database. Ptah-created native and
Atlas revision tables declare `ENGINE=InnoDB`; an existing revision table using
a different engine is rejected before Ptah upgrades its layout. A `file`
migration that selects a non-InnoDB engine, resets an engine setting to
`DEFAULT`, or inherits an unverified engine through `CREATE TABLE ... LIKE` is
rejected before its body starts. `DEFAULT` is refused because its effective
value can differ from the session default that preflight verified.

On MySQL, the migration account must hold `TRIGGER` at database or global scope
so Ptah can see a complete trigger catalog. MariaDB exposes each trigger's
identity and target table without `TRIGGER`, so it does not require that
privilege for this catalog check. Ptah refuses MySQL `file` mode when it cannot
prove complete visibility.

The MySQL grant must be global or must name the selected database exactly in
`SHOW GRANTS`. Ptah decodes escaped literal wildcard characters in the database
name, but deliberately does not infer coverage from an unescaped `%` or `_`
pattern because MySQL's `partial_revokes` setting changes that pattern's
meaning.

MySQL-family `file` mode rejects SQL whose effective writes cannot be proven
from the outer statement:

- Top-level transaction controls, including `SET autocommit`.
- Durable server-state operations such as `SET GLOBAL`, `SET PERSIST`, `RESET`,
  and `CREATE`, `ALTER`, or `DROP DATABASE` or `SCHEMA`.
- Any `sql_mode` assignment. Changing grammar or quoting rules after Ptah has
  established statement boundaries can make the server execute SQL that
  preflight did not inspect.
- `SELECT` or `TABLE` with `INTO OUTFILE` or `INTO DUMPFILE`, which writes
  outside the InnoDB transaction.
- `USE`. The connection URL selects the database whose engines Ptah validates,
  and a statement that changes it leaves the preflight describing a database the
  migration is no longer in.

A qualified reference to another database is not refused. The engine preflight
and the object catalog run over every database a migration names, so a table
there is checked exactly as one here is: a non-InnoDB table, a view, a
trigger-bearing table or a routine in that database refuses the migration with
the same diagnostic it would raise in the connected one. Refusing the reference
outright rejected directories the pinned community binary applies, and the
cross-database spelling was never what made file mode non-atomic
(stokaro/ptah#2975).
- Direct references to the configured migration metadata table. That relation
  is reserved for Ptah's transaction witness.
- Executable comments, `CALL`, prepared or dynamic SQL, and table locks.
- Definitions of views, triggers, routines, and events; references to existing
  views or trigger-bearing tables; and stored-routine calls.
- Statement interceptors, which can replace inspected SQL with another
  execution path.

Preflight also refuses a session that already enables parser-changing
`ANSI_QUOTES`, `MSSQL`, or `NO_BACKSLASH_ESCAPES` behavior, including through
the connection DSN or a server default.

The migration advisory lock serializes Ptah clients that use the same lock
name. It cannot freeze DDL from a client that ignores that lock. Do not run
out-of-band DDL from the safety preflight until the migration finishes.

Rejection diagnostics omit the SQL text so credentials in a refused statement
are not disclosed.

### One Session Per Run

An up run executes the body of every migration it applies on one physical
database session, which it pins before the first migration and discards when
the run ends. Session state a migration leaves therefore holds for the
migrations after it in the same run: a `SET search_path` in one file decides
where the next file's unqualified table lands, and a temporary table or a
prepared statement stays available. golang-migrate runs a directory on one
connection and the community Atlas binary carries a setting from one file to
the next as well; both put `t3` in `s1` here, measured on PostgreSQL 18.6
(stokaro/ptah#5034):

```sql
-- 1: CREATE SCHEMA s1;
-- 2: SET search_path = s1; CREATE TABLE t2 (id int);
-- 3: CREATE TABLE t3 (id int);
```

Nothing carries from one run to the next. A run that applies the third file
alone starts on a new session, and `t3` lands in the connection's default
schema, as it does with both tools.

Revision bookkeeping that runs on the session, as a transactional migration's
does, is qualified with the connection's schema, so a setting a migration
leaves cannot move the revision table. A timeout Ptah sets for one migration
ends with it: outside a transaction Ptah resets the setting to the connection's
default afterwards. The index preflight on PostgreSQL replays a migration's own
settings on a session of its own, because PostgreSQL keeps a `PREPARE` through
a rollback; it resolves names from the connection's `search_path`, and the
check after the body runs on the run's session.

SQLite keeps the connection pool's sessions. An in-memory database has one
connection, and a pinned session would take it from the run's bookkeeping; a
file database's pool keeps what a caller attached to it, such as a database a
`migrate test` step attaches, and a session discarded after the run would take
that with it. YDB keeps no session state between queries. A dry run executes
nothing, so it pins nothing.

A provider's connection runs the bodies on its own session, where the provider
holds the migration lock. A provider's lock guards the writes and commits of
the session that took it and of no other, so a body committed on a session the
run pinned would commit even after the lock was lost. That session belongs to
the connection, and what a migration leaves on it outlives the run. A run
without the migration lock pins a session, as it does on any other connection.

### Non-Transactional Migrations

Most migrations should stay transactional. When the database rejects
transactional execution, mark the migration explicitly:

```sql
-- +ptah no_transaction
ALTER TYPE status ADD VALUE 'archived';
ALTER TABLE users ALTER COLUMN status SET DEFAULT 'archived';
```

`no_transaction` executes the migration body and metadata update outside the
normal per-migration transaction. This is intended for narrow database
requirements such as PostgreSQL enum value additions that must be used by a
later statement in the same migration, or PostgreSQL `CREATE INDEX
CONCURRENTLY` operations. Programmatic migrations set `UpTxMode` or
`DownTxMode` to `migrationfile.FileTxModeNone`; the two directions never share an
execution-mode value.

Ptah recognizes the directive with the target database's string and comment
rules. Before a target is available, loaders accept only marker boundaries that
all supported dialects agree on and defer dialect-specific cases until
execution; directive-looking text inside a valid dialect-specific string never
changes that migration's transaction mode.

### A transactional file is checked before it runs

A file that is about to run inside a transaction is classified first, and one
that cannot run there is refused before a statement of any file of the run is
sent. Two shapes are caught. Without the check, both reach the database and
fail there with the server's own SQLSTATE, after the earlier statements have
run:

```text
0000000001_a.up.sql cannot run inside a transaction: line 2 CREATE or DROP
INDEX CONCURRENTLY is refused inside a transaction block; mark the file
`-- +ptah no_transaction`, or move the concurrent index into a migration of
its own
```

```text
0000000001_a.up.sql cannot run inside a transaction: line 3 it uses 'brilliant',
a value an earlier statement in the same transaction adds to the pre-existing
enum type mood, and a new enum value is not usable until the transaction that
added it commits; mark the file `-- +ptah no_transaction`, or add the value in
an earlier migration
```

The enum check is semantic rather than keyword-based, because the keyword
answer would be wrong. On PostgreSQL 12 and later `ALTER TYPE ... ADD VALUE`
runs inside a transaction perfectly well; what fails is USING the new value
before that transaction commits. And even that is allowed when the file creates
the type itself, so this stays transactional and is not refused:

```sql
CREATE TYPE m AS ENUM ('a');
ALTER TYPE m ADD VALUE 'b';
CREATE TABLE t (c m DEFAULT 'b');
```

A `no_transaction` file is not checked at all. Each of its statements runs in
its own transaction, where both shapes are legal, and checking it would refuse
the workflow the directive exists for.

An up run asks this of every up file in the run before it applies the first,
and a rollback asks it of every down file before it rolls back the first. A
refused file therefore leaves the schema and every revision of the run as they
were. Without the early check, the files before it in the run are applied and
its own revision is left failed, with nothing applied. A file that runs without
a transaction around it is not asked: one marked `no_transaction` or
`-- atlas:txmode none`, and every file of a `none` run. In a directory loaded
with `WithOwnTransactions`, a file that opens its own transactions is not asked
either, nor is a file of one statement the runner sends alone: any one
statement on PostgreSQL, and on another engine a statement it refuses inside a
transaction.

The same classification backs `migrate lint`'s `transaction/mixed-statements`, so the two surfaces
cannot disagree about one file.

### Every file is read before the run starts

A run asks every file it selected, before the first of them runs, each refusal
the migrator makes from a file's text and the run's options. They are asked in
run order and, for one file, in the order the step that runs it asks them, so
the run reports the first file it cannot run:

- transaction control, such as `BEGIN` or `COMMIT`, in a file Ptah runs in a
  transaction, or in a file it runs without one and checkpoints statement by
  statement;
- on MySQL and MariaDB in tx-mode `file`, a statement the transaction witness
  cannot follow, such as a table on a non-transactional storage engine, and a
  migration function or interceptor whose statements it cannot see;
- a directive the installed `StatementInterceptor` rejects, such as an unknown
  `online_ddl_tool` value;
- a statement the installed `StatementValidator` rejects;
- a statement the transaction around the file would refuse, described above.

An up run asks them before it applies the first file and a rollback before it
rolls back the first, in a dry run too. A refused file leaves the schema and
every revision of the run as they were. Without the early question, the files
before it in the run are applied, and a refused directive or statement leaves
its own revision failed with nothing applied.

What needs the database's answer is still asked when the run reaches the file,
of the database the files before it left: pre-migration checks, the storage
engines and catalog the MySQL-family witness verifies, an index on the file's
table that the server reports unusable, and the retry plan of a dirty revision.
Outside tx-mode `all`, a file whose transaction mode directive does not resolve
is reported when the run reaches it too, which matches the pinned community
binary.

A `no_transaction` migration's timeouts are set on the pinned session that runs
it, before its first statement, and restored after its last. A target with no
statement for a declared timeout refuses the run before its first migration.

Top-level transaction-control statements are also rejected when Ptah owns the
file or batch transaction. Every body of the run is checked before the first
body runs, as described above, and again before it runs; a down body is checked
before its applied revision changes. A directory configured with
`WithOwnTransactions` may run a file's own balanced transactions instead.

Statements such as `BEGIN`, `START TRANSACTION`,
`COMMIT`, `ROLLBACK`, savepoint commands, MySQL or MariaDB `SET autocommit`, and
SQL Server `SET IMPLICIT_TRANSACTIONS` are also rejected in a
`no_transaction` body. Ptah performs this validation and successfully pins the
physical session before it inserts an up revision or changes an applied row to
pending down. A validation or session-acquisition failure therefore leaves
revision metadata unchanged.

Each `no_transaction` attempt executes its migration SQL on one pinned physical
database session: on a server database the run's, which the migrations after
it in the run share, and on SQLite one pinned for the attempt. Session-local
changes such as `SET search_path` therefore remain in effect for later
statements in that attempt, and on a server database for the migrations after
it.

Revision checkpoints use the original database connection on server
databases, so changing the migration session's search path cannot redirect or
hide the revision table. SQLite keeps bookkeeping on the pinned session and
qualifies the table in `main`, which avoids deadlocking its single-connection
in-memory database without allowing a temporary table to shadow the revision
table. Ptah discards the pinned session when the run ends on a server database
and after the attempt on a file-backed SQLite database, to prevent its state
from leaking to another pool user; in-memory SQLite returns its only connection
to the pool so the database itself remains alive, which also retains that
connection's session state.

SQL-backed migrations executed through `Migrator` use a two-phase progress
record around each autocommit statement. Before execution, Ptah records the
last known completed statement and marks the next statement's outcome as
unknown. After success, it advances `applied/total`, clears that marker, and
then calls the configured `StatementObserver`.

A process exit, context cancellation, or deadline while `ExecContext` is in
flight preserves the unknown-outcome marker because the server may have
committed even though the client did not observe success. Cancellation after a
durable checkpoint retains exact completed progress; cancellation after the
final checkpoint does not undo a completed revision write. `RepairMigration`
rejects `ResumeFrom` while the unknown-outcome marker is present because
replaying the statement could duplicate committed SQL.

Before an automatic or explicit resume skips completed statements, Ptah
verifies their source prefix. Native dirty rows store a `partial:h1:` checksum;
Atlas-format rows use cumulative `partial_hashes`. Legacy rows without prefix
metadata resume only when their full-file checksum still matches. Editing only
the unapplied suffix is allowed, and a failed retry cannot reduce `applied`
below the previously committed prefix when the transaction mode changes.

The resumed attempt runs on the new session of its run. Ptah replays
recognized session-control statements (`SET`, `RESET`, `USE`, `PRAGMA`, and
related controls) from the verified prefix of the resumed migration while
continuing to skip durable DDL and DML. State that migrations an earlier run
applied left is not restored, as golang-migrate and the community Atlas binary
do not restore it either.
A prefix that created a temporary object, or contains a statement whose
session-local effect cannot be classified safely, is refused instead of being
partially reconstructed.

Negative counters and `applied > total` are rejected whenever a revision is
read, including status, version, and planning calls; equal negative values do
not qualify as a clean row. Native rows accept only the states Ptah writes:
`applied`, `pending`, `failed`, `pending:down`, and `failed:down`. An applied row
must have `applied == total`; any other spelling, including an explicit `:up`
suffix or a direction-suffixed applied state, is rejected before migration work
continues. Completed rollbacks are represented by deleting the row.

A custom `MigrationFunc` is opaque to Ptah and can only be recorded at function
completion. MySQL-family `file` mode rejects it because an implicit commit may
make only part of the function durable without a statement witness. Use a
SQL-backed migration for `file` mode or select `none` when the function owns its
recovery behavior.

On PostgreSQL, `RepairMigration` also refuses to finish while an index a
conditional create in the selected direction expects is still unusable. A
`CREATE INDEX CONCURRENTLY`
that fails partway leaves an invalid index occupying the name, so re-issuing
the same `IF NOT EXISTS` statement is skipped rather than retried and nothing
errors. Recording an up migration applied would report a constraint the
database is not enforcing; deleting a revision after a resumed down would hide
the same unusable index behind an apparently complete rollback.

Ptah reads
`pg_index.indisvalid` and `indisready` for the index names the selected SQL
creates, resolves each unqualified target table at the point where that
statement executes or its committed prefix is replayed, and returns an error
naming each unusable index and the
`REINDEX INDEX CONCURRENTLY` command that rebuilds it. Visibility follows the
target table rather than the index name because another relation can shadow an
index name on the search path without shadowing its table.

The probe also checks
the schema-level `pg_class` name: an index attached to another table or a
non-index relation cannot satisfy the intended create.

When repair has no explicit `SET search_path` from which to reconstruct the
original ambient path, it checks every same-named target table in PostgreSQL
user schemas. This conservative fallback prevents a valid object on the repair
session's current path from hiding an unsafe object in another candidate
schema.

`Force` does not relax this refusal: it relaxes a precondition about the
revision row, not a fact about the database. Other dialects have no concurrent
index build to leave half-finished and run no probe.

The up path runs the same probe for `CREATE INDEX ... IF NOT EXISTS`, because
repair is not the only way that
revision gets written. `MigrateUpWithOptions` with `AllowDirty` re-runs the body
over the dirty row instead, meets the same leftover through the same
`IF NOT EXISTS`, and would clear the dirty state over an index that enforces
nothing. The probe is not scoped to that retry: an invalid index left by any
other route — a hand-run build, a restored dump, a revision row cleaned up out
of band — is skipped by the same statement on a first attempt with no dirty row
in sight.

The up probe runs before any revision bookkeeping, so a refusal leaves the
revision table exactly as it found it: a dirty row keeps the earlier attempt's
own error and `applied/total`, and a version that was never started stays
absent. A dry run is exempt, since it records nothing to be wrong about. No flag
relaxes either refusal; the remedy is `REINDEX INDEX CONCURRENTLY`, or dropping
the index so the name is free.

A matching `DROP INDEX` before the create in the current execution window
permits an intentional drop-and-rebuild migration; a drop skipped by
statement-level resume does not. Ptah checks `pg_index` again on the active
transaction or connection after the body and before recording a clean revision.
The post-check is positive: the resolved schema, target table, and relation name
from each conditional create must exist, describe an index attached to that
target, and be usable. Equal raw names resolved in different schemas remain
separate checks.

When a later `ALTER TABLE ... ADD CONSTRAINT name UNIQUE USING INDEX index`
or `PRIMARY KEY USING INDEX index` attaches the index, PostgreSQL renames it
to the constraint name. The post-check follows that name on the same target
table. Retry and repair reconstruct the attachment from the committed SQL.
Dropping the constraint and its index still fails the positive check.

Unconditional creates are left to PostgreSQL's normal error semantics, so later
statements may intentionally rename or remove their result. A partitioned index created with
`CREATE INDEX ... ON ONLY` is accepted when PostgreSQL reports its expected
partitioned-parent shape (`relkind='I'`, `indisready=true`). Repair performs the
same positive check even with `Force`.

Ordinary rollback performs the corresponding post-check for conditional index
creates in the down body before deleting the revision. A transactional rollback
rolls its body back when the check fails. A non-transactional rollback records
the completed down-statement count as dirty and keeps the revision so the
operator can repair the database state without losing evidence of the failed
verification.

Atlas-format revisions use the same failure protection. Ptah keeps the Atlas
table schema but marks Ptah-owned rollback rows through `operator_version`, so
status and repair can recover the down direction without adding a column. This
deliberately differs from Atlas's measured failed-down behavior: Ptah does not
hide a partial rollback behind a clean applied row.

## Safety Features

- **Transaction Wrapping**: Global and per-file modes resolve before each selected migration runs
- **Rollback on Failure**: Transactional modes roll back their transaction; `none` preserves statements committed before the failure
- **Confirmation Prompts**: Down migrations require confirmation (unless `--confirm` is used)
- **Dry Run Mode**: Preview migrations without applying them
- **Migration Timeouts**: File-level directives and CLI defaults can cap lock waits and statement runtime for safer production rollouts
- **Baseline Guardrails**: Brownfield baselining refuses existing migration metadata by default and the CLI can verify against a replayed shadow database
- **Validation**: Migrations are validated before execution

## Limitations

- **Baseline Verification Without Shadow DB**: Entity drift checks cannot prove that migration files replay to the same schema; use `--shadow-db` for production adoption
- **Advanced Features**: Some advanced migration features like conditional migrations or complex rollback scenarios are not yet implemented

## Integration with Ptah

The migrator builds on the rest of Ptah:

- Uses Ptah's dbschema package for database connections
- Supports the databases listed under Multiple Database Support above
- Follows Ptah's transaction and error handling patterns
- Uses Ptah's SQL parsing utilities for statement splitting

## Future Enhancements

- Migration dependency resolution
- Schema validation after migrations
- Web UI for migration management
