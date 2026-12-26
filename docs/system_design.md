# Ptah System Design

**Ptah** is a database schema management tool that bridges the gap between Go application code and database schemas. Named after the ancient Egyptian god of creation, Ptah transforms structured Go code into coherent, executable database schemas while maintaining consistency between code and data.

## Overview

Ptah follows the **P.T.A.H.** philosophy:
- **Parse** – Extract schema definitions from annotated Go structs
- **Transform** – Generate SQL DDL and schema diffs
- **Apply** – Execute up/down migrations with version tracking
- **Harmonize** – Synchronize code-defined schema with actual database state

## Core Architecture

### High-Level Data Flow

For a detailed visual representation of the system architecture, see the [Top-Level Architecture Diagram](diagrams/top_level_architecture.mmd).

```text
Go Code (Annotations) ──┐
YAML Schema Files ──────┤
                        ├─► Parsing Layer ──► Core Processing ──► Migration System ──► Database
SQL Statements ─────────┘                                                                  │
                                                                                           │
Live Database ─────────────────────────────────────────────────────────────────────────────┘
```

The system operates through four main layers:

1. **Input Sources**: Go code with annotations, YAML schema files, SQL statements, and live database connections
2. **Parsing Layer**: Tokenization, AST construction, and entity extraction
3. **Core Processing**: Schema representation, comparison, and SQL generation
4. **Migration System**: Planning, generation, and execution of database changes

### Key Design Principles

- **Database Agnostic**: Core logic works across supported PostgreSQL-family, MySQL, MariaDB, and ClickHouse workflows, and the engines executable providers serve
- **AST-Based**: Uses Abstract Syntax Trees for type-safe SQL generation
- **Visitor Pattern**: Enables dialect-specific rendering without modifying core AST
- **Dependency Aware**: Automatically handles table creation order based on foreign keys
- **Dialect-Aware Safety**: Migration execution records dirty state and uses transactions only where the target engine supports transactional DDL

## Core Components

### 1. Parsing Layer

#### goschema Package
- **Purpose**: Extracts database schema information from Go struct annotations
- **Key Types**: `Database`, `Table`, `Field`, `Index`, `Enum`
- **Functionality**:
  - Recursively parses Go source files
  - Discovers entity definitions and dependencies
  - Handles embedded structs and topological sorting

#### Internal YAML Schema Frontend
- **Purpose**: Parses language-agnostic YAML schema files into the same `schemamodel.Database` IR used by Go annotations
- **Input**: `.yaml` and `.yml` files passed to `ptah schema render --schema-file`
- **Functionality**:
  - Supports tables, columns, indexes, constraints, enums, extensions, functions, views, materialized views, triggers, row-level security, roles, and dialect overrides
  - Preserves author order for table-local columns, indexes, and constraints while keeping top-level maps deterministic
  - Applies strict validation for unknown fields, duplicate ordered keys, invalid indexes and constraints, and multiple YAML documents

#### Internal HCL Schema Frontend
- **Purpose**: Parses HCL schema files into the same `schemamodel.Database` IR used by Go annotations
- **Input**: `.hcl` files passed to `ptah schema render --schema-file`
- **Functionality**:
  - Uses HashiCorp HCL syntax parsing instead of ad hoc string parsing
  - Supports schema labels, tables, columns, primary keys, indexes, foreign keys, check constraints, defaults, comments, and basic table options
  - Rejects unsupported HCL schema semantics explicitly instead of silently dropping them from the generated Ptah IR

#### Internal SQL Lexer
- **Purpose**: Tokenizes SQL statements into structured tokens
- **Functionality**: Breaks down SQL into keywords, identifiers, operators, and literals

#### Internal SQL Parser
- **Purpose**: Converts SQL tokens into Abstract Syntax Tree nodes
- **Supported Statements**: CREATE TABLE, ALTER TABLE, CREATE INDEX, CREATE TYPE
- **Integration**: Works with AST package to generate standardized nodes

### 2. Core Processing

#### ast Package
- **Purpose**: Provides database-agnostic AST representation for schema DDL and selected reusable SQL statement nodes
- **Key Node Types**:
  - `CreateTableNode`: Table creation with columns and constraints
  - `AlterTableNode`: Table modifications and alterations
  - `ColumnNode`: Column definitions with attributes
  - `ConstraintNode`: Primary keys, foreign keys, unique constraints
  - `IndexNode`: Index creation statements
  - `EnumNode`: Enum type definitions
  - `UpsertNode`: Reusable DML upsert intent rendered by supporting dialects
- **Pattern**: Implements visitor pattern for dialect-specific rendering

#### Internal Builder And Parser Helpers
- **Purpose**: Repository-internal helpers for building and parsing AST nodes
- **Boundary**: These packages are implementation details behind Go `internal/`
  boundaries; embedders should use the stable `core/ast`, `core/goschema`,
  `engine/builtin`, `atlascompat`, and migration packages documented in
  [Public Go API](public_api.md).

#### renderer Package
- **Purpose**: Converts AST nodes to dialect-specific SQL statements
- **Supported Dialects**: PostgreSQL-family targets, MySQL, MariaDB, and ClickHouse
- **Functionality**: Implements visitor pattern to traverse AST and generate SQL

### 3. Database Integration

#### dbschema Package
- **Purpose**: Reads existing database schemas and manages connections
- **Key Types**:
  - `DBSchema`: Complete database schema representation
  - `DBTable`, `DBColumn`, `DBIndex`: Database object representations
  - `SchemaReader`: Interface for reading database schemas
  - `SchemaWriter`: Interface for writing to databases
- **Functionality**: Database introspection and connection management

### 4. Migration System

For a detailed view of the migration workflow, see the [Migration Architecture Diagram](diagrams/migrations_architecture.mmd).

#### schemadiff Package
- **Purpose**: Compares Go-defined schemas with database schemas
- **Key Types**:
  - `SchemaDiff`: The whole difference between two schemas
  - `TableDiff`: Table-level changes
  - `ColumnDiff`: Column-level modifications
  - `IndexRef`: Table-qualified index identity
- **Functionality**: Identifies additions, removals, and modifications

Indexes are identified by `(qualified table, index name)`, not by name alone.
MySQL, MariaDB, CockroachDB, SQL Server, and ClickHouse use table-scoped index
names. PostgreSQL, YugabyteDB, and SQLite use schema-scoped index
names. CockroachDB drops use its `table@index` target form so duplicate index
names on other tables remain unambiguous.

`SchemaDiff.IndexAdditions()` and `SchemaDiff.IndexRemovals()` return copies
of the canonical `[]IndexRef` fields.

Every reference carries its owning table; planners reject incomplete
references and target-schema index collisions before generating SQL. For
schema-scoped engines, an unqualified owner belongs to the dialect's default
schema (`public` for the PostgreSQL family and `main` for SQLite); it does not
conflict with the same index name in other named schemas.

Diff-policy filtering uses the target dialect's index namespace: replacements
are matched by schema for PostgreSQL, YugabyteDB, and SQLite, and by
owning table for the table-scoped engines.

#### planner Package
- **Purpose**: Plans migration operations based on schema differences
- **Functionality**:
  - Generates migration AST from schema diffs
  - Handles dependency ordering
  - Creates both UP and DOWN migration paths

Planner ordering is separate from diff sorting. The schemadiff layer keeps
change lists deterministic so generated migrations are stable across runs, but
the planner must not treat that sorted order as a dependency model.

Dialect planners build graph order from explicit dependency data where it
exists: foreign-key table dependencies, function dependencies, and reverse
child-before-parent ordering for table drops. PostgreSQL view-like objects use
conservative body reference detection for dependencies between managed views
and materialized views.

Grants, RLS policies, triggers, and roles still rely on typed phase ordering
plus deterministic diff order within each phase. Independent operations keep
their deterministic diff order.

For table creation, planners create all selected tables without foreign keys
first, then add foreign keys in a separate phase after the participating tables
exist. For table removal, planners use reverse dependency order when schema
dependency data is available; generated down migrations also pre-order the
reversed diff so callers that only have the diff still receive child-before-parent
DROP TABLE statements.

When PostgreSQL replaces a primary-key column, the old key remains until its
column is dropped. The planner adds the replacement key and foreign keys that
may reference it after the column drop, including in generated down migrations.

#### generator Package
- **Purpose**: Generates migration files from planned operations
- **Features**:
  - Timestamp-based file naming
  - Bidirectional migrations (UP/DOWN)
  - Multiple database dialect support

#### migrator Package
- **Purpose**: Executes database migrations with version tracking
- **Features**:
  - Versioned migration management
  - Transaction safety
  - Dry-run capabilities
  - Migration status tracking

## Key Data Structures

### Database Schema Representation

```go
// Core schema representation from Go annotations
type Database struct {
    Schemas       []Schema
    Tables         []Table
    Fields         []Field
    Indexes        []Index
    Enums          []Enum
    EmbeddedFields []EmbeddedField
    Dependencies   map[string][]string
}

// Database schema read from live database
type DBSchema struct {
    Tables      []DBTable
    Enums       []DBEnum
    Indexes     []DBIndex
    Constraints []DBConstraint
}
```

### AST Node Hierarchy

```go
// Base interface for all AST nodes
type Node interface {
    Accept(visitor Visitor) error
}

// Key node implementations
type CreateTableNode struct {
    Name        string
    Columns     []*ColumnNode
    Constraints []*ConstraintNode
    Options     map[string]string
}

type ColumnNode struct {
    Name         string
    DataType     string
    Constraints  []ColumnConstraint
    DefaultValue *DefaultValue
}

type UpsertNode struct {
    Table             string
    InsertColumns     []string
    Values            []string
    MatchColumns      []string
    UpdateAssignments []UpsertAssignment
}
```

### Migration Representation

```go
// Schema differences for migration planning
type SchemaDiff struct {
    TablesAdded              TableChanges
    TablesRemoved            TableRemovals
    TablesModified           []TableDiff
    EnumsAdded               []string
    EnumsRemoved             []string
    IndexesAdded             []IndexRef
    IndexesRemoved           []IndexRef
}

type IndexRef struct {
    Name      string
    TableName string
}
```

## Supported Databases

### PostgreSQL
- Full support including enums, constraints, indexes, RLS policies, roles, grants, extensions, and functions
- Native enum types with CREATE TYPE statements
- Transactional DDL for ordinary migration execution

### MySQL/MariaDB
- Full support with platform-specific optimizations and online DDL hooks
- ENUM column types for enumerated values
- Engine-specific table options (InnoDB, MyISAM)
- DDL implicitly commits, so failed multi-statement migrations can leave earlier DDL applied; Ptah records dirty migration state for recovery

### ClickHouse
- Compatible MergeTree-oriented subset with live introspection through system tables
- Transaction hooks are no-ops; compatible scenarios rely on dirty-state tracking rather than rollback

### CockroachDB/YugabyteDB
- PostgreSQL-family common subset with live CI coverage for supported scenarios
- Capability presets disable only the PostgreSQL features each measured target
  line lacks, such as CockroachDB advisory locks or `DROP INDEX CONCURRENTLY`
  on both distributed targets

### Spanner
- Served only by the optional executable provider `stokaro/ptah-spanner-plugin`,
  through Spanner's PostgreSQL interface and PGAdapter; Ptah carries no Spanner
  renderer, planner, reader or writer
- A `postgres://` connection whose server banner names Spanner is refused with
  `provider_engine_identified`, never served as PostgreSQL

## Go Struct Annotations

Ptah uses structured comments to define database schema:

```go
//ptah:schema:table name="products" platform.mysql.engine="InnoDB"
//ptah:schema:index name="idx_products_name" fields="name" unique="true"
type Product struct {
    //ptah:schema:field name="id" type="SERIAL" primary="true"
    ID int64

    //ptah:schema:field name="name" type="VARCHAR(255)" not_null="true" unique="true"
    Name string

    //ptah:schema:field name="category_id" type="INTEGER" foreign="categories(id)"
    CategoryID int64
}
```

A directive is read only where it is attached: a table-level directive in the
struct's doc comment, a column-level one on its field. A directive in a comment
no struct or field owns fails the parse.

## Integration Points

### Development Workflow
1. Define entities in Go with annotations
2. Generate SQL schema for target database
3. Compare with existing database
4. Generate and review migration files
5. Apply migrations to database

### CI/CD Integration
- Docker-based integration testing
- Multiple database backend validation
- Automated migration generation and testing
- Schema drift detection
- Supply-chain and security gates with govulncheck, gosec through golangci-lint,
  coverage thresholds, and lexer/parser fuzzing

## Error Handling and Safety

### Transaction Semantics
- Default `tx-mode=file` wraps each migration file in its own transaction unless
  it selects `none` with a native or Atlas file directive
- `tx-mode=all` wraps all pending up migrations in one transaction on supported
  dialects and rejects explicit file modes; `tx-mode=none` disables wrapping
  unless a file selects `file`, and non-transactional failures can leave
  partial statement effects behind a dirty revision
- MySQL/MariaDB DDL implicitly commits; failed migrations can leave partial DDL applied and must be inspected before repair
- ClickHouse and Oracle keep every statement from the moment it ran, so a
  migration file runs there as under `tx-mode=none`
- Dry-run mode is available for validation

### Safety Mechanisms
- Confirmation prompts for destructive operations
- Schema validation before migration
- Dependency ordering to prevent constraint violations

### Error Recovery
- Detailed error reporting with context
- Migration status tracking for recovery
- Partial failure handling with rollback

This architecture keeps application code and database structure consistent across multiple database platforms, and each layer can be extended without touching the ones around it.
