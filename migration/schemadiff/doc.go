// Package schemadiff provides comprehensive schema comparison and difference analysis for the Ptah schema management system.
//
// This package implements the core functionality for comparing database schemas and identifying
// differences between a desired schema (authored as Go annotations, YAML, or any
// other source that produces a schemamodel.Database) and the current database
// state. It produces detailed difference reports that can be used for migration
// planning and schema synchronization.
//
// # Overview
//
// The schemadiff package serves as the bridge between schema authoring and migration planning.
// It takes two schema representations - a desired state and one from database
// introspection - and produces a comprehensive difference analysis that identifies all changes
// needed to synchronize the schemas.
//
// # Key Features
//
//   - Comprehensive schema comparison across all database objects
//   - Detailed difference analysis with change categorization
//   - Support for tables, columns, indexes, enums, and constraints
//   - Table-qualified index identity for dialects with table-scoped names
//   - Proper handling of schema modifications and additions/removals
//   - Integration with migration planning for SQL generation
//
// # Core Functionality
//
// Every comparison takes a context, desired and current state, and an explicit
// runtime. Pure comparisons accept schemapreparation.Runtime. Offline target
// comparisons require TargetRuntime, including selected schema validation. Live
// comparisons require DatabaseRuntime, adding selected rendering for probes.
// Each returns a *difftypes.SchemaDiff and an error.
// The entry points differ in their target inputs and coverage reporting:
//
//   - Compare: the desired schema against a database schema, under
//     config.DefaultCompareOptions
//   - CompareWithDialect: the same plus a target dialect, which selects the
//     dialect-specific normalization rules
//   - CompareWithOptions: full config.CompareOptions control, including ignored
//     extensions and an identifier-semantics override
//   - CompareSchemas: two in-memory desired-schema documents, where one is
//     treated as the current state
//   - CompareWithDatabaseInfo: caller-supplied database metadata
//   - CompareWithDatabase: resolves live catalog identifier equivalence from an
//     open connection before comparing
//   - CompareReportingUndecidedAdditions and
//     CompareWithDatabaseReportingUndecidedAdditions: the same comparisons,
//     also naming the desired objects the current state's coverage record left
//     undecidable
//   - CompareReportingUndecidedAdditionsFor: the first of these for a target
//     whose capabilities the caller states without a connection
//
// # Comparison Categories
//
// The comparison covers every object kind difftypes.SchemaDiff carries, which
// is what difftypes.SchemaDiff.HasChanges reads:
//
//   - Tables: new, removed, and modified table structures
//   - Columns: added, removed, and modified column definitions
//   - Indexes: new and removed database indexes
//   - Enums: new, removed, and modified enum type definitions
//   - Constraints: primary keys, foreign keys, unique constraints, and check
//     constraints
//   - Views and materialized views, including refresh strategy
//   - Functions, procedures, and sequences
//   - Triggers
//   - Domains, composite types, and range types, through their type owners
//   - Synonyms
//   - Extensions and their installation schema
//   - Roles, granted privileges, and row-level security policies
//   - TimescaleDB hypertables and continuous aggregates
//   - SQL Server extended properties
//   - YDB coordination nodes and their configuration
//
// # Difference Types
//
// The comparison produces different types of changes:
//
//   - TablesAdded: Tables that exist in the desired schema but not in the database
//   - TablesRemoved: Tables that exist in the database but not in the desired schema
//   - TablesModified: Tables that exist in both but have structural differences
//   - EnumsAdded/EnumsRemoved/EnumsModified: Enum type changes
//   - IndexesAdded/IndexesRemoved: Index changes
//
// Index names are not globally unique in every supported database.
// SchemaDiff therefore identifies an index by an IndexRef, which holds the raw
// index name and the required owning table. SchemaDiff.IndexesRemoved is a
// slice of those references. SchemaDiff.IndexesAdded is an IndexChanges, whose
// entries carry the index to create as well. IndexAdditions and IndexRemovals
// return the references of each as copies, for consumers that must mutate or
// retain them independently. Comparator output and setter input are sorted
// deterministically.
//
// # Table Modifications
//
// For modified tables, the comparison identifies:
//
//   - ColumnsAdded: New columns to be added
//   - ColumnsRemoved: Existing columns to be removed
//   - ColumnsModified: Existing columns with changed properties
//
// # Column Modifications
//
// For modified columns, the comparison tracks changes in:
//
//   - Data type changes
//   - Null/not null constraint changes
//   - Default value changes
//   - Primary key constraint changes
//   - Unique constraint changes
//   - Check constraint changes
//   - Foreign key constraint changes
//
// # Enum Modifications
//
// For modified enums, the comparison identifies:
//
//   - ValuesAdded: New enum values to be added
//   - ValuesRemoved: Existing enum values to be removed
//
// # Package Organization
//
// The result model is a package of its own: difftypes carries SchemaDiff, the
// per-object-kind change lists, and the supplement lists that qualify them.
// The comparison logic itself is internal to this package and is reached only
// through the entry points above.
//
// # Integration with Ptah
//
// This package integrates with other Ptah components:
//
//   - ptah.run/core/schemamodel: the desired schema, whichever source it was
//     read from
//   - ptah.run/catalog: the database schema introspection reads
//   - ptah.run/migration/planner: plans the differences as statements
//   - ptah.run/migration/generator: writes the plan to migration files
//
// # Error Handling
//
// Every entry point can refuse invalid inputs or a failed provider operation.
// Cancellation and provider errors return no partial result. Invalid explicit
// identifier snapshots are refused with ptaherr.ErrInvalidSchemaDiff.
//
// Non-reporting entry points return ErrIncompleteComparison and no diff when
// evidence leaves a requested state unresolved. Reporting variants return
// established changes and Diagnostics, whose common-object and feature limits
// must accompany any partial report. An empty diff with non-empty diagnostics
// does not establish agreement.
//
// CompareWithDatabaseInfo and CompareWithDatabase also validate declarations
// against target facts before comparing.
//
// # Thread Safety
//
// The comparison functions are safe to call concurrently from multiple
// goroutines: each call reads its inputs and returns a fresh
// *difftypes.SchemaDiff. The returned value is an ordinary mutable struct --
// SetIndexAdditions and the other setters edit it in place -- so share one
// diff across goroutines only with external synchronization.
//
// # Scope
//
// The comparison reports what differs. It does not order the result: statement
// ordering, dependency handling, and destructive-operation policy belong to
// ptah/migration/planner, which consumes the report.
package schemadiff
