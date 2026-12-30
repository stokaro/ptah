// Package sqlschema reads a SQL desired schema into the canonical model.
//
// [Read] is the whole of it: parse the source, convert the statements, and
// finalize the result. Both SQL schema sources -- core/schemasource and
// internal/schemafile -- call it rather than spelling those three steps against
// a general-purpose AST-to-model package sitting beside its own inverse, which
// is the shape stokaro/ptah#2725 retired.
//
// The per-node conversions below are the decomposition Read is built from, not
// a conversion service. Nothing outside this package uses them, and a test
// asserts that: see TestPackageContract_OutsideCallersUseReadOnly. A caller
// that wants SQL turned into the model wants Read; there is no other question
// this package answers.
//
// Read returns the parsed statements beside the model because a source fact can
// outlive the conversion -- the model records no IF NOT EXISTS for a table, and
// a schema directory needs that to tell a guarded redeclaration from a
// conflicting one.
package sqlschema

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chdictionary"
	"ptah.run/internal/collatedkey"
	"ptah.run/internal/mssqlindex"
	"ptah.run/internal/mssqlmode"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/routineext"
	routinebuiltin "ptah.run/internal/routineext/builtin"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlservertype"
)

// ToField converts an ast.ColumnNode to a schemamodel.Field with comprehensive attribute extraction.
//
// This function transforms a low-level column AST node back into a high-level field definition,
// extracting all supported column attributes including constraints, defaults, foreign keys,
// and comments. When a sourcePlatform is specified, the extracted values can be used to
// reconstruct platform-specific overrides.
//
// # Parameters
//
//   - column: The AST column node containing all column metadata
//   - structName: The name of the Go struct this field belongs to
//   - sourcePlatform: The platform this column was generated for. It decides how an
//     unquoted name is folded (see [identifierPart]), and a non-empty one starts an
//     empty Overrides map for override reconstruction.
//
// # Supported Attributes
//
//   - Basic properties: name, type, nullable
//   - Constraints: primary key, unique, auto-increment
//   - Defaults: literal values and function calls
//   - Validation: check constraints
//   - Relationships: foreign key references
//   - Documentation: column comments
//
// # Examples
//
// Basic column conversion:
//
//	column := ast.NewColumn("email", "VARCHAR(255)").
//		SetNotNull().
//		SetUnique().
//		SetComment("User email address")
//	field := ToField(column, "User", "")
//	// Results in: schemamodel.Field{
//	//   Name: "email", Type: "VARCHAR(255)", Nullable: false,
//	//   Unique: true, Comment: "User email address"
//	// }
//
// Column with foreign key:
//
//	column := ast.NewColumn("user_id", "INTEGER").
//		SetNotNull().
//		SetForeignKey("users", "id", "fk_posts_user")
//	field := ToField(column, "Post", "")
//	// Results in: schemamodel.Field{
//	//   Name: "user_id", Type: "INTEGER", Nullable: false,
//	//   Foreign: "users(id)", ForeignKeyName: "fk_posts_user"
//	// }
//
// Column with default values:
//
//	column := ast.NewColumn("created_at", "TIMESTAMP").
//		SetNotNull().
//		SetDefaultExpression("NOW()")
//	field := ToField(column, "User", "")
//	// Results in: schemamodel.Field{
//	//   Name: "created_at", Type: "TIMESTAMP", Nullable: false,
//	//   DefaultExpr: "NOW()"
//	// }
//
// # Platform-Specific Reconstruction
//
// When sourcePlatform is specified, the function can be used to reconstruct platform overrides:
//
//	mysqlColumn := ast.NewColumn("data", "JSON")
//	postgresColumn := ast.NewColumn("data", "JSONB")
//
//	mysqlField := ToField(mysqlColumn, "Product", "mysql")
//	postgresField := ToField(postgresColumn, "Product", "postgres")
//	// These can later be merged to reconstruct overrides
//
// # Return Value
//
// Returns a fully configured schemamodel.Field with all attributes extracted from the AST node.
// The StructName is set to the provided structName parameter.
func ToField(column *ast.ColumnNode, structName, sourcePlatform string) schemamodel.Field {
	field := fieldFromColumn(column, structName, sourcePlatform)
	// Initialize overrides map if we have a source platform
	if sourcePlatform != "" {
		field.Overrides = make(map[string]map[string]string)
		// Platform-specific values would be populated by MergeFieldOverrides
	}
	return field
}

// fieldFromColumn is [ToField] without the Overrides map. A schema document
// reads its columns through here: the dialect decides how a name folds, and a
// document carries no per-platform overrides to reconstruct.
func fieldFromColumn(column *ast.ColumnNode, structName, sourcePlatform string) schemamodel.Field {
	field := schemamodel.Field{
		StructName:          structName,
		FieldName:           "", // This would need to be set separately as it's not in the AST
		Name:                normalizeSQLIdentifier(sourcePlatform, column.Name),
		Type:                column.Type,
		Nullable:            column.Nullable,
		Primary:             column.Primary,
		AutoInc:             column.AutoInc,
		IdentityGeneration:  column.IdentityGeneration,
		IdentityStart:       column.IdentityStart,
		IdentityIncrement:   column.IdentityIncrement,
		IdentityOptions:     column.IdentityOptions,
		Unique:              column.Unique,
		Check:               column.Check,
		GeneratedExpression: column.GeneratedExpression,
		GeneratedKind:       column.GeneratedKind,
		Collate:             column.Collate,
		// The MySQL family's character set and ON UPDATE clause arrive as the
		// owner's facet, bound to that family by the parser.
		Facets:  column.Facets,
		Comment: column.Comment,
	}

	// A read that takes the engine's own type names marks each type so
	// ([EngineTypeNames]); written as a portable name, a SQL Server file's
	// varchar(20) becomes NVARCHAR(20) (stokaro/ptah#7372), and a ClickHouse
	// file's JSON a String ([takeOwnTypeNames]).
	field.TypeIsDeclaredText = column.TypeIsDeclaredText && strings.TrimSpace(column.Type) != ""

	// PostgreSQL identity columns are implicitly NOT NULL, even when the SQL
	// omits that clause. Preserve the server semantics in desired-state diffs.
	if factsOf(sourcePlatform).columns.IdentityNotNull && column.IdentityGeneration != "" {
		field.Nullable = false
	}
	// So is a SQL Server rowversion or sysname column that does not say NULL,
	// as the server builds it. Read as nullable, `af rowversion` planned
	// ALTER COLUMN [af] rowversion NULL against the column the same file
	// created, which the server refuses with Msg 4927 (stokaro/ptah#7460).
	if field.Nullable && !column.ExplicitNull && factsOf(sourcePlatform).typesNamedForEngine &&
		(sqlservertype.Declaration{Type: column.Type, Verbatim: column.TypeIsDeclaredText}).NotNullByDefault() {
		field.Nullable = false
	}

	// Mirror the model-to-AST guarding: only surface CheckName when there's
	// actually a CHECK expression. Otherwise a stale name from a partly-
	// populated AST node would leak back into a generated Go annotation
	// suggestion as a phantom `check_name=` with no `check=` to back it.
	if column.Check != "" {
		field.CheckName = normalizeSQLIdentifier(sourcePlatform, column.CheckName)
		field.CheckNotEnforced = column.CheckNotEnforced
	}

	// Same guarding, same reason: a name describes a constraint, and one on a
	// nullable column names nothing. Carrying it would put a phantom name in
	// front of a NOT NULL that is not there (stokaro/ptah#2161).
	if !column.Nullable {
		field.NotNullConstraintName = normalizeSQLIdentifier(sourcePlatform, column.NotNullConstraintName)
	}

	// Extract default values
	if column.Default != nil {
		if column.Default.HasLiteral() {
			field.Default = column.Default.Value
			field.DefaultSet = true
		} else if column.Default.Expression != "" {
			field.DefaultExpr = column.Default.Expression
		}
		field.DefaultConstraintName = normalizeSQLIdentifier(sourcePlatform, column.Default.ConstraintName)
	}

	// Extract foreign key reference
	if column.ForeignKey != nil {
		foreignTable := normalizeSQLTableReference(sourcePlatform, column.ForeignKey.Table)
		foreignColumn := normalizeSQLIdentifier(sourcePlatform, column.ForeignKey.Column)
		if column.ForeignKey.Column != "" {
			field.Foreign = foreignTable + "(" + foreignColumn + ")"
		} else {
			field.Foreign = foreignTable
		}
		field.ForeignKeyName = normalizeSQLIdentifier(sourcePlatform, column.ForeignKey.Name)
		field.OnDelete = column.ForeignKey.OnDelete
		field.OnUpdate = column.ForeignKey.OnUpdate
		field.Deferrable = column.ForeignKey.Deferrable
		field.Initially = column.ForeignKey.Initially
		field.ForeignKeyMatch = column.ForeignKey.Match
		field.ForeignKeyNotEnforced = column.ForeignKey.NotEnforced
	}

	return field
}

// ToTable converts an ast.CreateTableNode to a schemamodel.Table with all associated metadata.
//
// This function extracts table-level properties from a CREATE TABLE AST node, including
// table options, comments, and composite constraints. It does not extract individual
// columns - use ToField for column conversion.
//
// # Parameters
//
//   - table: The CREATE TABLE AST node containing table metadata
//   - sourcePlatform: The platform this table was generated for (used for override reconstruction)
//
// # Table Features
//
//   - Table naming and comments
//   - Database-specific options (e.g., MySQL ENGINE)
//   - Composite primary keys extracted from constraints
//   - Platform-specific option handling
//
// # Examples
//
// Basic table conversion:
//
//	table := ast.NewCreateTable("users").
//		SetOption("ENGINE", "InnoDB").
//		SetComment("User accounts")
//	tableSchema := ToTable(table, "")
//	// Results in: schemamodel.Table{
//	//   Name: "users", Engine: "InnoDB", Comment: "User accounts"
//	// }
//
// Table with composite primary key:
//
//	table := ast.NewCreateTable("user_roles").
//		AddConstraint(ast.NewPrimaryKeyConstraint("user_id", "role_id"))
//	tableSchema := ToTable(table, "")
//	// Results in: schemamodel.Table{
//	//   Name: "user_roles", PrimaryKey: []string{"user_id", "role_id"}
//	// }
//
// MySQL table with multiple options:
//
//	table := ast.NewCreateTable("products").
//		SetOption("ENGINE", "InnoDB").
//		SetOption("CHARSET", "utf8mb4").
//		SetOption("COLLATE", "utf8mb4_unicode_ci")
//	tableSchema := ToTable(table, "mysql")
//
// # Platform-Specific Options
//
// The function extracts database-specific options from the Options map:
//   - ENGINE option is mapped to the Engine field
//   - Other options can be reconstructed as platform overrides
//
// # Return Value
//
// Returns a schemamodel.Table with all table-level attributes extracted from the AST node.
// The StructName field is derived from the table name using basic naming conventions.
func ToTable(table *ast.CreateTableNode, sourcePlatform string) schemamodel.Table {
	tableSchemaName, tableName := normalizeSQLTableIdentifier(sourcePlatform, table.Name)
	tableSchema := schemamodel.Table{
		StructName: tableStructName(sourcePlatform, table.Name),
		Name:       tableName,
		Schema:     tableSchemaName,
		Comment:    table.Comment,
		// Carried, because the SQL surface is where an owner's table setting,
		// such as a provider's row deletion policy, a YDB TTL, YDB column
		// families, a YDB table's partitioning or its column storage, is read
		// back: `db read` emits the clause, and a schema file holding that
		// output has to describe the same table it came from
		// (stokaro/ptah#2236).
		Facets:      table.Facets,
		Mode:        normalizedTableMode(sourcePlatform, table.Mode),
		Projections: table.Projections,
		// Carried for the same reason: `db read` emits CREATE UNLOGGED TABLE,
		// and a schema file holding that output has to describe the table it
		// came from rather than a logged one.
	}

	// Extract ENGINE option if present
	if engine, exists := table.Options["ENGINE"]; exists {
		tableSchema.Engine = engine
	}
	// Extract composite primary key from constraints
	for _, constraint := range table.Constraints {
		if constraint.Type == ast.PrimaryKeyConstraint {
			// The name comes across with the columns. This is where it is
			// easiest to drop: everything else about the constraint is carried
			// and the one field that identifies it is not
			// (stokaro/ptah#2180). It is read as every other constraint name
			// is, through [identifierPart]; see [primaryKeyName].
			tableSchema.PrimaryKeyName = primaryKeyName(constraint, sourcePlatform)
			tableSchema.PrimaryKey = normalizeSQLIdentifiers(sourcePlatform, constraint.Columns)
			tableSchema.PrimaryKeyParts = toPrimaryKeyParts(constraint, sourcePlatform)
			tableSchema.PrimaryKeyInclude = normalizeSQLIdentifiers(sourcePlatform, constraint.IncludeColumns)
			tableSchema.PrimaryKeyDeferrable = constraint.Deferrable
			tableSchema.PrimaryKeyInitially = constraint.Initially
			tableSchema.PrimaryKeyWithoutOverlaps = constraint.WithoutOverlaps
			tableSchema.PrimaryKeyMethod = mysqlindex.Method(constraint.UsingMethod)
			tableSchema.PrimaryKeyComment = constraint.Comment
			tableSchema.PrimaryKeyFacets = constraint.Facets
			break // Only one primary key constraint per table
		}
	}

	// Initialize overrides map if we have a source platform
	if sourcePlatform != "" {
		tableSchema.Overrides = make(map[string]map[string]string)

		// Store platform-specific options as overrides. ENGINE is the table's
		// engine, and an option a dialect's TableOptions state is that
		// dialect's, stated below.
		platformOverrides := make(map[string]string)
		owned := factsOfRegistry().ownedOptions
		for key, value := range table.Options {
			if key != "ENGINE" && !owned[key] {
				platformOverrides[strings.ToLower(key)] = value
			}
		}

		// Store ENGINE as platform override if present
		if tableSchema.Engine != "" {
			platformOverrides["engine"] = tableSchema.Engine
		}

		// Store comment as platform override if present
		if tableSchema.Comment != "" {
			platformOverrides["comment"] = tableSchema.Comment
		}

		if len(platformOverrides) > 0 {
			tableSchema.Overrides[sourcePlatform] = platformOverrides
		}
	}

	// An option a dialect's TableOptions state is a property of that
	// dialect's group, where its owner reads it.
	tableSchema.Overrides = tableOptionProperties(tableSchema.Overrides, table.Options)
	return tableSchema
}

func toPrimaryKeyParts(constraint *ast.ConstraintNode, sourcePlatform string) []schemamodel.PrimaryKeyPart {
	if len(constraint.ColumnParts) == 0 {
		parts := make([]schemamodel.PrimaryKeyPart, 0, len(constraint.Columns))
		for _, column := range constraint.Columns {
			parts = append(parts, schemamodel.PrimaryKeyPart{Name: normalizeSQLIdentifier(sourcePlatform, column)})
		}
		return parts
	}
	parts := make([]schemamodel.PrimaryKeyPart, 0, len(constraint.ColumnParts))
	for _, column := range constraint.ColumnParts {
		parts = append(parts, schemamodel.PrimaryKeyPart{
			Name:   normalizeSQLIdentifier(sourcePlatform, column.Name),
			Prefix: column.Prefix,
			Desc:   column.Desc,
		})
	}
	return parts
}

// ToIndex converts an ast.IndexNode to a schemamodel.Index for database index definitions.
//
// This function extracts index metadata from an AST node, including index name,
// target table, column list, uniqueness constraints, and comments.
//
// # Parameters
//
//   - index: The AST index node containing index metadata
//
// # Index Features
//
//   - Single-column and composite indexes
//   - Unique and non-unique indexes
//   - Index comments for documentation
//   - Table association through StructName mapping
//
// # Examples
//
// Simple single-column index:
//
//	index := ast.NewIndex("idx_users_email", "users", "email").
//		SetComment("Index for email lookups")
//	indexSchema := ToIndex(index)
//	// Results in: schemamodel.Index{
//	//   Name: "idx_users_email", StructName: "users",
//	//   Fields: []string{"email"}, Comment: "Index for email lookups"
//	// }
//
// Unique composite index:
//
//	index := ast.NewIndex("idx_user_roles_unique", "user_roles", "user_id", "role_id").
//		SetUnique().
//		SetComment("Ensure unique user-role combinations")
//	indexSchema := ToIndex(index)
//	// Results in: schemamodel.Index{
//	//   Name: "idx_user_roles_unique", StructName: "user_roles",
//	//   Fields: []string{"user_id", "role_id"}, Unique: true,
//	//   Comment: "Ensure unique user-role combinations"
//	// }
//
// # Return Value
//
// Returns a schemamodel.Index with all index attributes extracted from the AST node.
// The StructName is set to match the table name for proper association.
func ToIndex(index *ast.IndexNode, sourcePlatform string) schemamodel.Index {
	tableSchema, tableName := normalizeSQLTableIdentifier(sourcePlatform, index.Table)
	// The parts decide the field names rather than being derived alongside
	// them. A key that carried a suffix is named by its column, not by the
	// element text the suffix is part of.
	parts := indexParts(index, sourcePlatform)
	return schemamodel.Index{
		Name:       normalizeSQLIdentifier(sourcePlatform, index.Name),
		StructName: tableName,
		Fields:     indexFieldNames(index, parts, sourcePlatform),
		Parts:      parts,
		Unique:     index.Unique,
		Comment:    index.Comment,
		Invisible:  index.Invisible,
		// PostgreSQL-specific features
		Type: index.Type,
		// ClickHouse's data-skipping type and granularity arrive as the
		// owner's facets. Dropping them here let the renderer substitute its
		// own defaults, so an index read with GRANULARITY 1 was written back
		// with GRANULARITY 8192 (stokaro/ptah#1574).
		Facets:         index.Facets,
		Condition:      index.Condition,
		Concurrently:   index.Concurrently,
		Operator:       index.Operator,
		IncludeColumns: normalizeSQLIdentifiers(sourcePlatform, index.IncludeColumns),
		NullsDistinct:  cloneBoolPtr(index.NullsDistinct),
		StorageParams:  maps.Clone(index.StorageParams),
		TableName:      schemamodel.QualifyTableName(tableSchema, tableName),
	}
}

func indexParts(index *ast.IndexNode, sourcePlatform string) []schemamodel.IndexPart {
	// A key column of a dialect whose names are paths is one name, never an
	// expression: a dot or a quote in it belongs to the name, so the key list
	// is read as names alone.
	if sqlident.NamesArePaths(sourcePlatform) {
		return nil
	}
	if len(index.Parts) > 0 {
		return toSchemaIndexParts(index.Parts, sourcePlatform)
	}
	// A key list element the SQL frontend kept as one string can still carry an
	// operator class, a direction and a NULLS ordering. Reading them is what
	// keeps a `.sql` document Ptah wrote from planning a rebuild of the index it
	// describes; see index_key.go.
	if decomposed := decomposeIndexKeyList(index.Columns, sourcePlatform); decomposed != nil {
		return decomposed
	}
	parts := make([]schemamodel.IndexPart, 0, len(index.Columns))
	hasExpression := false
	for _, column := range index.Columns {
		if isSQLIdentifierReference(column) {
			parts = append(parts, schemamodel.IndexPart{
				Name: normalizeSQLIdentifierReference(sourcePlatform, column),
			})
			continue
		}
		hasExpression = true
		if key, ok := collatedkey.Read(sourcePlatform, column); ok {
			parts = append(parts, schemamodel.IndexPart{Expr: key.Text, Desc: key.Desc})
			continue
		}
		parts = append(parts, schemamodel.IndexPart{Expr: column})
	}
	if !hasExpression {
		return nil
	}
	return parts
}

func indexFieldNames(index *ast.IndexNode, parts []schemamodel.IndexPart, sourcePlatform string) []string {
	if len(parts) == 0 {
		return normalizeSQLIdentifierReferences(sourcePlatform, index.Columns)
	}
	fields := make([]string, 0, len(parts))
	for _, part := range parts {
		if part.Expr != "" {
			fields = append(fields, part.Expr)
			continue
		}
		fields = append(fields, part.Name)
	}
	return fields
}

func toSchemaIndexParts(parts []ast.IndexPart, sourcePlatform string) []schemamodel.IndexPart {
	schemaParts := make([]schemamodel.IndexPart, 0, len(parts))
	for _, part := range parts {
		schemaParts = append(schemaParts, schemamodel.IndexPart{
			Name:     normalizeSQLIdentifier(sourcePlatform, part.Name),
			Expr:     part.Expr,
			Operator: part.Operator,
			Prefix:   part.Prefix,
			Desc:     part.Desc,
			// The two clauses below are part of the key as Desc is.
			Collation: part.Collation,
			Sharding:  part.Sharding,
			// NullsOrder is the other half of a sort direction and travels with
			// it. Dropping it here made an index key read out of SQL differ from
			// the same key read out of the catalog on a property neither side
			// could see, which is a rebuild of an identical index. The three
			// IndexPart shapes deliberately spell the value the same way; see
			// [ptah.run/core/schemamodel.NullsOrderFirst].
			NullsOrder: part.NullsOrder,
		})
	}
	return schemaParts
}

// ToEnum converts an ast.EnumNode to a schemamodel.Enum for database enum type definitions.
//
// This function extracts enum metadata from an AST node, including the enum name
// and the list of allowed values.
//
// # Parameters
//
//   - enum: The AST enum node containing enum metadata
//
// # Examples
//
// Simple status enum:
//
//	enum := ast.NewEnum("status_type", "active", "inactive", "pending")
//	enumSchema := ToEnum(enum)
//	// Results in: schemamodel.Enum{
//	//   Name: "status_type", Values: []string{"active", "inactive", "pending"}
//	// }
//
// User role enum:
//
//	enum := ast.NewEnum("user_role", "admin", "moderator", "user", "guest")
//	enumSchema := ToEnum(enum)
//	// Results in: schemamodel.Enum{
//	//   Name: "user_role", Values: []string{"admin", "moderator", "user", "guest"}
//	// }
//
// # Database Support
//
// Enum support varies by database:
//   - PostgreSQL: Native ENUM types via CREATE TYPE
//   - MySQL: ENUM column types
//   - SQLite: CHECK constraints with IN clauses
//   - Other databases: Various enum-like implementations
//
// # Return Value
//
// Returns a schemamodel.Enum with the enum name and values extracted from the AST node.
func ToEnum(enum *ast.EnumNode, sourcePlatform string) schemamodel.Enum {
	return schemamodel.Enum{
		Name:   normalizeSQLIdentifier(sourcePlatform, enum.Name),
		Values: enum.Values,
	}
}

// ToDatabase converts an ast.StatementList to a complete schemamodel.Database schema.
//
// This function processes all statements in the AST statement list and extracts
// the complete database schema including tables, fields, indexes, and enums.
// It handles the reverse of model-to-AST lowering, reconstructing the original
// schema structure from the generated SQL DDL statements.
//
// # Parameters
//
//   - statements: The AST statement list containing all DDL statements
//
// # Statement Processing
//
// The function processes statements in any order and categorizes them:
//  1. EnumNode statements become global enum definitions
//  2. CreateTableNode statements become table definitions and field collections
//  3. IndexNode statements become index definitions
//
// # Examples
//
// Converting a complete statement list:
//
//	statements := &ast.StatementList{
//		Statements: []ast.Node{
//			ast.NewEnum("user_status", "active", "inactive"),
//			ast.NewCreateTable("users").AddColumn(
//				ast.NewColumn("id", "SERIAL").SetPrimary(),
//			),
//			ast.NewIndex("idx_users_status", "users", "status"),
//		},
//	}
//	database := ToDatabase(statements)
//	// Results in: schemamodel.Database{
//	//   Enums: []schemamodel.Enum{{Name: "user_status", Values: [...]}},
//	//   Tables: []schemamodel.Table{{Name: "users", StructName: "User"}},
//	//   Fields: []schemamodel.Field{{Name: "id", Type: "SERIAL", Primary: true}},
//	//   Indexes: []schemamodel.Index{{Name: "idx_users_status", StructName: "users"}},
//	// }
//
// # Field Extraction
//
// Fields are extracted from table columns and associated with their parent table
// through the StructName field. The function automatically generates appropriate
// StructName values based on table names.
//
// # Return Value
//
// Returns a complete schemamodel.Database with all schema elements extracted and
// properly categorized from the AST statement list.
// sourcePlatform names the dialect the statements were parsed as. It decides
// whether a table's platform-specific options survive the conversion: a table
// carries them in Overrides, keyed by platform, and an empty platform has
// nowhere to put them. Passing "" here silently dropped every ClickHouse
// MergeTree clause a .sql file declared (stokaro/ptah#1571).
//
// It refuses a statement it does not model rather than dropping it. What that
// costs is a read that fails on one exotic routine; what dropping costs is a
// desired schema missing an object the document declared, which is a comparison
// that reports no difference and a migration that removes it (stokaro/ptah#2435).
func ToDatabase(
	statements *ast.StatementList, sourcePlatform string,
) (schemamodel.Database, error) {
	return toDatabase(context.Background(), statements, sourcePlatform, NewDocument(nil))
}

// toDatabase is [ToDatabase] read against the objects earlier files of the
// same document declared; see [Document]. The document's model is nil for a
// file that stands alone.
func toDatabase(
	ctx context.Context, statements *ast.StatementList, sourcePlatform string, document *Document,
) (schemamodel.Database, error) {
	database := schemamodel.Database{
		Schemas: make([]schemamodel.Schema, 0),
		Tables:  make([]schemamodel.Table, 0),
		Fields:  make([]schemamodel.Field, 0),
		Indexes: make([]schemamodel.Index, 0),
		Enums:   make([]schemamodel.Enum, 0),
	}

	// Process all statements and categorize them
	defer func() { document.declarations = declarationIndex{} }()
	for _, stmt := range statements.Statements {
		if document.skips(stmt) {
			if err := document.refuseSkippedRename(stmt); err != nil {
				return schemamodel.Database{}, err
			}
			continue
		}
		views, routines, triggers := len(database.Views), len(database.Functions), len(database.Triggers)
		if err := appendStatement(ctx, &database, document, stmt, sourcePlatform); err != nil {
			return schemamodel.Database{}, document.atStatement(stmt, err)
		}
		document.declarations.after(stmt)
		if source, ok := document.notes.(interface{ SourceDefiner(ast.Node) string }); ok {
			if account := source.SourceDefiner(stmt); account != "" {
				switch {
				case len(database.Views) > views:
					database.Views[views].SourceDefiner = account
				case len(database.Triggers) > triggers:
					database.Triggers[triggers].SourceDefiner = account
				case len(database.Functions) > routines:
					database.Functions[routines].SourceDefiner = account
				}
			}
		}
	}
	// A PostgreSQL trigger renders as a function plus a trigger; recombine the
	// pair so the function is not also carried as a standalone object.
	adoptTriggerFunctions(&database)
	settleCreatedTypeNames(&database, document.base, sourcePlatform)

	return database, nil
}

// settleCreatedTypeNames writes the type of a column so that the model reads it
// as the server does, where the document declares types that differ in letter
// case alone. Every other type stays as the document states it, and the plan
// writes it that way; see [pgtypename.Declared.FromSQL].
func settleCreatedTypeNames(database, base *schemamodel.Database, sourcePlatform string) {
	if !factsOf(sourcePlatform).createdTypeNames {
		return
	}
	declared := schemaprep.DeclaredTypeNames(declaringDatabases(database, base)...)
	for i := range database.Fields {
		database.Fields[i].Type = declared.FromSQL(database.Fields[i].Type)
	}
}

// appendStatement folds one parsed statement into the database being built.
//
// Every AST node kind the SQL frontend can produce for a schema object needs a
// case here: a node with no case was accepted by the parser and then silently
// dropped, which is what issue #932 reported for views, domains, composite and
// range types, extensions, functions and triggers.
//
// A comment saying so stood above this switch and three more node kinds went
// missing under it anyway (stokaro/ptah#2435). A comment is read
// by whoever is already thinking about this function, which is never the person
// adding a node kind somewhere else. So the default refuses by name, and a kind
// this package deliberately does not model says so in a case of its own rather
// than by not appearing.
func appendStatement(
	ctx context.Context, database *schemamodel.Database, document *Document, stmt ast.Node, sourcePlatform string,
) error {
	if handled, err := appendFamilyStatement(ctx, database, document, stmt, sourcePlatform); handled {
		return err
	}
	switch node := stmt.(type) {
	case *ast.EnumNode:
		return appendEnum(database, document.base, ToEnum(node, sourcePlatform), sourcePlatform)
	case *ast.CreateTableNode:
		return appendGuardedCreateTable(database, document, node, sourcePlatform)
	case *ast.IndexNode:
		return appendIndex(database, document, node, sourcePlatform)
	case *ast.CreateTypeNode:
		if node.Defined != nil {
			database.DefinedTypes = append(database.DefinedTypes, normalizedTableType(sourcePlatform, *node.Defined))
			return nil
		}
		return appendCreateType(database, document.base, node, sourcePlatform)
	case *ast.CreateFunctionNode:
		appendFunction(database, document, node, sourcePlatform)
	case *ast.CreateTriggerNode:
		if node.StatusOnly {
			return setTriggerStatus(database, document, node, sourcePlatform)
		}
		appendTrigger(database, document, node, sourcePlatform)
	case *ast.CreateSequenceNode:
		return appendSequence(database, document, node, sourcePlatform)
	case *ast.CreateRoleNode:
		return appendCreateRole(database, document, node, sourcePlatform)
	case *ast.GrantRoleMembershipNode:
		return appendRoleMembership(database, document, node, sourcePlatform)
	case *ast.DoBlockNode:
		return appendRoleBootstrap(database, document, node, sourcePlatform)
	case *ast.RawSQLNode:
		if mssqlmode.Enabled(sourcePlatform) && strings.HasPrefix(strings.ToUpper(strings.TrimSpace(node.SQL)), "CREATE") && strings.Contains(strings.ToUpper(node.SQL), "FULLTEXT") {
			catalog, index, err := mssqlindex.Parse(node.SQL)
			if err != nil {
				return err
			}
			if catalog != nil {
				database.FullTextCatalogs = append(database.FullTextCatalogs, *catalog)
			} else {
				database.FullTextIndexes = append(database.FullTextIndexes, *index)
			}
		}
		if chdictionary.Enabled(sourcePlatform) && strings.HasPrefix(node.SQL, "CREATE DICTIONARY ") {
			dictionary, err := chdictionary.Parse(node.SQL)
			if err != nil {
				return err
			}
			database.Dictionaries = append(database.Dictionaries, dictionary)
		}
		// Raw statements do not declare modeled schema objects. Procedural
		// blocks are handled separately so unknown effects cannot disappear.
		//
		// Written out rather than left to fall through, so that the default
		// below means "nobody decided" and not "somebody decided not to".
		return nil
	default:
		return fmt.Errorf(
			"%w: %s", ErrUnmodeledStatement, describeUnmodeledStatement(stmt))
	}
	return nil
}

// appendFamilyStatement applies a statement of a family with a converter of
// its own: a statement of the owner whose grammar parsed the document, an
// owner's statement, a routine, a privilege, a view, a namespace, or a change
// to an earlier declaration. handled is false for any other statement, which
// [appendStatement] converts itself.
func appendFamilyStatement(
	ctx context.Context, database *schemamodel.Database, document *Document, stmt ast.Node, sourcePlatform string,
) (handled bool, err error) {
	if handled, err := document.convertOwned(database, stmt, sourcePlatform); handled {
		return true, err
	}
	if handled, err := applyOwnerStatement(database, document, stmt, sourcePlatform); handled {
		return true, err
	}
	if handled, err := appendRoutine(database, document, stmt, sourcePlatform); handled {
		return true, err
	}
	if handled, err := appendPrivilegeDeclaration(database, document, stmt, sourcePlatform); handled {
		return true, err
	}
	if handled, err := appendView(ctx, database, document, stmt, sourcePlatform); handled {
		return true, err
	}
	if appendNamespace(database, stmt, sourcePlatform) {
		return true, nil
	}
	return changeDeclared(ctx, database, document, stmt, sourcePlatform)
}

// changeDeclared applies a statement that changes or removes an object an
// earlier statement declared, rather than declaring one: ALTER TABLE, ALTER
// INDEX, ALTER SEQUENCE, ALTER ... OWNER TO, COMMENT ON and DROP. handled is
// false for any other statement.
func changeDeclared(
	ctx context.Context, database *schemamodel.Database, document *Document, stmt ast.Node, sourcePlatform string,
) (handled bool, err error) {
	switch node := stmt.(type) {
	case *ast.AlterTableNode:
		return true, appendAlterTable(database, document, node, sourcePlatform)
	case *ast.AlterIndexNode:
		return true, applyAlterIndex(database, document, node, sourcePlatform)
	case *ast.CommentNode:
		return true, applyComment(database, document, node, sourcePlatform)
	case *ast.DropTableNode:
		return true, applyDropTable(ctx, database, document.base, document, node, sourcePlatform)
	case *ast.DropIndexNode:
		return true, applyDropIndex(database, document.base, document, node, sourcePlatform)
	case *ast.DropViewNode:
		return true, applyDropView(ctx, database, document, node, sourcePlatform)
	case *ast.DropMaterializedViewNode:
		return true, applyDropMaterializedView(ctx, database, document, node, sourcePlatform)
	case *ast.AlterOwnerNode:
		return true, applyAlterOwner(database, document, node, sourcePlatform)
	case *ast.DropTriggerNode:
		return true, refuseDrop("TRIGGER", node.Name)
	case *ast.DropFunctionNode:
		return true, refuseDrop(strings.ToUpper(node.Kind), node.Name)
	case *ast.DropSequenceNode:
		return true, refuseDrop("SEQUENCE", node.Name)
	case *ast.AlterSequenceNode:
		return true, applyAlterSequence(database, document, node, sourcePlatform)
	case *ast.DropTypeNode:
		return true, refuseDrop("TYPE", node.Name)
	default:
		return false, nil
	}
}

// refuseDrop refuses a DROP this package does not apply to the schema it reads. The
// statement is valid SQL and the object may be in the document, so stepping over it
// would keep an object the script removes.
func refuseDrop(kind, name string) error {
	return fmt.Errorf(
		"%w: DROP %s %s: a schema read applies DROP TABLE, DROP INDEX, DROP VIEW and DROP MATERIALIZED VIEW; "+
			"leave the object and its drop out of the file",
		ErrUnmodeledStatement, kind, name)
}

// ErrUnmodeledStatement is the class of every statement this package parsed and
// cannot turn into a schema object.
var ErrUnmodeledStatement = errors.New("the schema model has no place for this statement")

// describeUnmodeledStatement says what was refused, in terms of the document
// rather than of the Go type.
//
// An opaque routine gets its own sentence because it is the one kind an author
// meets by writing ordinary SQL: the parser understood the routine's outer
// boundary and kept its body as text it never read. Carrying that would put
// bytes Ptah cannot compare into a desired schema, and every later comparison
// would be against a body nothing modeled.
func describeUnmodeledStatement(stmt ast.Node) string {
	if routine, ok := stmt.(*ast.OpaqueRoutineNode); ok {
		return fmt.Sprintf(
			"a %s %s whose body was kept as text rather than parsed, so nothing here can "+
				"compare it: %s",
			routine.Dialect, routine.Kind, firstLine(routine.SQL))
	}
	return fmt.Sprintf("%T", stmt)
}

// firstLine bounds a statement quoted back to its author.
func firstLine(sql string) string {
	line, _, cut := strings.Cut(strings.TrimSpace(sql), "\n")
	if len(line) > unmodeledStatementQuote {
		return line[:unmodeledStatementQuote] + "..."
	}
	if cut {
		return line + " ..."
	}
	return line
}

// unmodeledStatementQuote bounds how much of a refused statement is quoted. Long
// enough to name the routine, short enough that a body does not become the
// error message.
const unmodeledStatementQuote = 80

// appendRoutine records the routine node a dialect's routine grammar parses a
// routine to, and reports whether it recognized one. A routine whose header
// states what the model has no place for is refused; see
// [toSQLServerRoutine].
//
// Separate from the statement switch because the routine's conversion depends
// on the grammar that read it: CREATE FUNCTION reaches this package as a
// CreateFunctionNode where the shared grammar reads it, and a routine a
// dialect's routine grammar reads as a RoutineNode.
//
// The sentence above appendStatement already said a node with no case is
// dropped in silence, and the routine nodes were missed anyway. A comment is
// read by whoever is already thinking about the switch, which is never the
// person adding a node kind (stokaro/ptah#932, stokaro/ptah#2435).
func appendRoutine(database *schemamodel.Database, document *Document, stmt ast.Node, sourcePlatform string) (bool, error) {
	node, isRoutine := stmt.(*ast.RoutineNode)
	if !isRoutine {
		return false, nil
	}
	function, err := toRoutine(node, sourcePlatform)
	if err != nil {
		return true, err
	}
	if !node.Replace || !replaceFunction(declaredIn(database, document), function, sourcePlatform) {
		database.Functions = append(database.Functions, function)
	}
	return true, nil
}

// toRoutine converts a routine node by the routine grammar that read it, the
// one the descriptor of the node's dialect states. The node's dialect, not
// the read's, decides, because a statement list parsed as one dialect may be
// converted with none. A node whose dialect states no routine grammar was not
// read by one, and is refused.
func toRoutine(node *ast.RoutineNode, sourcePlatform string) (schemamodel.Function, error) {
	service := routinebuiltin.Lookup(factsOf(node.Dialect).routines)
	if service.Converter == nil {
		return schemamodel.Function{}, fmt.Errorf("%w: the %s %s names dialect %q, whose descriptor states no routine grammar",
			ErrUnmodeledStatement, node.Kind, node.Name, node.Dialect)
	}
	function, err := service.Converter.Convert(routineext.Request{
		Node: node, Name: normalizeSQLTableReference(sourcePlatform, node.Name),
	})
	if err != nil {
		return schemamodel.Function{}, fmt.Errorf("%w: %w", ErrUnmodeledStatement, err)
	}
	return function, nil
}

// appendPrivilegeDeclaration records the statements that declare access, and
// reports whether it recognized one. A REVOKE can be refused; see
// [appendRevoke].
//
// Separate from the statement switch for the reason [appendRoutine] is: two
// more cases take that function past the cyclomatic threshold, and these two
// answer one question -- what access the schema grants, on the objects it has
// and on the objects a role will create in it.
//
// The sentence above appendStatement holds here too. A node kind with a case in
// neither function is refused by that switch's default, so nothing is dropped
// by falling through; a node kind this package decides not to model says so
// there, in a case of its own.
//
// A grant or revoke on a table name that names a declared sequence is one on
// the sequence; see [declaredTargetKind].
func appendPrivilegeDeclaration(
	database *schemamodel.Database, document *Document, stmt ast.Node, sourcePlatform string,
) (bool, error) {
	switch node := stmt.(type) {
	case *ast.GrantPrivilegeNode:
		resolved := *node
		kind, err := document.declaredTargetKind(database, "GRANT", node.ObjectType, node.ObjectName, node.Columns, sourcePlatform)
		if err != nil {
			return true, err
		}
		resolved.ObjectType = kind
		return true, appendGrant(database, &resolved, sourcePlatform)
	case *ast.RevokePrivilegeNode:
		resolved := *node
		kind, err := document.declaredTargetKind(database, "REVOKE", node.ObjectType, node.ObjectName, node.Columns, sourcePlatform)
		if err != nil {
			return true, err
		}
		resolved.ObjectType = kind
		return true, appendRevoke(database, document.base, &resolved, sourcePlatform)
	case *ast.DenyPrivilegeNode:
		resolved := *node
		kind, err := document.declaredTargetKind(database, "DENY", node.ObjectType, node.ObjectName, node.Columns, sourcePlatform)
		if err != nil {
			return true, err
		}
		resolved.ObjectType = kind
		return true, appendDeny(database, &resolved, sourcePlatform)
	default:
		return false, nil
	}
}

func appendCreateTable(
	database *schemamodel.Database, document *Document, node *ast.CreateTableNode, sourcePlatform string,
) error {
	base := document.base
	tableSchema := ToTable(node, sourcePlatform)
	tableSchema.RenamedFrom = document.renames[renameTarget{table: node}].name
	declared := []*schemamodel.Database{database}
	if base != nil {
		declared = append(declared, base)
	}
	if err := refuseExistingEnum(declared, tableSchema.QualifiedName(), sourcePlatform); err != nil {
		return err
	}
	document.declarations.extend(database)
	if base != nil || document.declarations.structs[tableSchema.StructName] {
		tableSchema.StructName = uniqueStructName(declared, tableSchema)
	}
	database.Tables = append(database.Tables, tableSchema)

	// Extract fields from table columns
	fieldsStart := len(database.Fields)
	for _, column := range node.Columns {
		fieldSchema := fieldFromColumn(column, tableSchema.StructName, sourcePlatform)
		fieldSchema.RenamedFrom = document.renames[renameTarget{column: column}].name
		database.Fields = append(database.Fields, fieldSchema)
		document.declareSerialSequence(tableSchema.StructName, fieldSchema.Name, column)
	}
	statement := "CREATE TABLE " + node.Name
	columns := document.keyColumns(database, tableSchema)
	if err := resolvePrimaryKeyColumns(statement, sourcePlatform, &database.Tables[len(database.Tables)-1], columns); err != nil {
		return err
	}
	tableSchema = database.Tables[len(database.Tables)-1]
	// A single-column table-level PRIMARY KEY (col) renders inline on the
	// column, matching how it is expressed as an inline primary key and how
	// the HCL loader treats it; a composite key stays on Table.PrimaryKey and
	// renders as a table constraint.
	markPrimaryFields(database.Fields[fieldsStart:], tableSchema.StructName, tableSchema.PrimaryKey)

	// Indexes declared inside the column list are indexes of the schema, not
	// of the statement. Leaving them on the table node kept them parsed and
	// unrendered (stokaro/ptah#1574). They are appended here together with the
	// constraints so that the order the document declared them in survives to
	// the naming pass below.
	constraintsStart := len(database.Constraints)
	order := declaredOrder(database, document, node, tableSchema, sourcePlatform)
	if err := resolveElementColumns(statement, sourcePlatform, database, order, columns); err != nil {
		return err
	}
	places := constraintPlaces(order, constraintsStart, len(database.Constraints)-constraintsStart)
	fieldPlaces := createdFieldPlaces(node)
	owned := foldOwnedConstraints(node, sourcePlatform)

	// A UNIQUE or EXCLUDE the server folds into another one is not built.
	created := &database.Tables[len(database.Tables)-1]
	places = foldCreatedIndexConstraints(database, created, fieldsStart, constraintsStart, places, fieldPlaces, sourcePlatform)
	tableSchema = *created

	// A UNIQUE or foreign key the author left unnamed gets the name its server
	// gives it, which is the name the other side of a comparison reads from the
	// catalog.
	if err := nameCreatedConstraints(
		database, document, tableSchema, createdRange{fields: fieldsStart, constraints: constraintsStart, places: places, fieldPlaces: fieldPlaces, owned: owned},
		sourcePlatform,
	); err != nil {
		return err
	}

	// An inline index or unique constraint the author left unnamed gets the
	// name its server would give it, before Finalize can deduplicate two of
	// them onto one empty key.
	keyIndexes, err := nameMySQLInlineIndexes(database, tableSchema, fieldsStart, order, sourcePlatform)
	if err != nil {
		return err
	}
	checks := declaredSites(database, node, fieldsStart, constraintsStart, checkSites())
	if err := nameCreatedMySQLFamilyChecks(database, base, tableSchema, checks, sourcePlatform); err != nil {
		return err
	}
	nameCreatedReferencedColumnChecks(database, tableSchema, checks, sourcePlatform)
	keys := declaredSites(database, node, fieldsStart, constraintsStart, foreignKeySites())
	if err := nameCreatedMySQLForeignKeys(database, base, tableSchema, keys, sourcePlatform); err != nil {
		return err
	}
	recordCreatedKeyIndexes(database, document, tableSchema, keyIndexes)
	if err := appendOwnedConstraints(database, document, tableSchema, owned, sourcePlatform); err != nil {
		return err
	}
	for _, column := range node.Columns {
		liftInlineReference(database, tableSchema, column, sourcePlatform)
	}
	return appendTableObjects(database, declaringDatabases(database, base), tableSchema, node.OwnedObjects, sourcePlatform)
}

// declaredOrder appends this table's indexes and constraints to the model and
// hands back the values in the order the document declared them.
//
// The pairing is made while appending rather than reconstructed afterwards. An
// earlier version matched an AST element to a model value by comparing name and
// column count, and that is not an identity: ToConstraint declines a table-level
// PRIMARY KEY, so an unnamed `PRIMARY KEY (a)` and an unnamed one-column
// `UNIQUE (cc)` had the same signature and the primary key consumed the
// unique's slot, naming both at the wrong positions.
//
// A node with no recorded order -- one a fluent builder produced rather than a
// parser -- keeps the old two passes, constraints before indexes, which is what
// every reader saw before the order existed. So does a node whose recorded
// order does not account for every element, because a partial order is worse
// than none: it would silently drop whatever it failed to mention.
func declaredOrder(
	database *schemamodel.Database, document *Document, node *ast.CreateTableNode, table schemamodel.Table, sourcePlatform string,
) []namedElement {
	if !ordersEverything(node) {
		return unorderedElements(database, document, node, table, sourcePlatform)
	}
	// A node whose columns were assigned rather than added records no place
	// for them, and every element comes after all of them.
	recordsColumns := ordersColumnsAndConstraints(node)
	columns := 0
	order := make([]namedElement, 0, len(node.Elements))
	for position, element := range node.Elements {
		if len(element.Objects) > 0 || element.OwnedConstraint != nil || element.Projection != nil {
			continue
		}
		if element.Column != nil {
			columns++
			continue
		}
		place := 2*(len(node.Columns)+position) + 1
		if recordsColumns {
			place = 2*position + 1
		}
		before := len(node.Columns)
		if recordsColumns {
			before = columns
		}
		if element.Index != nil {
			database.Indexes = append(database.Indexes, ToIndex(element.Index, sourcePlatform))
			order = append(order, namedElement{
				constraint: noPosition, index: len(database.Indexes) - 1, keyIndex: document.foreignKeyIndex(element.Index),
				columnsBefore: before, place: place,
			})
			continue
		}
		converted, ok := ToConstraint(element.Constraint, table.StructName, table.QualifiedName(), sourcePlatform)
		if !ok {
			continue
		}
		database.Constraints = append(database.Constraints, converted)
		order = append(order, namedElement{
			constraint: len(database.Constraints) - 1, index: noPosition, columnsBefore: before, place: place})
	}
	return order
}

// ordersEverything reports whether the recorded order names every element the
// node carries.
func ordersEverything(node *ast.CreateTableNode) bool {
	indexes, constraints := 0, 0
	for _, element := range node.Elements {
		switch {
		case element.Column != nil, len(element.Objects) > 0, element.OwnedConstraint != nil, element.Projection != nil:
		case element.Index != nil:
			indexes++
		default:
			constraints++
		}
	}
	return indexes == len(node.Indexes) && constraints == len(node.Constraints)
}

// unorderedElements appends in the order this package always used, for a node
// that recorded none.
func unorderedElements(
	database *schemamodel.Database, document *Document, node *ast.CreateTableNode, table schemamodel.Table, sourcePlatform string,
) []namedElement {
	order := make([]namedElement, 0, len(node.Indexes)+len(node.Constraints))
	for _, constraint := range node.Constraints {
		converted, ok := ToConstraint(constraint, table.StructName, table.QualifiedName(), sourcePlatform)
		if !ok {
			continue
		}
		database.Constraints = append(database.Constraints, converted)
		order = append(order, namedElement{
			constraint: len(database.Constraints) - 1, index: noPosition, columnsBefore: len(node.Columns), place: 2*(len(node.Columns)+len(order)) + 1})
	}
	for _, index := range node.Indexes {
		database.Indexes = append(database.Indexes, ToIndex(index, sourcePlatform))
		order = append(order, namedElement{
			constraint: noPosition, index: len(database.Indexes) - 1, keyIndex: document.foreignKeyIndex(index),
			columnsBefore: len(node.Columns), place: 2*(len(node.Columns)+len(order)) + 1,
		})
	}
	return order
}

// appendAlterTable applies an ALTER TABLE to the table it names.
//
// Every operation either changes the model or is refused. An operation that
// parsed and changed nothing would leave a schema file describing a table the
// server would not have after running it, and nothing downstream could tell.
//
// base holds what earlier files of the same document declared. A document is
// one script, so a later file may add a column to a table an earlier file
// created, or change one of its columns. An added object is this file's
// contribution and stays in database for the merge to place; a change to an
// object base declares is made to base, in place. See [alterTarget].
func appendAlterTable(
	database *schemamodel.Database, document *Document, node *ast.AlterTableNode, sourcePlatform string,
) error {
	base := document.base
	target, declared := document.alterTarget(database, node.Name, sourcePlatform)
	if !declared && node.IfExists {
		return nil
	}
	statement := newAlterStatement(target, node.Operations)
	for i, op := range node.Operations {
		if comment, ok := op.(*ast.SetConstraintCommentOperation); ok {
			statement := commentStatement{kind: "CONSTRAINT", name: comment.Constraint, table: node.Name, comment: comment.Comment}
			if err := applyCommentStatement(database, document, statement, sourcePlatform); err != nil {
				return err
			}
			continue
		}
		if !declared {
			return undeclaredTableError(node.Name, describeAlterOperation(op))
		}
		statement.laterDrops = droppedConstraintNames(node.Operations[i+1:], sourcePlatform)
		statement.laterColumns = laterColumnNames(node.Operations[i+1:], sourcePlatform)
		target.statement = statement
		target.keys = &document.keys
		target.document = document
		if err := applyAlterOperation(database, base, target, op, sourcePlatform); err != nil {
			return err
		}
		if err := target.positionColumn(op); err != nil {
			return err
		}
		// A primary key an operation added may have come from a table in
		// base; the lookup is repeated so the next operation sees it.
		if _, dropped := op.(*ast.DropColumnOperation); dropped {
			document.declarations = declarationIndex{}
		}
		if i+1 < len(node.Operations) {
			target, _ = document.alterTarget(database, node.Name, sourcePlatform)
		}
	}
	return nil
}

func applyAlterOperation(
	database, base *schemamodel.Database, target alterTarget, op ast.AlterOperation, sourcePlatform string,
) error {
	switch typed := op.(type) {
	case *ast.ExtensionAlterOperation:
		return applyOwnedAlterOperation(database, target, typed, sourcePlatform)
	case *ast.AddColumnOperation:
		added := len(database.Fields)
		if err := applyAlterTableAddColumn(database, base, target, typed); err != nil {
			return err
		}
		if err := nameAddedColumnForeignKeys(database.Fields[added:], target); err != nil {
			return err
		}
		liftInlineReference(database, schemamodel.Table{StructName: target.structName, Name: target.qualified}, typed.Column, sourcePlatform)
		target.buildColumnKeyIndexes(database.Fields[added:])
		return nil
	case *ast.AddConstraintOperation:
		return applyAddConstraint(database, target, typed)
	case *ast.AddIndexOperation:
		return applyAddIndex(database, target, typed, sourcePlatform)
	case *ast.AlterColumnOperation:
		return applyAlterColumn(target, typed)
	case *ast.ModifyColumnOperation:
		return applyModifyColumn(database, target, typed, sourcePlatform)
	case *ast.DropColumnOperation:
		return applyDropColumn(target, typed)
	case *ast.RenameColumnOperation:
		return applyRenameColumn(target, typed)
	case *ast.DropConstraintOperation:
		return applyDropConstraint(target, typed)
	case *ast.RenameConstraintOperation:
		return applyRenameConstraint(database, target, typed)
	case *ast.RenameIndexOperation:
		return applyRenameIndex(database, target, typed)
	case *ast.ValidateConstraintOperation:
		return applyValidateConstraint(target, typed)
	case *ast.DisableConstraintOperation:
		return applyDisableConstraint(target, typed)
	case *ast.AlterConstraintOperation:
		return applyAlterConstraint(target, typed)
	case *ast.AlterIndexVisibilityOperation:
		return applyIndexVisibility(target, typed)
	case *ast.RenameTableOperation:
		return fmt.Errorf(
			"%w: ALTER TABLE %s RENAME TO %s: every other declaration names the table by its old name; "+
				"declare the table under its new name",
			ErrUnmodeledStatement, target.written, typed.NewName)
	default:
		return fmt.Errorf("%w: ALTER TABLE %s %s", ErrUnmodeledStatement, target.written, describeAlterOperation(op))
	}
}

func applyOwnedAlterOperation(
	database *schemamodel.Database, target alterTarget, operation *ast.ExtensionAlterOperation, sourcePlatform string,
) error {
	if constraint := target.document.declaredConstraint(operation); constraint != nil {
		return appendAddedOwnedConstraint(database, target, constraint)
	}
	if objects := target.document.declaredObjects(operation); objects.Len() > 0 {
		return appendTableObjects(database, target.databases, *target.table, objects, sourcePlatform)
	}
	if index, declared := target.document.declaredIndex(operation); declared {
		return appendDeclaredIndex(database, target, index, sourcePlatform)
	}
	if handled, err := target.document.applyOwnedOperation(database, target, operation); handled {
		return err
	}
	return fmt.Errorf("%w: ALTER TABLE %s %s", ErrUnmodeledStatement, target.written, describeAlterOperation(operation))
}

func applyAddIndex(database *schemamodel.Database, target alterTarget, typed *ast.AddIndexOperation, sourcePlatform string) error {
	// MySQL and MariaDB add a secondary index with ALTER TABLE, and the
	// statement carries the whole index (stokaro/ptah#2778).
	if typed.Index == nil {
		return nil
	}
	index := ToIndex(typed.Index, sourcePlatform)
	index.StructName = target.structName
	index.TableName = target.qualified
	statement := "ALTER TABLE " + target.written + " ADD"
	if err := resolveIndexColumns(statement, sourcePlatform, &index, target.keyColumns()); err != nil {
		return err
	}
	if target.document.foreignKeyIndex(typed.Index) {
		// The key the clause belongs to is the next operation, and the
		// index is its own; see [alterTarget.buildKeyIndex].
		target.statement.clause = &index
	} else {
		target.releaseKeyIndexes(indexCandidate(index))
	}
	if err := nameAddedIndex(&index, target); err != nil {
		return err
	}
	database.Indexes = append(database.Indexes, index)
	return nil
}

// applyAddConstraint adds a table constraint. A primary key lives on the
// table rather than among the constraints.
func applyAddConstraint(database *schemamodel.Database, target alterTarget, operation *ast.AddConstraintOperation) error {
	if operation.Constraint == nil {
		return nil
	}
	if operation.Constraint.UsingIndex != "" {
		return applyKeyUsingIndex(database, target, operation.Constraint)
	}
	if operation.Constraint.Type == ast.PrimaryKeyConstraint {
		return applyAlterTablePrimaryKey(target, operation.Constraint, target.sourcePlatform)
	}
	constraintSchema, ok := ToConstraint(operation.Constraint, target.structName, target.qualified, target.sourcePlatform)
	if !ok {
		return nil
	}
	statement := "ALTER TABLE " + target.written + " ADD"
	if err := resolveConstraintColumns(statement, target.sourcePlatform, &constraintSchema, target.keyColumns()); err != nil {
		return err
	}
	return addTableConstraint(database, target, constraintSchema)
}

// addTableConstraint adds constraintSchema, a constraint an ALTER TABLE adds
// to the table target names, under the name the server gives it.
func addTableConstraint(database *schemamodel.Database, target alterTarget, constraintSchema schemamodel.Constraint) error {
	if strings.EqualFold(constraintSchema.Type, "UNIQUE") {
		target.releaseKeyIndexes(ascending(constraintSchema.Columns))
	}
	derived := constraintSchema.Name == ""
	if err := nameAddedConstraint(&constraintSchema, target); err != nil {
		return err
	}
	database.Constraints = append(database.Constraints, constraintSchema)
	if isForeignKey(constraintSchema) {
		target.buildKeyIndex(constraintSchema.Name, derived, constraintSchema.Columns)
	}
	target.noteRedeclaration(constraintSchema)
	return nil
}

// describeAlterOperation names an operation the way the statement spells it,
// for a refusal.
func describeAlterOperation(op ast.AlterOperation) string {
	switch typed := op.(type) {
	case *ast.ExtensionAlterOperation:
		if clause, ok := typed.Payload.(AlterClause); ok {
			return clause.AlterClause()
		}
		return "extension operation"
	case *ast.AddColumnOperation:
		if typed.Column != nil {
			return "ADD COLUMN " + typed.Column.Name
		}
		return "ADD COLUMN"
	case *ast.AddConstraintOperation:
		if typed.Constraint != nil && typed.Constraint.Type == ast.PrimaryKeyConstraint {
			return "ADD PRIMARY KEY"
		}
		return "ADD CONSTRAINT"
	case *ast.AlterColumnOperation:
		return fmt.Sprintf("ALTER COLUMN %s %s", typed.ColumnName, typed.Action)
	case *ast.DropColumnOperation:
		return "DROP COLUMN " + typed.ColumnName
	case *ast.DropConstraintOperation:
		return "DROP CONSTRAINT " + typed.ConstraintName
	case *ast.RenameColumnOperation:
		return "RENAME COLUMN " + typed.OldName
	case *ast.ValidateConstraintOperation:
		return "VALIDATE CONSTRAINT " + typed.ConstraintName
	case *ast.DisableConstraintOperation:
		return "NOCHECK CONSTRAINT " + typed.ConstraintName
	case *ast.AlterConstraintOperation:
		return "ALTER CONSTRAINT " + typed.ConstraintName
	case *ast.AlterIndexVisibilityOperation:
		return "ALTER INDEX " + typed.IndexName
	default:
		return strings.TrimPrefix(fmt.Sprintf("%T", op), "*ast.")
	}
}

// refuseColumnOfDefinedTable refuses a column added to a table a facet defines,
// which has no column list to hold it: a PostgreSQL partition takes its columns from
// its parent, and the server answers `cannot add column to a partition`. Read as a
// field, the column would render nowhere and compare with nothing.
func refuseColumnOfDefinedTable(database, base *schemamodel.Database, target alterTarget, column string) error {
	if base == nil {
		if _, defined := schemaext.DefiningKind(target.table.Facets); !defined {
			return nil
		}
	}
	declared := [][]schemamodel.Table{database.Tables}
	if base != nil {
		declared = append(declared, base.Tables)
	}
	for _, tables := range declared {
		position := slices.IndexFunc(tables, func(table schemamodel.Table) bool { return table.StructName == target.structName })
		if position < 0 {
			continue
		}
		if _, defined := schemaext.DefiningKind(tables[position].Facets); defined {
			return fmt.Errorf("%w: ALTER TABLE %s ADD COLUMN %s adds a column to a table with no column list of its own; "+
				"a partition takes its columns from its parent", ErrUnmodeledStatement, target.written, column)
		}
	}
	return nil
}

func applyAlterTableAddColumn(
	database, base *schemamodel.Database,
	target alterTarget,
	operation *ast.AddColumnOperation,
) error {
	tableName, structName, sourcePlatform := target.written, target.structName, target.sourcePlatform
	if operation.Column == nil {
		return fmt.Errorf("ALTER TABLE %s ADD COLUMN carries no column", tableName)
	}
	if err := refuseColumnOfDefinedTable(database, base, target, operation.Column.Name); err != nil {
		return err
	}
	field := fieldFromColumn(operation.Column, structName, sourcePlatform)
	columns := target.fields()
	names := make([]string, 0, len(columns))
	for _, existing := range columns {
		names = append(names, existing.Name)
	}
	if declared := resolveDeclaredName(sourcePlatform, field.Name, names); declared >= 0 {
		if !operation.IfNotExists {
			return fmt.Errorf(
				"ALTER TABLE %s ADD COLUMN %s names a column the table already declares",
				tableName, operation.Column.Name)
		}
		if err := refuseRestatedColumnKey(field, *columns[declared], target, operation.Column.Name); err != nil {
			return err
		}
		// The server skips the statement and keeps the column it has, as it
		// skips a CREATE TABLE IF NOT EXISTS of a table it has, measured on
		// PostgreSQL 15.19: "column ... already exists, skipping". So does the
		// reader, whatever the statement says of the column.
		return nil
	}
	if err := refuseMySQLColumnCheckReference(field, append(names, field.Name), target); err != nil {
		return err
	}
	nameAddedColumnCheck(&field, target, append(names, field.Name))
	nameAddedColumnReference(&field, target)
	if field.Check != "" {
		if err := nameAddedMySQLFamilyCheck(&field.CheckName, &field, target); err != nil {
			return err
		}
		nameAddedReferencedColumnCheck(&field.CheckName, field.Check, target, append(names, field.Name))
	}
	foldAddedColumnKey(&field, structName, sourcePlatform)
	target.document.declareSerialSequence(structName, field.Name, operation.Column)
	// A key an earlier operation of the statement added over this column.
	field.Primary = field.Primary || slices.Equal(target.table.PrimaryKey, []string{field.Name})
	if key, numbered := numberedAddedColumnKey(field, target); numbered {
		field.Unique = false
		database.Constraints = append(database.Constraints, key)
	}
	database.Fields = append(database.Fields, field)
	return nil
}

// foldAddedColumnKey takes out the UNIQUE of an added column that a server
// builds no index for: the column's own UNIQUE beside its own PRIMARY KEY is
// one key, which PostgreSQL builds once, as it does for the same column in a
// CREATE TABLE; see [schemaprep.FoldedIndexConstraints]. Measured on
// PostgreSQL 18.6, `ADD COLUMN id int PRIMARY KEY UNIQUE` leaves t_pkey
// alone, in either order of the two. Kept, the UNIQUE is a key the database
// the file built does not hold, and every comparison plans it.
func foldAddedColumnKey(field *schemamodel.Field, structName, sourcePlatform string) {
	folds := schemaprep.FoldedIndexConstraints(schemamodel.Table{StructName: structName},
		[]schemamodel.Field{*field}, nil, sourcePlatform)
	if len(folds) > 0 {
		field.Unique = false
	}
}

// markPrimaryFields marks the field backing a single-column table-level primary
// key as the column primary key, so it renders inline. Composite keys (len != 1)
// are left on Table.PrimaryKey and render as a table constraint.
//
// Moving the key onto the column does not change what the source said about
// NULL. Clearing the nullability here turned an HCL or DDL source that declared
// its key column nullable into a NOT NULL one, which SQLite would then enforce
// on a table the source never asked to be strict. The dialects that do imply
// NOT NULL from PRIMARY KEY apply that rule in their own renderer and in the
// comparator, where it can be applied per dialect. See stokaro/ptah#1235.
func markPrimaryFields(fields []schemamodel.Field, structName string, columns []string) {
	if len(columns) != 1 {
		return
	}
	for i := range fields {
		if fields[i].StructName == structName && fields[i].Name == columns[0] {
			fields[i].Primary = true
			return
		}
	}
}

// applyAlterTablePrimaryKey puts a key added by ALTER TABLE ... ADD PRIMARY KEY
// on the table it names, in the representation a CREATE TABLE's own key uses.
//
// [ToConstraint] declines a PRIMARY KEY, and is right to: a table-level one
// belongs on [schemamodel.Table.PrimaryKey], and a copy in the constraint list
// would declare it twice. That reasoning belongs to a CREATE TABLE, which
// collects the key itself. The ALTER path called the same function and
// collected nothing, so parse, convert and render all reported success against
// a desired schema with no primary key (stokaro/ptah#2772).
//
// A statement naming a table this document does not declare is refused rather
// than dropped. There is nowhere to put such a key -- unlike a foreign key,
// which is carried in the constraint list and refused later by the renderer,
// "has no owning table" -- and answering it with silence would leave a second
// hole of exactly the kind this function exists to close.
func applyAlterTablePrimaryKey(target alterTarget, constraint *ast.ConstraintNode, sourcePlatform string) error {
	if err := target.refuseSecondPrimaryKey(); err != nil {
		return err
	}
	target.table.PrimaryKeyName = primaryKeyName(constraint, sourcePlatform)
	target.table.PrimaryKey = normalizeSQLIdentifiers(sourcePlatform, constraint.Columns)
	target.table.PrimaryKeyParts = toPrimaryKeyParts(constraint, sourcePlatform)
	target.table.PrimaryKeyInclude = normalizeSQLIdentifiers(sourcePlatform, constraint.IncludeColumns)
	target.table.PrimaryKeyDeferrable = constraint.Deferrable
	target.table.PrimaryKeyInitially = constraint.Initially
	target.table.PrimaryKeyWithoutOverlaps = constraint.WithoutOverlaps
	target.table.PrimaryKeyMethod = mysqlindex.Method(constraint.UsingMethod)
	target.table.PrimaryKeyComment = constraint.Comment
	target.table.PrimaryKeyFacets = constraint.Facets
	statement := "ALTER TABLE " + target.written + " ADD"
	if err := resolvePrimaryKeyColumns(statement, sourcePlatform, target.table, target.keyColumns()); err != nil {
		return err
	}
	if len(target.table.PrimaryKey) == 1 {
		for _, field := range target.fields() {
			if field.Name == target.table.PrimaryKey[0] {
				field.Primary = true
			}
		}
	}
	return nil
}

// refuseSecondPrimaryKey refuses a primary key an ALTER TABLE adds to a
// table that declares one. PostgreSQL 18.6: `multiple primary keys for table
// "t" are not allowed`.
func (t alterTarget) refuseSecondPrimaryKey() error {
	if len(t.table.PrimaryKey) > 0 || t.hasPrimaryField() {
		return fmt.Errorf("ALTER TABLE %s ADD PRIMARY KEY: the table already declares a primary key", t.written)
	}
	return nil
}

// primaryKeyName is the name a PRIMARY KEY constraint declares, as the
// server stores it, or empty for a key that declares none.
//
// It is read through [identifierPart], like the name of a UNIQUE, a CHECK or a
// foreign key. Kept as written, a quoted name keeps its quotes: pg_dump writes
// `ADD CONSTRAINT "Order_pkey" PRIMARY KEY ("Id")`, the model holds
// `"Order_pkey"`, and a plan against the database the file was dumped from
// renames the key `Order_pkey` to itself. An unquoted `CONSTRAINT Order_PK`
// keeps `Order_PK` where PostgreSQL stores `order_pk`, and the plan renames the
// key to a name the file does not create. A DROP CONSTRAINT or a RENAME
// CONSTRAINT of the key, whose name is read through [identifierPart], does not
// find it.
func primaryKeyName(constraint *ast.ConstraintNode, sourcePlatform string) string {
	return normalizeSQLIdentifier(sourcePlatform, constraint.Name)
}

func ToConstraint(constraint *ast.ConstraintNode, structName, tableName, sourcePlatform string) (schemamodel.Constraint, bool) {
	// tableName is the owning table as the read already resolved it, so it is
	// not folded a second time: folding `Docs`, the name of a table declared as
	// `"Docs"`, would put the constraint on `docs`. The constraint's own names
	// are SQL as written and are read through sourcePlatform.
	result, ok := constraintDefinition(constraint, structName, tableName, sourcePlatform)
	result.Facets = constraint.Facets
	return result, ok
}

func constraintDefinition(constraint *ast.ConstraintNode, structName, tableName, sourcePlatform string) (schemamodel.Constraint, bool) {
	ownerTable := normalizeSQLTableReference("", tableName)
	switch constraint.Type {
	case ast.UniqueConstraint:
		return schemamodel.Constraint{
			StructName: structName,
			Name:       normalizeSQLIdentifier(sourcePlatform, constraint.Name),
			Type:       "UNIQUE",
			Table:      ownerTable,
			Columns:    normalizeSQLIdentifiers(sourcePlatform, constraint.Columns),
			IncludeColumns: normalizeSQLIdentifiers(sourcePlatform,
				constraint.IncludeColumns,
			),
			NullsDistinct: cloneBoolPtr(constraint.NullsDistinct),
			Deferrable:    constraint.Deferrable,
			Initially:     constraint.Initially,

			WithoutOverlaps: constraint.WithoutOverlaps,
		}, true
	case ast.ForeignKeyConstraint:
		fk := schemamodel.Constraint{
			StructName: structName,
			Name:       normalizeSQLIdentifier(sourcePlatform, constraint.Name),
			Type:       "FOREIGN KEY",
			Table:      ownerTable,
			Columns:    normalizeSQLIdentifiers(sourcePlatform, constraint.Columns),
			NotValid:   constraint.NotValid,
		}
		if ref := constraint.Reference; ref != nil {
			fk.ForeignTable = normalizeSQLTableReference(sourcePlatform, ref.Table)
			fk.ForeignColumn = normalizeSQLIdentifier(sourcePlatform, ref.Column)
			fk.ForeignColumns = normalizeSQLIdentifiers(sourcePlatform, ref.Columns)
			fk.OnDelete = ref.OnDelete
			fk.OnUpdate = ref.OnUpdate
			fk.Deferrable = ref.Deferrable
			fk.Initially = ref.Initially
			fk.Match = ref.Match
			fk.NotEnforced = ref.NotEnforced
			fk.Period = ref.Period
		}
		return fk, true
	case ast.CheckConstraint:
		return schemamodel.Constraint{
			StructName:      structName,
			Name:            normalizeSQLIdentifier(sourcePlatform, constraint.Name),
			Type:            "CHECK",
			Table:           ownerTable,
			CheckExpression: constraint.Expression,
			Deferrable:      constraint.Deferrable,
			Initially:       constraint.Initially,
			NotEnforced:     constraint.NotEnforced,
			NotValid:        constraint.NotValid,
		}, true
	case ast.PrimaryKeyConstraint:
		// The only kind this deliberately declines. A table-level PRIMARY KEY
		// is carried on [schemamodel.Table.PrimaryKey] and, when it names one
		// column, on that column's Primary flag -- see markPrimaryFields. A
		// second copy here would declare it twice.
		return schemamodel.Constraint{}, false
	default:
		return schemamodel.Constraint{}, false
	}
}

func cloneBoolPtr(value *bool) *bool {
	if value == nil {
		return nil
	}
	return new(*value)
}

// MergeFieldOverrides merges platform-specific field variants to reconstruct platform overrides.
//
// This function takes a base field definition and a map of platform-specific variants,
// then reconstructs the Overrides map by comparing differences between the base field
// and each platform variant.
//
// # Parameters
//
//   - baseField: The base field definition (typically from the default platform)
//   - platformFields: Map of platform names to their specific field variants
//
// # Override Detection
//
// The function compares each platform field with the base field and detects differences in:
//   - Type definitions
//   - Check constraints
//   - Comments
//   - Default values and expressions
//
// # Examples
//
// Reconstructing platform overrides:
//
//	baseField := schemamodel.Field{
//		Name: "data", Type: "JSONB", Comment: "JSON data"
//	}
//	platformFields := map[string]schemamodel.Field{
//		"mysql": {
//			Name: "data", Type: "JSON", Comment: "JSON data"
//		},
//		"mariadb": {
//			Name: "data", Type: "LONGTEXT", Check: "JSON_VALID(data)", Comment: "JSON data"
//		},
//	}
//	mergedField := MergeFieldOverrides(baseField, platformFields)
//	// Results in field with Overrides map containing platform-specific differences
//
// # Return Value
//
// Returns the base field with the Overrides map populated with platform-specific differences.
func MergeFieldOverrides(baseField schemamodel.Field, platformFields map[string]schemamodel.Field) schemamodel.Field {
	if len(platformFields) == 0 {
		return baseField
	}

	// Initialize overrides map
	if baseField.Overrides == nil {
		baseField.Overrides = make(map[string]map[string]string)
	}

	// Compare each platform field with the base field
	for platform, platformField := range platformFields {
		platformOverrides := make(map[string]string)

		// Check for type differences
		if platformField.Type != baseField.Type {
			platformOverrides["type"] = platformField.Type
		}

		// Check for check constraint differences
		if platformField.Check != baseField.Check {
			platformOverrides["check"] = platformField.Check
		}

		// Check for comment differences
		if platformField.Comment != baseField.Comment {
			platformOverrides["comment"] = platformField.Comment
		}

		// Check for column collation differences. A character set is the
		// MySQL owner's facet, which the base field carries bound to the MySQL
		// family, not a per-platform override.
		if platformField.Collate != baseField.Collate {
			platformOverrides["collate"] = platformField.Collate
		}

		// Check for default value differences
		if platformField.Default != baseField.Default || platformField.DefaultSet != baseField.DefaultSet {
			platformOverrides["default"] = platformField.Default
		}

		// Check for default expression differences
		if platformField.DefaultExpr != baseField.DefaultExpr {
			platformOverrides["default_expr"] = platformField.DefaultExpr
		}

		// Store platform overrides if any differences were found
		if len(platformOverrides) > 0 {
			baseField.Overrides[platform] = platformOverrides
		}
	}

	return baseField
}

// MergeTableOverrides merges platform-specific table variants to reconstruct platform overrides.
//
// This function takes a base table definition and a map of platform-specific variants,
// then reconstructs the Overrides map by comparing differences between the base table
// and each platform variant.
//
// # Parameters
//
//   - baseTable: The base table definition (typically from the default platform)
//   - platformTables: Map of platform names to their specific table variants
//
// # Override Detection
//
// The function compares each platform table with the base table and detects differences in:
//   - Engine specifications
//   - Comments
//   - Other table options (charset, collation, etc.)
//
// # Examples
//
// Reconstructing table platform overrides:
//
//	baseTable := schemamodel.Table{
//		Name: "products", Engine: "InnoDB", Comment: "Product catalog"
//	}
//	platformTables := map[string]schemamodel.Table{
//		"mariadb": {
//			Name: "products", Engine: "InnoDB", Comment: "MariaDB product catalog"
//		},
//	}
//	mergedTable := MergeTableOverrides(baseTable, platformTables)
//	// Results in table with Overrides map containing platform-specific differences
//
// # Return Value
//
// Returns the base table with the Overrides map populated with platform-specific differences.
func MergeTableOverrides(baseTable schemamodel.Table, platformTables map[string]schemamodel.Table) schemamodel.Table {
	if len(platformTables) == 0 {
		return baseTable
	}

	// Initialize overrides map
	if baseTable.Overrides == nil {
		baseTable.Overrides = make(map[string]map[string]string)
	}

	// Compare each platform table with the base table
	for platform, platformTable := range platformTables {
		platformOverrides := make(map[string]string)

		// Check for engine differences
		if platformTable.Engine != baseTable.Engine {
			platformOverrides["engine"] = platformTable.Engine
		}

		// Check for comment differences
		if platformTable.Comment != baseTable.Comment {
			platformOverrides["comment"] = platformTable.Comment
		}
		for _, owner := range factsOfRegistry().optionOwners {
			for _, option := range owner.options {
				key := option.Property
				if on := tableOption(platformTable, owner.dialect, key); on != tableOption(baseTable, owner.dialect, key) {
					platformOverrides[key] = strconv.FormatBool(on)
				}
			}
		}

		// Store platform overrides if any differences were found
		if len(platformOverrides) > 0 {
			baseTable.Overrides[platform] = platformOverrides
		}
	}

	return baseTable
}

// generateStructName converts a table name to a Go struct name using basic naming conventions.
//
// This function applies common naming transformations:
//   - Removes underscores and capitalizes following letters
//   - Capitalizes the first letter
//   - Handles plural to singular conversion for common cases
//
// # Examples
//
//	generateStructName("users") -> "User"
//	generateStructName("user_roles") -> "UserRole"
//	generateStructName("product_categories") -> "ProductCategory"
//	generateStructName("logs") -> "Log"
//
// # Return Value
//
// Returns a Pascal-case struct name suitable for Go code generation.
func generateStructName(tableName string) string {
	if tableName == "" {
		return ""
	}

	// Split by underscores and capitalize each part
	parts := strings.Split(tableName, "_")
	var result strings.Builder

	for _, part := range parts {
		if len(part) > 0 {
			// Capitalize first letter and add the rest
			result.WriteString(strings.ToUpper(part[:1]))
			if len(part) > 1 {
				result.WriteString(part[1:])
			}
		}
	}

	structName := result.String()

	// Basic plural to singular conversion for common cases
	switch {
	case strings.HasSuffix(structName, "ies"):
		structName = structName[:len(structName)-3] + "y"
	case strings.HasSuffix(structName, "ses"):
		structName = structName[:len(structName)-2]
	case strings.HasSuffix(structName, "s") && !strings.HasSuffix(structName, "ss"):
		structName = structName[:len(structName)-1]
	}

	return structName
}

// tableOptionProperties states the table options a parsed CREATE TABLE
// carries, such as SQLite's STRICT and WITHOUT ROWID, as the properties of
// the group of the dialect whose grammar writes them, where that dialect's
// owner reads them. An option that is off states nothing, and a group that
// states one already keeps its own. overrides is not changed.
func tableOptionProperties(overrides map[string]map[string]string, options map[string]string) map[string]map[string]string {
	result := overrides
	for _, owner := range factsOfRegistry().optionOwners {
		result = ownerOptionProperties(result, owner, options)
	}
	return result
}

// ownerOptionProperties is [tableOptionProperties] for one dialect's options.
func ownerOptionProperties(
	overrides map[string]map[string]string, owner optionOwner, options map[string]string,
) map[string]map[string]string {
	stated := make(map[string]string, len(owner.options))
	for _, option := range owner.options {
		if on, _ := strconv.ParseBool(options[option.Option]); on {
			stated[option.Property] = "true"
		}
	}
	if len(stated) == 0 {
		return overrides
	}
	result := make(map[string]map[string]string, len(overrides)+1)
	for target, group := range overrides {
		result[target] = maps.Clone(group)
	}
	if result[owner.dialect] == nil {
		result[owner.dialect] = make(map[string]string, len(stated))
	}
	for key, value := range stated {
		if _, own := result[owner.dialect][key]; !own {
			result[owner.dialect][key] = value
		}
	}
	return result
}

// tableOption reports whether a table's properties in the group of dialect
// turn the option key on.
func tableOption(table schemamodel.Table, dialect, key string) bool {
	on, _ := strconv.ParseBool(table.Overrides[dialect][key])
	return on
}
