package compare

import (
	"sort"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/internal/deporder"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/tableidentity"
	"ptah.run/internal/tablemembers"
	"ptah.run/internal/tableref"
	"ptah.run/internal/typechange"
)

// TablesAndColumns performs comprehensive table and column comparison between generated and database schemas.
//
// This function is the core table comparison engine that identifies structural differences
// between the target schema (from Go struct annotations) and the current database schema.
// It handles table additions, removals, and detailed column-level modifications.
//
// # Comparison Process
//
// The function performs comparison in three phases:
//  1. **Table Discovery**: Creates lookup maps for efficient table comparison
//  2. **Table Diff Analysis**: Identifies added and removed tables
//  3. **Column Comparison**: For existing tables, performs detailed column analysis
//
// # Algorithm Complexity
//
// - Time Complexity: O(n + m + k) where n=generated tables, m=database tables, k=total columns
// - Space Complexity: O(n + m) for lookup maps
// - Optimized for large schemas with efficient map-based lookups
//
// # Embedded Field Handling
//
// The function properly handles embedded fields by delegating to TableColumns(),
// which processes embedded fields through the transform package to ensure generated
// fields are correctly compared against database columns.
//
// # Example Scenarios
//
// **New table detection**:
//   - Generated schema has "users" table
//   - Database schema doesn't have "users" table
//   - Result: "users" added to diff.TablesAdded
//
// **Removed table detection**:
//   - Database has "archived_data" table
//   - Generated schema doesn't define "archived_data"
//   - Result: "archived_data" added to diff.TablesRemoved
//
// **Modified table detection**:
//   - Both schemas have "products" table
//   - Column structures differ (new columns, type changes, etc.)
//   - Result: TableDiff added to diff.TablesModified
//
// # Parameters
//
//   - generated: Target schema parsed from Go struct annotations
//   - database: Current database schema from executor introspection
//   - diff: SchemaDiff structure to populate with discovered differences
//
// # Side Effects
//
// Modifies the provided diff parameter by populating:
//   - diff.TablesAdded: Tables that need to be created
//   - diff.TablesRemoved: Tables that exist in database but not in target schema
//   - diff.TablesModified: Tables with structural differences
//
// # Output Consistency
//
// Results are sorted alphabetically for consistent output across multiple runs,
// ensuring deterministic migration generation and reliable testing.
func TablesAndColumns(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	TablesAndColumnsWithDialect(desired, current, diff, "")
}

// TablesAndColumnsWithDialect performs table and column comparison with
// dialect-aware normalization for surfaces whose catalogs rewrite expressions.
func TablesAndColumnsWithDialect(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	dialect string,
) {
	TablesAndColumnsWithSemantics(
		desired,
		database,
		diff,
		dialect,
		identifier.ForDialect(dialect),
		CoverageOf(desired, database),
	)
}

// TablesAndColumnsWithSemantics compares tables and columns using explicit
// identifier rules while retaining target spelling in the produced diff.
func TablesAndColumnsWithSemantics(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	dialect string,
	semantics identifier.Semantics,
	cov Coverage,
) {
	TablesAndColumnsWithTableContext(desired, database, diff, dialect, semantics, cov, TableContext{}, capability.Capabilities{})
}

// TableContext carries selected preparation and server-reported spellings.
// Its zero value preserves declared flags and uses no server normalization.
type TableContext struct {
	// Prepared holds selected captures under the identities used for pairing.
	Prepared map[objectidentity.Key]schemapreparation.Table

	// Generated is [config.CompareOptions.GeneratedExpressions].
	Generated map[string]config.GeneratedExpression
	// Columns is [config.CompareOptions.ColumnSpellings].
	Columns map[string]config.ColumnSpelling
	// DefaultIntSize is [catalog.ServerInfo.DefaultIntSize]: the width
	// CockroachDB gives a column declared INT or INTEGER, 0 where no connection
	// read it.
	DefaultIntSize int
	// ColumnRules are the target's column rules, nil where it registers none.
	ColumnRules schemacomparison.Columns
	// OwnerColumns holds contextful receipts accepted before common comparison.
	OwnerColumns ColumnFacts
	// GeneratedExpressions reads a generated column's expression on the
	// target, nil where it registers no rule for it.
	GeneratedExpressions schemacomparison.GeneratedExpressions

	// charsetAliases is [catalog.Database.CharsetAliases] of the database
	// compared, which [TablesAndColumnsWithTableContext] sets.
	charsetAliases map[string]string
	// charsetDefaults is [catalog.Database.CharsetDefaultCollations] of the
	// database compared, which [TablesAndColumnsWithTableContext] sets. Its
	// keys are the character sets a change of collation can name.
	charsetDefaults map[string]string
	// currentDatabase is [catalog.Database.CurrentDatabase] of the database
	// compared, which [TablesAndColumnsWithTableContext] sets: the database a
	// read of one MySQL or MariaDB database names its tables in, with no
	// schema of their own.
	currentDatabase string
	// heldDomains are the domains of the database compared, each with the
	// base type the catalog reads for it, which
	// [TablesAndColumnsWithTableContext] sets.
	heldDomains typechange.Domains
	// undecidedExpressions collects the generated columns whose expression
	// the comparison left out ([generatedExpressionUndecided]), which
	// [TablesAndColumnsWithTableContext] sets and hands to the diff. Nil
	// collects none.
	undecidedExpressions *[]difftypes.UndecidedExpression
}

// TablesAndColumnsWithTableContext is [TablesAndColumnsWithSemantics] told
// how the target itself spells each declared generated expression, column type
// and column default, and what the target can do: with
// [capability.SerialSequenceOptions] in caps, the start and the increment of a
// Serial column's sequence are compared too. Nil caps compares neither.
func TablesAndColumnsWithTableContext(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	dialect string,
	semantics identifier.Semantics,
	cov Coverage,
	spellings TableContext,
	caps capability.Capabilities,
) {
	// Create maps for quick lookup
	genTables := make(map[tableIdentity]schemamodel.Table)
	for _, table := range desired.Tables {
		genTables[tableMapIdentity(table.Schema, table.Name, dialect, semantics)] = table
	}

	dbTables := make(map[tableIdentity]catalog.Table)
	for _, table := range database.Tables {
		dbTables[tableMapIdentity(table.Schema, table.Name, dialect, semantics)] = table
	}
	uniqueness := readColumnUniqueness(desired, database, dialect, semantics)
	spellings.charsetAliases = database.CharsetAliases
	spellings.currentDatabase = database.CurrentDatabase
	spellings.charsetDefaults = database.CharsetDefaultCollations
	spellings.heldDomains = typechange.HeldDomains(schemaext.DefinedTypes(database.FeatureObjects), typechange.Session{
		DefaultSchema: semantics.DefaultSchema, SearchPath: semantics.SearchPath, Read: readSchemaNames(database.Schemas),
	})

	// Find added and removed tables.
	//
	// A creation carries what CREATE TABLE renders from rather than a name a
	// planner would have to resolve back into a declaration: this table's
	// columns, with embedded fields already folded in, and the enums those
	// columns name (stokaro/ptah#2315).
	// The type vocabulary a created column may name, carried once for the whole
	// diff rather than per table: a column may name a type nothing here changes
	// (stokaro/ptah#2315).
	diff.DeclaredUserTypes = difftypes.UserTypeVocabularyOf(desired)
	// Every declared table, for resolving the table a foreign key references --
	// usually one this diff does not touch.
	diff.DeclaredTables = desired.Tables
	// Every declared schema, for the comment, character set and collation a
	// plan's CREATE SCHEMA carries: the plan reaches the schema through an
	// object's qualifier, which is a name and nothing else.
	diff.DeclaredSchemas = desired.Schemas
	// The schemas the read found, so a plan does not create one of them again.
	for _, schema := range database.Schemas {
		diff.HeldSchemas = append(diff.HeldSchemas, schema.Name)
	}
	// Every declared view and materialized view, for resolving what a DROP
	// cascades to -- usually a view this diff does not touch.
	diff.DeclaredViewLikes = difftypes.ViewLikeVocabularyOf(desired)
	// Every declared foreign key, for the ones a column type change has to drop
	// and put back -- keys this diff does not touch, under a column it does.
	diff.DeclaredForeignKeys = difftypes.ForeignKeyDeclarationsOf(desired)
	// The declaration's dependency graph orders removals alongside tables that
	// remain. Captured observations retain their own prior constraints.
	diff.DeclaredTableDependencies = deporder.GeneratedTableDependencies(desired)
	members := tablemembers.New(desired, semantics)
	var self map[string][]schemamodel.SelfReferencingFK
	// The ordering inputs for creating functions: a body may call another
	// function, and the additions are sorted by name rather than by either.
	diff.DeclaredFunctions = difftypes.FunctionOrderingOf(desired)
	// The indexes, grants and triggers a planner puts back on a view or a
	// materialized view it drops and creates again -- usually ones this diff
	// does not touch.
	diff.DeclaredIndexes = difftypes.IndexDeclarationsOf(desired)
	diff.DeclaredTriggers = desired.Triggers
	// A created table's unnamed primary key passes over the names the feature
	// objects the plan keeps hold in its schema; see
	// [schemaprep.NameCreatedPrimaryKey].
	held := schemaprep.HeldIn(database, desired.FeatureCoverage, dialect)
	for identity, table := range genTables {
		if _, exists := dbTables[identity]; !exists {
			table, _ = schemaprep.NameCreatedPrimaryKey(desired, table, dialect, held)
			if self == nil {
				self = deporder.GeneratedSelfReferencingForeignKeys(desired)
			}
			key := table.QualifiedName()
			creation := difftypes.TableCreationFrom(tableDiffName(table.Schema, table.Name, dialect), members.Declare(table),
				diff.DeclaredTableDependencies[key], self[key])
			diff.TablesAdded = append(diff.TablesAdded, creation)
		}
	}

	builder := objectidentity.NewBuilder(semantics)
	for identity, table := range dbTables {
		if _, exists := genTables[identity]; !exists {
			// A table a facet defines, such as a SQLite virtual table, is a
			// kind of object the desired source may have no syntax for: Go
			// annotations, HCL and YAML cannot declare a virtual table, so
			// their silence about a live FTS5 index is not a request to drop
			// it -- and the drop takes the index and everything in it. Only a
			// source whose coverage describes the defining kind asks for the
			// removal by leaving the table out (stokaro/ptah#1028).
			if kind, defined := schemaext.DefiningKind(table.Facets); defined &&
				!schemaext.PlansDefinedTableRemoval(desired.FeatureCoverage, kind, builder.TablePartsVerbatim(table.Schema, table.Name)) {
				continue
			}
			removal := difftypes.TableRemoval{
				Name: removedTableName(table.Schema, table.Name, dialect), Current: difftypes.TableObservationFor(database, table, dialect, semantics),
			}
			diff.TablesRemoved = append(diff.TablesRemoved, removal)
		}
	}

	// Find modified tables (compare columns)
	spellings.undecidedExpressions = &diff.UndecidedExpressions
	for identity, genTable := range genTables {
		if dbTable, exists := dbTables[identity]; exists {
			// A pair whether or not it differs, and whether or not its owner
			// rather than this comparison answers for its columns: both sides
			// hold the table.
			diff.Matched.Tables++
			declaration := members.Declare(genTable)
			// A table a facet defines on either side has no column list of its
			// own. A SQLite virtual table's columns are the module's answer,
			// and when the module is not registered in this build the catalog
			// reports none at all. Comparing them against the other side's
			// columns plans `ALTER TABLE ... ADD COLUMN` against an object
			// ALTER TABLE cannot touch.
			//
			// The owner's facet comparison answers for such a table instead:
			// a changed declaration, or a defined table on one side and an
			// ordinary one on the other, is its change, which no planner
			// accepts. [ptah.run/internal/sqlitevirtual.ValidateComparison]
			// refuses the same by name, earlier, at the seams that can return
			// an error. See stokaro/ptah#1028.
			var tableDiff difftypes.TableDiff
			if tableDefinesColumns(genTable.Facets, dbTable.Facets) {
				tableDiff = difftypes.TableDiff{TableName: genTable.QualifiedName(), Desired: declaration}
			} else {
				var matchedColumns int
				tableDiff, matchedColumns = tableColumnsWithSemantics(
					declaration,
					genTable,
					dbTable,
					desired,
					dialect,
					semantics,
					uniqueness,
					spellings,
					caps,
				)
				diff.Matched.Columns += matchedColumns
			}
			// A comment is compared here rather than inside
			// tableColumnsWithSemantics, and reaches TablesModified: it belongs
			// to the table rather than to any column, and a table whose only
			// difference is its comment has to arrive here or the schema
			// reports synced while the declaration and the database say
			// different things about what the table is for -- on every run,
			// with nothing able to fix it (stokaro/ptah#2168). A target that
			// stores no table comment has nothing to compare.
			tableDiff.CommentChange = storedCommentChange(dialect, genTable.Comment, dbTable.Comment)
			compareProjections(&tableDiff, diff, genTable, dbTable, builder)
			compareAssumptions(&tableDiff, diff, genTable, desired.Constraints, dbTable, builder, dialect)
			tableDiff.CollationChange = tableCollationChange(dialect, spellings.Prepared[identity].DefaultCollation, dbTable.Collate,
				spellings.charsetAliases, spellings.charsetDefaults)
			if tableDiff.HasChanges() {
				diff.TablesModified = append(diff.TablesModified, tableDiff)
			}
		}
	}

	sortUndecidedExpressions(diff.UndecidedExpressions)

	// A table in a schema one side never read is not a table that side says is
	// gone. Widening the schema reader without this made applying a database's
	// own description back to it plan CREATE SCHEMA and CREATE TABLE for a
	// schema and a table that exist (stokaro/ptah#1264, stokaro/ptah#1276).
	//
	// `CREATE TABLE` is rendered without a guard on every dialect Ptah supports,
	// so a table in an unread schema cannot be planned safely; it is withheld
	// and named rather than dropped in silence.
	keptTables, withheldTables := keepPlannedAdditions(cov,
		coverage.Schema, diff.TablesAdded, tableCreationSchemaOnly, tableCreationName, unguardedCreations(),
	)
	diff.TablesAdded = keptTables
	cov.recordUndecidedAdditions(withheldTables)
	diff.TablesRemoved = keepPlannedRemovals(cov, coverage.Schema, diff.TablesRemoved, tableRemovalSchemaOnly)

	// Sort for consistent output
	sort.Slice(diff.TablesAdded, func(i, j int) bool {
		return diff.TablesAdded[i].Name < diff.TablesAdded[j].Name
	})
	sort.Slice(diff.TablesRemoved, func(i, j int) bool {
		return diff.TablesRemoved[i].Name < diff.TablesRemoved[j].Name
	})
	sort.Slice(diff.TablesModified, func(i, j int) bool {
		return diff.TablesModified[i].TableName < diff.TablesModified[j].TableName
	})
}

// tableMapIdentity keys a table by the bytes of its names. This path decides
// whether a table is added, removed, or paired for comparison. Trimmed here, a
// live " t" would pair with a declared or live t, and the plan would alter or
// drop the wrong table. SQLite also keeps a name of white space alone.
func tableMapIdentity(schema, name, dialect string, semantics identifier.Semantics) tableIdentity {
	return tableidentity.Subject(schema, name, dialect, semantics).Key()
}

// tableDiffName preserves the exact catalog identifier on SQLite. Quoted
// leading and trailing whitespace is part of a SQLite table name; normalizing
// it here can redirect an authorized DROP from a virtual table to a distinct
// ordinary near-twin. Other dialects retain the established canonical spelling.
func tableDiffName(schema, name, dialect string) string {
	if comparisonOf(dialect).VerbatimTableNames {
		return tableref.CanonicalExact(schema, name)
	}
	return catalog.QualifyTableName(schema, name)
}

// removedTableName is [tableDiffName] for a table the read holds, whose name
// is the catalog's. On a target that folds unquoted names, a name no unquoted
// spelling reaches arrives quoted (sqlident.CatalogName), and it keeps its
// quotes here rather than being quoted a second time as a name that contains
// quote characters; the schema is spelled the same way, since it is the
// catalog's too. A DROP then names the table the read found: on Oracle
// `PTAH."orders"`, where `PTAH.orders` names ORDERS (stokaro/ptah#6243).
func removedTableName(schema, name, dialect string) string {
	if comparisonOf(dialect).VerbatimTableNames {
		return tableref.CanonicalExact(schema, name)
	}
	// Both names are the catalog's, so they keep their bytes: trimmed, the DROP
	// of a table in `a ` names the table of the same name in `a`, and the DROP
	// of ` t` names the table t.
	if strings.TrimSpace(schema) == "" {
		schema = ""
	}
	schema = sqlident.CatalogName(dialect, schema)
	// Only a target with an unquoted fold spells a name with its quotes. On
	// every other target the quotes are part of the stored name, so it is
	// quoted like any other name that holds a quote (stokaro/ptah#7752).
	if identifier.ForDialect(dialect).UnquotedFold == "" || !spelledQuoted(schema) && !spelledQuoted(name) {
		return catalog.QualifyTableName(schema, name)
	}
	part := func(value string) string {
		if spelledQuoted(value) {
			return value
		}
		return tableref.Canonical("", value)
	}
	if schema == "" {
		return part(name)
	}
	return part(schema) + "." + part(name)
}

// spelledQualifiedName is [catalog.QualifyTableName], except on a dialect
// that states an unquoted fold, where a name the read was given with its
// quotes (catalogspelling.Spell) keeps them rather than being quoted again:
// the view stored as v1 is `APP."v1"`, not `APP."""v1"""`.
func spelledQualifiedName(schema, name, dialect string) string {
	if schema == "" || !spelledQuoted(name) || identifier.ForDialect(dialect).UnquotedFold == "" {
		return catalog.QualifyTableName(schema, name)
	}
	return tableref.Canonical("", schema) + "." + name
}

// spelledQuoted reports whether value is a whole double-quoted name.
func spelledQuoted(value string) bool {
	return len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"'
}

// tableCreationSchemaOnly and tableCreationName are the coverage filter's two
// accessors for a creation, reading the name the diff carries rather than one
// derived from the declaration: the comparison qualifies a name per dialect,
// and a filter asking a different question than the plan does would withhold
// the wrong tables.
func tableCreationSchemaOnly(creation difftypes.TableCreation) (string, []string) {
	return tableSchemaOnly(creation.Name)
}

func tableCreationName(creation difftypes.TableCreation) string { return creation.Name }

func tableRemovalSchemaOnly(removal difftypes.TableRemoval) (string, []string) {
	return tableSchemaOnly(removal.Name)
}

// readSchemaNames are the names of the schemas a database read covers.
func readSchemaNames(schemas []catalog.Schema) []string {
	names := make([]string, 0, len(schemas))
	for _, schema := range schemas {
		names = append(names, schema.Name)
	}
	return names
}
