package compare

import (
	"cmp"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/autoincrement"
	"ptah.run/internal/catalogfield"
	"ptah.run/internal/chtype"
	"ptah.run/internal/cockroachtype"
	"ptah.run/internal/columnsemantics"
	"ptah.run/internal/columnsequence"
	"ptah.run/internal/constraintowner"
	"ptah.run/internal/defaultlit"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/exprkey"
	"ptah.run/internal/lexer"
	"ptah.run/internal/normalize"
	"ptah.run/internal/oracletype"
	"ptah.run/internal/pgcollation"
	"ptah.run/internal/pgidentity"
	"ptah.run/internal/pgname"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/precedence"
	"ptah.run/internal/roundingrules"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sequenceref"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlitekey"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/sqlservertype"
	"ptah.run/internal/storedtype"
	"ptah.run/internal/typechange"
	"ptah.run/migration/internal/generatedschema"
)

// TableColumns performs detailed column-level comparison within a specific table.
//
// This function is responsible for the complex task of comparing column structures
// between a generated table definition and an existing database table. It handles
// embedded field processing, column mapping, and detailed property comparison.
//
// # Embedded Field Processing
//
// The function's most complex aspect is handling embedded fields:
//  1. **Field Expansion**: Uses transform.ProcessEmbeddedFields() to expand embedded structs
//  2. **Field Combination**: Merges original fields with embedded-generated fields
//  3. **Struct Filtering**: Only processes fields belonging to the target struct
//
// This ensures that embedded fields (like timestamps, audit info) are properly
// compared against their corresponding database columns.
//
// # Comparison Algorithm
//
// The function performs comparison in three phases:
//  1. **Column Discovery**: Creates lookup maps for efficient column comparison
//  2. **Addition/Removal Detection**: Identifies new and removed columns
//  3. **Modification Analysis**: Compares properties of existing columns
//
// # Example Scenarios
//
// **Embedded field handling**:
//
//	```go
//	type User struct {
//	    ID   int    `db:"id"`
//	    Name string `db:"name"`
//	    Timestamps // Embedded struct with CreatedAt, UpdatedAt
//	}
//	```
//	The function expands Timestamps fields and compares them against database columns.
//
// **Column addition detection**:
//   - Generated schema has "email" column
//   - Database table doesn't have "email" column
//   - Result: "email" added to TableDiff.ColumnsAdded
//
// **Column modification detection**:
//   - Both have "name" column
//   - Generated: VARCHAR(255), Database: VARCHAR(100)
//   - Result: ColumnDiff added to TableDiff.ColumnsModified
//
// # Parameters
//
//   - genTable: Generated table definition from Go struct annotations
//   - dbTable: Current database table structure from introspection
//   - generated: Complete parse result containing all fields and embedded field definitions
//
// # Return Value
//
// Returns a TableDiff containing:
//   - ColumnsAdded: New columns that need to be added
//   - ColumnsRemoved: Existing columns that should be removed
//   - ColumnsModified: Columns with property differences
//
// # Performance Considerations
//
// - Time Complexity: O(n + m + k) where n=generated columns, m=database columns, k=embedded fields
// - Space Complexity: O(n + m) for lookup maps
// - Embedded field processing adds overhead but is necessary for accurate comparison
//
// # Output Consistency
//
// Column lists are sorted alphabetically for deterministic output and reliable testing.
func TableColumns(genTable schemamodel.Table, dbTable catalog.Table, desired *schemamodel.Database) difftypes.TableDiff {
	return TableColumnsWithDialect(genTable, dbTable, desired, "")
}

// TableColumnsWithDialect compares one table's columns with dialect-aware
// normalization for catalog-rewritten generated expressions.
func TableColumnsWithDialect(
	genTable schemamodel.Table,
	dbTable catalog.Table,
	desired *schemamodel.Database,
	dialect string,
) difftypes.TableDiff {
	return TableColumnsWithSemantics(
		genTable,
		dbTable,
		desired,
		dialect,
		identifier.ForDialect(dialect),
	)
}

// TableColumnsWithSemantics compares one table's columns using explicit
// catalog identifier rules.
func TableColumnsWithSemantics(
	genTable schemamodel.Table,
	dbTable catalog.Table,
	desired *schemamodel.Database,
	dialect string,
	semantics identifier.Semantics,
) difftypes.TableDiff {
	tableDiff, _ := tableColumnsWithSemantics(
		genTable,
		dbTable,
		desired,
		dialect,
		semantics,
		columnUniqueness{},
		TableContext{},
		capability.Capabilities{},
	)
	return tableDiff
}

// tableColumnsWithSemantics compares one table's columns and returns the
// table's changes with the number of columns it paired: the columns both sides
// hold, whether or not they differ.
func tableColumnsWithSemantics(
	genTable schemamodel.Table,
	dbTable catalog.Table,
	desired *schemamodel.Database,
	dialect string,
	semantics identifier.Semantics,
	uniqueness columnUniqueness,
	spellings TableContext,
	caps capability.Capabilities,
) (difftypes.TableDiff, int) {
	tableDiff := difftypes.TableDiff{
		TableName: genTable.QualifiedName(),
		// Everything the declaration says about this table, for the rebuild a
		// dialect reaches for when ALTER TABLE cannot express the change.
		Desired: schemacapture.DeclareTable(desired, genTable, semantics),
	}

	// Create maps for quick lookup
	genFields := generatedschema.FieldsForTable(desired, genTable)
	prepared := spellings.Prepared[tableMapIdentity(genTable.Schema, genTable.Name, dialect, semantics)]
	preparedKeys := make(map[string]bool, len(prepared.Desired.Fields))
	for _, field := range prepared.Desired.Fields {
		preparedKeys[semantics.ColumnIdentityKey(field.Name)] = field.Primary
	}
	genColumns, dbColumns := tableColumnMaps(desired, genTable, dbTable, semantics)
	keyColumns := sqlitekey.KeyColumns(genTable, genFields)

	types := desiredTypesOf(desired, semantics)
	baseTypes := columnBaseTypes{held: spellings.heldDomains}
	if desired != nil {
		baseTypes.declared = typechange.DomainsOf(schemaext.DefinedTypes(desired.FeatureObjects)).Merge(spellings.heldDomains)
	}

	// Find added and removed columns. The added ones keep the order the
	// declaration gives them: it is the order a table created from it holds
	// its columns in, and the order the community binary adds them in, so a
	// table that gains its columns holds them as one created from scratch does.
	// No two declared fields share an identity here: the comparison refuses
	// such a declaration before it reaches the columns.
	for _, field := range genFields {
		identity := semantics.ColumnIdentityKey(field.Name)
		if _, exists := dbColumns[identity]; !exists {
			tableDiff.ColumnsAdded = append(tableDiff.ColumnsAdded, genColumns[identity].Clone())
		}
	}

	// The removed ones keep the order the table holds them in: the rollback
	// adds them back in this order, and a table rolled back then holds its
	// columns where it held them. Name breaks a tie, for a read that reports
	// no position.
	for _, column := range heldColumnOrder(dbTable.Columns) {
		if _, exists := genColumns[semantics.ColumnIdentityKey(column.Name)]; !exists {
			tableDiff.ColumnsRemoved = append(tableDiff.ColumnsRemoved, removedColumn(column, spellings.ColumnRules, spellings.OwnerColumns.Defaults[columnsemantics.Column{Schema: dbTable.Schema, Table: dbTable.Name, Name: column.Name}]))
		}
	}

	// Find modified columns
	matched := 0
	for identity, genCol := range genColumns {
		if dbCol, exists := dbColumns[identity]; exists {
			matched++
			// declaredNullable is the nullability the declaration writes on a
			// column of a table-level key, before the key's NOT NULL is laid over
			// it; false for any other column.
			declaredNullable := false
			switch {
			case prepared.ColumnPrimaryKeysPrepared:
				genCol.Primary = preparedKeys[identity]
			case columnInTablePrimaryKey(genTable, genCol.Name) || columnInDeclaredPrimaryKey(desired, genTable, genCol.Name):
				declaredNullable = genCol.Nullable
				genCol = normalizeTablePrimaryKeyColumn(genCol, dbCol, dialect)
			}
			if sqliteKeyColumnImpliesNotNull(dialect, genTable, keyColumns, genCol) {
				genCol.Nullable = false
			}
			if nullable, found := prepared.ColumnNullability[genCol.Name]; found {
				genCol.Nullable = nullable
			}
			if dbCol.IsPrimaryKey && sqliteRowidAlias(dialect, genTable, keyColumns, genCol) {
				genCol.Nullable = dbCol.IsNullable == "YES"
			}
			columnKey := newColumnIdentityForTable(genTable.Schema, genTable.Name, identity, semantics)
			genCol, dbCol = uniqueness.compared(columnKey, genCol, dbCol)
			colDiff := columnsWithDesiredTypes(genCol, dbCol, dialect, types, columnContext{
				schema:               genTable.Schema,
				table:                genTable.Name,
				heldSchema:           cmp.Or(dbTable.Schema, spellings.currentDatabase, semantics.DefaultSchema),
				generatedExpressions: spellings.Generated,
				columnSpellings:      spellings.Columns,
				defaultIntSize:       spellings.DefaultIntSize,
				serialSequences:      caps.Has(capability.SerialSequenceOptions),
				rules:                spellings.ColumnRules,
				receipts:             spellings.OwnerColumns.Compared[objectidentity.NewBuilder(semantics).ColumnParts(genTable.Schema, genTable.Name, genCol.Name).Key()],
				generated:            spellings.GeneratedExpressions,
				inheritedCollation:   prepared.InheritedCollations[genCol.Name],
				storedType:           prepared.StoredTypes[genCol.Name],
				charsetAliases:       spellings.charsetAliases,
				charsetDefaults:      spellings.charsetDefaults,
				semantics:            semantics,
				baseTypes:            baseTypes,
			})
			spellings.recordUndecidedExpression(genTable, genCol, dbCol, dialect)
			colDiff.DesiredNotNullFromKey = declaredNullable && !genCol.Nullable
			// A comment-only difference has no entry in Changes, and it is
			// still a difference: without the second condition a column whose
			// comment was rewritten in the declaration never reached the
			// planner (stokaro/ptah#2168).
			if len(colDiff.Changes) > 0 || colDiff.CommentChange != nil ||
				colDiff.NotNullConstraintNameChange != nil {
				tableDiff.ColumnsModified = append(tableDiff.ColumnsModified, colDiff)
			}
		}
	}

	// Sort for consistent output
	sort.Slice(tableDiff.ColumnsModified, func(i, j int) bool {
		return tableDiff.ColumnsModified[i].ColumnName < tableDiff.ColumnsModified[j].ColumnName
	})
	tableDiff.ColumnKeyNames = gainedKeyNames(tableDiff, genTable, desired, dialect)

	return tableDiff, matched
}

// commentChange reports a comment transition, or nil when there is none.
//
// It takes both sides because absence is a state a planner has to act on: a
// comment the database holds and the declaration does not is a removal, and the
// desired side alone cannot say so. This is the shape [rowDeletionPolicyChange] uses, for
// the same reason.
// notNullConstraintNameChange applies the repository's omitted-attribute rule
// to the NOT NULL constraint name: an explicit desired name is compared, an
// omitted one leaves the actual name unmanaged.
//
// The empty-desired guard is load-bearing rather than defensive. PostgreSQL 18
// names EVERY NOT NULL and offers no catalog flag separating an author-supplied
// name from a generated one, so on that target the current side is populated
// for every non-nullable column in the database. Comparing an omitted
// declaration against it would report a rename on every column of every table
// nobody touched, and no apply could settle it: the next read would return the
// new generated name and report the difference again.
//
// It has the cost the rule always has, stated in stokaro/ptah#2260 for the
// other optional attributes: removing a previously managed name by deleting it
// from the declaration is not supported. Deleting it makes the name unmanaged;
// it does not request a rename back to a generated one (stokaro/ptah#2161).
//
// generated is the name the server gives this column's NOT NULL when nothing
// names it, or "" on a target that gives none. A desired side naming exactly
// that, beside a current side with no name, is the same constraint: the current
// side is a document that left the name to the server, and the server would
// give it the desired name. This is the rule above seen from the other side. A
// diff from a schema file to a PostgreSQL 18 database reads the database as the
// desired side, which names every NOT NULL, and the file as the current side,
// which names none. Without the second guard that diff warns, measured on
// PostgreSQL 18, that column t1.id declares the NOT NULL name "t1_id_not_null"
// for a column nobody named, while the reverse diff reports nothing.
//
// A live PostgreSQL 18 read never has an empty name here, so the guard reaches
// one other case: a document against a release that keeps no name, where a
// declared name equal to the generated one asks for nothing a release that
// keeps names would not give the constraint anyway. A name the server numbered
// because another constraint held the plain one differs from generated, and is
// still compared.
func notNullConstraintNameChange(desired, current, generated string) *difftypes.NotNullConstraintNameChange {
	if desired == "" || desired == current {
		return nil
	}
	if current == "" && desired == generated {
		return nil
	}
	return &difftypes.NotNullConstraintNameChange{Current: current, Desired: desired}
}

// generatedNotNullName answers the name the server of dialect gives a NOT NULL
// on column of table that nothing names, and "" for a dialect whose descriptor
// states no such naming. PostgreSQL 18 names it as it names an unnamed CHECK
// or UNIQUE, `<table>_<column>_not_null` fitted into 63 bytes, which is the
// descriptor's ConstraintNaming.
func generatedNotNullName(dialect, table, column string) string {
	if constraintNamingOf(dialect) != descriptor.ConstraintNamingTableColumnsSuffix {
		return ""
	}
	return pgname.NotNull(table, column)
}

func commentChange(desired, current string) *difftypes.CommentChange {
	if desired == current {
		return nil
	}
	return &difftypes.CommentChange{Current: current, Desired: desired}
}

// storedCommentChange is [commentChange] for a table's or a column's comment,
// and nil on a target that stores neither, which its comparison facts declare
// as NoTableComments: there the catalog reports no comment whatever was
// declared, and the difference would be one on every run that no plan can
// close.
func storedCommentChange(dialect, desired, current string) *difftypes.CommentChange {
	if comparisonOf(dialect).NoTableComments {
		return nil
	}
	return commentChange(desired, current)
}

// Columns performs detailed property-level comparison between a generated column and database column.
//
// This function is the most granular level of schema comparison, analyzing individual
// column properties to detect differences that require migration. It handles complex
// cross-database type normalization and property comparison logic.
//
// # Property Comparison Categories
//
// The function compares five main categories of column properties:
//  1. **Data Types**: Handles cross-database type normalization and comparison
//  2. **Nullability**: Considers primary key implications and explicit nullable settings
//  3. **Primary Key**: Compares primary key constraint status
//  4. **Uniqueness**: Compares unique constraint status
//  5. **Default Values**: Handles auto-increment special cases and type-specific normalization
//
// # Complex Logic Areas
//
// **Type Normalization**:
//   - Uses Type() to handle cross-database type variations
//   - Considers both DataType and UDTName from database introspection
//   - Handles PostgreSQL user-defined types vs standard types
//
// **Nullability Logic**:
//   - Primary key columns are always NOT NULL regardless of field definition
//   - Explicit nullable settings override default behavior
//   - Database "YES"/"NO" strings converted to boolean for comparison
//
// **Auto-increment Handling**:
//   - SERIAL columns have special default value handling
//   - Database shows sequence defaults, but entities expect empty defaults
//   - Prevents false positives for auto-increment columns
//
// # Example Comparisons
//
// **Type difference detection**:
//
//	```
//	Generated: VARCHAR(255)
//	Database:  VARCHAR(100)
//	Result:    Changes["type"] = "varchar -> varchar" (normalized)
//	```
//
// **Nullability change**:
//
//	```
//	Generated: nullable=false
//	Database:  nullable=true
//	Result:    Changes["nullable"] = "true -> false"
//	```
//
// **Primary key promotion**:
//
//	```
//	Generated: primary=true
//	Database:  primary=false
//	Result:    Changes["primary_key"] = "false -> true"
//	```
//
// **Default value normalization**:
//
//	```
//	Generated: default=""
//	Database:  default_expr="NULL"
//	Result:    No change (both normalize to empty string)
//	```
//
// # Parameters
//
//   - genCol: Generated column definition from Go struct field
//   - dbCol: Current database column from introspection
//
// # Return Value
//
// Returns a ColumnDiff with:
//   - ColumnName: Name of the column being compared
//   - Changes: Map of property changes in "old -> new" format
//
// # Cross-Database Considerations
//
// The function handles database-specific variations:
//   - **PostgreSQL**: UDT names, SERIAL types, native boolean types
//   - **MySQL/MariaDB**: TINYINT boolean representation, AUTO_INCREMENT
//   - **Type mapping**: Intelligent normalization for accurate comparison
func Columns(genCol schemamodel.Field, dbCol catalog.Column) difftypes.ColumnDiff {
	return ColumnsWithDialect(genCol, dbCol, "")
}

// ColumnsWithDialect compares two columns using dialect-specific expression
// normalization where catalog readback rewrites equivalent SQL.
//
// It knows nothing about which type names the desired schema declares as
// domains, so it decides a domain from the DATABASE column alone. Every
// comparison that has a desired schema to consult goes through
// tableColumnsWithSemantics, which passes that set down.
func ColumnsWithDialect(genCol schemamodel.Field, dbCol catalog.Column, dialect string) difftypes.ColumnDiff {
	return ColumnsWithRules(genCol, dbCol, dialect, schemacomparison.Rules{})
}

// ColumnsWithRules is [ColumnsWithDialect] with the target's comparison rules,
// whose column members are nil where it registers none.
func ColumnsWithRules(genCol schemamodel.Field, dbCol catalog.Column, dialect string, rules schemacomparison.Rules) difftypes.ColumnDiff {
	return columnsWithDesiredTypes(genCol, dbCol, dialect, desiredTypes{}, columnContext{rules: rules.Columns, generated: rules.GeneratedExpressions})
}

// columnContext carries what a column comparison needs about the table it sits
// in and about the server that answered for the schema.
//
// It is a struct rather than three more parameters because the two facts arrive
// together and are read together: the generated-expression map is keyed by the
// column's qualified name, so a comparison that knows the map and not the table
// can look nothing up.
type columnContext struct {
	// baseTypes read a domain a column holds or is declared with as its base
	// type, for the conversion's rounding.
	baseTypes columnBaseTypes
	// schema and table qualify the column for
	// [config.CompareOptions.GeneratedExpressions].
	schema string
	table  string
	// heldSchema is the schema the catalog holds the table in, which an
	// unqualified sequence reference in a default resolves to. A read of one
	// Oracle account names the account's tables without it, so there it is
	// the connection's schema: Oracle stores the reference qualified with the
	// account, and without it a declared seq.NEXTVAL differs from the stored
	// "APP"."SEQ"."NEXTVAL" on every apply. A read of one MySQL or MariaDB
	// database names its tables without a schema too, and there it is that
	// database.
	heldSchema string
	// semantics compares the schema and sequence names a sequence reference
	// in a default spells, as the server compares them. The zero value
	// compares them as they are stored.
	semantics identifier.Semantics
	// generatedExpressions is that map, nil when nobody asked a server.
	generatedExpressions map[string]config.GeneratedExpression
	// columnSpellings is [config.CompareOptions.ColumnSpellings], nil when
	// nobody asked a server.
	columnSpellings map[string]config.ColumnSpelling
	// defaultIntSize is [TableContext.DefaultIntSize].
	defaultIntSize int
	// serialSequences compares the start and the increment of a Serial
	// column's sequence, on a target with [capability.SerialSequenceOptions].
	serialSequences bool
	// rules are the target's column rules, nil where it registers none.
	rules    schemacomparison.Columns
	receipts map[schemacomparison.ColumnAspect]schemacomparison.ColumnAspectReceipt
	// generated reads a generated column's expression on the target, nil
	// where it registers no rule for it.
	generated schemacomparison.GeneratedExpressions
	// inheritedCollation is the collation the target's preparation resolved
	// for a column that declares none
	// ([schemapreparation.Table.InheritedCollations]), empty where it
	// resolved none.
	inheritedCollation string
	// storedType is the type the target stores the column as, where a read
	// reports another type than the declared one
	// ([schemapreparation.Table.StoredTypes]), and empty elsewhere.
	storedType string
	// charsetAliases is [catalog.Database.CharsetAliases], nil where the read
	// reports none.
	charsetAliases map[string]string
	// charsetDefaults is [catalog.Database.CharsetDefaultCollations], nil
	// where the read reports none.
	charsetDefaults map[string]string
}

// columnSpelling returns the server's spelling of the column's type and
// default, or false when no server answered for it.
func (ctx columnContext) columnSpelling(dialect, column string) (config.ColumnSpelling, bool) {
	spelling, ok := ctx.columnSpellings[exprkey.Column(dialect, ctx.schema, ctx.table, column)]
	return spelling, ok && spelling.Resolved
}

func columnsWithDesiredTypes(
	genCol schemamodel.Field,
	dbCol catalog.Column,
	dialect string,
	types desiredTypes,
	ctx columnContext,
) difftypes.ColumnDiff {
	colDiff := difftypes.ColumnDiff{
		ColumnName:    genCol.Name,
		Desired:       genCol.Clone(),
		Changes:       make(map[string]string),
		CommentChange: storedCommentChange(dialect, genCol.Comment, dbCol.Comment),
		// Carried for a plan that drops the key the column's NOT NULL rests on.
		CurrentNotNullFromKey: dbCol.NotNullFromKey,
		NotNullConstraintNameChange: notNullConstraintNameChange(
			genCol.NotNullConstraintName, dbCol.NotNullConstraintName,
			generatedNotNullName(dialect, ctx.table, genCol.Name)),
	}

	heldUpdate, wantedUpdate := updateExpression(dbCol.Facets, dialect), updateExpression(genCol.Facets, dialect)
	if heldUpdate != wantedUpdate {
		colDiff.Changes["on_update"] = heldUpdate + " -> " + wantedUpdate
	}

	dbRawType := dbCol.RawType()

	// The default comparison below asks what CATEGORY each side's type is, so it
	// keeps using the normalizer even where the type comparison above does not:
	// a default is normalized as a boolean or a number.
	//
	// For a domain column both sides receive the DOMAIN NAME, not the domain's
	// base type, because Column.RawType answers with the domain and the desired
	// side spells the column as the domain too. So `d_bool` reaches the
	// normalizer, which folds by substring and lands on "boolean" by luck, while
	// `positive` folds to nothing and the boolean/decimal/temporal branches of
	// normalize.DefaultValue are skipped for that column.
	//
	// Passing the base type on the database side alone would be worse, not
	// better: the desired side is a schemamodel.Field carrying only a type name and
	// has no base type to reach for, so the two sides would land in different
	// categories and a database would stop being in sync with itself -- the
	// asymmetry stokaro/ptah#1242 is about. Both sides receiving the same
	// category, right or wrong, is what keeps a self-diff quiet, and no live
	// churn from the folding has been measured. Fixing it properly means giving
	// the desired side a base type to answer with.
	// dbType is deliberately discarded: both defaults below are normalized
	// under the DESIRED type, for the reason stated there.
	genType, _ := normalizeColumnTypesForDialect(genCol, dbRawType, dialect)

	// A type the server spells the way the catalog does is the same type,
	// whatever the declaration wrote: varchar(10)[] is stored and read back as
	// character varying(10)[]. A spelling that differs is not decided here; the
	// comparison below still folds what it knows how to fold.
	spelling, spelled := ctx.columnSpelling(dialect, genCol.Name)
	sameType := spelled && spelledAsHeld(spelling, genCol, dbCol, dbRawType, dialect)
	declared := genCol
	declared.Type = resolvedDeclaredType(genCol.Type, dialect, ctx.defaultIntSize)
	// An owner that answers the collation leaves it out of the type, so a
	// changed collation is a change of its own and never reads as a type
	// change.
	if receipt, owned := ctx.receipts[schemacomparison.ColumnCollation]; owned {
		applyColumnDifference(colDiff.Changes, "collation", receipt.Difference)
	} else if change := columnCollationChange(genCol, dbCol, dialect, ctx.inheritedCollation, ctx.charsetAliases); change != "" {
		colDiff.Changes["collation"] = change
		colDiff.CharsetChange = columnCharsetChange(genCol, dbCol, dialect, ctx.inheritedCollation, ctx.charsetAliases, ctx.charsetDefaults)
	}
	if receipt, owned := ctx.receipts[schemacomparison.ColumnType]; owned {
		applyColumnTypeReceipt(&colDiff, receipt.Difference, dialect)
	} else if change := columnTypeChange(declared, dbCol, dbRawType, dialect, types, ctx.rules); change != "" && !sameType &&
		!storedAs(ctx.storedType, dbRawType, dialect) && !generatedTypeDerived(genCol, dbCol, dialect) {
		colDiff.Changes["type"] = change
		colDiff.TypeNarrows = typeChangeNarrows(change, dbRawType, renderedDeclaredType(declared, dialect), dialect)
		held := heldType(dbCol, dbRawType, dialect)
		colDiff.Rounding, colDiff.ReverseRounding = typeChangeRounding(change, dbRawType, held, renderedDeclaredType(declared, dialect), dialect,
			ctx.baseTypes)
		colDiff.PreviousType = held
	}
	applyCodePageRounding(&colDiff, dbCol, dbRawType, declared, dialect)

	applyNullableChange(&colDiff, genCol, dbCol, dialect, ctx)
	applyColumnSequence(&colDiff, genCol, dbCol, ctx)
	applyOwnedSequenceType(&colDiff, genCol, dbCol, dialect)
	if change := identityChange(genCol, dbCol, dialect); change != "" {
		colDiff.Changes["identity"] = change
	}
	applyIdentityOptions(&colDiff, declared, dbCol, dialect)

	// Compare primary key
	genPrimary := genCol.Primary
	dbPrimary := dbCol.IsPrimaryKey
	if genPrimary != dbPrimary {
		colDiff.Changes["primary_key"] = fmt.Sprintf("%t -> %t", dbPrimary, genPrimary)
	}

	// Compare unique
	genUnique := genCol.Unique
	dbUnique := dbCol.IsUnique
	if genUnique != dbUnique {
		colDiff.Changes["unique"] = fmt.Sprintf("%t -> %t", dbUnique, genUnique)
	}
	resolution := resolvedExpression(ctx.generatedExpressions, dialect, ctx.schema, ctx.table, genCol.Name)
	if diff := generatedColumnDiff(genCol, dbCol, dialect, resolution, ctx.generated); diff != "" {
		colDiff.Changes["generated"] = diff
		colDiff.PreviousGeneratedKind = strings.ToUpper(strings.TrimSpace(dbCol.GeneratedKind))
	}

	if receipt, owned := ctx.receipts[schemacomparison.ColumnDefault]; owned {
		applyColumnDifference(colDiff.Changes, "default", receipt.Difference)
	} else if key, change := columnDefaultChange(genCol, dbCol, genType, dialect, spelling, spelled, ctx); change != "" {
		colDiff.Changes[key] = change
	}
	applyDefaultNameChange(colDiff.Changes, genCol, dbCol, dialect)
	maps.Copy(colDiff.Changes, autoIncrementChange(genCol, dbCol, dialect))
	applyDeclaredSerial(&colDiff, genCol, dbCol, dialect, ctx)

	return colDiff
}

// spelledAsHeld reports whether the server's spelling of the declared type is
// the type the current column has. A name in double quotes keeps its letter
// case, so a spelling that holds one is compared as it stands.
//
// The spelling leaves out the schema of a type the search path finds, so it says
// nothing about a declared type and a held one that are in two schemas: under
// the path a, the declared a.mood is spelled mood, and so may be the b.mood of
// the column.
func spelledAsHeld(spelling config.ColumnSpelling, declared schemamodel.Field, current catalog.Column, held, dialect string) bool {
	held = strings.TrimSpace(held)
	if strings.Contains(spelling.Type+held, `"`) && spelling.Type != held || !strings.EqualFold(spelling.Type, held) {
		return false
	}
	return !comparisonOf(dialect).QualifiedTypeNames || !typeOfAnotherSchema(declared.Type, current, held)
}

// columnCollationChange is the change of a column's collation, on an engine
// whose descriptor states Columns.Collations, and empty where the collation
// holds. A column that declares none holds where the catalog reports none
// declared.
//
// On an engine whose grammar reads qualified collations, the names are
// PostgreSQL's ([qualifiedCollationHolds]). Elsewhere a name is one identifier
// compared ignoring ASCII case, and a declaration of the descriptor's
// InheritedCollation is a column that declares none, since the catalog reports
// none declared for it: `COLLATE BINARY` on SQLite.
//
// Where the descriptor states InheritedCollationVaries, a column that declares
// a collation is compared with the one it holds, and so is one the target's
// preparation resolved an inherited collation for, inherited, where the
// current side holds a collation. A column with neither is not compared
// ([declaredCollationHolds]). A column the read reports no collation for holds
// the descriptor's InheritedCollation, when it names one, so a declaration of
// it holds, as `USING_NLS_COMP` does on Oracle. aliases, where the read
// reports them, take the place of the descriptor's character set aliases.
func columnCollationChange(desired schemamodel.Field, current catalog.Column, dialect, inherited string, aliases map[string]string) string {
	facts := columnFactsOf(dialect)
	if !facts.Collations {
		return ""
	}
	if current.CollationReadOnly && desired.Collate == "" {
		return ""
	}
	if facts.InheritedCollationVaries {
		held := heldCollation(current)
		declared := desired.Collate
		// An inherited collation is compared only with one the current side
		// holds. A read reports a collation for every column of a type that
		// holds one; a current side projected from a document, such as the
		// --from file of a diff, holds none for a column that names none, and
		// states nothing to compare it with.
		if held != "" && (declared == "" || (inherited != "" && strings.EqualFold(declared, facts.CollationNames.DatabaseDefault))) {
			declared = inherited
		}
		// A column that reports no collation holds the one the descriptor
		// names as inherited: Oracle reads none for a character column on
		// USING_NLS_COMP.
		if held == "" && facts.InheritedCollation != "" && strings.EqualFold(declared, facts.InheritedCollation) {
			return ""
		}
		if declaredCollationHolds(declared, desired.Type, held, collationNamesOn(facts.CollationNames, aliases)) {
			return ""
		}
		return held + " -> " + declared
	}
	change := current.Collate + " -> " + desired.Collate
	if qualifiedCollations.Get(dialect) {
		if qualifiedCollationHolds(desired.Collate, current) {
			return ""
		}
		return change
	}
	declared := desired.Collate
	if facts.InheritedCollation != "" && strings.EqualFold(declared, facts.InheritedCollation) {
		declared = ""
	}
	if strings.EqualFold(declared, current.Collate) {
		return ""
	}
	return change
}

// heldCollation is the collation current compares with: the one the catalog
// reports for the column whether it declared it or took it from its table, or
// the one it declares where nothing reports that.
func heldCollation(current catalog.Column) string {
	if current.EffectiveCollate != "" {
		return current.EffectiveCollate
	}
	return current.Collate
}

// declaredCollationHolds reports whether a column of type declaredType,
// holding the collation held, keeps the collation declared, on a target whose
// descriptor states InheritedCollationVaries. A column that declares none
// holds whatever it holds: MySQL gives a column without a COLLATE its table's
// default collation, or the default collation of the character set the
// column names, and a change planned against either would restate the same
// column on every run. `CHARACTER SET utf8mb4` in a table whose default is
// utf8mb4_bin gives utf8mb4_0900_ai_ci on MySQL 8.4.
//
// A declared name is resolved as names says the server stores it, then
// compared ignoring ASCII case, as both servers find a collation.
func declaredCollationHolds(declared, declaredType, held string, names descriptor.CollationNames) bool {
	if declared == "" || (names.CharsetDefault != "" && strings.EqualFold(declared, names.CharsetDefault)) {
		return true
	}
	if held == "" && len(names.Types) > 0 && !slices.Contains(names.Types, collatedTypeName(declaredType)) {
		return true
	}
	return sameStoredCollation(declared, held, names)
}

// columnCharsetChange is the change of character set that the change of a
// column's collation [columnCollationChange] reports makes, nil where the
// character set stays or either side names none known. known is
// [catalog.Database.CharsetDefaultCollations], whose keys are the character
// sets the read reports.
func columnCharsetChange(desired schemamodel.Field, current catalog.Column, dialect, inherited string, aliases, known map[string]string) *difftypes.CharsetChange {
	facts := columnFactsOf(dialect)
	if !facts.InheritedCollationVaries {
		return nil
	}
	declared := desired.Collate
	if declared == "" {
		declared = inherited
	}
	return charsetChange(heldCollation(current), declared, collationNamesOn(facts.CollationNames, aliases), known)
}

// tableCollationChange is the change of a table's default collation from
// held to declared, the one the target's preparation resolved, on a target
// whose descriptor states InheritedCollationVaries, with the change of
// character set it makes. It is nil where declared is empty, which compares
// nothing, or names the collation held. aliases are as
// [columnCollationChange] reads them, and known as [columnCharsetChange]
// reads it.
func tableCollationChange(dialect, declared, held string, aliases, known map[string]string) *difftypes.CollationChange {
	facts := columnFactsOf(dialect)
	names := collationNamesOn(facts.CollationNames, aliases)
	if !facts.Collations || !facts.InheritedCollationVaries || declared == "" || held == "" ||
		sameStoredCollation(declared, held, names) {
		return nil
	}
	return &difftypes.CollationChange{Current: held, Desired: declared, Charset: charsetChange(held, declared, names, known)}
}

// charsetChange is the change of character set that a change of collation
// from held to declared makes, nil where both belong to one character set or
// either belongs to none known.
func charsetChange(held, declared string, names descriptor.CollationNames, known map[string]string) *difftypes.CharsetChange {
	current, desired := collationCharset(held, names, known), collationCharset(declared, names, known)
	if current == "" || desired == "" || current == desired {
		return nil
	}
	return &difftypes.CharsetChange{Current: current, Desired: desired}
}

// collationCharset is the character set collation belongs to: the part of
// its stored name before the first underscore, which is the whole name of the
// binary collation. It is empty where that part is no key of known, as for
// MariaDB's uca1400_ai_ci, which takes the character set of the column or the
// table it is declared on.
func collationCharset(collation string, names descriptor.CollationNames, known map[string]string) string {
	charset, _, _ := strings.Cut(strings.ToLower(storedCollation(collation, names)), "_")
	if _, found := known[charset]; !found {
		return ""
	}
	return charset
}

// collationNamesOn is names with the character set aliases the read reports,
// and names as they are where it reports none: utf8 names utf8mb4 on a MariaDB
// whose old_mode leaves out UTF8_IS_UTF8MB3, where the descriptor says
// utf8mb3.
func collationNamesOn(names descriptor.CollationNames, aliases map[string]string) descriptor.CollationNames {
	if aliases != nil {
		names.CharsetAliases = aliases
	}
	return names
}

// sameStoredCollation reports whether declared and held name one collation
// once each is spelled as the server stores it.
func sameStoredCollation(declared, held string, names descriptor.CollationNames) bool {
	declared, held = storedCollation(declared, names), storedCollation(held, names)
	if strings.EqualFold(declared, held) {
		return true
	}
	charset, _, named := strings.Cut(held, "_")
	return names.WithoutCharset && named && strings.EqualFold(charset+"_"+declared, held)
}

// storedCollation is the name the server stores collation under: a collation
// named after a character set alias takes the character set's stored name.
func storedCollation(collation string, names descriptor.CollationNames) string {
	charset, rest, named := strings.Cut(collation, "_")
	stored, aliased := names.CharsetAliases[strings.ToLower(charset)]
	if !named || !aliased {
		return collation
	}
	return stored + "_" + rest
}

// collatedTypeName is the first word of a declared type, in lower case and
// without its size: `varchar` for `VARCHAR(20)`, `national` for `NATIONAL
// CHAR(3)`.
func collatedTypeName(declaredType string) string {
	name := strings.ToLower(strings.TrimSpace(declaredType))
	if end := strings.IndexAny(name, "( \t"); end >= 0 {
		name = name[:end]
	}
	return name
}

// qualifiedCollationHolds reports whether the collation declared, in the
// spelling [pgcollation.Name.Model] writes, is the one current holds.
//
// A column that declares a collation is compared with the one the catalog
// reports it declaring, and where it reports none, with the one the column
// takes from its type: `COLLATE "C"` on a column of type name, or `COLLATE
// "default"` on text, restates what the column holds. That inherited
// collation is compared by name alone, because the catalog's answer for it
// names no schema.
func qualifiedCollationHolds(declaredCollation string, current catalog.Column) bool {
	if declaredCollation == "" {
		return current.Collate == ""
	}
	declared, err := pgcollation.Read(declaredCollation)
	if err != nil {
		// A name the renderer refuses is not one the catalog can hold.
		return false
	}
	if current.Collate == "" {
		inherited := current.EffectiveCollate
		if inherited == "" {
			inherited = "default"
		}
		return declared.Name == inherited
	}
	read, err := pgcollation.Read(current.Collate)
	return err == nil && pgcollation.Same(declared, read)
}

// applyDeclaredSerial records the default a column of a serial type takes where the
// live column draws its values from nothing, on a target that compares it. The
// default comparison above leaves a serial declaration alone, so `id bigint` against a
// declared `id bigserial` read as synced, and a declared column that fills itself went
// on taking no value. A column that owns a sequence draws from one already, and so does
// an identity generated BY DEFAULT, which compares equal; an identity generated ALWAYS
// does not take a value an insert names, so it gives way. A default that draws from a
// sequence the column does not own is replaced, and the sequence stays or leaves as the
// declaration says.
func applyDeclaredSerial(colDiff *difftypes.ColumnDiff, genCol schemamodel.Field, dbCol catalog.Column, dialect string, ctx columnContext) {
	facts := comparisonOf(dialect)
	if !facts.SerialOwnsSequence && facts.SerialDefault == "" {
		return
	}
	held := canonicalIdentity(dbCol.IdentityGeneration)
	if genCol.IdentityGeneration != "" || (held != "" && held != identityAlways) || genCol.Default != "" || genCol.DefaultExpr != "" || !declaresColumnSequence(genCol) {
		return
	}
	if held == "" && (dbCol.IsAutoIncrement || dbCol.OwnedSequence != "") {
		return
	}
	live := ""
	if dbCol.ColumnDefault != nil {
		live = strings.TrimSpace(*dbCol.ColumnDefault)
	}
	if facts.SerialDefault != "" && strings.EqualFold(live, facts.SerialDefault) {
		return
	}
	expression := facts.SerialDefault
	if facts.SerialOwnsSequence {
		colDiff.SerialSequence = pgname.Sequence(ctx.table, genCol.Name)
		expression = "nextval('" + quotedSequence(ctx.schema, colDiff.SerialSequence) + "')"
	}
	delete(colDiff.Changes, "default")
	colDiff.Changes["default_expr"] = live + " -> " + expression
	colDiff.Desired.DefaultExpr = expression
}

// quotedSequence spells a sequence's name for a nextval argument.
func quotedSequence(schema, name string) string {
	quoted := `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
	if schema == "" {
		return quoted
	}
	return `"` + strings.ReplaceAll(schema, `"`, `""`) + `".` + quoted
}

// autoIncrementChange returns the auto_increment change of a column whose
// declared auto-increment differs from the one the server reports, written as
// "<held> -> <declared>", or nil where the two agree or the target is not
// compared; see [declaredAutoIncrement].
func autoIncrementChange(genCol schemamodel.Field, dbCol catalog.Column, dialect string) map[string]string {
	declared, compared := declaredAutoIncrement(genCol, dialect)
	if !compared || declared == dbCol.IsAutoIncrement {
		return nil
	}
	return map[string]string{"auto_increment": fmt.Sprintf("%t -> %t", dbCol.IsAutoIncrement, declared)}
}

// declaredAutoIncrement reports whether a declared column is built as the
// column catalog.Column.IsAutoIncrement describes on the target, and whether
// the target's two sides mean the same thing by it at all.
//
// The flag is compared only where both hold: the renderer writes
// [autoincrement.DeclaredOn] as the one clause the reader then reports, and
// nothing else writes that clause.
//
//   - MySQL and MariaDB: AUTO_INCREMENT, from information_schema.COLUMNS.EXTRA.
//   - SQLite: AUTOINCREMENT on an INTEGER PRIMARY KEY, from the table's DDL.
//   - SQL Server: IDENTITY, from sys.columns.is_identity.
//
// Every other target is left out. On the PostgreSQL family the reader means
// a serial column's owned sequence, which the type and the default already
// compare, and not an identity column; YDB's comparison rules read a Serial
// column. ClickHouse and Spanner have no such column, and Oracle's identity
// column is not decided here.
func declaredAutoIncrement(field schemamodel.Field, dialect string) (declared, compared bool) {
	switch {
	case comparisonOf(dialect).AutoIncrementFlag:
		declared := autoincrement.DeclaredOn(field, dialect)
		// SQLite writes a serial key as INTEGER PRIMARY KEY, the rowid, which
		// numbers its rows without AUTOINCREMENT, so a SERIAL declaration
		// there says nothing the flag could be held to. Holding it to one
		// would rebuild a table some other tool made AUTOINCREMENT.
		if !declared && autoincrement.SerialType(field.Type) {
			return false, false
		}
		return declared, true
	default:
		return false, false
	}
}

// declaresColumnSequence reports whether a declared column is built with a sequence
// of its own that a default draws from, so that such a default is what the declaration
// asks for. An identity column holds no default: a live one stays a difference, unless
// the live column draws from a sequence too.
func declaresColumnSequence(field schemamodel.Field) bool {
	if strings.TrimSpace(field.IdentityGeneration) != "" {
		return false
	}
	_, creates := columnsequence.Declared("", field)
	return creates || autoincrement.Declared(field) || strings.Contains(strings.ToUpper(field.Type), "SERIAL")
}

// identityChange returns the change of a column's identity generation, written
// "<held> -> <declared>" with an empty side for a column that has none, or "" where
// the two agree or the target does not compare it.
//
// A serial column and an identity generated BY DEFAULT compare equal: each fills the
// column from a sequence and takes a value an insert names. An identity generated
// ALWAYS refuses that value, so it differs from a serial column. On a target that
// builds every auto-increment column as an identity column, the declared side is the
// identity the renderer writes ([autoincrement.Generation]), so a serial column is
// one generated BY DEFAULT there.
func identityChange(genCol schemamodel.Field, dbCol catalog.Column, dialect string) string {
	facts := comparisonOf(dialect)
	if facts.AutoIncrementIdentity {
		declared, held := autoincrement.Generation(genCol), canonicalIdentity(dbCol.IdentityGeneration)
		if declared == held {
			return ""
		}
		return held + " -> " + declared
	}
	if !facts.IdentityColumns {
		return ""
	}
	declared, held := canonicalIdentity(genCol.IdentityGeneration), canonicalIdentity(dbCol.IdentityGeneration)
	if declared == held || identityMatchesLiveSerial(genCol, dbCol, dialect) ||
		(declared == "" && declaresSerial(genCol) && held != identityAlways) {
		return ""
	}
	return held + " -> " + declared
}

// identityMatchesLiveSerial reports a declared identity generated BY DEFAULT over a
// live serial column, which compare equal; see [identityChange].
func identityMatchesLiveSerial(genCol schemamodel.Field, dbCol catalog.Column, dialect string) bool {
	declared := canonicalIdentity(genCol.IdentityGeneration)
	return declared != "" && declared != identityAlways && liveSerial(dbCol, dialect)
}

// liveSerial reports a live column that draws from what a serial type builds: a
// sequence it owns, or the default a target whose serial owns none holds.
func liveSerial(dbCol catalog.Column, dialect string) bool {
	if canonicalIdentity(dbCol.IdentityGeneration) != "" {
		return false
	}
	if dbCol.IsAutoIncrement || dbCol.OwnedSequence != "" || autoincrement.SerialType(dbCol.RawType()) {
		return true
	}
	serialDefault := comparisonOf(dialect).SerialDefault
	return serialDefault != "" && dbCol.ColumnDefault != nil && strings.EqualFold(strings.TrimSpace(*dbCol.ColumnDefault), serialDefault)
}

// identityAlways is the generation that refuses a value an insert names.
const identityAlways = "ALWAYS"

// canonicalIdentity folds an identity generation to the spelling a read reports.
func canonicalIdentity(generation string) string {
	return strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(generation), " ", "_"))
}

// declaresSerial reports a column built from a serial type, or the auto-increment
// spelling the PostgreSQL family writes as one.
func declaresSerial(field schemamodel.Field) bool {
	_, creates := columnsequence.Declared("", field)
	return creates || field.AutoInc
}

// columnDefaultChange compares a column's declared default with the live one
// and returns the change key and text, or an empty change. A target's column
// rules, where it registers them, compare the two in place of the shared
// reading below.
func columnDefaultChange(
	genCol schemamodel.Field,
	dbCol catalog.Column,
	genType, dialect string,
	spelling config.ColumnSpelling,
	spelled bool,
	ctx columnContext,
) (key, change string) {
	rules := ctx.rules
	// Compare default values (simplified)
	genDefault := genCol.Default
	if genDefault == "" {
		genDefault = genCol.DefaultExpr
	}
	if rules != nil {
		dbDefault := ""
		if dbCol.ColumnDefault != nil {
			dbDefault = *dbCol.ColumnDefault
		}
		if change := rules.DefaultChange(genCol, dbCol, genDefault, dbDefault); change != "" {
			return "default", change
		}
		return "", ""
	}
	// Default is a literal value, while DefaultExpr is SQL. The renderer quotes
	// the literal NULL, so feed its quoted form to the normalizer too. Otherwise
	// a real text default compares equal to no default at all.
	if (genCol.DefaultSet || genCol.Default != "") && strings.EqualFold(strings.TrimSpace(genCol.Default), "NULL") {
		genDefault = "'" + genCol.Default + "'"
	}
	genDefault = renderedDefaultForDialect(genDefault, genCol.Type, dialect)
	dbDefault := ""
	if dbCol.ColumnDefault != nil {
		dbDefault = *dbCol.ColumnDefault
	}

	// Skip the sequence-backed default only when the desired column declares no
	// default of its own and either its declaration implies the sequence, so the
	// database's nextval(...) default is expected and not a difference, or the
	// database reports an auto-increment column that owns no sequence, whose default
	// is the engine's own. When the desired declares an explicit default (e.g. a
	// column that draws from a standalone sequence via
	// default_expr="nextval('seq')"), compare it normally; normalize.DefaultValue
	// reconciles the ::regclass read-back form (issue #675). A column that owns its
	// sequence and declares a plain type, `id bigserial` against `id bigint`, is
	// drift: the declared column has no default, and [ColumnSequencesLeaving] drops
	// the sequence with it.
	skipImplicitSequenceDefault := genDefault == "" && implicitSequenceDefault(genCol, dbCol, dialect)
	// A default the server spells as the catalog reports it is the same
	// default: '2020-01-01'::timestamp with time zone is stored with its time
	// and zone filled in. A spelling that differs proves nothing: after ALTER
	// COLUMN TYPE the catalog keeps the default as the old type spelled it,
	// `'x'::character varying` on a column now text, where the server spells a
	// declared 'x' as `'x'::text`, and PostgreSQL stores `DEFAULT 0` on a
	// bigint column as 0 and `DEFAULT (0::bigint)` as '0'::bigint. The reading
	// below decides those, and it keeps every cast that can change the value.
	sameDefault := spelled && spelling.Default == strings.TrimSpace(dbDefault) || storedAsDeclared(genCol, dbDefault, dialect)
	if !skipImplicitSequenceDefault && !sameDefault {
		// Both sides are normalized under the DESIRED type, not each under its
		// own. A default's meaning depends on the column's type -- `0` is
		// `false` on a boolean and `0` on an integer -- and after this plan
		// runs the column has the desired type, so "does the live default
		// already say what we would write" is a question asked in the target's
		// terms.
		//
		// Normalized under two types it could answer no for two spellings of
		// one value. Measured on SQLite: a hand-made `b BOOLEAN DEFAULT 0`
		// compared against Ptah's own description of it, whose rendered type is
		// `integer`, reported `default_expr: 0 -> 0` -- a change between a
		// value and itself, beside the type change that was real
		// (stokaro/ptah#2041).
		//
		// It changes nothing where the two types agree, which is every
		// comparison that does not already report a type change.
		idxName := "default"
		if normalize.IsDefaultExpr(dbDefault) {
			idxName = "default_expr"
		}
		if comparisonOf(dialect).DoubleQuotedStrings && mysqlStoredLiteralEqual(genCol, dbCol, genDefault, dbDefault) {
			return "", ""
		}
		if !sameColumnDefault(genCol, genDefault, dbDefault, genType, dialect, ctx) {
			return idxName, fmt.Sprintf("%s -> %s", dbDefault, shownDefault(genCol, genDefault, genType))
		}
	}

	return "", ""
}

func implicitSequenceDefault(field schemamodel.Field, column catalog.Column, dialect string) bool {
	return declaresColumnSequence(field) || (column.IsAutoIncrement && column.OwnedSequence == "") || identityMatchesLiveSerial(field, column, dialect)
}

// storedAsDeclared reports whether a column of a dialect with type affinity
// holds the declared literal as it is written. The renderer writes a quoted
// literal unchanged, so a BOOLEAN column declared DEFAULT 'false' holds the
// string 'false', which renderedDefaultForDialect reads as 0 and would plan on
// every run. SQLite stores DEFAULT "false" as that string too, and the reader
// reports it as 'false' (stokaro/ptah#7733).
func storedAsDeclared(genCol schemamodel.Field, dbDefault, dialect string) bool {
	return comparisonOf(dialect).TypeAffinity && strings.HasPrefix(genCol.Default, "'") &&
		genCol.Default == strings.TrimSpace(dbDefault)
}

// sameColumnDefault reports whether the declared default, genDefault as the
// renderer writes it, and the reported default dbDefault are one default on a
// column of type genType.
func sameColumnDefault(genCol schemamodel.Field, genDefault, dbDefault, genType, dialect string, ctx columnContext) bool {
	if comparisonOf(dialect).QualifiedRoutineCalls && !declaresLiteral(genCol) {
		genDefault = withoutSchemaOnCalls(genDefault, ctx.heldSchema, dialect)
		dbDefault = withoutSchemaOnCalls(dbDefault, ctx.heldSchema, dialect)
	}
	// A sequence the default reads in the table's own database is that
	// sequence unqualified ([descriptor.Comparison.QualifiedSequenceReads]):
	// MariaDB 12.3 stores DEFAULT NEXTVAL(s) and DEFAULT NEXTVAL(app.s) in app
	// alike, as nextval(`app`.`s`), and a one-database read takes app off it.
	// Compared as written, a declaration that names app planned the default
	// again on every apply.
	if comparisonOf(dialect).QualifiedSequenceReads && !declaresLiteral(genCol) {
		genDefault = sqlqualifier.Expression(genDefault, dialect, ctx.heldSchema)
		dbDefault = sqlqualifier.Expression(dbDefault, dialect, ctx.heldSchema)
	}
	declared, reported := comparableExpressionDefaults(genCol, genDefault, dbDefault, genType, dialect)
	declaredIsExpression := genCol.Default == "" && genCol.DefaultExpr != ""
	if comparisonOf(dialect).TypeAffinity {
		reported = renderedDefaultForDialect(reported, genCol.Type, dialect)
	}
	if same, recognized := compareSequenceReferences(declared, reported, dialect, ctx.heldSchema, ctx.semantics, declaredIsExpression); recognized {
		return same
	}
	// A sequence reference is never an empty string, so the empty string's
	// own check runs only on a default the sequence comparison did not
	// recognize.
	return !noDefaultMeetsEmptyString(genCol, genType, dbDefault) &&
		columnDefaultsEqual(declared, reported, genType, dialect, declaredIsExpression)
}

// withoutSchemaOnCalls is expression with the qualifier schema taken off each
// call it qualifies, `public.g()` read as `g()`, on a dialect whose catalog
// stores a call to a user-defined routine qualified
// ([descriptor.Comparison.QualifiedRoutineCalls]). Measured on CockroachDB
// v26.4.1, `DEFAULT g()` is stored as `public.g()`, and compared as stored,
// the default is set again on every run. A name in a string, a qualifier that
// names another schema and a qualified name that is not called stay.
func withoutSchemaOnCalls(expression, schema, dialect string) string {
	if schema == "" {
		return expression
	}
	var tokens []lexer.Token
	scan := lexer.NewLexerWithOptions(expression, dialectlexer.Options(dialect))
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	for i := range slices.Backward(tokens) {
		if !qualifiesCall(tokens, i, schema) {
			continue
		}
		expression = expression[:tokens[i].Start] + expression[tokens[i+2].Start:]
	}
	return expression
}

// qualifiesCall reports whether tokens[i] is schema at the head of a call of a
// two-part name, `schema.routine(`.
func qualifiesCall(tokens []lexer.Token, i int, schema string) bool {
	if i+3 >= len(tokens) || (i > 0 && tokens[i-1].MatchOperatorValue(".")) {
		return false
	}
	if !isCalledName(tokens[i]) || calledName(tokens[i]) != schema {
		return false
	}
	return tokens[i+1].MatchOperatorValue(".") && isCalledName(tokens[i+2]) && tokens[i+3].MatchOperatorValue("(")
}

// calledName is the name token spells, an unquoted one folded to lower case
// as the PostgreSQL family folds it.
func calledName(token lexer.Token) string {
	if token.Type == lexer.TokenIdentifier {
		return strings.ToLower(token.Value)
	}
	return sqlident.UnquoteDoubleQuoted(token.Value)
}

// isCalledName reports whether token spells a name: a bare identifier, or a
// double-quoted one, which the lexer reads as a string.
func isCalledName(token lexer.Token) bool {
	switch token.Type {
	case lexer.TokenIdentifier:
		return token.Value != "" && strings.Trim(token.Value, "0123456789.") != ""
	case lexer.TokenString:
		return strings.HasPrefix(token.Value, `"`)
	default:
		return false
	}
}

// comparableExpressionDefaults answers the declared and the reported default
// as they are compared. Where the column declares an expression default, both
// lose the parentheses around the whole of them: `DEFAULT (datetime('now'))`
// and the `datetime('now')` SQLite reports for it are one default. Compared
// with them, the declaration differs from the table it built on every run, and
// SQLite rebuilds the table for it each time.
//
// A literal is compared as the catalog reports it ([defaultlit.AsRead]): on a
// column that stores text, the bare `x` a struct tag or a YAML document
// declares is the string `'x'`. Compared as written, the literal `1 + 2` and
// the expression `(1 + 2)` a catalog reports are one default, so the column
// that stores 3 is never changed to the one that stores the five characters.
// The quotes also keep a string default `(x)` a different value from `x`.
//
// Where the dialect's descriptor names an operator precedence, both are
// compared as the operations it groups instead ([precedence.Canonical]).
// MySQL stores `(2 * 3 + 1)` as `((2 * 3) + 1)`, and ClickHouse stores the
// tuple `(1,'x')` as `(1, 'x')`; without the reading every apply plans the
// column again. Either side the precedence cannot read leaves both as
// written, without the outer parentheses, and so do two that read apart
// under a precedence that does not refute ([precedence.Refutes]): PostgreSQL
// stores `1 + 2 * 3` as `(1 + (2 * 3))`, and `nextval('s')` as
// `nextval('s'::regclass)`, which the comparison after this one settles.
func comparableExpressionDefaults(genCol schemamodel.Field, declared, reported, typeName, dialect string) (comparedDeclared, comparedReported string) {
	if comparisonOf(dialect).DoubleQuotedStrings {
		var complete bool
		declared, reported, complete = mysqlDefaultForms(genCol, declared, reported, typeName, dialect)
		if complete {
			return declared, reported
		}
	}
	temporalLiteral := comparisonOf(dialect).DoubleQuotedStrings && declaresLiteral(genCol) &&
		mysqlTemporalLiteral(declared, typeName)
	if declaresLiteral(genCol) && !temporalLiteral {
		return literalsAsRead(declared, reported, typeName, dialect)
	}
	if genCol.DefaultExpr == "" && !temporalLiteral {
		return declared, reported
	}
	declared = storedNiladicDefault(declared, reported, dialect)
	lexing := dialectlexer.Options(dialect)
	if aliases := columnFactsOf(dialect).FunctionAliases; len(aliases) > 0 {
		declared = normalize.FunctionAliases(declared, aliases, lexing.BackslashEscapes)
		reported = normalize.FunctionAliases(reported, aliases, lexing.BackslashEscapes)
	}
	// The precedence reads each side before its outer parentheses go: it
	// drops a redundant group itself, and on ClickHouse the parentheses of
	// (1, 'x') make the tuple, without which the text reads as nothing.
	if scheme := comparisonOf(dialect).OperatorPrecedence; scheme != "" {
		groupedDeclared, declaredRead := precedence.Canonical(declared, scheme, lexing)
		groupedReported, reportedRead := precedence.Canonical(reported, scheme, lexing)
		if declaredRead && reportedRead && (groupedDeclared == groupedReported || precedence.Refutes(scheme)) {
			return groupedDeclared, groupedReported
		}
	}
	return normalize.Expression(declared), normalize.Expression(reported)
}

// mysqlDefaultForms resolves literals that MySQL stores using the column's
// conversion rules. complete reports when both sides already hold final keys.
func mysqlDefaultForms(genCol schemamodel.Field, declared, reported, typeName, dialect string) (left, right string, complete bool) {
	declared, reported = quotesDoubled(declared), quotesDoubled(reported)
	// A catalog can wrap a literal in the parentheses MySQL requires
	// for defaults of TEXT, BLOB, JSON and spatial columns.
	reported = mysqlStoredDefaultLiteral(reported)
	if storesBytes(typeName) {
		if declaresLiteral(genCol) && strings.HasSuffix(strings.ToLower(typeName), "blob") {
			declared = defaultlit.AsReadEscaped("text", declared)
		}
		left, right = binaryDefault(declared, dialect), binaryDefault(reported, dialect)
		// Bytes use a hexadecimal key. A function still needs the same
		// expression comparison as a DEFAULT on any other column.
		return left, right, declaresLiteral(genCol) || left != declared || right != reported
	}
	if declaresLiteral(genCol) && strings.EqualFold(typeName, "json") {
		declared, reported = literalsAsRead(declared, reported, "text", dialect)
		return declared, reported, true
	}
	declared, reported = numericLiteralDefault(declared, typeName), numericLiteralDefault(reported, typeName)
	if defaultlit.StoresText(typeName) {
		// A literal a model declares is the characters, not the bytes they
		// spell: the string 0x61 renders quoted and stores four characters.
		if !declaresLiteral(genCol) {
			declared = textDefault(declared)
		}
		reported = textDefault(reported)
	}
	return declared, reported, false
}

// storedNiladicDefault answers declared in the server's spelling where it is a
// function a default calls without parentheses: the call the server stores in
// its place, as SQL Server stores current_user as user_name(), or the reported
// word where only the case differs, as PostgreSQL prints CURRENT_USER. Any
// other default is answered as declared.
func storedNiladicDefault(declared, reported, dialect string) string {
	word := normalize.Expression(declared)
	if stored, ok := columnFactsOf(dialect).StoredDefaultFunctions[strings.ToLower(word)]; ok {
		return stored
	}
	held := normalize.Expression(reported)
	if slices.Contains(niladicFunctions.Get(dialect), strings.ToUpper(word)) && strings.EqualFold(word, held) {
		return held
	}
	return declared
}

// declaresLiteral reports whether a column declares its default as a literal
// value rather than as SQL.
func declaresLiteral(genCol schemamodel.Field) bool {
	return genCol.DefaultSet || genCol.Default != ""
}

// compareSequenceReferences compares two defaults by the sequences they
// read, on a dialect whose descriptor names a pseudocolumn or a clause that
// reads one ([descriptor.ColumnGrammar.SequencePseudocolumns],
// [descriptor.ColumnGrammar.NextValueClause]), with each reference read as
// the names the catalog stores ([sequenceref.Canonical]). recognized reports
// that either side reads one. A declared literal never does, so the string
// 'seq.NEXTVAL' is not the sequence it spells.
//
// Oracle stores the declared seq.NEXTVAL as "APP"."SEQ"."NEXTVAL", and SQL
// Server stores NEXT VALUE FOR seq as NEXT VALUE FOR [seq]. Compared as text,
// the two differ, and every apply plans the column's default again.
//
// Each schema and sequence name compares by its key under semantics, written
// as the name that addresses it ([sqlident.CatalogName]), which is the
// equivalence class the server's collation answered for it where it was asked
// ([SequenceReferenceNames]). SQL Server stores NEXT VALUE FOR S as
// NEXT VALUE FOR [S] and reads it as the sequence s under its default
// collation, SQL_Latin1_General_CP1_CI_AS, where Latin1_General_CS_AS
// answers Msg 208 for it. Compared as stored, a declared S against a stored
// [s] plans the default again.
func compareSequenceReferences(declared, reported, dialect, heldSchema string, semantics identifier.Semantics, declaredIsExpression bool) (same, recognized bool) {
	rules, ok := sequenceRules(dialect)
	if !ok {
		return false, false
	}
	rules.Key = func(name string) string {
		return semantics.TableIdentityKey(sqlident.CatalogName(dialect, name))
	}
	left, leftFound := sequenceref.Canonical(declared, rules, heldSchema)
	leftFound = leftFound && declaredIsExpression
	right, rightFound := sequenceref.Canonical(reported, rules, heldSchema)
	return leftFound && rightFound && left == right, leftFound || rightFound
}

// sequenceRules answers the rules a dialect's descriptor states for sequence
// references in a default, and false where it states none.
func sequenceRules(dialect string) (sequenceref.Rules, bool) {
	pseudocolumns, clause := sequencePseudocolumns.Get(dialect), nextValueClause.Get(dialect)
	if len(pseudocolumns) == 0 && len(clause) == 0 {
		return sequenceref.Rules{}, false
	}
	return sequenceref.Rules{
		NextValue:     clause,
		Pseudocolumns: pseudocolumns,
		Fold:          identifier.ForDialect(dialect).UnquotedFold,
		Lexing:        dialectlexer.Options(dialect),
	}, true
}

// SequenceReferenceNames returns the schema and sequence names the sequence
// references in a default spell, as the catalog stores them, on a dialect
// whose descriptor names a pseudocolumn or a clause that reads one, and nil
// elsewhere. A caller that resolves names against a server asks it about
// these, so the comparison keys each name by the class the server's collation
// puts it in.
func SequenceReferenceNames(expression, dialect string) []string {
	rules, ok := sequenceRules(dialect)
	if !ok {
		return nil
	}
	return sequenceref.Names(expression, rules)
}

// quotesDoubled writes each backslash-escaped quote inside a single-quoted
// string of value as a doubled quote. Under MySQL's default sql_mode `'a\'b'`
// and the same string with the quote doubled are one string. The MySQL and
// MariaDB readers write the doubled form and a schema file may hold the other,
// and compared as written they plan the column on every apply. Every other
// escape is kept as written.
func quotesDoubled(value string) string {
	if !strings.Contains(value, `\'`) {
		return value
	}
	var b strings.Builder
	inString := false
	for i := 0; i < len(value); i++ {
		ch := value[i]
		switch {
		case !inString:
			inString = ch == '\''
		case ch == '\\' && i+1 < len(value):
			i++
			if value[i] == '\'' {
				b.WriteString("''")
				continue
			}
			b.WriteByte(ch)
			ch = value[i]
		case ch == '\'' && i+1 < len(value) && value[i+1] == '\'':
			b.WriteByte(ch)
			i++
		case ch == '\'':
			inString = false
		}
		b.WriteByte(ch)
	}
	return b.String()
}

// columnDefaultsEqual compares both values under the desired column type.
// SQL Server's temporal functions are compared before general normalization
// so an expression cannot match a quoted string with the same spelling.
func columnDefaultsEqual(declared, reported, typeName, dialect string, declaredIsExpression bool) bool {
	if same, recognized := compareTemporalDefaultFunctions(declared, reported, typeName, dialect, declaredIsExpression); recognized {
		return same
	}
	return !stringMeetsExpression(declared, reported, typeName) &&
		normalize.DefaultValue(declared, typeName) == normalize.DefaultValue(reported, typeName)
}

// shownDefault is the declared default as a change describes it: as declared,
// and an empty literal as the string it is rather than as nothing.
func shownDefault(genCol schemamodel.Field, declared, typeName string) string {
	if declared == "" && genCol.DefaultSet {
		return defaultlit.AsRead(typeName, genCol.Default)
	}
	return declared
}

// noDefaultMeetsEmptyString reports whether one side has no default and the
// other the empty string. [normalize.DefaultValue] takes the quotes off a
// string, so without this check the empty string and no default are one
// default: a column that stores an empty string for an omitted value is never
// changed to the one that stores NULL, nor back. Measured on MySQL 26.10,
// MariaDB 12.3 and PostgreSQL 18, each catalog tells the two apart.
func noDefaultMeetsEmptyString(genCol schemamodel.Field, typeName, reported string) bool {
	declaresNone := !genCol.DefaultSet && genCol.Default == "" && genCol.DefaultExpr == ""
	declaresEmpty := (genCol.DefaultSet || genCol.Default != "") && isEmptyString(defaultlit.AsRead(typeName, genCol.Default))
	reportsNone := strings.TrimSpace(reported) == ""
	return (declaresNone && isEmptyString(reported)) || (declaresEmpty && reportsNone)
}

// isEmptyString reports whether value is a string literal that holds nothing,
// in any spelling a catalog reports one.
func isEmptyString(value string) bool {
	return normalize.IsStringLiteral(value) && normalize.DefaultValue(value, "") == ""
}

// stringMeetsExpression reports whether one default is a string and the other
// an expression, on a column that stores text. [normalize.DefaultValue] takes
// the quotes off a string, so without this check `'1 + 2'` and `(1 + 2)` are one
// default, and the column that stores the five characters is never changed to
// the one that stores 3. The same holds in the other direction, and for
// `'now()'` against `now()`.
//
// A number is not held to this, because a catalog may report a numeric default
// of a text column bare, as PostgreSQL reports `DEFAULT 0` on a varchar. A
// declared literal arrives here quoted ([comparableExpressionDefaults]), so it
// is a string whatever its characters.
func stringMeetsExpression(declared, reported, typeName string) bool {
	if _, isArray := normalize.ArrayElement(typeName); isArray || !defaultlit.StoresText(typeName) {
		return false
	}
	declaredString := normalize.IsStringLiteral(declared)
	reportedString := normalize.IsStringLiteral(reported)
	switch {
	case declaredString == reportedString:
		return false
	case declaredString:
		return !isBareNumber(reported)
	default:
		return !isBareNumber(declared)
	}
}

// isBareNumber reports whether a default is an unquoted decimal number, inside
// any redundant parentheses.
func isBareNumber(value string) bool {
	number := strings.TrimLeft(normalize.Expression(value), "+-")
	mantissa, exponent, scientific := strings.Cut(strings.ToLower(number), "e")
	whole, fraction, _ := strings.Cut(mantissa, ".")
	if scientific && !isDigits(strings.TrimLeft(exponent, "+-")) {
		return false
	}
	return (whole != "" || fraction != "") && (whole == "" || isDigits(whole)) && (fraction == "" || isDigits(fraction))
}

func isDigits(value string) bool {
	return value != "" && strings.Trim(value, "0123456789") == ""
}

// compareTemporalDefaultFunctions compares SQL Server's current-time defaults
// by function identity. A quoted string is never the function it spells.
func compareTemporalDefaultFunctions(declared, reported, typeName, dialect string, declaredIsExpression bool) (same, recognized bool) {
	if !comparisonOf(dialect).TemporalDefaultFunctions || !isTemporalDefaultType(typeName) {
		return false, false
	}
	left, leftKnown := temporalDefaultFunction(declared)
	leftKnown = leftKnown && declaredIsExpression
	right, rightKnown := temporalDefaultFunction(reported)
	return leftKnown && rightKnown && left == right, leftKnown || rightKnown
}

func isTemporalDefaultType(typeName string) bool {
	base, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(typeName)), "(")
	switch base {
	case "date", "time", "datetime", "datetime2", "datetimeoffset", "smalldatetime":
		return true
	default:
		return false
	}
}

func temporalDefaultFunction(expression string) (string, bool) {
	switch strings.ToUpper(strings.TrimSpace(expression)) {
	case "GETDATE()", "CURRENT_TIMESTAMP":
		return "getdate", true
	case "SYSDATETIME()":
		return "sysdatetime", true
	default:
		return "", false
	}
}

// primaryKeyImpliesNotNull reports whether the dialect makes a primary key
// column NOT NULL on its own, so the comparator may normalize the generated
// side to the reader's answer.
//
// SQLite does not decide this from the dialect at all. On a rowid table
// `id INTEGER PRIMARY KEY` is a rowid alias: `pragma table_info.notnull` is 0,
// an explicit NULL insert is accepted, and a rowid is assigned for it.
// Normalizing anyway made a schema whose key column SQLite reports as nullable
// diff forever against the very DDL that created it (stokaro/ptah#1235).
//
// SQLite's answer depends on the table's shape, which this predicate cannot see,
// so it answers with the shape that has no NOT NULL to normalize -- the ordinary
// rowid table. [sqliteKeyColumnImpliesNotNull] carries the STRICT and
// WITHOUT ROWID halves, where SQLite does enforce NOT NULL on a key column, and
// the caller applies both.
//
// A dialect the process registry does not describe, such as an engine an
// executable provider serves, answers true as well: no Ptah declaration can
// ask for a nullable key, so a key column declared without not_null compares
// as the NOT NULL column a plan builds, and a catalog key the server reports
// as nullable, built outside Ptah, still differs from the declaration and is
// reported.
func primaryKeyImpliesNotNull(dialect string) bool {
	return !comparisonOf(dialect).PrimaryKeyNullable
}

// sqliteKeyColumnImpliesNotNull reports whether SQLite -- not SQL in general --
// enforces NOT NULL on this key column because of the table's shape.
//
// A STRICT or WITHOUT ROWID table makes its key columns NOT NULL, and the reader
// reports them that way from `pragma table_info`, so the generated side has to
// be normalized to match or the table drifts against the DDL that created it and
// every plan is another full table rebuild. The rowid alias of a STRICT table
// stays nullable; see [sqlitekey] for the measured shape table.
func sqliteKeyColumnImpliesNotNull(
	dialect string,
	table schemamodel.Table,
	keyColumns []string,
	field schemamodel.Field,
) bool {
	if !comparisonOf(dialect).RowidTables {
		return false
	}
	return sqlitekey.ImpliesNotNull(table, keyColumns, field)
}

// sqliteRowidAlias reports whether field is the rowid alias of a SQLite table,
// the one key column whose NOT NULL flag changes nothing the server does; see
// [sqlitekey.IsRowidAlias]. The caller takes the catalog's flag for it when the
// catalog column is the key too, so `id INTEGER PRIMARY KEY` and `id integer
// NOT NULL PRIMARY KEY` compare equal rather than rebuilding the table. A column
// that becomes the key keeps its nullability change beside the key change.
func sqliteRowidAlias(
	dialect string,
	table schemamodel.Table,
	keyColumns []string,
	field schemamodel.Field,
) bool {
	if !comparisonOf(dialect).RowidTables {
		return false
	}
	return sqlitekey.IsRowidAlias(table, keyColumns, field)
}

// columnTypeChange returns the "database -> desired" row for a column's type,
// or "" when the two sides describe the same type.
//
// A column whose declared type is a DOMAIN is decided by identity and never by
// normalize.Type. That matcher works by substring -- anything containing "int"
// is "integer" and anything containing "text" is "text" -- which is safe for
// type names and wrong for a name a schema author picked. Measured on
// PostgreSQL 17.10:
//
//	CREATE DOMAIN waypoint AS integer CHECK (VALUE > 0);
//	CREATE DOMAIN context  AS integer;
//	CREATE TABLE t (id serial PRIMARY KEY, a waypoint NOT NULL, b context NOT NULL);
//
// "waypoint" contains "int" and "context" contains "text", so against a desired
// `a bigint, b text` both columns compared EQUAL and neither
// ALTER COLUMN ... TYPE was planned -- while the plan kept its
// DROP DOMAIN ... CASCADE. Applying it exited 0, said "Schema apply completed
// successfully", and left the table with only its id column: the CASCADE took
// the two columns and their data because nothing had converted them first
// (stokaro/ptah#1138).
//
// A domain therefore agrees only with a desired type that names the SAME
// domain. Anything else -- a base type, a different domain, a plain type that
// happens to share a substring with the name -- is a change and is reported.
//
// The rule holds when only the DESIRED side names a domain, too. A plain
// integer column against a desired schema that declares `waypoint` and types
// the column with it is a change the pinned Atlas community binary v1.3.0 also
// plans, measured on the same two databases:
//
//	ALTER TABLE "t" ALTER COLUMN "a" TYPE waypoint;
//
// where both sides of this comparator's normalization say "integer" and Ptah
// reported the schemas synced.
//
// A domain's identity is (schema, name), and the name alone is not it. Measured
// on the same server, one database holding public.status and one holding
// other.status, with a row in the table:
//
//	ptah-compat schema diff --from <public.status> --to <other.status>
//	  DROP DOMAIN IF EXISTS "status" CASCADE;      <- and no ALTER
//
// so `schema apply --auto-approve` exited 0, said "Schema apply completed
// successfully", and left the table with only its id column. Comparing the two
// halves of the identity is what makes that a reported change.
func columnTypeChange(
	genCol schemamodel.Field,
	dbCol catalog.Column,
	dbRawType, dialect string,
	types desiredTypes,
	rules schemacomparison.Columns,
) string {
	if change, owned := commonColumnTypeChange(genCol, dbCol, dbRawType, dialect, types); owned {
		return change
	}

	// A target that registers column rules compares the type itself, as YDB
	// does through its own type map.
	if rules != nil {
		return rules.TypeChange(genCol, dbCol, dbRawType)
	}
	if schemaprep.JSONHeldAsText(genCol.Type, dialect) && schemaprep.HoldsJSONText(dbRawType, dialect) {
		return ""
	}
	if nationalCharMatchesCatalog(genCol.Type, dbCol, dialect) {
		return ""
	}
	// SQLite keeps the declaration as the column's type, so a column built under the word
	// it is declared by is that column, whatever affinity the renderer would give the word.
	// Compared by affinity, a table built by hand with `boolean` is copied to a new table to
	// change nothing an application can observe.
	if comparisonOf(dialect).TypeAffinity && strings.EqualFold(strings.TrimSpace(genCol.Type), strings.TrimSpace(dbRawType)) {
		return ""
	}
	if comparisonOf(dialect).NullableTypes {
		return clickHouseColumnTypeChange(genCol, dbCol, dbRawType)
	}
	if comparisonOf(dialect).MapsPortableTypes {
		return portableColumnTypeChange(genCol, dbCol, dbRawType, dialect)
	}
	return declaredColumnTypeChange(genCol, dbRawType, dialect)
}

// storedAs reports whether the current column's type is the type the target
// stores the declared column as. A read of a server reports that type, and a
// side projected from a document reports the declared one, so the comparison
// accepts either. The two are one type where they read as one size, or where
// they are spelled alike to the byte: the values of an ENUM or SET list are
// compared as written, since a value whose case changed is another value.
func storedAs(stored, current, dialect string) bool {
	// Use the same width rules as a direct declaration. MariaDB can
	// report a display width, such as mediumint(9) for INT3.
	return stored != "" && (stored == strings.TrimSpace(current) ||
		declaredColumnTypeChange(schemamodel.Field{Type: stored}, current, dialect) == "")
}

// nationalCharMatchesCatalog recognizes the fixed-width CHAR column a server
// builds from NCHAR. MySQL and MariaDB also require the national character set:
// treating a latin1 CHAR as NCHAR would hide a real conversion.
func nationalCharMatchesCatalog(declared string, current catalog.Column, dialect string) bool {
	facts := columnFactsOf(dialect)
	if !facts.NationalCharAsChar {
		return false
	}
	typeName := strings.ToLower(strings.TrimSpace(declared))
	base, rest := typeName, ""
	if i := strings.IndexAny(typeName, "(["); i >= 0 {
		base, rest = typeName[:i], typeName[i:]
	}
	matching := "char"
	switch strings.Join(strings.Fields(base), " ") {
	case "nchar":
	case "national character", "national char":
		if facts.NationalCharCharset != "" {
			return false
		}
	case "national character varying", "national char varying", "nchar varying":
		if facts.NationalCharCharset != "" {
			return false
		}
		matching = "varchar"
	default:
		return false
	}
	if facts.NationalCharCharset != "" && !nationalCharCollationMatches(current.EffectiveCollate, facts.NationalCharCharset) {
		return false
	}
	return typeEngineOf(dialect).Same(current.RawType(), matching+rest)
}

// MySQL and MariaDB report the historical utf8 alias as utf8 or utf8mb3.
// The collation name starts with the character set, followed by an underscore.
func nationalCharCollationMatches(collation, charset string) bool {
	if charset != "utf8mb3" {
		return strings.HasPrefix(strings.ToLower(collation), strings.ToLower(charset)+"_")
	}
	lower := strings.ToLower(collation)
	return strings.HasPrefix(lower, "utf8mb3_") || strings.HasPrefix(lower, "utf8_")
}

// declaredColumnTypeChange compares a catalog type with a declared one, as written.
func declaredColumnTypeChange(genCol schemamodel.Field, dbRawType, dialect string) string {
	if comparisonOf(dialect).MapsDeclaredTypes && oracleCharacterTypeChanged(dbRawType, oracletype.Map(genCol.Type)) {
		return fmt.Sprintf("%s -> %s", dbRawType, genCol.Type)
	}
	if comparisonOf(dialect).MapsPortableTypes && sqlServerCharacterWidthChanged(dbRawType, genCol.Type) {
		return fmt.Sprintf("%s -> %s", dbRawType, genCol.Type)
	}
	// A type spelled with its size and one spelled without it name what the engine builds
	// for both, as `char` and `char(1)` do everywhere and `float` and `float(53)` do on
	// PostgreSQL. Compared as words, each plans a statement that changes nothing on every
	// run, and a person who adopted the database has no way to quiet it.
	if typeEngineOf(dialect).Same(dbRawType, genCol.Type) {
		return ""
	}
	if comparisonOf(dialect).MapsDeclaredTypes && oracletype.ServerBuilt(genCol.Type, dbRawType) {
		return ""
	}
	precision := comparisonOf(dialect).TimePrecision
	bareDeclared := genCol
	bareDeclared.Type = withoutTimePrecision(genCol.Type, precision)
	genType, dbType := normalizeColumnTypesForDialect(bareDeclared, withoutTimePrecision(dbRawType, precision), dialect)
	switch {
	case genType != dbType:
		return typeChangeText(dbRawType, genCol.Type, dbType, genType, dialect)
	case timePrecisionOf(dbRawType, precision) != timePrecisionOf(genCol.Type, precision):
		return fmt.Sprintf("%s -> %s", dbRawType, genCol.Type)
	case shouldReportSizedTypeChange(arrayElementOf(dbRawType), arrayElementOf(genCol.Type), dialect):
		return fmt.Sprintf("%s -> %s", dbRawType, genCol.Type)
	}
	return ""
}

var oracleCharacterLength = regexp.MustCompile(`(?i)^\s*(N?)(VARCHAR2|CHAR)\s*\(\s*[0-9]+\s*(CHAR|BYTE)?\s*\)\s*$`)

// oracleCharacterTypeChanged keeps apart two character types that hold the
// same number and differ in what it counts or in the character set. A length
// in bytes and one in characters are two types, and Oracle records the unit
// in CHAR_USED. NVARCHAR2(10) holds the national character set and
// VARCHAR2(10) the database's, and the shared comparison reads both by their
// length alone.
func oracleCharacterTypeChanged(current, rendered string) bool {
	old := oracleCharacterLength.FindStringSubmatch(current)
	newType := oracleCharacterLength.FindStringSubmatch(rendered)
	if old == nil || newType == nil || !strings.EqualFold(old[2], newType[2]) {
		return false
	}
	if !strings.EqualFold(old[1], newType[1]) {
		return true
	}
	return strings.EqualFold(old[3], "CHAR") != strings.EqualFold(newType[3], "CHAR")
}

// sqlServerCharacterWidthChanged distinguishes Unicode from byte-oriented
// character types. The generic type engine groups both spellings by length.
func sqlServerCharacterWidthChanged(current, rendered string) bool {
	oldFamily, oldUnicode := sqlServerCharacterFamily(current)
	newFamily, newUnicode := sqlServerCharacterFamily(rendered)
	return oldFamily != "" && oldFamily == newFamily && oldUnicode != newUnicode
}

func sqlServerCharacterFamily(typeName string) (family string, unicode bool) {
	switch sqlservertype.Base(typeName) {
	case "VARCHAR", "CHARACTER VARYING":
		return "varying", false
	case "NVARCHAR":
		return "varying", true
	case "CHAR", "CHARACTER":
		return "fixed", false
	case "NCHAR":
		return "fixed", true
	default:
		return "", false
	}
}

// typeChangeNarrows reports whether a value the column holds may not fit its declared
// type, as this engine reads the two. The raw spellings are asked rather than change,
// which may hold a normalized spelling with the precision gone. ClickHouse's change is
// the exception, since it holds the canonical types and the raw ones may not be.
func typeChangeNarrows(change, dbRawType, renderedType, dialect string) bool {
	if comparisonOf(dialect).BitStoresBoolean && strings.EqualFold(strings.TrimSpace(renderedType), "bit") &&
		typechange.IsInteger(dbRawType) {
		return true
	}
	before, after := typeChangeOperands(change, dbRawType, renderedType, dialect)
	return typeEngineOf(dialect).Narrows(before, after)
}

// columnBaseTypes are the domains a column's two types are read through
// ([typechange.Domains.Resolve]): held, the database's, for the type the
// column holds, and declared, the desired schema's with the database's
// beside them, for the type it is declared with.
type columnBaseTypes struct {
	held, declared typechange.Domains
}

// applyCodePageRounding checks both directions of a collation change between
// code page types. The cast checks character substitution and length together.
func applyCodePageRounding(diff *difftypes.ColumnDiff, current catalog.Column, rawType string, desired schemamodel.Field, dialect string) {
	if !comparisonOf(dialect).CodePageText || diff.Changes["collation"] == "" {
		return
	}
	held := heldType(current, rawType, dialect)
	written := renderedDeclaredType(desired, dialect)
	if sqlservertype.CodePageString(held) && sqlservertype.CodePageString(written) {
		diff.Rounding = &difftypes.Rounding{HeldType: held, DeclaredType: written, CodePageConversion: true}
		diff.ReverseRounding = &difftypes.Rounding{HeldType: written, DeclaredType: held, CodePageConversion: true}
	}
}

// typeChangeRounding reads the same type operands as typeChangeNarrows and
// records the rounding in each direction. A generated rollback needs the
// reverse answer because values can be inserted after the forward change.
// A domain on either side is read as its base type, the one the database
// holds for the held type and the one the desired schema declares for the
// declared type, so the records name the base types. The declared type is
// read as the server stores it first ([storedtype.Of]), so MySQL's
// BOOLEAN is the tinyint a saved plan's statements read it as. Each
// direction is read as a saved plan's statements are
// ([typechange.Engine.Conversion]): one this build cannot answer for, such as
// text converted to a number or one into a domain whose base type neither
// schema declares, is recorded Unread, and the apply or the rollback refuses
// it rather than let the server convert values nobody read. A rollback reads
// the reverse record: without its Unread, a change from real to text wrote a
// down file that converted the text back with no check, and `migrations down`
// rounded the values written since the up (stokaro/ptah#7416).
//
// A change the server refuses outright reads no values in either direction:
// the planner refuses it by name before any statement runs
// ([sqlservertype.UnalterableChange]), where a read of the rows would refuse it
// first by a cast the server cannot make, such as a rowversion read as a time.
// held is the type the column holds ([heldType]), which the planner reads too.
func typeChangeRounding(change, dbRawType, held, renderedType, dialect string, baseTypes columnBaseTypes) (forward, reverse *difftypes.Rounding) {
	if comparisonOf(dialect).MapsPortableTypes && sqlservertype.UnalterableChange(held, renderedType) != sqlservertype.Alterable {
		return nil, nil
	}
	before, after := typeChangeOperands(change, dbRawType, renderedType, dialect)
	before = baseTypes.held.Resolve(builtInsOf(dialect), before)
	after = baseTypes.declared.Resolve(builtInsOf(dialect), storedtype.Of(dialect, after))
	return conversionRounding(before, after, dialect), conversionRounding(after, before, dialect)
}

// conversionRounding is the rounding of a conversion from before to after,
// recorded Unread where this build cannot answer for the conversion
// ([typechange.Engine.Conversion]), and nil where it keeps every value.
func conversionRounding(before, after, dialect string) *difftypes.Rounding {
	if rounding := roundingForTypes(before, after, dialect); rounding != nil {
		return rounding
	}
	if _, _, unread := typeEngineOf(dialect).Conversion(builtInsOf(dialect), before, after); unread {
		return &difftypes.Rounding{HeldType: strings.TrimSpace(before), DeclaredType: strings.TrimSpace(after), Unread: true}
	}
	return nil
}

func roundingForTypes(before, after, dialect string) *difftypes.Rounding {
	loss, loses, _ := typeEngineOf(dialect).Conversion(builtInsOf(dialect), before, after)
	if !loses {
		return nil
	}
	return &difftypes.Rounding{
		Temporal:     loss.Temporal,
		HeldType:     strings.TrimSpace(before),
		DeclaredType: strings.TrimSpace(after),
	}
}

// typeChangeOperands are the spellings a rule about a type change compares: the raw ones
// rather than change, which may hold a normalized spelling with the precision gone, except
// on ClickHouse, whose change holds the canonical types where the raw ones may not be.
func typeChangeOperands(change, dbRawType, renderedType, dialect string) (before, after string) {
	if comparisonOf(dialect).NullableTypes {
		before, after, _ = strings.Cut(change, " -> ")
		return before, after
	}
	return dbRawType, renderedType
}

// heldType is the type a column holds, as the catalog spells it, for
// [difftypes.ColumnDiff.PreviousType]. In a comparison of two files the
// current side is a declaration, and on an engine whose renderer writes a
// portable name as a type of its own the column holds the type written, as
// [portableColumnTypeChange] reads it: a portable text is the NVARCHAR(MAX) it
// writes on SQL Server, which changes to image only through CONVERT, where a
// TEXT changes through varchar(max). Read as the word, the remedy would
// convert the Unicode text through varchar(max) and store ? for each character
// the code page lacks. A read of a server, which marks its side with
// [catalog.Column.TypeIsDeclaredText], holds the catalog's type.
func heldType(dbCol catalog.Column, dbRawType, dialect string) string {
	if comparisonOf(dialect).MapsPortableTypes && !dbCol.TypeIsDeclaredText {
		return strings.TrimSpace(sqlservertype.Map(dbRawType))
	}
	return strings.TrimSpace(dbRawType)
}

// renderedDeclaredType is the type the renderer writes for a declaration, on an engine
// whose renderer maps declared names. On any other engine it is the declared type.
func renderedDeclaredType(field schemamodel.Field, dialect string) string {
	switch comparison := comparisonOf(dialect); {
	case comparison.MapsDeclaredTypes:
		return oracletype.Map(field.Type)
	case comparison.MapsPortableTypes:
		// The preparation writes a type of its own for some names first: SQL Server's
		// bare VARCHAR is NVARCHAR(MAX) regardless of the declaration's case.
		effective := schemaprep.EffectiveFieldForPlatform(field, dialect)
		return sqlservertype.Declaration{Type: effective.Type, Verbatim: effective.TypeRawSQL || effective.TypeIsDeclaredText}.Rendered()
	default:
		return field.Type
	}
}

// portableColumnTypeChange compares a column with a declaration on an engine whose
// renderer writes a portable name as a type of its own. Compared as words, `datetime2`
// and `timestamp` differ, and the plan rewrites the column to the type it holds on every
// run. So a declaration matches the type the renderer writes for it.
//
// A word the server also takes as a type of its own has a second column that matches: the
// one the server builds from it. `char(5)` matches CHAR(5) and NCHAR(5), and `text` matches
// TEXT and NVARCHAR(MAX). The comparison folds NVARCHAR and VARCHAR into one family, so each
// of the two asks only about a column of its own name. VARCHAR(MAX) under `text` keeps its
// change, since the word does not build it and the renderer writes a Unicode column.
//
// A name the renderer leaves alone compares as declared. In a comparison of two files the
// current side is a declaration too, and it reads as the type it writes. A read of a server
// marks its side with [catalog.Column.TypeIsDeclaredText].
func portableColumnTypeChange(genCol schemamodel.Field, dbCol catalog.Column, dbRawType, dialect string) string {
	declared := strings.TrimSpace(genCol.Type)
	current := strings.TrimSpace(dbRawType)
	// The type the declaration writes is what matches the catalog's word, never
	// the declared word: a portable timestamp writes a DATETIME2, and the
	// catalog names a rowversion TIMESTAMP (stokaro/ptah#7504).
	written := strings.TrimSpace(renderedDeclaredType(genCol, dialect))
	if !dbCol.TypeIsDeclaredText {
		current = strings.TrimSpace(sqlservertype.Map(current))
	}
	if strings.EqualFold(written, current) {
		return ""
	}
	// Each side compares by the name the catalog reports for a type with a
	// second name: rowversion is TIMESTAMP, sysname NVARCHAR(128) and dec
	// DECIMAL. Compared as written, each planned an ALTER COLUMN on every run
	// (stokaro/ptah#7460). Both sides are types as the server reads them here.
	// The written type is what is compared with the folded current type,
	// never the declared word: in a native comparison of two files the word
	// timestamp declares a DATETIME2, and compared as a word with the folded
	// rowversion it matched (stokaro/ptah#7488).
	current = strings.TrimSpace(sqlservertype.Stored(current))
	rendered := strings.TrimSpace(sqlservertype.Stored(written))
	if strings.EqualFold(rendered, declared) {
		return declaredColumnTypeChange(genCol, current, dialect)
	}
	change := writtenColumnTypeChange(genCol, rendered, current, dialect)
	sameName := sqlservertype.Base(rendered) == sqlservertype.Base(current)
	if sameName && change == "" {
		return ""
	}
	// The column the server builds from the declared word matches only a
	// column the server built: in a comparison of two files the current side
	// is a declaration, and a TEXT declared there is not a column built by
	// hand under the word text (stokaro/ptah#7488).
	if built, named := sqlservertype.ServerBuilt(declared); named && dbCol.TypeIsDeclaredText &&
		sqlservertype.Base(built) == sqlservertype.Base(current) &&
		writtenColumnTypeChange(genCol, built, current, dialect) == "" {
		return ""
	}
	if change == "" {
		return fmt.Sprintf("%s -> %s", current, rendered)
	}
	return change
}

// writtenColumnTypeChange compares a catalog type with the type a declaration writes,
// where that is not the spelling it declares.
func writtenColumnTypeChange(genCol schemamodel.Field, written, dbRawType, dialect string) string {
	genCol.Type = written
	return declaredColumnTypeChange(genCol, dbRawType, dialect)
}

// typeEngineOf is what dialect's descriptor says a type that declares no size holds, and
// an undescribed engine for a dialect the registry does not know, such as a provider's
// ([typechange.Engine.Undescribed]), read with the readings its provider states
// ([roundingrules.Lookup]): YDB's Float is read as the 32-bit float it holds.
func typeEngineOf(dialect string) typechange.Engine {
	if !describedDialects.Get(dialect) {
		declared, _ := roundingrules.Lookup(dialect)
		return typechange.Engine{Undescribed: true, Readings: declared.Readings}
	}
	return typechange.EngineOf(comparisonOf(dialect))
}

// timeTypeRe matches a temporal type with its precision: the name, the precision, and
// what follows it, such as ` with time zone` or an array marker. MySQL's datetime and SQL
// Server's datetime2 and datetimeoffset are here for the reason timestamp is: `datetime`
// and `datetime(0)` are one type on MySQL, and `datetime2` and `datetime2(7)` one on SQL
// Server, and only a precision read apart from the name says so.
var timeTypeRe = regexp.MustCompile(`(?i)^\s*(timestamptz|timestamp|timetz|time|interval(?:\s+[a-z]+(?:\s+to\s+[a-z]+)?)?|datetime2|datetimeoffset|datetime)\s*\(\s*(\d+)\s*\)(.*)$`)

// withoutTimePrecision is a temporal type with its precision taken out, on an engine
// whose comparison reads the precision apart; see [timePrecisionOf]. Any other type
// stands as it is.
func withoutTimePrecision(typeName string, precision descriptor.TimePrecision) string {
	match := timeTypeRe.FindStringSubmatch(typeName)
	if !precision.Compared || match == nil {
		return typeName
	}
	return match[1] + match[3]
}

// timePrecisionOf is the fractional-seconds precision of a temporal type: the one it
// declares, or the engine's default. It answers the same for any other type, and for
// any type on an engine whose comparison does not read a precision, so two of those
// never differ here.
func timePrecisionOf(typeName string, precision descriptor.TimePrecision) int {
	match := timeTypeRe.FindStringSubmatch(typeName)
	if !precision.Compared || match == nil {
		return precision.Default
	}
	declared, err := strconv.Atoi(match[2])
	if err != nil {
		return precision.Default
	}
	return declared
}

// arrayElementOf is the element of an array type, whose width is the array's, and
// any other type as it stands. Both sides of a width comparison are arrays or
// neither is, since normalize.Type told the two apart already.
func arrayElementOf(typeName string) string {
	element, _ := normalize.ArrayElement(typeName)
	return element
}

// splitArrayDepth splits the trailing [] pairs off a type name.
func splitArrayDepth(typeName string) (base string, depth int) {
	for {
		trimmed, found := strings.CutSuffix(strings.TrimSpace(typeName), "[]")
		if !found {
			return typeName, depth
		}
		typeName, depth = trimmed, depth+1
	}
}

// domainIdentity is what a domain IS on an engine outside the PostgreSQL
// family, such as Oracle: the schema that holds it and its own name, both
// case-folded; [createdTypeChange] compares the types of that family. An empty schema means "not said, and nothing here can
// resolve it" -- never "the default schema", which is a value this type carries
// spelled out.
type domainIdentity struct {
	schema string
	name   string
}

// foldDomainPart canonicalizes one half of an identity. The server folds an
// unquoted identifier on the way in, so the catalog spelling and the spelling a
// schema author typed differ in case and name one domain.
func foldDomainPart(value string) string {
	return strings.ToLower(unquoteIdentifier(value))
}

// dbColumnDomainIdentity returns the identity of the DOMAIN a database column
// is declared with, and false when its declared type is not a domain.
//
// DomainName/DomainSchema are the fact: information_schema records them for
// exactly the columns whose declared type is a domain, and nothing else in a
// column's catalog row separates a domain from a plain column of the same base
// type. They are read together, because half an identity is not one: a
// comparator holding only "status" for a column of public.status calls it equal
// to a desired other.status, reports no change, and lets the plan's
// DROP DOMAIN ... CASCADE take the column (stokaro/ptah#1138).
//
// FormattedType is the server's own format_type of the same domain. It is
// consulted for the schema qualifier the server writes when the search path
// forces one, and it still counts on its own, because a caller may carry it
// without the catalog columns and because the failure it guards is destructive
// while its cost is not: reading a spelling as an identity can only ever REPORT
// a change that normalization would have folded away, never hide one. The one
// shapes it must not claim are an array and an interval that keeps some of its fields,
// whose spellings are types rather than identifiers -- and format_type spells every array
// with a trailing "[]", including an array of a domain, while a column whose declared
// type IS a domain is spelled with the domain's own name.
func dbColumnDomainIdentity(dbCol catalog.Column) (domainIdentity, bool) {
	qualifier, spelled := domainColumnSpelling(dbCol)
	if name := foldDomainPart(dbCol.DomainName); name != "" {
		schema := foldDomainPart(dbCol.DomainSchema)
		if schema == "" {
			schema = foldDomainPart(qualifier)
		}
		return domainIdentity{schema: schema, name: name}, true
	}
	if name := foldDomainPart(spelled); name != "" {
		return domainIdentity{schema: foldDomainPart(qualifier), name: name}, true
	}
	return domainIdentity{}, false
}

// domainColumnSpelling splits the server's own spelling of a domain column's
// declared type, and returns an empty name for every column that has none --
// including an array, whose spelling is a type, and an interval that keeps some of its
// fields, which the catalog spells no other way.
func domainColumnSpelling(dbCol catalog.Column) (schema, name string) {
	formatted := strings.TrimSpace(dbCol.FormattedType)
	if formatted == "" || strings.HasSuffix(formatted, "[]") || typechange.IsTemporal(formatted) {
		return "", ""
	}
	return splitQualifiedTypeName(formatted)
}

// desiredDomainIdentities indexes, by folded bare name, the domains the desired
// schema declares. It is what lets the comparator see a domain on the side
// where a type is only a string: schemamodel.Field carries a type name and nothing
// that says the name belongs to a domain.
//
// The index is by BARE name because that is how a column references a domain
// declared in the same schema, and its value carries the declared schema so an
// unqualified reference resolves to the domain it actually names rather than to
// any domain of that name. A name two declarations share is left unresolved:
// which one an unqualified reference means is a search-path question this
// comparator has no answer for, and guessing one would be the miss again.
//
// semantics.DefaultSchema is the explicit default rule. A domain declared with
// no schema of its own lives in the schema the connection reads, which is the
// same schema the database side reports for it.
func desiredDomainIdentities(
	desired *schemamodel.Database,
	semantics identifier.Semantics,
) map[string]domainIdentity {
	if desired == nil {
		return nil
	}
	identities := make(map[string]domainIdentity)
	ambiguous := make(map[string]struct{})
	declare := func(declaredSchema, declaredName string) {
		name := foldDomainPart(declaredName)
		if name == "" {
			return
		}
		schema := foldDomainPart(declaredSchema)
		if schema == "" {
			schema = foldDomainPart(semantics.DefaultSchema)
		}
		if declared, seen := identities[name]; seen && declared.schema != schema {
			ambiguous[name] = struct{}{}
		}
		identities[name] = domainIdentity{schema: schema, name: name}
	}
	// A domain is a feature owner's object, and a column typed by one is
	// compared by the domain it names.
	for _, defined := range schemaext.DefinedTypes(desired.FeatureObjects) {
		if defined.ID.Kind == objectidentity.KindDomain {
			declare(defined.ID.Schema.Authored(), defined.ID.Name.Source)
		}
	}
	for name := range ambiguous {
		identities[name] = domainIdentity{name: name}
	}
	return identities
}

// desiredColumnDomainIdentity returns the identity a desired column type names,
// and whether the desired schema declares that name as a domain.
//
// A qualified spelling says its own schema. An unqualified one is resolved
// through the declaration when there is exactly one, and otherwise left with an
// empty schema -- the search path decides it, and this comparator does not read
// the search path.
func desiredColumnDomainIdentity(
	genType string,
	desiredDomains map[string]domainIdentity,
) (domainIdentity, bool) {
	schema, bare := splitQualifiedTypeName(strings.TrimSpace(genType))
	identity := domainIdentity{schema: foldDomainPart(schema), name: foldDomainPart(bare)}
	if identity.name == "" {
		return identity, false
	}
	declared, isDomain := desiredDomains[identity.name]
	if isDomain && identity.schema == "" {
		identity.schema = declared.schema
	}
	return identity, isDomain
}

// domainIdentitiesMatch reports whether two identities name one domain.
//
// Both halves must agree when both are known. An empty schema on either side is
// a spelling that did not say and that nothing resolved, which the search path
// decides at the server; it is matched by name so that a database compared
// against itself stays synced. Two DIFFERENT schemas name two different
// domains and never agree -- that is the half whose absence lost a column.
func domainIdentitiesMatch(dbDomain, desiredDomain domainIdentity) bool {
	if dbDomain.name == "" || desiredDomain.name == "" {
		return false
	}
	if dbDomain.name != desiredDomain.name {
		return false
	}
	return dbDomain.schema == "" || desiredDomain.schema == "" ||
		dbDomain.schema == desiredDomain.schema
}

// splitQualifiedTypeName splits schema.name and drops the quotes PostgreSQL
// writes around an identifier that needs them.
func splitQualifiedTypeName(name string) (schema, bare string) {
	schema, bare = cutTypeQualifier(name)
	return unquoteIdentifier(schema), unquoteIdentifier(bare)
}

// cutTypeQualifier cuts a type name at the dot after its schema, and leaves the
// quotes of both parts. A dot inside quotes belongs to the part it is in: a
// type named "dom.v" has no schema.
func cutTypeQualifier(name string) (schema, bare string) {
	quoted, dot := false, -1
	for i := range len(name) {
		switch {
		case name[i] == '"':
			quoted = !quoted
		case name[i] == '.' && !quoted:
			dot = i
		}
	}
	if dot < 0 {
		return "", name
	}
	return name[:dot], name[dot+1:]
}

func unquoteIdentifier(name string) string {
	return strings.Trim(strings.TrimSpace(name), `"`)
}

// renderedDefaultForDialect answers the default the renderer would write, where
// that differs from the declared one.
//
// Two dialects need it, and both for booleans.
//
// Oracle has no boolean: BOOLEAN becomes NUMBER(1) there, so a column declared
// `default="true"` is written as `DEFAULT 1` and read back as `1`. Comparing
// the declared `true` against the catalog's `1` reported a default change on a
// column that matched, on every run.
//
// SQLite has no boolean either, and stores what the affinity converts: writing
// `DEFAULT 'true'` on a numeric column stored the TEXT "true" rather than 1,
// so the renderer writes the number (stokaro/ptah#2092) and the comparison has
// to read the declaration the same way.
//
// It is the same question the type comparison asks one function above -- not
// "are these the same word" but "would rendering this declaration produce what
// the catalog holds" -- and it is answered by the renderer's own mapping rather
// than a second copy of it.
func renderedDefaultForDialect(declaredDefault, declaredType, dialect string) string {
	switch comparison := comparisonOf(dialect); {
	case comparison.MapsDeclaredTypes:
		if base := oracletype.Base(declaredType); base != "BOOLEAN" && base != "BOOL" {
			return declaredDefault
		}
		declaredDefault = strings.Trim(strings.TrimSpace(declaredDefault), "'")
	case comparison.TypeAffinity:
		// The affinity decides, because the affinity is what SQLite converts
		// by. A TEXT or BLOB column keeps the characters, so `true` there is
		// the word rather than the number.
		switch normalize.SQLiteAffinity(declaredType) {
		case "TEXT", "BLOB":
			return declaredDefault
		}
	default:
		return declaredDefault
	}
	switch strings.ToLower(strings.TrimSpace(declaredDefault)) {
	case "true":
		return "1"
	case "false":
		return "0"
	}
	return declaredDefault
}

func normalizeColumnTypesForDialect(
	genCol schemamodel.Field,
	dbType, dialect string,
) (generatedType, databaseType string) {
	genType := genCol.Type
	switch comparison := comparisonOf(dialect); {
	case comparison.TypeAffinity:
		// SQLite stores the declaration and never resolves it, so two spellings
		// are the same type exactly when they yield the same AFFINITY. Comparing
		// the canonical spellings instead reported a change between
		// `VARCHAR(80)` and `TEXT`, and the plan that followed rebuilt the whole
		// table to change nothing an application can observe
		// (stokaro/ptah#2040).
		//
		// The declared side is asked in the spelling the RENDERER would write,
		// which is what the question has always been here: a Go schema saying
		// BOOLEAN produces an INTEGER column, so its affinity is INTEGER and
		// not the NUMERIC that `BOOLEAN` would give. A type a catalog stored
		// verbatim is written as it stands and keeps its own affinity.
		return normalize.SQLiteAffinity(schemaprep.WrittenSQLiteType(genCol)),
			normalize.SQLiteAffinity(dbType)
	case comparison.MapsDeclaredTypes:
		// Oracle has no counterpart for most declared type names, so the
		// declaration and the catalog never agree on the spelling: a declared
		// TEXT is a CLOB, an INT is a NUMBER(10), a BOOLEAN is a NUMBER(1).
		// Comparing them raw reported an ALTER for every column of a database
		// Ptah had just built from that declaration.
		//
		// The declared side goes through the same mapping the renderer writes,
		// which is what makes the two comparable: the question the comparison
		// has to answer is not "are these the same word" but "would rendering
		// this declaration produce the type the catalog holds".
		return normalize.Type(oracletype.Map(genType)), normalize.Type(dbType)
	case comparison.CatalogTypeNames:
		return normalize.Type(cockroachCatalogTypeName(genType)), normalize.Type(cockroachCatalogTypeName(dbType))
	default:
		return normalize.Type(genType), normalize.Type(dbType)
	}
}

// cockroachCatalogTypeName spells a CockroachDB type by the name its catalog
// reports for it, where the two differ.
//
// CockroachDB names its string and byte types STRING and BYTES and reports them
// as text and bytea: measured on v26.3.2, a column declared STRING reads back
// as text, STRING[] as text[], and BYTES as bytea. Compared as declared, each
// planned ALTER COLUMN ... TYPE to the type the column had, on every run
// (stokaro/ptah#4059). A sized STRING(n) is not folded: it is a text column
// with a width, read back as STRING(n), not the varchar(n) it resembles. Measured on
// v26.3.5, BLOB reads back as bytea and JSON as jsonb too.
func cockroachCatalogTypeName(typeName string) string {
	base, depth := splitArrayDepth(typeName)
	switch strings.ToLower(strings.TrimSpace(base)) {
	case "string":
		base = "text"
	case "bytes", "blob":
		base = "bytea"
	case "json":
		base = "jsonb"
	default:
		return typeName
	}
	return base + strings.Repeat("[]", depth)
}

// resolvedDeclaredType is the type a server builds for a declaration, where it
// resolves the declared spelling through a session setting rather than by its
// name.
//
// CockroachDB is the case: [cockroachtype.Resolve] says which width it builds a
// declared INT or INTEGER with. Taken at PostgreSQL's width, a declared
// `integer` differs from the INT8 the same statement built, and the plan
// carries an ALTER COLUMN ... TYPE on every run (stokaro/ptah#3922). So the
// declaration is compared as the width the server gives it. goschematodb asks
// the same function when it describes a declared schema as a read would, so a
// schema file compared with itself agrees with itself.
//
// defaultIntSize is 0 where no connection read the setting. Every other
// dialect's declaration is returned unchanged.
func resolvedDeclaredType(declared, dialect string, defaultIntSize int) string {
	if !comparisonOf(dialect).CatalogTypeNames {
		return declared
	}
	return cockroachtype.Resolve(declared, defaultIntSize)
}

// typeChangeText spells a reported type change for a person reading the plan.
//
// The normalized forms are what the comparison DECIDED on and they are usually
// the more useful of the two -- `varchar -> text` says the category changed
// without a width in the way. On SQLite they are affinities, and an operator
// told `NUMERIC -> INTEGER` has to work out which of their columns that was,
// so there the raw spellings are reported instead (stokaro/ptah#2040).
func typeChangeText(dbRawType, genRawType, dbNormalized, genNormalized, dialect string) string {
	if comparisonOf(dialect).TypeAffinity {
		return fmt.Sprintf("%s -> %s", strings.TrimSpace(dbRawType), strings.TrimSpace(genRawType))
	}
	return fmt.Sprintf("%s -> %s", dbNormalized, genNormalized)
}

// clickHouseColumnTypeChange compares a ClickHouse column's type as the
// server stores it, width included.
//
// The generic comparison folds every type whose name contains "int" to
// "integer" and asks about width in SQL's terms, where Int8 is PostgreSQL's
// 64-bit int8. A live Int32 against a declared Int64 recorded no change that
// way, and neither did UInt8 against UInt16 or Int32 against UInt32
// (stokaro/ptah#4105). Measured on 24.10 and 26.9, the server takes
// `MODIFY COLUMN d Int64` over an Int32 and keeps every value.
//
// Each side is spelled the way the renderer writes it: as it stands when it
// came verbatim from a catalog or from sql(), and through [chtype.Map]
// otherwise. The current side is asked too, because a file-to-file comparison
// hands it a declaration rather than a catalog type. The two spellings are
// then compared as [chtype.Canonical] keys, so a name the server stores under
// another, Decimal32(2) for Decimal(9, 2), is not a change.
//
// Nullability is compared on its own, so an outer Nullable is taken off both
// sides first: a declaration that writes Nullable(Int64) and one that writes
// Int64 with the nullable flag set ask for the same type.
func clickHouseColumnTypeChange(genCol schemamodel.Field, dbCol catalog.Column, dbRawType string) string {
	declared := strings.TrimSpace(genCol.Type)
	if !genCol.TypeIsDeclaredText && !genCol.TypeRawSQL {
		declared = clickHouseMappedType(declared)
	}
	current := strings.TrimSpace(dbRawType)
	if !dbCol.TypeIsDeclaredText {
		current = clickHouseMappedType(current)
	}
	declared, current = chtype.StripNullable(declared), chtype.StripNullable(current)
	if chtype.Canonical(declared) == chtype.Canonical(current) {
		return ""
	}
	return fmt.Sprintf("%s -> %s", current, declared)
}

// clickHouseMappedType is the type the ClickHouse renderer writes for a
// portable declaration. A type the map refuses is compared as written.
func clickHouseMappedType(declared string) string {
	mapping, err := chtype.Map(declared)
	if err != nil {
		return declared
	}
	return mapping.Type
}

// shouldReportSizedTypeChange reports a within-category change that the type
// normalizer folds away — a change in integer width, string length, or decimal
// precision, in either direction. Narrowing (e.g. BIGINT -> INTEGER) can lose
// data; widening (e.g. INTEGER -> BIGINT, VARCHAR(50) -> VARCHAR(100)) cannot,
// but it is still a real ALTER that a database built directly from the desired
// schema would carry, so both are reported. The SQLite guard suppresses these
// for SQLite's type affinity, where such distinctions do not exist.
func shouldReportSizedTypeChange(dbType, genType, dialect string) bool {
	// A temporal type's precision is not a width. An engine that compares it declares
	// so ([descriptor.TimePrecision]) and has compared it by now, and an engine that
	// does not leaves it alone: SQLite stores the declaration without reading it.
	if typechange.IsTemporal(dbType) && typechange.IsTemporal(genType) {
		return false
	}
	if comparisonOf(dialect).TypeAffinity {
		return false
	}
	// The families and the sizes of `int unsigned` and `int unsigned zerofill`
	// are one, and the server pads the values of the second alone.
	if typechange.HasZeroFill(dbType) != typechange.HasZeroFill(genType) {
		return true
	}
	engine := typeEngineOf(dialect)
	// The suppression Oracle needs, and it compares the FULL rendered type
	// rather than the normalized one.
	//
	// normalize.Type strips the width, which is what SQLite's arm above wants:
	// there, type affinity means a width is not a type distinction at all.
	// Using it here suppressed real width changes -- a declared VARCHAR(200)
	// against a catalog VARCHAR2(400) normalizes to one string, so an ALTER
	// that a database built from the declaration would carry stopped being
	// reported. Comparing what the renderer would actually write keeps the
	// suppression to the case it is for: a declaration that already produces
	// exactly the catalog's type.
	if comparisonOf(dialect).MapsDeclaredTypes {
		// The declaration is asked in the renderer's spelling on both counts.
		// typechange compares type FAMILIES, and it has no reading of a
		// declared VARCHAR against a catalog VARCHAR2 -- so without the
		// mapping it answered neither narrowing nor widening, and a width
		// change went unreported in either direction.
		rendered := oracletype.Map(genType)
		if strings.EqualFold(strings.TrimSpace(dbType), rendered) {
			return false
		}
		return engine.Narrows(dbType, rendered) || engine.Widens(dbType, rendered)
	}
	return engine.Narrows(dbType, genType) || engine.Widens(dbType, genType)
}

func normalizeTablePrimaryKeyColumn(genCol schemamodel.Field, dbCol catalog.Column, dialect string) schemamodel.Field {
	if primaryKeyImpliesNotNull(dialect) {
		genCol.Nullable = false
	}
	genCol.Primary = dbCol.IsPrimaryKey
	return genCol
}

func columnInTablePrimaryKey(table schemamodel.Table, column string) bool {
	return slices.Contains(tablePrimaryKeyColumns(table), column)
}

// columnInDeclaredPrimaryKey reports whether a PRIMARY KEY constraint of table
// covers the column. The key is compared as a constraint, as the table's own
// key is, so the column is normalized like one of the table's key columns.
// Compared on the column, the key the database holds reads as the column's
// own, and every plan changes `primary_key: true -> false` (stokaro/ptah#3959).
func columnInDeclaredPrimaryKey(desired *schemamodel.Database, table schemamodel.Table, column string) bool {
	for _, constraint := range desired.Constraints {
		if !strings.EqualFold(strings.TrimSpace(constraint.Type), "PRIMARY KEY") || !slices.Contains(constraint.Columns, column) {
			continue
		}
		if owner, found := constraintowner.Table(constraint, desired.Tables); found && owner.QualifiedName() == table.QualifiedName() {
			return true
		}
	}
	return false
}

func tablePrimaryKeyColumns(table schemamodel.Table) []string {
	if len(table.PrimaryKeyParts) == 0 {
		return nonEmptyNames(table.PrimaryKey)
	}
	columns := make([]string, 0, len(table.PrimaryKeyParts))
	for _, part := range table.PrimaryKeyParts {
		if name := strings.TrimSpace(part.Name); name != "" {
			columns = append(columns, name)
		}
	}
	return columns
}

// generatedExpressionIsRewritten reports that the target stores a rewrite of a
// generated column's expression rather than the text it was given.
//
// Oracle is the one such target, measured on 23.26.2.0.0 and 21.3.0.0.0: every
// column reference is quoted and upper-cased, the spaces around operators are
// dropped, and parentheses appear that the declaration did not carry --
// `CASE WHEN n > 0 AND n < 10 THEN 1 ELSE 0 END` is stored as
// `CASE  WHEN ("N">0 AND "N"<10) THEN 1 ELSE 0 END`, doubled space included.
//
// It decides what happens when nobody resolved the declaration: elsewhere the
// stored text is the declared text and a comparison is sound, and here it is
// not, so the attribute is left uncompared rather than reported as a change
// that a MODIFY would not make (stokaro/ptah#1915).
func generatedExpressionIsRewritten(dialect string) bool {
	return comparisonOf(dialect).RewritesGeneratedExpressions
}

// applyNullableChange compares nullability. On the engines that enforce it, a
// primary key column is NOT NULL whatever the field says, and the reader
// reports it that way, so the generated side is normalized to match or every
// primary key would show a permanent diff. A nullability the server derives
// ([generatedTypeDerived]) is not compared.
func applyNullableChange(colDiff *difftypes.ColumnDiff, genCol schemamodel.Field, dbCol catalog.Column, dialect string, ctx columnContext) {
	if columnFactsOf(dialect).GeneratedNullabilityImplicit && strings.TrimSpace(genCol.GeneratedExpression) != "" {
		return
	}
	genNullable := columnNullable(genCol, dialect, ctx)
	dbNullable := dbCol.IsNullable == "YES"
	if genNullable == dbNullable || generatedTypeDerived(genCol, dbCol, dialect) {
		return
	}
	colDiff.Changes["nullable"] = fmt.Sprintf("%t -> %t", dbNullable, genNullable)
	// A rule above may hold the column NOT NULL whatever the field says, and the
	// plan writes the clause from the field.
	colDiff.Desired.Nullable = genNullable
	// Empty on a column the change makes NOT NULL, whose read reports no name.
	colDiff.ReleasedNotNullConstraintName = dbCol.NotNullConstraintName
}

// generatedTypeDerived reports that the column is generated on both sides on a
// target that derives a generated column's type and nullability
// ([descriptor.Comparison.GeneratedColumnTypesDerived]). Measured on SQL Server
// 2022, `CASE WHEN amount > 0 THEN 'p' ELSE 'n' END` declared NVARCHAR(1) and
// nullable is a VARCHAR(1) NOT NULL column, and the ALTER COLUMN a comparison
// of the two plans is refused with Msg 4928.
func generatedTypeDerived(genCol schemamodel.Field, dbCol catalog.Column, dialect string) bool {
	return comparisonOf(dialect).GeneratedColumnTypesDerived &&
		strings.TrimSpace(genCol.GeneratedExpression) != "" &&
		dbCol.GeneratedExpression != nil && strings.TrimSpace(*dbCol.GeneratedExpression) != ""
}

// generatedColumnDiff compares a generated column, using the server's own
// spelling of the declaration where one was resolved.
//
// resolution is nil when nobody asked a server about this column, and non-nil
// with Resolved false when one was asked and refused the declaration. Those two
// are one case here rather than two, deliberately: neither yields a stored form
// to compare against, so on a rewriting target both leave the expression
// uncompared, and on every other target both leave today's textual comparison
// alone. An arm that separated them would be an arm nothing could reach.
//
// A resolved declaration and the catalog are two forms pg_get_expr printed, so
// they are compared byte for byte. Nothing is folded: the target's rule
// exists to bridge a declaration nobody spelled and the catalog, and a rule
// that drops a cast hides a change the cast makes. Measured on PostgreSQL 18,
// `(a < b)` and `(a::text < b::text)` over two integers are stored as two
// expressions, and with a=9 and b=10 they answer t and f. Collapsing
// whitespace would need to know where each literal ends, and `'p\'` ends at
// its second quote under standard_conforming_strings.
func generatedColumnDiff(
	genCol schemamodel.Field,
	dbCol catalog.Column,
	dialect string,
	resolution *config.GeneratedExpression,
	spelling schemacomparison.GeneratedExpressions,
) string {
	declared := genCol.GeneratedExpression
	spell := func(expression string) string { return normalizeGeneratedExpression(expression, spelling) }
	switch {
	case resolution != nil && resolution.Resolved:
		// The server's own spelling of the declaration, so the two sides are
		// compared as like with like.
		declared = resolution.Expression
		spell = strings.TrimSpace
	case generatedExpressionIsRewritten(dialect):
		// A rewriting target with no usable answer. Reporting the textual
		// difference here is what plans a MODIFY that changes nothing on every
		// run; the kind is still compared, because VIRTUAL against nothing is a
		// real change whatever the expression says.
		return generatedKindDiff(genCol, dbCol)
	}

	genExpr := spell(declared)
	dbExpr := ""
	if dbCol.GeneratedExpression != nil {
		dbExpr = spell(*dbCol.GeneratedExpression)
	}
	genKind := strings.ToUpper(strings.TrimSpace(genCol.GeneratedKind))
	dbKind := strings.ToUpper(strings.TrimSpace(dbCol.GeneratedKind))
	// MySQL 26.10 and MariaDB 12.3 store a string in the expression with a
	// backslash before a quote, and MySQL with the session's introducer, so
	// without the reading by grouping a column with a string in its
	// expression is modified on every apply. Two forms a server printed are
	// compared byte for byte, as above, and not read by grouping.
	serverSpelled := resolution != nil && resolution.Resolved
	sameExpression := genExpr == dbExpr ||
		!serverSpelled && dbCol.GeneratedExpression != nil && expressionsGroupAlike(declared, *dbCol.GeneratedExpression, dialect)
	if sameExpression && genKind == dbKind {
		return ""
	}
	return fmt.Sprintf("%s %s -> %s %s", dbKind, dbExpr, genKind, genExpr)
}

// resolvedExpression is what a server answered about the expression of a
// declared column, or nil when nobody asked one.
func resolvedExpression(answers map[string]config.GeneratedExpression, dialect, schema, table, column string) *config.GeneratedExpression {
	if entry, asked := answers[exprkey.Generated(dialect, schema, table, column)]; asked {
		return &entry
	}
	return nil
}

// generatedKindDiff compares only whether the column is generated, and how.
//
// It is what remains comparable on a rewriting target with no resolution: a
// column that stops being generated, or changes between STORED and VIRTUAL, is
// a change no spelling question can hide.
func generatedKindDiff(genCol schemamodel.Field, dbCol catalog.Column) string {
	genKind := strings.ToUpper(strings.TrimSpace(genCol.GeneratedKind))
	dbKind := strings.ToUpper(strings.TrimSpace(dbCol.GeneratedKind))
	if genKind == dbKind {
		return ""
	}
	return fmt.Sprintf("%s -> %s", dbKind, genKind)
}

// normalizeGeneratedExpression reduces a generated column's expression to the
// spelling it is compared and reported in: without surrounding space and
// redundant outer parentheses, and in the spelling spelling, the target's
// rule, gives it where the target registers one.
func normalizeGeneratedExpression(expression string, spelling schemacomparison.GeneratedExpressions) string {
	expression = normalize.Expression(expression)
	if spelling == nil {
		return expression
	}
	return spelling.Spelling(expression)
}

// removedColumn describes a column the database reported and the desired schema
// does not declare, in the shape a rollback renders it from.
//
// The description is [catalogfield.Field], the same one the conversion that
// writes a document uses, so the two cannot answer differently. What it is NOT
// given is the column's keys, and that omission is the point.
//
// A dropped column's PRIMARY KEY and FOREIGN KEY are reported by the CONSTRAINT
// comparison, which turns them back into additions in the same reversal. A
// column that also carried them would have them restored twice: measured, the
// rollback of a column with a foreign key emitted `ADD CONSTRAINT` for it once
// from the column and once from the constraint, and PostgreSQL answers the
// second with `constraint ... already exists` (stokaro/ptah#2404).
//
// The forward direction is unaffected: a DECLARED field carries its own foreign
// key, the constraint comparison reports none for it, and the column path is
// the only one that emits it.
func removedColumn(reported catalog.Column, rules schemacomparison.Columns, defaultValue *schemacomparison.ColumnDefaultReceipt) schemamodel.Field {
	field := catalogfield.Field(reported, catalogfield.Options{Columns: rules, Default: defaultValue})
	field.Primary = false
	field.Foreign = ""
	field.ForeignKeyName = ""
	field.OnDelete = ""
	field.OnUpdate = ""
	field.Deferrable = false
	field.Initially = ""
	field.ForeignKeyMatch = ""
	field.ForeignKeyNotEnforced = false
	return field
}

// sortColumns orders by the key the name list was sorted on.
// heldColumnOrder is columns in the order the table holds them, by position
// and then by name.
func heldColumnOrder(columns []catalog.Column) []catalog.Column {
	held := slices.Clone(columns)
	slices.SortStableFunc(held, func(a, b catalog.Column) int {
		return cmp.Or(cmp.Compare(a.OrdinalPosition, b.OrdinalPosition), strings.Compare(a.Name, b.Name))
	})
	return held
}

// gainedKeyNames answers the name each column of tableDiff that gains its own
// UNIQUE takes, keyed by column: a column added with UNIQUE, and a column whose
// uniqueness changes to UNIQUE. A column declaring unique_expr takes no key over
// the raw column and is left out. It is nil where no column gains a key, and on
// an engine whose naming is not measured; see [ownKeyName].
func gainedKeyNames(
	tableDiff difftypes.TableDiff, table schemamodel.Table, desired *schemamodel.Database, dialect string,
) map[string]string {
	var columns []string
	for _, field := range tableDiff.ColumnsAdded {
		if field.Unique && strings.TrimSpace(field.UniqueExpr) == "" {
			columns = append(columns, field.Name)
		}
	}
	for _, column := range tableDiff.ColumnsModified {
		_, changed := column.Changes["unique"]
		if changed && column.Desired.Unique && strings.TrimSpace(column.Desired.UniqueExpr) == "" {
			columns = append(columns, column.ColumnName)
		}
	}
	var names map[string]string
	for _, column := range columns {
		name, named := ownKeyName(desired, table, column, dialect)
		if !named {
			return nil
		}
		if names == nil {
			names = make(map[string]string, len(columns))
		}
		names[column] = name
	}
	return names
}

// applyColumnTypeReceipt records the type change an owner answers, and the
// rounding of each direction. The owner's spellings are the types its engine
// holds and receives, so they are what a change that rounds the values is read
// from; without the rounding a provider's type change never reached the value
// scan, and its server rounded every value unread.
//
// Where the owner's provider states readings for the engine's type names
// ([typechange.Engine.Readings]), a conversion this build still cannot read,
// where one type holds digits, is recorded Unread in either direction, as
// typeChangeRounding records it, and the apply or the rollback refuses it. The
// reverse record is what the down file reads: without it, YDB's Float declared
// Utf8 wrote a down file that cast the text back with no check, and
// `migrations down` cut 0.1234567891 to 0.12345679 (stokaro/ptah#7416).
// Without readings nothing tells a name the engine spells its own way from one
// whose values nobody reads, so such a conversion is planned as the owner
// answered it: recorded Unread, YDB's Int32 under Utf8, which keeps every
// value, would be refused on every engine whose provider has not stated what
// its names hold.
func applyColumnTypeReceipt(colDiff *difftypes.ColumnDiff, difference *schemacomparison.ColumnDifference, dialect string) {
	applyColumnDifference(colDiff.Changes, "type", difference)
	if difference.Relation != schemacomparison.ColumnChanged {
		return
	}
	desired := storedtype.Of(dialect, difference.Desired)
	if len(typeEngineOf(dialect).Readings) == 0 {
		colDiff.Rounding = roundingForTypes(difference.Current, desired, dialect)
		colDiff.ReverseRounding = roundingForTypes(desired, difference.Current, dialect)
		return
	}
	colDiff.Rounding = conversionRounding(difference.Current, desired, dialect)
	colDiff.ReverseRounding = conversionRounding(desired, difference.Current, dialect)
}

func applyColumnDifference(changes map[string]string, key string, difference *schemacomparison.ColumnDifference) {
	if difference.Relation == schemacomparison.ColumnChanged {
		changes[key] = fmt.Sprintf("%s -> %s", difference.Current, difference.Desired)
	}
}

// Effective nullability is authoritative only when its owner returned the
// requested receipt. In-process rules retain their existing descriptor policy.
func columnNullable(field schemamodel.Field, dialect string, ctx columnContext) bool {
	if receipt, owned := ctx.receipts[schemacomparison.ColumnNullability]; owned {
		return *receipt.Nullable
	}
	if field.Primary && primaryKeyImpliesNotNull(dialect) {
		return false
	}
	// An identity or serial column is NOT NULL on PostgreSQL and Oracle
	// whatever its definition says, so a declaration that leaves it out
	// describes the column the server built; held to its own nullability, it
	// plans DROP NOT NULL on every comparison.
	if autoincrement.NotNull(field, columnFactsOf(dialect)) {
		return false
	}
	if ctx.rules != nil && ctx.rules.AlwaysNotNull(field) {
		return false
	}
	return field.Nullable
}

func applyColumnSequence(colDiff *difftypes.ColumnDiff, genCol schemamodel.Field, dbCol catalog.Column, ctx columnContext) {
	if receipt, owned := ctx.receipts[schemacomparison.ColumnSequence]; owned {
		for _, change := range receipt.Sequence.Changes {
			colDiff.Changes[string(change.Attribute)] = fmt.Sprintf("%s -> %s", change.Current, change.Desired)
		}
		if len(receipt.Sequence.Changes) > 0 {
			colDiff.CurrentSequenceRestart = dbCol.SequenceRestart
		}
	} else if ctx.serialSequences && ctx.rules != nil {
		if changes := ctx.rules.SequenceChanges(genCol, dbCol); len(changes) > 0 {
			maps.Copy(colDiff.Changes, changes)
			colDiff.CurrentSequenceRestart = dbCol.SequenceRestart
		}
	}
}

// applyOwnedSequenceType records under sequence_type the change of the type of the
// sequence a live serial column owns, as "held -> declared", on a target whose
// sequence keeps its type when the column changes its own
// ([descriptor.Comparison.SerialSequenceType]). Left out, a column changed from
// SERIAL to BIGSERIAL reads as synced while its sequence ends at 2147483647.
//
// It is asked only where the declared column goes on drawing from that sequence: a
// serial declaration, or an identity generated BY DEFAULT, which compares equal to
// a live serial column. The server changes the sequence of a live identity column
// with the column, so there is nothing to compare there. A bound the sequence was
// given is not compared either, and ALTER SEQUENCE ... AS keeps it. A sequence an
// exclude selector names is not part of the comparison.
//
// The declared type is the one the declared serial type builds, whatever a read the
// declaration came from found: a table created from that read gets such a sequence,
// so a type a source database left behind is not written onto it. Only where both
// columns hold a sequence of the same other type is there no change, so a database
// compares equal to itself.
//
// A sequence wider than a column that keeps its type is no change either. It takes
// nothing from the column, which refuses a value it cannot hold whatever the sequence
// gives. A sequence somebody created with CREATE SEQUENCE is a bigint one over any column,
// and one with a MAXVALUE past the column's type refuses the narrower type.
func applyOwnedSequenceType(colDiff *difftypes.ColumnDiff, genCol schemamodel.Field, dbCol catalog.Column, dialect string) {
	if !comparisonOf(dialect).SerialSequenceType || dbCol.OwnedSequence == "" || dbCol.OwnedSequenceExcluded ||
		canonicalIdentity(dbCol.IdentityGeneration) != "" ||
		(!declaresColumnSequence(genCol) && !identityMatchesLiveSerial(genCol, dbCol, dialect)) {
		return
	}
	if dbCol.OwnedSequenceType != "" && dbCol.OwnedSequenceType == genCol.OwnedSequenceType {
		return
	}
	held := cmp.Or(dbCol.OwnedSequenceType, integerSequenceType(dbCol.DataType))
	declared := integerSequenceType(genCol.Type)
	if held == "" || declared == "" || held == declared {
		return
	}
	keepsColumnType := integerSequenceType(dbCol.DataType) == declared
	if keepsColumnType && !pgtypename.IntegerWidens(held, declared) {
		return
	}
	colDiff.Changes["sequence_type"] = held + " -> " + declared
	colDiff.OwnedSequence = dbCol.OwnedSequence
}

// applyDefaultNameChange records under default_name the change of the name of
// a column's default, as "held -> declared", on a target that keeps the name
// ([descriptor.Columns.NamedDefaults]), and nothing where the name holds. Only a
// name the declaration states is compared: a default declared without one
// keeps whatever name the database holds, as a description of that database
// declares it. A default the server named itself reads as unnamed, so held is
// empty for it. Both sides have to hold a default, since a default added or
// dropped carries its name with it.
func applyDefaultNameChange(changes map[string]string, genCol schemamodel.Field, dbCol catalog.Column, dialect string) {
	declared := strings.TrimSpace(genCol.DefaultConstraintName)
	declaresDefault := genCol.DefaultSet || genCol.Default != "" || genCol.DefaultExpr != ""
	if !columnFactsOf(dialect).NamedDefaults || declared == "" || !declaresDefault || dbCol.ColumnDefault == nil ||
		dbCol.DefaultConstraintName == declared {
		return
	}
	changes["default_name"] = dbCol.DefaultConstraintName + " -> " + declared
}

// updateExpression lets a target describe its automatic update clause.
// The ordinary column change carries the full declaration to MODIFY COLUMN.
func updateExpression(facets schemaext.Facets, dialect string) string {
	values, err := facets.Values()
	if err != nil {
		return ""
	} // The facet owner rejects invalid values.
	for _, v := range values {
		if source, ok := v.(interface{ UpdateExpression(string) string }); ok {
			return source.UpdateExpression(dialect)
		}
	}
	return ""
}

func applyIdentityOptions(colDiff *difftypes.ColumnDiff, genCol schemamodel.Field, dbCol catalog.Column, dialect string) {
	if comparisonOf(dialect).IdentitySequenceOptions && genCol.IdentityGeneration != "" && dbCol.IdentityGeneration != "" {
		held, heldErr := pgidentity.Parse(dbCol.RawType(), dbCol.IdentityOptions, dbCol.IdentityStart, dbCol.IdentityIncrement)
		desired, desiredErr := pgidentity.Parse(genCol.Type, genCol.IdentityOptions, genCol.IdentityStart, genCol.IdentityIncrement)
		switch {
		case heldErr != nil || desiredErr != nil:
			if dbCol.IdentityOptions != genCol.IdentityOptions {
				colDiff.Changes["identity_options"] = cmp.Or(dbCol.IdentityOptions, held.String()) + " -> " + genCol.IdentityOptions
			}
		case held != desired:
			colDiff.Changes["identity_options"] = held.String() + " -> " + desired.String()
		}
	}
}
