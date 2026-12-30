package mysql

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/featureplan"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/definer"
	"ptah.run/internal/deporder"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/indexscope"
	"ptah.run/internal/modelast"
	"ptah.run/internal/mssqlindex"
	"ptah.run/internal/mssqlkey"
	"ptah.run/internal/mssqltypes"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/oraclecollation"
	"ptah.run/internal/planner/columnchange"
	"ptah.run/internal/planner/featurehost"
	"ptah.run/internal/planner/guards"
	"ptah.run/internal/planner/keyrelease"
	"ptah.run/internal/planner/schemaprecondition"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlservertype"
	"ptah.run/internal/tablelookup"
)

const (
	// DialectName is the MySQL dialect identifier
	DialectName = "mysql"
)

// Planner implements MySQL-specific migration planning functionality.
//
// The Planner is responsible for converting schema differences into MySQL-compatible
// AST nodes that can be rendered into executable SQL statements. It handles MySQL-specific
// features like inline ENUM types, AUTO_INCREMENT columns, and proper dependency ordering.
//
// # Usage Example
//
//	planner := &mysql.Planner{}
//
//	// Schema differences from comparison
//	diff := &differtypes.SchemaDiff{
//		TablesAdded: []string{"users"},
//	}
//
//	// Target schema from Go struct parsing
//	generated := &schemamodel.Database{
//		Tables: []schemamodel.Table{
//			{Name: "users", StructName: "User"},
//		},
//		Fields: []schemamodel.Field{
//			{Name: "id", Type: "AUTO_INCREMENT", StructName: "User", Primary: true},
//		},
//	}
//
//	// Generate migration AST nodes
//	nodes, err := planner.GenerateMigrationAST(ctx, runtime, diff)
//	if err != nil {
//		return err
//	}
//
// # Thread Safety
//
// The Planner carries only an immutable capability set and is safe for
// concurrent use across multiple goroutines. Each call to
// GenerateMigrationSQL operates independently without shared state.
type Planner struct {
	// caps describes what the concrete target accepts (issue #225/#226). The
	// MySQL planner serves both MySQL and MariaDB (GetPlanner maps both here);
	// the capability set is what tells them apart — e.g. MariaDB accepts the
	// IF EXISTS guard on constraint drops, MySQL does not. The nil zero value
	// defaults to the current MySQL line preset (capability.MySQL84) via the
	// capabilities accessor, so a bare &Planner{} — the construction shown in
	// this type's own example — behaves exactly like New(). Pass an explicit
	// preset (e.g. capability.MySQLLegacy()) to restrict emissions.
	caps capability.Capabilities
	// dialect is the target conversion platform passed to modelast. It
	// defaults to mysql so the zero value and New stay backwards-identical for
	// the MySQL-family planner.
	dialect string
	// statements is the statement style. This planner reads it for one
	// decision: whether a drop carries the line comment that only describes
	// it, which the renderer writes and a descriptive comment node cannot
	// stand in for.
	statements planext.StatementStyle
}

// WithStatementStyle returns a copy of the planner that spells its statements
// in style. The receiver is not modified.
func (p *Planner) WithStatementStyle(style planext.StatementStyle) *Planner {
	cp := *p
	cp.statements = style
	return &cp
}

// describes reports whether the plan writes the comments that only describe
// its statements.
func (p *Planner) describes() bool {
	return p.statements != planext.StatementStyleExact
}

// New returns a planner configured with the current MySQL line preset
// (capability.MySQL84: 8.4+ and 9.x).
func New() *Planner {
	return NewWithCapabilities(capability.MySQL84())
}

// NewWithCapabilities returns a planner for a specific capability set — e.g.
// capability.MariaDB1011() for MariaDB targets, or a preset composed with
// Capabilities.With for a concrete server version (capability.ForServerVersion).
// The set is expected to be valid (capability.Capabilities.Validate); presets
// from the capability package always are. The set is cloned, so later
// mutations by the caller cannot affect the planner. A nil set defaults to
// the capability.MySQL84 preset.
func NewWithCapabilities(caps capability.Capabilities) *Planner {
	return NewForDialect(DialectName, caps)
}

// NewForDialect returns a planner that reuses MySQL-family ordering and
// constraint ownership while converting fields for another close-enough target
// dialect. SQL Server uses this to share the generic AST planning path while
// relying on its own renderer for T-SQL syntax.
func NewForDialect(dialect string, caps capability.Capabilities) *Planner {
	normalized := platform.NormalizeDialect(dialect)
	if normalized == "" {
		normalized = DialectName
	}
	return &Planner{caps: caps, dialect: normalized}
}

// capabilities returns the planner's capability set, defaulting the nil zero
// value to the current MySQL line preset. nil deliberately does NOT mean
// "assume nothing": an assume-nothing set would silently downgrade CHECK
// additions to warnings and re-spell CHECK drops as DROP CHECK — destructive
// surprises for a zero-value planner. Restriction must be an explicit choice.
func (p *Planner) capabilities() capability.Capabilities {
	if p.caps.Len() == 0 {
		return capability.ForDialect(p.targetDialect())
	}
	return p.caps
}

func (p *Planner) targetDialect() string {
	if p.dialect == "" {
		return DialectName
	}
	return p.dialect
}

func (p *Planner) addEnumChangeWarnings(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	if len(diff.EnumsAdded) > 0 {
		astCommentNode := ast.NewComment(fmt.Sprintf("NOTE: %s enums are handled in column definitions. New enums: %v", p.enumDialectLabel(), diff.EnumsAdded))
		result = append(result, astCommentNode)
	}
	return result
}

func (p *Planner) handleEnumModifications(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	for _, enumDiff := range diff.EnumsModified {
		if len(enumDiff.ValuesAdded) > 0 {
			astCommentNode := ast.NewComment(fmt.Sprintf("WARNING: %s enum modifications require updating each column using enum %s. Values added: %v", p.enumDialectLabel(), enumDiff.EnumName, enumDiff.ValuesAdded))
			result = append(result, astCommentNode)
		}
		if len(enumDiff.ValuesRemoved) > 0 {
			astCommentNode := ast.NewComment(fmt.Sprintf("WARNING: %s cannot remove enum values from %s without recreating or validating affected columns. Values removed: %v", p.enumDialectLabel(), enumDiff.EnumName, enumDiff.ValuesRemoved))
			result = append(result, astCommentNode)
		}
	}
	return result
}

// enumDialectLabel names the engine a refusal is about.
//
// This planner is shared by more than the MySQL family: SQL Server and Oracle
// are aliased onto it, and a refusal that names the wrong engine sends an
// operator to the wrong documentation. Every dialect aliased here needs an arm,
// because the default spells a family it may not belong to.
func (p *Planner) enumDialectLabel() string {
	switch p.targetDialect() {
	case platform.SQLServer:
		return "SQL Server"
	case platform.Oracle:
		return "Oracle"
	default:
		return "MySQL-family"
	}
}

func (p *Planner) addNewTables(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	// Phase 1: create the tables without their foreign keys, in an order where
	// a table comes after everything it references.
	//
	// Both halves read the diff and nothing else. A creation carries the
	// declaration, this table's columns and the enums they name, and the
	// ordering rules read the same three plus the document's dependency map,
	// which travels too (stokaro/ptah#2315).
	creations := diff.TablesAdded.Qualified(diff.DeclaredUserTypes, p.targetDialect()).InDependencyOrder()
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	clusteredIndexes := p.addedClusteredIndexTables(diff, semantics)
	autoIncrement := p.autoIncrementKeysOf(diff)
	for _, creation := range creations {
		astNode := modelast.FromTableWithConstraints(creation.Table, creation.Fields, creation.Enums, p.targetDialect(), creation.Constraints)
		for _, column := range astNode.Columns {
			column.ForeignKey = nil
		}
		if key := slices.IndexFunc(creation.Constraints, isPrimaryKeyConstraint); key >= 0 {
			astNode.AddConstraint(modelast.FromConstraint(creation.Constraints[key]))
		}
		// With the clustered UNIQUE in the CREATE, SQL Server assigns an
		// unspecified primary key the remaining nonclustered layout.
		if p.targetDialect() == platform.SQLServer {
			for _, constraint := range creation.Constraints {
				if constraint.Type == "UNIQUE" && clusteredConstraint(constraint.Type, constraint.Facets) {
					astNode.AddConstraint(modelast.FromConstraint(constraint))
				}
			}
		}
		if clusteredIndexes[semantics.QualifiedTableIdentityKey(creation.Name)] {
			mssqlkey.KeepClusteredIndexSlot(astNode)
		}
		autoIncrement.addToNewTable(astNode, creation)
		result = append(result, astNode)
	}

	return result
}

// isPrimaryKeyConstraint reports whether constraint is a PRIMARY KEY.
//
// The PRIMARY KEY of a table this plan creates goes inside its CREATE TABLE
// rather than into an ALTER TABLE after it. MySQL and MariaDB refuse an
// AUTO_INCREMENT column that no key of the same statement covers: measured on
// MySQL 26.7 and MariaDB 12.3 as `there can be only one auto column and it
// must be defined as a key`.
func isPrimaryKeyConstraint(constraint schemamodel.Constraint) bool {
	return strings.EqualFold(strings.TrimSpace(constraint.Type), "PRIMARY KEY")
}

func (p *Planner) addForeignKeyConstraintsForNewTables(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	return p.addForeignKeyConstraints(
		result,
		diff.TablesAdded.Qualified(diff.DeclaredUserTypes, p.targetDialect()).InDependencyOrder(),
		diff.DeclaredTables,
		tablelookup.ScopeOf(p.targetDialect(), diff.EffectiveIdentifierSemantics(p.targetDialect()).DefaultSchema),
	)
}

// addForeignKeyConstraints adds foreign key constraints via ALTER TABLE statements
// addForeignKeyConstraints adds foreign key constraints via ALTER TABLE
// statements, for the tables this plan creates.
//
// Each creation carries the columns whose references become constraints and the
// self-references the declaration recorded for it. What it cannot carry is the
// table a reference POINTS AT -- usually one this diff does not touch -- so the
// declared table list travels on the diff instead (stokaro/ptah#2315).
func (p *Planner) addForeignKeyConstraints(
	result []ast.Node,
	creations difftypes.TableChanges,
	declaredTables []schemamodel.Table,
	scope tablelookup.Scope,
) []ast.Node {
	for _, creation := range creations {
		result = p.addRegularForeignKeys(result, creation, declaredTables, scope)
		result = p.addSelfReferencingForeignKeys(result, creation, declaredTables, scope)
	}

	return result
}

// addRegularForeignKeys adds regular (non-self-referencing) foreign key constraints
func (p *Planner) addRegularForeignKeys(
	result []ast.Node,
	creation difftypes.TableCreation,
	declaredTables []schemamodel.Table,
	scope tablelookup.Scope,
) []ast.Node {
	table := creation.Table
	for _, field := range creation.Fields {
		if !isRegularForeignKeyField(field, table) {
			continue
		}

		parsed := schemaprep.ParseForeignKeyReference(field.Foreign)
		if parsed == nil {
			continue
		}
		fkRef := astForeignKeyReference(parsed)
		if tablelookup.ResolveReference(declaredTables, table, fkRef.Table, scope) == table.QualifiedName() {
			continue
		}
		fkRef.Table = tablelookup.WrittenReference(declaredTables, table, fkRef.Table, scope)
		withFieldForeignKeyClauses(fkRef, field)
		result = append(result, p.createForeignKeyAlterStatement(table.QualifiedName(), foreignKeyName(table.Name, field), []string{field.Name}, fkRef))
	}
	return result
}

// addSelfReferencingForeignKeys adds self-referencing foreign key constraints
func (p *Planner) addSelfReferencingForeignKeys(
	result []ast.Node,
	creation difftypes.TableCreation,
	declaredTables []schemamodel.Table,
	scope tablelookup.Scope,
) []ast.Node {
	table := creation.Table
	for _, selfRefFK := range creation.SelfReferencingForeignKeys {
		parsed := schemaprep.ParseForeignKeyReference(selfRefFK.Foreign)
		if parsed != nil {
			fkRef := astForeignKeyReference(parsed)
			fkRef.Table = tablelookup.WrittenReference(declaredTables, table, fkRef.Table, scope)
			modelast.WithSelfReferenceClauses(fkRef, selfRefFK)
			result = append(result, p.createForeignKeyAlterStatement(table.QualifiedName(), selfReferencingForeignKeyName(table.Name, selfRefFK), []string{selfRefFK.FieldName}, fkRef))
		}
	}

	return result
}

// isRegularForeignKeyField checks if a field is a regular foreign key field for the given table.
//
// A field-level foreign= annotation is a foreign key whether or not an explicit
// foreign_key_name= was supplied; when omitted the planner derives the
// conventional fk_<table>_<column> name (see foreignKeyName) so the constraint
// is actually created with a stable, named identity. MySQL in particular needs
// a known name to later emit ALTER TABLE ... DROP FOREIGN KEY for action drift
// (issue #189).
func isRegularForeignKeyField(field schemamodel.Field, table schemamodel.Table) bool {
	return field.StructName == table.StructName && field.Foreign != ""
}

// withFieldForeignKeyClauses gives fkRef what the field declares about its
// foreign key beyond the reference: the actions, the deferral, the MATCH type
// and enforcement. A reference built with fewer adds a key that checks what
// the declaration said it does not (stokaro/ptah#3853).
func withFieldForeignKeyClauses(fkRef *ast.ForeignKeyRef, field schemamodel.Field) {
	fkRef.OnDelete = field.OnDelete
	fkRef.OnUpdate = field.OnUpdate
	fkRef.Deferrable = field.Deferrable
	fkRef.Initially = field.Initially
	fkRef.Match = field.ForeignKeyMatch
	fkRef.NotEnforced = field.ForeignKeyNotEnforced
}

func astForeignKeyReference(reference *schemaprep.ForeignKeyReference) *ast.ForeignKeyRef {
	return &ast.ForeignKeyRef{
		Table:   reference.Table,
		Column:  reference.Column,
		Columns: slices.Clone(reference.Columns),
	}
}

// foreignKeyName returns the constraint name to use for a field-level foreign
// key: the explicit foreign_key_name= when set, otherwise the conventional
// fk_<table>_<column> name shared with the schemadiff comparator and the down
// path via schemaprep.GenerateForeignKeyName.
func foreignKeyName(tableName string, field schemamodel.Field) string {
	if field.ForeignKeyName != "" {
		return field.ForeignKeyName
	}
	return schemaprep.GenerateForeignKeyName(tableName, field.Name)
}

// selfReferencingForeignKeyName returns the constraint name for a
// self-referencing field-level foreign key, deriving the conventional
// fk_<table>_<field> name when foreign_key_name= was omitted.
func selfReferencingForeignKeyName(tableName string, fk schemamodel.SelfReferencingFK) string {
	if fk.ForeignKeyName != "" {
		return fk.ForeignKeyName
	}
	return schemaprep.GenerateForeignKeyName(tableName, fk.FieldName)
}

// createForeignKeyAlterStatement creates an ALTER TABLE statement for adding a foreign key constraint
func (p *Planner) createForeignKeyAlterStatement(tableName, constraintName string, columns []string, fkRef *ast.ForeignKeyRef) *ast.AlterTableNode {
	fkRef.Name = constraintName
	fkConstraint := ast.NewForeignKeyConstraint(constraintName, columns, fkRef)

	return &ast.AlterTableNode{
		Name:       tableName,
		Operations: []ast.AlterOperation{&ast.AddConstraintOperation{Constraint: fkConstraint}},
	}
}

func (p *Planner) addNewTableColumns(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	tableDiff *difftypes.TableDiff,
	semantics identifier.Semantics,
	keys autoIncrementKeys,
	taken *takeoverLedger,
) []ast.Node {
	// The TABLE still has to be declared. The column travels with the change,
	// so a field lookup here cannot fail -- but the guard is load-bearing on
	// its own: a diff naming `app.users` against a schema that declares
	// `reporting.users` must write no DDL, because the statement would apply
	// cleanly to a relation nobody declared.
	if findGeneratedTable(diff.DeclaredTables, tableDiff.TableName, semantics) == nil {
		return result
	}
	// A key over several columns the plan adds reads them all, so the statement holding it
	// holds them too.
	together := keys.gainsAKey(tableDiff)
	var joined []ast.AlterOperation
	// Where the comment does not ride with the column, it is a statement of its
	// own that can only follow the one adding the column: COMMENT ON COLUMN on
	// Oracle, sp_addextendedproperty on SQL Server. Without it the column is added
	// bare and the next comparison plans its comment again.
	var comments []ast.Node

	// The column itself is not looked up. Finding it by the table's Go STRUCT
	// name and a scan of every field in the schema is the route
	// stokaro/ptah#2315 withdrew.
	for _, column := range deporder.ColumnsForAdd(tableDiff.ColumnsAdded, p.targetDialect(), semantics) {
		targetField := &column

		{
			primaryKey, keyed := primaryKeyOfAddedColumn(diff, tableDiff.TableName, *targetField, semantics)
			if keyed {
				targetField.Primary, targetField.Nullable = false, false
			}
			columnNode := modelast.FromField(*targetField, diff.DeclaredUserTypes.Enums, p.targetDialect())
			if p.targetDialect() == platform.SQLServer {
				// The foreign key follows as a constraint with its name. SQL
				// Server reads a REFERENCES clause beside the column as another
				// one, which it names itself.
				columnNode.ForeignKey = nil
			}
			if columnNode.Comment != "" && !p.columnCommentRidesWithTheColumn() {
				comments = append(comments, &ast.AlterTableNode{
					Name:       tableDiff.TableName,
					Operations: []ast.AlterOperation{&ast.SetCommentOperation{Column: columnNode.Name, Comment: columnNode.Comment}},
				})
			}

			// Create operations list starting with ADD COLUMN
			operations := []ast.AlterOperation{&ast.AddColumnOperation{Column: columnNode}}

			keyed = keyed && p.writesKeyWithAddedColumn(diff, primaryKey, semantics)
			if keyed {
				var warnings []ast.Node
				operations, warnings = p.addKeyWithColumn(diff, primaryKey, operations, keys)
				result = append(result, warnings...)
			}

			if together {
				joined = append(joined, operations...)
				continue
			}
			if keyed {
				result = append(result, oneStatement(tableDiff.TableName, operations...))
				continue
			}

			// Generate ALTER TABLE statement with all operations
			alterNode := &ast.AlterTableNode{
				Name:       tableDiff.TableName,
				Operations: operations,
			}
			result = append(result, alterNode)
		}
	}
	if together {
		for _, column := range tableDiff.ColumnsAdded {
			if key, ok := keys.gainedBy(tableDiff.TableName, column.Name, taken); ok {
				joined = append(joined, key...)
			}
		}
		result = append(result, oneStatement(tableDiff.TableName, joined...))
	}
	return append(result, comments...)
}

// addForeignKeysForNewColumns runs after the columns and their referenced
// keys exist, including keys on other tables altered by this migration.
func (p *Planner) addForeignKeysForNewColumns(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	scope := tablelookup.ScopeOf(p.targetDialect(), semantics.DefaultSchema)
	for _, change := range diff.TablesModified {
		if len(change.ColumnsAdded) == 0 {
			continue
		}
		table := findGeneratedTable(diff.DeclaredTables, change.TableName, semantics)
		if table == nil {
			continue
		}
		for _, field := range change.ColumnsAdded {
			parsed := schemaprep.ParseForeignKeyReference(field.Foreign)
			if parsed == nil {
				continue
			}
			ref := astForeignKeyReference(parsed)
			ref.Table = tablelookup.WrittenReference(diff.DeclaredTables, *table, ref.Table, scope)
			withFieldForeignKeyClauses(ref, field)
			result = append(result, p.createForeignKeyAlterStatement(change.TableName, foreignKeyName(table.Name, field), []string{field.Name}, ref))
		}
	}
	return result
}

func (p *Planner) modifyExistingColumns(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	tableDiff *difftypes.TableDiff,
	semantics identifier.Semantics,
	holders columnKeyHolders,
	taken *takeoverLedger,
	keys autoIncrementKeys,
) ([]ast.Node, error) {
	commentRidesAlong := p.columnCommentRidesWithTheColumn()
	result, unnamedKeyDropped := p.dropUnnamedPrimaryKey(result, diff, tableDiff, semantics)
	for _, colDiff := range p.columnsWithoutKeyOwnedChanges(tableDiff.ColumnsModified, unnamedKeyDropped, removesPrimaryKeyOf(diff, tableDiff.TableName, semantics)) {
		// A column comment travels with the column on MySQL and MariaDB,
		// because MODIFY COLUMN restates the whole definition and that
		// definition carries a COMMENT clause. Oracle has no such clause, so
		// there the comment is a statement of its own -- and a column whose
		// ONLY difference is its comment gets no MODIFY at all, which matters
		// more there than anywhere: this planner's own note records that
		// Oracle's nullability clause is not idempotent, so a MODIFY that
		// changes nothing is a statement waiting to fail (stokaro/ptah#2168).
		if !commentRidesAlong {
			result = appendColumnComment(result, tableDiff.TableName, colDiff)
			if len(colDiff.Changes) == 0 {
				continue
			}
		}
		givesUpKey := keyrelease.GivesUpAutoIncrementKey(colDiff)
		colDiff, suppressColumnPrimary, nothingLeft := p.withoutChangesConstraintsMake(diff, tableDiff, colDiff, semantics)
		if nothingLeft {
			continue
		}
		if err := p.validateColumnModification(tableDiff.TableName, colDiff); err != nil {
			return result, err
		}

		// The operand the comparison carried, rather than a second resolution
		// here. The one this replaced read desired.Fields directly, with no
		// embedded-field fold, so a column declared inside an embedded struct
		// was reported as `ERROR: Could not find field definition` -- as a
		// COMMENT, in a migration that applied cleanly and left the column
		// alone (stokaro/ptah#2315).
		if colDiff.Desired.Name == "" {
			result = append(result, ast.NewComment(fmt.Sprintf(
				"ERROR: the diff carries no column definition for %s.%s", tableDiff.TableName, colDiff.ColumnName)))
			continue
		}

		field := colDiff.Desired
		if suppressColumnPrimary {
			// The statement that adds the key comes later, and the column's own
			// PRIMARY KEY no longer makes it NOT NULL here. SQL Server refuses a key
			// on a nullable column with Msg 8111.
			field.Nullable = field.Nullable && !field.Primary
			field.Primary = false
		}
		// MODIFY restates the column, and on MySQL and MariaDB a UNIQUE in it
		// asks for a unique key whatever keys the column already has: a column
		// that keeps its UNIQUE while its type changes gains a second key,
		// `x_2`, and the next comparison plans it away. So the statement says
		// UNIQUE only when this change gives the column its UNIQUE. Atlas CE
		// restates the column without it (stokaro/ptah#3857).
		if _, uniqueChanged := colDiff.Changes["unique"]; !uniqueChanged {
			field.Unique = false
		}
		// PRIMARY KEY has the same shape and a louder failure: MySQL 26.7 and
		// MariaDB 12.3 answer `MODIFY COLUMN id BIGINT PRIMARY KEY` on the key
		// column with Error 1068, "Multiple primary key defined", so no change
		// to a key column could be applied there. The statement says PRIMARY
		// KEY only when this change makes the column the key, and a key column
		// is restated NOT NULL, as the key keeps it.
		if _, primaryChanged := colDiff.Changes["primary_key"]; !primaryChanged && field.Primary && p.isMySQLFamily() {
			field.Primary = false
			field.Nullable = false
		}
		columnNode := modelast.FromField(field, diff.DeclaredUserTypes.Enums, p.targetDialect())
		startNotes := leaveOutIdentityStart(tableDiff.TableName, colDiff, columnNode)

		// Add a comment showing what changes are being made, before the
		// statement it describes: written after it, the comment would be the
		// last fragment of a plan that ends on a column change, describing
		// nothing below it (stokaro/ptah#3645).
		// Iterate the changes in sorted key order so migration output is
		// deterministic (issue #59).
		changesList := make([]string, 0, len(colDiff.Changes))
		for _, changeType := range slices.Sorted(maps.Keys(colDiff.Changes)) {
			changesList = append(changesList, fmt.Sprintf("%s: %s", changeType, colDiff.Changes[changeType]))
		}
		astCommentNode := ast.NewDescriptiveComment(fmt.Sprintf("Modify column %s.%s: %s", tableDiff.TableName, colDiff.ColumnName, strings.Join(changesList, ", ")))
		result = append(result, astCommentNode)
		result = append(result, startNotes...)

		// Generate ALTER COLUMN statements using AST
		previousDefault, defaultChanged := columnchange.PreviousDefault(colDiff)
		modify := &ast.ModifyColumnOperation{
			Column:                 columnNode,
			PreviousType:           columnchange.PreviousType(colDiff),
			TypeNarrows:            colDiff.TypeNarrows,
			TypeNarrowingKnown:     colDiff.PreviousType != "",
			RemovesCheckProtection: removesMariaDBColumnCheck(p.targetDialect(), colDiff),
			PreviousNullable:       previousColumnNullable(colDiff.Changes["nullable"]),
			HasPreviousNullable:    colDiff.Changes["nullable"] != "",
			PreviousUnique:         previousColumnNullable(colDiff.Changes["unique"]),
			HasPreviousUnique:      colDiff.Changes["unique"] != "",
			PreviousDefault:        previousDefault,
			HasPreviousDefault:     defaultChanged,
			PreviousCharset:        previousCharset(colDiff.CharsetChange),
			Charset:                newCharset(colDiff.CharsetChange),
			PreviousIdentity:       columnchange.PreviousIdentity(colDiff),
			// Stated although MODIFY restates the whole column, because the
			// statement cannot say what changed: it repeats NOT NULL on a
			// type change as on a nullability change, and migration/safety
			// reads which of the two it is from here.
			Changed:    columnchange.Properties(colDiff),
			HasChanged: true,
		}
		if p.targetDialect() == platform.SQLServer {
			result = append(result, sqlServerColumnChange(tableDiff.TableName, modify)...)
			result = append(result, sqlServerDefaultRename(tableDiff.TableName, modify, colDiff.Changes["default_name"])...)
			continue
		}
		if givesUpKey {
			result = append(result, p.keyAwayFromAutoIncrement(tableDiff.TableName, field, diff)...)
		}
		// The holders of the key's name go first, so an index the key also takes over
		// from is dropped once; see [takeoverLedger].
		drops := holders.droppedWith(tableDiff.TableName, colDiff.ColumnName, taken)
		drops = append(drops, taken.drops(colDiff.Replaces)...)
		drops = append(drops, taken.drops(primaryKeyWrittenWithItsColumn(diff, tableDiff.TableName, colDiff.ColumnName, semantics).Replaces)...)
		if key, ok := keys.gainedBy(tableDiff.TableName, colDiff.ColumnName, taken); ok {
			result = append(result, oneStatement(tableDiff.TableName, slices.Concat(drops, []ast.AlterOperation{modify}, key)...))
			continue
		}
		drops = append(drops, keys.droppedWith(tableDiff.TableName, colDiff.ColumnName, taken)...)
		if len(drops) > 0 {
			result = append(result, oneStatement(tableDiff.TableName, append(drops, modify)...))
			continue
		}
		result = append(result, &ast.AlterTableNode{Name: tableDiff.TableName, Operations: []ast.AlterOperation{modify}})
	}
	return result, nil
}

// sqlServerColumnChange plans a column change of table the way SQL Server
// takes it: modify, the ALTER COLUMN that restates the column's type,
// collation and nullability, and the column's default as a change of its own.
//
// SQL Server's ALTER COLUMN cannot carry a default, because a default is a
// constraint there rather than a property of the column. Setting or dropping
// one is an [ast.AlterColumnOperation], which the renderer spells as dropping
// the constraint and adding one.
//
// A type change needs the default out of the way first: ALTER COLUMN that
// changes the data type of a column a default is bound to answers Msg 5074,
// "The object 'DF__...' is dependent on column", so the default is dropped
// before and set again after. A longer length of the same type is accepted,
// but telling the two apart needs the declared type in the server's spelling,
// so every type change takes the drop; it costs two statements and changes
// nothing. Nullability needs no such step, since ALTER COLUMN ... NOT NULL
// leaves the default where it is. Measured on SQL Server 2022. Neither does a
// collation: measured on SQL Server 2025, ALTER COLUMN ... COLLATE succeeds
// with a default bound to the column, and fails with Msg 5074 only while a
// CHECK or an index reads it, which the column change planning moves out of
// the way as it does for a type change.
func sqlServerColumnChange(table string, modify *ast.ModifyColumnOperation) []ast.Node {
	column, changed := modify.Column, modify.Changed
	declaresDefault := column.Default != nil && (column.Default.HasLiteral() || column.Default.Expression != "")
	// A default the comparison did not report is the declared one, so the
	// live column holds a default exactly when the declaration has one.
	holdsDefault := declaresDefault
	if changed.Default {
		holdsDefault = modify.PreviousDefault != ""
	}
	alter := func(operation ast.AlterOperation) ast.Node {
		return &ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{operation}}
	}
	var nodes []ast.Node
	if holdsDefault && (changed.Type || !declaresDefault) {
		nodes = append(nodes, alter(&ast.AlterColumnOperation{
			ColumnName: column.Name,
			Action:     ast.AlterColumnDropDefault,
		}))
	}
	if changed.Type || changed.Nullability || changed.Collation {
		nodes = append(nodes, alter(modify))
	}
	if declaresDefault && (changed.Type || changed.Default) {
		nodes = append(nodes, alter(&ast.AlterColumnOperation{
			ColumnName: column.Name,
			Action:     ast.AlterColumnSetDefault,
			Default:    sqlServerSetDefault(column),
		}))
	}
	return nodes
}

// sqlServerDefaultRename renames the default of the column modify changes,
// when the comparison recorded a change of its name as "held -> declared" and
// [sqlServerColumnChange] leaves the default where it is. A default that one
// drops and adds again is added under the declared name, and takes no rename.
//
// A name a statement gave the default is renamed in place. Measured on SQL
// Server 2025 (17.0.5065.9): EXEC sp_rename N'[dbo].[df_t_code]',
// N'df_t_code2', N'OBJECT' renames a default. A default the server named
// itself reads as unnamed, so there is no held name to rename from; it is
// replaced by the same default under the declared name, through the batch
// that reads the old name from the catalog when it runs.
func sqlServerDefaultRename(table string, modify *ast.ModifyColumnOperation, change string) []ast.Node {
	held, declared, found := strings.Cut(change, " -> ")
	changed := modify.Changed
	if !found || declared == "" || changed.Type || changed.Default {
		return nil
	}
	operation := ast.AlterOperation(&ast.RenameConstraintOperation{From: held, To: declared})
	if held == "" {
		operation = &ast.AlterColumnOperation{
			ColumnName: modify.Column.Name,
			Action:     ast.AlterColumnSetDefault,
			Default:    sqlServerSetDefault(modify.Column),
		}
	}
	return []ast.Node{&ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{operation}}}
}

// sqlServerSetDefault answers the default ADD DEFAULT ... FOR sets on column.
// The statement names no type, so a literal the column's type takes as a
// number, by [sqlservertype.BareNumber], goes as an expression the renderer
// writes bare, as CREATE TABLE writes it. Quoted, DEFAULT -1 is stored as the
// string ('-1') where CREATE TABLE stored ((-1)). A literal beside a Unicode
// character type goes as the N'x' constant
// [sqlservertype.Declaration.StringLiteral] writes, as CREATE TABLE writes
// it: without the N, DEFAULT '日本' is stored as ('??').
func sqlServerSetDefault(column *ast.ColumnNode) *ast.DefaultValue {
	name := column.Default.ConstraintName
	if column.Default.HasLiteral() && sqlservertype.BareNumber(column.Type, column.Default.Value) {
		return &ast.DefaultValue{Expression: strings.TrimSpace(column.Default.Value), ConstraintName: name}
	}
	declaration := sqlservertype.Declaration{Type: column.Type, Verbatim: column.TypeIsDeclaredText || column.TypeRawSQL}
	if column.Default.HasLiteral() && declaration.Unicode() {
		return &ast.DefaultValue{Expression: declaration.StringLiteral(column.Default.Value), ConstraintName: name}
	}
	return column.Default
}

// findGeneratedTable resolves the declared table a TableDiff names.
//
// The database name and the Go struct name are two different namespaces, so they
// are tried in that order and only the first is an identifier: it goes through
// the target's identifier rules, which resolve an absent schema to the dialect's
// default (`dbo` on SQL Server) and fold case where the engine does. The struct
// name is not an identifier and is matched verbatim.
//
// The identifier half matters because the diff and the schema handed to the
// planner do not always spell the schema the same way -- the down direction
// plans against the pre-change database converted back to a goschema, which
// spells every name the way the catalog reported it. Table comparison keys
// through the same semantics, so an `==` here split what the comparator joined
// and the column DDL for that table was silently dropped from the plan.
func findGeneratedTable(
	tables []schemamodel.Table,
	tableName string,
	semantics identifier.Semantics,
) *schemamodel.Table {
	if table := objectlookup.Qualified(tables, tableName, semantics); table != nil {
		return table
	}
	for i := range tables {
		table := &tables[i]
		if table.StructName == tableName {
			return table
		}
	}
	return nil
}

func (p *Planner) validateColumnModification(tableName string, colDiff difftypes.ColumnDiff) error {
	if p.targetDialect() != platform.SQLServer {
		return nil
	}
	// ALTER COLUMN has no IDENTITY: SQL Server 2025 (17.0.5005.3) answers
	// `ALTER TABLE t ALTER COLUMN id INT IDENTITY(1,1) NOT NULL` with Msg 156,
	// "Incorrect syntax near the keyword 'IDENTITY'". An identity column is made
	// with the table or added as a new column, so the change is refused by
	// name before any statement runs.
	if change, ok := colDiff.Changes["auto_increment"]; ok {
		return &ptaherr.CapabilityError{
			Dialect: p.targetDialect(),
			Feature: "column modification",
			Err:     ptaherr.ErrUnsupportedFeature,
			Message: fmt.Sprintf(
				"SQL Server cannot add IDENTITY to an existing column or remove it from one: %s.%s changes identity %s; "+
					"create the column as a new column, or the table again, with the identity it should have",
				tableName, colDiff.ColumnName, change,
			),
		}
	}
	if err := refuseUnalterableType(tableName, colDiff); err != nil {
		return err
	}
	if err := refuseCutValues(tableName, colDiff); err != nil {
		return err
	}
	var unsupported []string
	for changeType := range colDiff.Changes {
		switch changeType {
		case "type", "nullable", "collation", "default", "default_expr", "default_name":
		default:
			unsupported = append(unsupported, changeType)
		}
	}
	if len(unsupported) == 0 {
		return nil
	}
	slices.Sort(unsupported)
	return &ptaherr.CapabilityError{
		Dialect: p.targetDialect(),
		Feature: "column modification",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf(
			"SQL Server planner only supports type, nullability, collation and default changes on %s.%s; unsupported changes: %s",
			tableName,
			colDiff.ColumnName,
			strings.Join(unsupported, ", "),
		),
	}
}

// refuseCutValues refuses a type change that cuts the values a column holds.
// One is a change to a character or binary type declared with no length,
// where a value the column holds does not fit.
// SQL Server gives such a column a length of 1 ([sqlservertype.BareLength]),
// so `ALTER COLUMN [ai] varchar` on a column that holds nvarchar(max) asks for
// varchar(1). The declaration rarely means that, since a bare varchar holds
// any length on other engines, so the plan stops before its first statement
// and names the length; declaring it, varchar(1) included, plans the change.
//
// Over a longer character or binary column the server answers a longer value
// with Msg 2628 after the plan has started. Over an int, a date or a time, and
// a few more ([sqlservertype.CutsToOne]), it stores each value cut to one
// character or byte, an int over 9 as *, and reports nothing.
//
// A date or time changed to a character type shorter than the text of its
// values is refused too ([refuseTimeTextCut]), and so is an int, smallint or
// tinyint changed to a char or varchar type shorter than the text of its
// longest value ([refuseNumberTextCut]).
func refuseCutValues(tableName string, colDiff difftypes.ColumnDiff) error {
	held, declared, found := typeChangeOf(colDiff)
	if !found {
		return nil
	}
	length, bare := sqlservertype.BareLength(declared)
	switch {
	case bare && sqlservertype.CutsToOne(held, declared):
		return bareLengthRefusal(tableName, colDiff.ColumnName, held, declared, length,
			"so the ALTER COLUMN stores each value cut to fit, or * for a number, and SQL Server reports no error")
	case bare && colDiff.TypeNarrows:
		return bareLengthRefusal(tableName, colDiff.ColumnName, held, declared, length,
			"so a longer value fails the ALTER COLUMN with Msg 2628")
	default:
		return cmp.Or(refuseTimeTextCut(tableName, colDiff.ColumnName, held, declared),
			refuseNumberTextCut(tableName, colDiff.ColumnName, held, declared),
			refuseNumberBytesCut(tableName, colDiff.ColumnName, held, declared))
	}
}

// refuseUnalterableType refuses a change SQL Server answers with an error
// after the plan has started ([sqlservertype.UnalterableChange]), and a change
// of a rowversion column's nullability, which restates the type and fails
// with Msg 4927 (measured on SQL Server 2025, NOT NULL to NULL and back). The
// type the column holds is the comparison's
// ([difftypes.ColumnDiff.PreviousType]), which the comparison reads for its
// rounding too, and the message names it as the catalog spells it
// ([typeChangeOf]). A table holds one rowversion column, and the planner drops
// no column on its own, so each remedy is a migration written by hand
// ([columnReplacement]).
func refuseUnalterableType(tableName string, colDiff difftypes.ColumnDiff) error {
	changed, _, found := strings.Cut(colDiff.Changes["type"], " -> ")
	current := cmp.Or(strings.TrimSpace(colDiff.PreviousType), strings.TrimSpace(changed))
	declared := declaredTypeOf(colDiff)
	table, column := bracketed(tableName), bracketed(colDiff.ColumnName)
	if !found {
		if _, nullability := colDiff.Changes["nullable"]; !nullability || !sqlservertype.Rowversion(declared) {
			return nil
		}
		return unalterableRefusal(tableName, colDiff.ColumnName,
			"is a rowversion, and SQL Server refuses to change the nullability of a rowversion column with Msg 4927; "+
				"drop the column and add it again, which fills it with new values, "+columnReplacement(
				fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s", table, column),
				fmt.Sprintf("ALTER TABLE %s ADD %s rowversion %s", table, column, nullabilityOf(colDiff))))
	}
	held, declared, _ := typeChangeOf(colDiff)
	var problem string
	switch sqlservertype.UnalterableChange(current, declared) {
	case sqlservertype.RowversionRetyped:
		problem = rowversionRemedy(table, colDiff, declared)
	case sqlservertype.RowversionDeclared:
		problem = fmt.Sprintf(
			"holds %s and is declared rowversion, and SQL Server refuses to change a column to a rowversion with Msg 4927; "+
				"drop the column and add a rowversion column in its place, which the server fills with new values, ", held) +
			columnReplacement(
				fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s", table, column),
				fmt.Sprintf("ALTER TABLE %s ADD %s rowversion %s", table, column, nullabilityOf(colDiff)))
	case sqlservertype.LargeObjectRetyped:
		problem = largeObjectRemedy(table, colDiff.ColumnName, held, declared,
			fmt.Sprintf("holds %s and is declared %s, and SQL Server refuses that change with Msg 4927; ", held, declared))
	case sqlservertype.ImageTypeClash:
		problem = largeObjectRemedy(table, colDiff.ColumnName, held, declared,
			fmt.Sprintf("holds %s and is declared %s, and SQL Server refuses that change with Msg 206 (operand type clash); ", held, declared))
	default:
		return nil
	}
	return unalterableRefusal(tableName, colDiff.ColumnName, problem)
}

// rowversionRemedy is the refusal of a change of a rowversion column to
// declared. A type that holds a rowversion's 8 bytes
// ([sqlservertype.HoldsRowversion]) gets the statements that copy the values
// into a new column. Any other type keeps none of them, and copied they would
// be cut, padded or refused, so the remedy says so and gives the statements
// that replace the column without its values.
func rowversionRemedy(table string, colDiff difftypes.ColumnDiff, declared string) string {
	refused := "holds a rowversion, and SQL Server refuses to change the type of a rowversion column with Msg 4928; "
	column, added := bracketed(colDiff.ColumnName), bracketed(colDiff.ColumnName+"_new")
	if !sqlservertype.HoldsRowversion(declared) {
		lost := refused + fmt.Sprintf("%s keeps no rowversion whole, so no copy keeps the values: declare bigint or binary(8) "+
			"to keep them, or give them up by dropping the column and adding one of the new type", declared)
		dropped := fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s", table, column)
		if colDiff.Desired.Nullable {
			return lost + ", which holds NULL in every row, " +
				columnReplacement(dropped, fmt.Sprintf("ALTER TABLE %s ADD %s %s NULL", table, column, declared))
		}
		// A NOT NULL column added to rows that exist needs a value for each of
		// them. Added NULL, the next plan's ALTER COLUMN ... NOT NULL fails with
		// Msg 515; the declared default is the one value the author gave.
		value, found := declaredDefaultSQL(colDiff.Desired, declared)
		if !found {
			return lost + "; the column is declared NOT NULL with no default, so nothing fills the rows it is added to: " +
				"declare a default for it, and the refusal prints the statements that give it to every row, or declare it NULL"
		}
		// A declared name goes with the default, as the renderer writes it;
		// unnamed, the server names it, and the next plan drops and adds it
		// again under the declared name.
		named := ""
		if name := colDiff.Desired.DefaultConstraintName; name != "" {
			named = "CONSTRAINT [" + strings.ReplaceAll(name, "]", "]]") + "] "
		}
		return lost + ", NOT NULL with its default, which the server gives every row, " +
			columnReplacement(dropped, fmt.Sprintf("ALTER TABLE %s ADD %s %s NOT NULL %sDEFAULT %s", table, column, declared, named, value))
	}
	statements := []string{
		fmt.Sprintf("ALTER TABLE %s ADD %s %s NULL", table, added, declared),
		fmt.Sprintf("UPDATE %s SET %s = %s", table, added, column),
		fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s", table, column),
		fmt.Sprintf("EXEC sp_rename N'%s', N'%s', N'COLUMN'", escapedLiteral(table+"."+added), escapedLiteral(colDiff.ColumnName)),
	}
	if !colDiff.Desired.Nullable {
		// The copy fills every row, since a rowversion is never NULL, so the
		// column takes the NOT NULL it is declared with once it is filled.
		statements = append(statements, fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s %s NOT NULL", table, column, declared))
	}
	return refused + fmt.Sprintf("add a column of %s, which keeps the 8 bytes of each value, copy the values, drop the rowversion "+
		"column and rename the new one, ", declared) + columnReplacement(statements...)
}

// declaredDefaultSQL is the default field declares, as SQL Server reads it in
// a column definition of type declared, and false when it declares none. An
// expression goes as written; a literal goes bare where the type takes it as
// a number and as a string constant otherwise, N'x' beside a Unicode type, as
// [sqlServerSetDefault] writes it.
func declaredDefaultSQL(field schemamodel.Field, declared string) (string, bool) {
	if expression := strings.TrimSpace(field.DefaultExpr); expression != "" {
		return expression, true
	}
	if !field.DefaultSet && field.Default == "" {
		return "", false
	}
	if sqlservertype.BareNumber(declared, field.Default) {
		return strings.TrimSpace(field.Default), true
	}
	return sqlservertype.Declaration{Type: declared, Verbatim: field.TypeIsDeclaredText}.StringLiteral(field.Default), true
}

// largeObjectRemedy is refused followed by the changes that reach declared
// ([sqlservertype.LargeObjectSteps]), or by the statements that convert the
// values where none does: the bytes of the text in the type the column holds,
// nvarchar(max) for a national type, so a character the database's code page
// lacks keeps its bytes.
func largeObjectRemedy(table, columnName, held, declared, refused string) string {
	steps, found := sqlservertype.LargeObjectSteps(held, declared)
	switch {
	case found && len(steps) == 1:
		return refused + fmt.Sprintf("declare %s in a change of its own first, then %s", steps[0], declared)
	case found:
		return refused + fmt.Sprintf("declare %s, each in a change of its own, then %s", strings.Join(steps, ", then "), declared)
	default:
		column, added := bracketed(columnName), bracketed(columnName+"_new")
		return refused + "SQL Server converts the values to bytes only through CONVERT, " + columnReplacement(
			fmt.Sprintf("ALTER TABLE %s ADD %s %s NULL", table, added, declared),
			fmt.Sprintf("UPDATE %s SET %s = CONVERT(varbinary(max), %s)", table, added, convertedText(held, column)),
			fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s", table, column),
			fmt.Sprintf("EXEC sp_rename N'%s', N'%s', N'COLUMN'", escapedLiteral(table+"."+added), escapedLiteral(columnName)))
	}
}

// convertedText is column as the text CONVERT reads it: in nvarchar(max) for a
// national type, in varchar(max) for text, and as it is for any other type.
func convertedText(held, column string) string {
	switch {
	case sqlservertype.National(held):
		return "CONVERT(nvarchar(max), " + column + ")"
	case sqlservertype.Base(held) == "TEXT":
		return "CONVERT(varchar(max), " + column + ")"
	default:
		return column
	}
}

// columnReplacement is the migration written by hand that replaces a column
// with statements: each in a batch of its own, since a batch that adds a
// column cannot name it (Msg 207), with the GO line sqlcmd and a migration
// file read between batches, followed by what the replacement does not carry.
func columnReplacement(statements ...string) string {
	return "in a migration written by hand, each statement in a batch of its own:\n" +
		strings.Join(statements, ";\nGO\n") + ";\n" +
		"The new column is the table's last, and SQL Server refuses to drop a column a default, a constraint or an index uses, " +
		"so drop those before the column and declare them again on the new one in the same migration"
}

func unalterableRefusal(tableName, column, problem string) error {
	return &ptaherr.CapabilityError{
		Dialect: platform.SQLServer,
		Feature: "column modification",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("%s.%s %s", tableName, column, problem),
	}
}

// bracketed quotes each part of a SQL Server name, schema.table or a column,
// in brackets.
func bracketed(name string) string {
	parts := strings.Split(name, ".")
	for i, part := range parts {
		parts[i] = "[" + strings.ReplaceAll(part, "]", "]]") + "]"
	}
	return strings.Join(parts, ".")
}

// escapedLiteral doubles each quote of text for a N'...' literal.
func escapedLiteral(text string) string {
	return strings.ReplaceAll(text, "'", "''")
}

// nullabilityOf is the NULL or NOT NULL the column is declared with.
func nullabilityOf(colDiff difftypes.ColumnDiff) string {
	if colDiff.Desired.Nullable {
		return "NULL"
	}
	return "NOT NULL"
}

// declaredTypeOf is the type the renderer writes for the column's declaration
// on SQL Server.
func declaredTypeOf(colDiff difftypes.ColumnDiff) string {
	effective := schemaprep.EffectiveFieldForPlatform(colDiff.Desired, platform.SQLServer)
	return sqlservertype.Declaration{Type: effective.Type, Verbatim: effective.TypeRawSQL || effective.TypeIsDeclaredText}.Rendered()
}

// typeChangeOf answers the type a SQL Server column holds and the one its
// change writes, with their sizes. The `type` entry of the change folds a
// change between two families to their names, `date -> varchar` for a
// varchar(4) declaration, so the held type is the catalog's
// ([difftypes.ColumnDiff.PreviousType]) and the declared one is what the
// renderer writes for the declaration, where the change carries them.
func typeChangeOf(colDiff difftypes.ColumnDiff) (held, declared string, found bool) {
	held, declared, found = strings.Cut(colDiff.Changes["type"], " -> ")
	if !found {
		return "", "", false
	}
	held = cmp.Or(strings.TrimSpace(colDiff.PreviousType), strings.TrimSpace(held))
	declared = strings.TrimSpace(declared)
	if strings.TrimSpace(colDiff.Desired.Type) != "" {
		declared = declaredTypeOf(colDiff)
	}
	return held, declared, true
}

// bareLengthRefusal is the refusal of a bare declared type over held, whose
// values SQL Server treats as consequence says.
func bareLengthRefusal(tableName, column, held, declared string, length int, consequence string) error {
	return &ptaherr.CapabilityError{
		Dialect: platform.SQLServer,
		Feature: "column modification",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf(
			"%s.%s is declared %s with no length, which SQL Server creates as %s(%d), and the column holds %s, "+
				"%s; declare the length the column should hold, or %s(%d) to shorten it",
			tableName, column, declared, declared, length, held, consequence, declared, length,
		),
	}
}

// refuseTimeTextCut refuses a change of a date or time column to a character
// type shorter than the longest text SQL Server writes for its values
// ([sqlservertype.TimeTextLength]). Measured on SQL Server 2025, a date under
// varchar(4) is stored as 2020 and a datetime2 under nvarchar(26) loses its
// last digit, with no error. A datetime is written in the language of the
// session that runs the change, so a length that holds the English text can
// cut the French or Bulgarian one.
//
// A datetime or smalldatetime under char or varchar is left to the plan's
// read of the rows ([sqlservertype.TextInSessionLanguage]): its text is in
// the session's language and the column counts bytes of the database's code
// page, so no length is safe for every session and database, and a check run
// in the session reads what the change does to each value.
func refuseTimeTextCut(tableName, column, held, declared string) error {
	text, isTime := sqlservertype.TimeTextLength(held)
	length, sized := sqlservertype.CharacterLength(declared)
	if !isTime || !sized || length >= text || sqlservertype.TextInSessionLanguage(held, declared) {
		return nil
	}
	return &ptaherr.CapabilityError{
		Dialect: platform.SQLServer,
		Feature: "column modification",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf(
			"%s.%s holds %s, whose values SQL Server writes as up to %d characters, and is declared %s, "+
				"so the ALTER COLUMN cuts values and SQL Server reports no error; declare a length of at least %d",
			tableName, column, held, text, declared, text,
		),
	}
}

// refuseNumberTextCut refuses a change of an int, smallint or tinyint column
// to a char or varchar type shorter than the text of the type's longest value
// ([sqlservertype.NumberTextLength]). Measured on SQL Server 2025, 1234 under
// varchar(3) is stored as *, with no error. A plan cannot know that the values
// the column holds when the change runs all fit, so it asks for the length
// every value fits in; under nchar or nvarchar the server refuses a value that
// does not fit, and the change is planned.
func refuseNumberTextCut(tableName, column, held, declared string) error {
	text, cuts := sqlservertype.NumberTextLength(held, declared)
	length, sized := sqlservertype.CharacterLength(declared)
	if !cuts || !sized || length >= text {
		return nil
	}
	return &ptaherr.CapabilityError{
		Dialect: platform.SQLServer,
		Feature: "column modification",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf(
			"%s.%s holds %s, whose values SQL Server writes as up to %d characters, and is declared %s, "+
				"so the ALTER COLUMN stores * for a value that does not fit and SQL Server reports no error; "+
				"declare a length of at least %d, or %s, which refuses a value that does not fit",
			tableName, column, held, text, declared, text, sqlservertype.NationalOf(declared),
		),
	}
}

// refuseNumberBytesCut refuses a change of an integer column to a binary or
// varbinary type shorter than the bytes the integer is stored in
// ([sqlservertype.NumberByteLength]). Measured on SQL Server 2025, 70000 under
// binary(2) is stored as 0x1170, with no error. A bare binary type is refused
// by [refuseCutValues] already.
func refuseNumberBytesCut(tableName, column, held, declared string) error {
	size, integer := sqlservertype.NumberByteLength(held)
	length, sized := sqlservertype.BinaryLength(declared)
	if !integer || !sized || length >= size {
		return nil
	}
	kept := fmt.Sprintf("the low %d bytes", length)
	if length == 1 {
		kept = "the low byte"
	}
	return &ptaherr.CapabilityError{
		Dialect: platform.SQLServer,
		Feature: "column modification",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf(
			"%s.%s holds %s, which SQL Server stores in %d bytes, and is declared %s, "+
				"so the ALTER COLUMN keeps %s of each value and SQL Server reports no error; declare a length of at least %d",
			tableName, column, held, size, declared, kept, size,
		),
	}
}

func removesMariaDBColumnCheck(dialect string, colDiff difftypes.ColumnDiff) bool {
	return dialect == platform.MariaDB && colDiff.Changes["check"] != ""
}

// withoutChangesConstraintsMake leaves out of colDiff what the plan's constraint statements
// change: a primary key a table-level entry owns, with the NOT NULL that key gives on a
// target where the key owns it ([Planner.leavesNotNullToAddedKey],
// [Planner.leavesNotNullToAddedTableKey]), and on SQL Server a
// uniqueness a UNIQUE over the column owns. suppressPrimary says the first applied, and
// nothingLeft that the column has no change of its own.
func (p *Planner) withoutChangesConstraintsMake(
	diff *difftypes.SchemaDiff,
	table *difftypes.TableDiff,
	colDiff difftypes.ColumnDiff,
	semantics identifier.Semantics,
) (kept difftypes.ColumnDiff, suppressPrimary, nothingLeft bool) {
	without := func(change string) {
		colDiff.Changes = maps.Clone(colDiff.Changes)
		delete(colDiff.Changes, change)
		nothingLeft = len(colDiff.Changes) == 0
	}
	if _, changes := colDiff.Changes["primary_key"]; changes && !gainsAutoIncrementKey(colDiff) &&
		primaryKeyColumnChangeOwnedByTableConstraint(diff, table.TableName, colDiff.ColumnName, semantics) {
		without("primary_key")
		suppressPrimary = true
		if p.leavesNotNullToAddedKey(colDiff) {
			without("nullable")
		}
	}
	if p.leavesNotNullToAddedTableKey(diff, table.TableName, colDiff, semantics) {
		without("nullable")
	}
	if _, changes := colDiff.Changes["unique"]; changes && marksUniqueFromAnyKey(p.targetDialect()) &&
		uniqueColumnChangeOwnedByConstraint(diff, table, colDiff.ColumnName, semantics) {
		without("unique")
	}
	return colDiff, suppressPrimary, nothingLeft
}

// marksUniqueFromAnyKey reports whether dialect's reader marks a column unique
// from a UNIQUE over it alone however the key was declared, so the column reads
// as changing when the plan adds or drops a named key. SQL Server's and
// Oracle's readers do; MySQL's reads a unique index the plan changes as an
// index.
func marksUniqueFromAnyKey(dialect string) bool {
	return dialect == platform.SQLServer || dialect == platform.Oracle
}

// uniqueColumnChangeOwnedByConstraint reports whether a column reads as gaining or losing
// its uniqueness because a UNIQUE over it alone, on the table, is added or dropped. The
// plan's constraint statements make that change, so there is nothing for the column to do.
// SQL Server's reader marks the column from the key, whichever way the key was declared.
func uniqueColumnChangeOwnedByConstraint(
	diff *difftypes.SchemaDiff,
	table *difftypes.TableDiff,
	column string,
	semantics identifier.Semantics,
) bool {
	over := func(columns []string) bool {
		return len(columns) == 1 && semantics.ColumnIdentityKey(columns[0]) == semantics.ColumnIdentityKey(column)
	}
	for _, added := range diff.ConstraintsAdded {
		if strings.EqualFold(added.Type, "UNIQUE") && objectlookup.Same(table.TableName, added.TableName, semantics) && over(added.Columns) {
			return true
		}
	}
	for _, removed := range diff.ConstraintsRemoved {
		if !strings.EqualFold(removed.Type, "UNIQUE") || !objectlookup.Same(table.TableName, removed.TableName, semantics) {
			continue
		}
		for _, held := range table.Current.Constraints {
			if semantics.IndexIdentityKey(held.Name) == semantics.IndexIdentityKey(removed.Name) && over(held.ColumnNamesOrDefault()) {
				return true
			}
		}
	}
	return false
}

// primaryKeyColumnChangeOwnedByTableConstraint reports whether a table-level
// PRIMARY KEY entry in the diff already owns the key this column change would
// otherwise spell inline.
//
// The two table names come from different sources and do not have to agree
// letter for letter: `ConstraintAdditionInfo.TableName` follows the constraint
// declaration, while `TableDiff.TableName` follows `genTable.QualifiedName()`.
// Comparing them with `==` answered "not owned" for a table declared `app.orders`
// whose constraint names it bare, and the planner then emitted BOTH
// `ALTER TABLE app.orders MODIFY COLUMN id INT PRIMARY KEY` and
// `ALTER TABLE orders ADD PRIMARY KEY (id)`. Measured on MySQL 9.7.1, the second
// fails with `ERROR 1068 (42000): Multiple primary key defined` -- the migration
// aborts halfway through. So the question is asked by identity, exactly as the
// column-definition lookup a few lines above already asks it.
//
// The column is compared by identity too. On Oracle a rollback adds back a key
// Oracle named over the columns the catalog holds, `ID`, while the column
// change carries the declared `id`; compared as text, the change was not
// owned and the rollback wrote a MODIFY (ID NUMBER) that changed nothing.
func primaryKeyColumnChangeOwnedByTableConstraint(
	diff *difftypes.SchemaDiff,
	tableName, columnName string,
	semantics identifier.Semantics,
) bool {
	sameColumn := func(column string) bool {
		return semantics.ColumnIdentityKey(column) == semantics.ColumnIdentityKey(columnName)
	}
	for _, info := range diff.ConstraintsAdded {
		if strings.EqualFold(info.Type, "PRIMARY KEY") &&
			objectlookup.Same(tableName, info.TableName, semantics) &&
			slices.ContainsFunc(info.Columns, sameColumn) {
			return true
		}
	}
	for _, info := range diff.ConstraintsRemoved {
		if strings.EqualFold(info.Type, "PRIMARY KEY") &&
			objectlookup.Same(tableName, info.TableName, semantics) {
			return true
		}
	}
	return false
}

// keyAwayFromAutoIncrement writes what has to run ahead of the MODIFY COLUMN of a column
// that gives up AUTO_INCREMENT and the key at once: the column NOT NULL with no
// AUTO_INCREMENT, then the key's drop; see [keyrelease.PrimaryKeysBehindAutoIncrement].
func (p *Planner) keyAwayFromAutoIncrement(table string, field schemamodel.Field, diff *difftypes.SchemaDiff) []ast.Node {
	field.Nullable = false
	result := []ast.Node{&ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{
		&ast.ModifyColumnOperation{Column: modelast.FromField(field, diff.DeclaredUserTypes.Enums, p.targetDialect())},
	}}}
	for _, info := range keyrelease.PrimaryKeysBehindAutoIncrement(diff, p.targetDialect()).Constraints {
		if objectlookup.Same(table, info.TableName, diff.EffectiveIdentifierSemantics(p.targetDialect())) {
			result = append(result, &ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{
				&ast.DropConstraintOperation{ConstraintName: info.Name, PrimaryKey: true},
			}})
		}
	}
	return result
}

// gainsAutoIncrementKey reports a column that becomes AUTO_INCREMENT and the key in
// one change. MySQL and MariaDB refuse an AUTO_INCREMENT column that is no key with
// Error 1075, so MODIFY COLUMN writes both, and the addition has no statement of its
// own; see [keyWrittenWithItsColumn].
func gainsAutoIncrementKey(column difftypes.ColumnDiff) bool {
	return column.Changes["auto_increment"] == "false -> true" && column.Changes["primary_key"] == "false -> true"
}

// keyWrittenWithItsColumn reports a key addition the MODIFY COLUMN of its one column
// has already written; see [gainsAutoIncrementKey].
func keyWrittenWithItsColumn(diff *difftypes.SchemaDiff, add difftypes.ConstraintAdditionInfo, semantics identifier.Semantics) bool {
	if len(add.Columns) != 1 {
		return false
	}
	for _, table := range diff.TablesModified {
		if !objectlookup.Same(table.TableName, add.TableName, semantics) {
			continue
		}
		for _, column := range table.ColumnsModified {
			if column.ColumnName == add.Columns[0] && gainsAutoIncrementKey(column) {
				return true
			}
		}
	}
	return false
}

// primaryKeyWrittenWithItsColumn answers the primary key addition the change of column
// on table writes, as [keyWrittenWithItsColumn] finds it, or the zero addition.
func primaryKeyWrittenWithItsColumn(diff *difftypes.SchemaDiff, table, column string, semantics identifier.Semantics) difftypes.ConstraintAdditionInfo {
	for _, add := range diff.ConstraintsAdded {
		if add.Type == "PRIMARY KEY" && len(add.Columns) == 1 && add.Columns[0] == column &&
			objectlookup.Same(add.TableName, table, semantics) && keyWrittenWithItsColumn(diff, add, semantics) {
			return add
		}
	}
	return difftypes.ConstraintAdditionInfo{}
}

// primaryKeyOfAddedColumn answers the primary key diff adds to table, where column, which table
// gains, is in it. The addition carries what the column does not: the other columns, the name
// SQL Server and Oracle keep, the access method, the settings and the comment. So the column
// is added without PRIMARY KEY, and only the addition writes the key; the servers refuse a
// second one, MySQL and MariaDB with 1068.
func primaryKeyOfAddedColumn(
	diff *difftypes.SchemaDiff,
	table string,
	column schemamodel.Field,
	semantics identifier.Semantics,
) (difftypes.ConstraintAdditionInfo, bool) {
	at := slices.IndexFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
		return column.Primary && add.Type == "PRIMARY KEY" && objectlookup.Same(add.TableName, table, semantics)
	})
	if at < 0 {
		return difftypes.ConstraintAdditionInfo{}, false
	}
	return diff.ConstraintsAdded[at], true
}

// writesKeyWithAddedColumn reports a primary key addition the ADD COLUMN of its one column
// writes. The MySQL family writes both in one statement, since an AUTO_INCREMENT column has to
// be a key from the start. A key over more columns waits for all of them.
func (p *Planner) writesKeyWithAddedColumn(diff *difftypes.SchemaDiff, add difftypes.ConstraintAdditionInfo, semantics identifier.Semantics) bool {
	return p.isMySQLFamily() && len(add.Columns) == 1 && slices.ContainsFunc(diff.TablesModified, func(table difftypes.TableDiff) bool {
		return objectlookup.Same(table.TableName, add.TableName, semantics) &&
			slices.ContainsFunc(table.ColumnsAdded, func(column schemamodel.Field) bool { return column.Primary })
	})
}

// addKeyWithColumn moves a retained column's counter and key into the same
// statement that adds their replacements. Each intermediate table would
// otherwise have two counters or no primary key.
func (p *Planner) addKeyWithColumn(diff *difftypes.SchemaDiff, add difftypes.ConstraintAdditionInfo, operations []ast.AlterOperation, keys autoIncrementKeys) ([]ast.AlterOperation, []ast.Node) {
	operations = append(operations, &ast.AddConstraintOperation{Constraint: p.primaryKeyAdditionNode(diff, add)})
	table := keys.tableKey(add.TableName)
	if !keys.stopsWithPrimary[table] {
		return operations, nil
	}
	for _, drop := range keyrelease.PrimaryKeysBehindAutoIncrement(diff, p.targetDialect()).Constraints {
		if keys.tableKey(drop.TableName) != table {
			continue
		}
		release := oneStatement(add.TableName, dropPrimaryKeyOperation(drop, p.capabilities()))
		warnings := keys.withStart(add.TableName, release)
		delete(keys.starts, table)
		delete(keys.stopsWithPrimary, table)
		return append(release.Operations, operations...), warnings
	}
	return operations, nil
}

func (p *Planner) removeColumns(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	tableDiff *difftypes.TableDiff,
	semantics identifier.Semantics,
	keys autoIncrementKeys,
	taken *takeoverLedger,
	keyColumns keyColumnDrops,
) ([]ast.Node, error) {
	if p.targetDialect() == platform.SQLServer && tableDiff.UndoesAddedColumns {
		return append(result, p.dropAddedColumns(diff, tableDiff, semantics)...), nil
	}
	if p.targetDialect() == platform.SQLServer && len(tableDiff.ColumnsRemoved) > 0 {
		return result, &ptaherr.CapabilityError{
			Dialect: p.targetDialect(),
			Feature: "column removal",
			Err:     ptaherr.ErrUnsupportedFeature,
			Message: fmt.Sprintf(
				"SQL Server planner does not support automatic DROP COLUMN for %s; write an explicit migration that drops dependent constraints and indexes first",
				tableDiff.TableName,
			),
		}
	}
	for _, column := range deporder.ColumnsForDrop(keys.columnRemovals(tableDiff), p.targetDialect(), keys.semantics) {
		// The statement that replaces the key the column is in drops it; see
		// [keyColumnDrops].
		if keyColumns.held(tableDiff.TableName, column.Name) {
			continue
		}
		alterNode := &ast.AlterTableNode{
			Name:       tableDiff.TableName,
			Operations: []ast.AlterOperation{&ast.DropColumnOperation{ColumnName: column.Name}},
		}
		drops := slices.Concat(
			keyColumns.droppedWith(tableDiff.TableName, column.Name, p.capabilities()),
			keys.droppedWith(tableDiff.TableName, column.Name, taken),
		)
		if len(drops) > 0 {
			alterNode = oneStatement(tableDiff.TableName, append(drops, alterNode.Operations...)...)
		}
		result = append(result, alterNode, droppedColumnWarning(tableDiff.TableName, column.Name))
	}
	return result, nil
}

// isMySQLFamily reports whether the target is MySQL or MariaDB, whose MODIFY
// COLUMN restates the whole column.
func (p *Planner) isMySQLFamily() bool {
	switch p.targetDialect() {
	case platform.MySQL, platform.MariaDB:
		return true
	default:
		return false
	}
}

// columnCommentRidesWithTheColumn reports whether this dialect writes a column's
// comment inside the column's definition, in ADD COLUMN and MODIFY COLUMN alike,
// so no separate statement is needed.
//
// It is a question about the SQL these engines accept, not about Ptah: MySQL
// and MariaDB have an inline COMMENT clause in a column definition, Oracle and
// SQL Server do not, and the planners share this algorithm.
func (p *Planner) columnCommentRidesWithTheColumn() bool {
	switch p.targetDialect() {
	case platform.MySQL, platform.MariaDB:
		return true
	default:
		return false
	}
}

// appendColumnComment emits a column's comment transition as a statement of its
// own, for the dialects that need one.
func appendColumnComment(result []ast.Node, table string, colDiff difftypes.ColumnDiff) []ast.Node {
	if colDiff.CommentChange == nil {
		return result
	}
	return append(result, &ast.AlterTableNode{
		Name: table,
		Operations: []ast.AlterOperation{&ast.SetCommentOperation{
			Column:     colDiff.ColumnName,
			Comment:    colDiff.CommentChange.Desired,
			HasCurrent: colDiff.CommentChange.Current != "",
		}},
	})
}

// tableCollationNode is the change of the table's default collation, with
// its default character set where that changes too, and nil where the diff
// carries none. It goes before the table's column statements: a column added
// or restated without a collation takes the table's default at the moment its
// statement runs, so a column reset to the table's collation after it takes
// the new one. The option itself leaves every existing column's collation as
// it is; [withTableCollation] joins it with the column statements that follow.
func tableCollationNode(tableDiff difftypes.TableDiff) *ast.AlterTableNode {
	change := tableDiff.CollationChange
	if change == nil {
		return nil
	}
	option := &ast.SetTableCollationOperation{Collation: change.Desired}
	if change.Charset != nil {
		option.Charset = change.Charset.Desired
	}
	return &ast.AlterTableNode{Name: tableDiff.TableName, Operations: []ast.AlterOperation{option}}
}

// withTableCollation is the in-place statements of one table, inPlace, with
// the change of its default collation that tableDiff carries joined with the
// column statements that follow it into one ALTER TABLE: the run of
// statements of the table that each add or restate a column, or set the
// table's comment, and carry no clause of their own. The statements that
// restate a column are written in the order the table holds the columns, as
// the community binary writes them; see [inHeldColumnOrder]. The comments
// that describe the statements go ahead of it, in the same order. One
// statement is what the community binary writes, and it
// matters where a column's character set changes with its table's: the server
// converts the column's values under the new default, and a value it cannot
// convert, `'x😀'` into latin1, fails the statement with Error 1366 before
// the table's default changes. As two statements, the first changes the
// default and the second fails, and the table is left half changed.
func withTableCollation(tableDiff difftypes.TableDiff, inPlace []ast.Node) []ast.Node {
	collation := tableCollationNode(tableDiff)
	if collation == nil {
		return inPlace
	}
	var (
		statements []joinedStatement
		described  []ast.Node
		joined     int
	)
	for at, node := range inPlace {
		if comment, ok := node.(*ast.CommentNode); ok {
			described = append(described, comment)
			continue
		}
		alter, ok := node.(*ast.AlterTableNode)
		if !ok || !joinsTableCollation(collation.Name, alter) {
			break
		}
		statements = append(statements, joinedStatement{comments: described, alter: alter})
		described, joined = nil, at+1
	}
	// Comments after the last statement joined stay where they are, ahead of
	// the statement they describe.
	var comments []ast.Node
	for _, statement := range inHeldColumnOrder(statements, tableDiff.Current.Table.Columns) {
		comments = append(comments, statement.comments...)
		collation.Operations = append(collation.Operations, statement.alter.Operations...)
	}
	if len(collation.Operations) > 1 {
		collation.OneStatement = slices.Clone(collation.Operations)
	}
	return slices.Concat(comments, []ast.Node{collation}, inPlace[joined:])
}

// joinsTableCollation reports whether alter, a statement on table, joins the
// change of the table's default collation: one that adds or restates columns,
// or sets the table's own comment, with no clause the statement holds for
// itself.
func joinsTableCollation(table string, alter *ast.AlterTableNode) bool {
	if alter.Name != table || len(alter.OneStatement) > 0 || alter.Algorithm != "" || alter.Lock != "" {
		return false
	}
	for _, operation := range alter.Operations {
		switch op := operation.(type) {
		case *ast.AddColumnOperation, *ast.ModifyColumnOperation:
		case *ast.SetCommentOperation:
			if op.Column != "" {
				return false
			}
		default:
			return false
		}
	}
	return len(alter.Operations) > 0
}

// previousCharset is the character set a column holds before a change of its
// collation gives it another, empty where nothing changes it.
func previousCharset(change *difftypes.CharsetChange) string {
	if change == nil {
		return ""
	}
	return change.Current
}

// newCharset is the character set a change of a column's collation gives it,
// empty where nothing changes it.
func newCharset(change *difftypes.CharsetChange) string {
	if change == nil {
		return ""
	}
	return change.Desired
}

// appendTableComment emits the table's comment transition, if it has one.
func appendTableComment(result []ast.Node, tableDiff difftypes.TableDiff) []ast.Node {
	if tableDiff.CommentChange == nil {
		return result
	}
	return append(result, &ast.AlterTableNode{
		Name: tableDiff.TableName,
		Operations: []ast.AlterOperation{&ast.SetCommentOperation{
			Comment:    tableDiff.CommentChange.Desired,
			HasCurrent: tableDiff.CommentChange.Current != "",
		}},
	})
}

// modifyExistingTables plans the column changes of every modified table.
//
// Column drops are returned separately rather than appended to result: they run
// after the trigger block, so a trigger is replaced or removed before a column
// it reads goes away (see [Planner.planTriggers]). Each half carries the
// table's header, and a table whose only change is a drop has no header in
// result.
func (p *Planner) modifyExistingTables(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	released keyrelease.Releases,
	holders columnKeyHolders,
	taken *takeoverLedger,
	keys autoIncrementKeys,
	keyColumns keyColumnDrops,
) (_, columnDrops []ast.Node, _ error) {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, tableDiff := range diff.TablesModified {
		header := ast.NewDescriptiveComment(fmt.Sprintf("Modify table: %s", tableDiff.TableName))

		// The table's own comment is a table option here, so it needs a
		// statement of its own. A column's does not: MySQL restates the whole
		// column to change anything about it, and MODIFY COLUMN already
		// carries the comment -- which is why only the table half is emitted
		// here while PostgreSQL emits both (stokaro/ptah#2168).
		inPlace := appendTableComment(nil, tableDiff)

		// Add new columns and modify existing ones
		now, later := p.behindTheirKeys(diff, tableDiff, keys, released)
		inPlace, err := p.changeColumns(inPlace, diff, &now, semantics, holders, taken, keys)
		if err != nil {
			return result, nil, err
		}
		if err = p.holdBehindTheirKeys(diff, &later, semantics, holders, taken, keys); err != nil {
			return result, nil, err
		}

		inPlace = withTableCollation(tableDiff, inPlace)

		// Remove columns (dangerous!)
		drops, err := p.removeColumns(nil, diff, &tableDiff, semantics, keys, taken, keyColumns)
		if err != nil {
			return result, nil, err
		}
		if len(inPlace) > 0 || len(drops) == 0 {
			result = append(append(result, header), inPlace...)
		}
		if len(drops) > 0 {
			columnDrops = append(append(columnDrops, header), drops...)
		}
	}
	return result, columnDrops, nil
}

// changeColumns plans the columns table gains and then the ones that change, but the changes
// an added column needs first; see [autoIncrementKeys.columnChanges].
func (p *Planner) changeColumns(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	table *difftypes.TableDiff,
	semantics identifier.Semantics,
	holders columnKeyHolders,
	taken *takeoverLedger,
	keys autoIncrementKeys,
) ([]ast.Node, error) {
	changed := *table
	if p.isMySQLFamily() {
		var err error
		if table, err = p.holdStart(diff, table, semantics, holders, taken, keys); err != nil {
			return result, err
		}
		first := *table
		first.ColumnsModified, changed.ColumnsModified = keys.columnChanges(table)
		if result, err = p.modifyExistingColumns(result, diff, &first, semantics, holders, taken, keys); err != nil {
			return result, err
		}
	}
	result = p.addNewTableColumns(result, diff, table, semantics, keys, taken)
	return p.modifyExistingColumns(result, diff, &changed, semantics, holders, taken, keys)
}

// holdStart answers table without the AUTO_INCREMENT a column gets with the primary key of a
// later statement, and records the statement that sets it in keys; see
// [Planner.startsWithPrimaryKey].
func (p *Planner) holdStart(
	diff *difftypes.SchemaDiff,
	table *difftypes.TableDiff,
	semantics identifier.Semantics,
	holders columnKeyHolders,
	taken *takeoverLedger,
	keys autoIncrementKeys,
) (*difftypes.TableDiff, error) {
	at := slices.IndexFunc(table.ColumnsModified, func(column difftypes.ColumnDiff) bool {
		return p.startsWithPrimaryKey(diff, keys, table, column)
	})
	if at < 0 {
		return p.holdStopWithPrimary(diff, table, semantics, holders, taken, keys)
	}
	others, start := splitStart(table.ColumnsModified[at])
	held := *table
	held.ColumnsModified = slices.Clone(table.ColumnsModified)
	held.ColumnsModified[at] = others
	if len(others.Changes) == 0 {
		held.ColumnsModified = slices.Delete(held.ColumnsModified, at, at+1)
	}
	waiting := *table
	waiting.ColumnsModified = []difftypes.ColumnDiff{start}
	nodes, err := p.modifyExistingColumns(nil, diff, &waiting, semantics, holders, taken, keys)
	keys.starts[keys.tableKey(table.TableName)] = nodes
	return &held, err
}

// holdStopWithPrimary puts a counter's removal in the same statement as a
// moved primary key. This avoids an intermediate committed table without a
// primary key if the replacement cannot be created.
func (p *Planner) holdStopWithPrimary(diff *difftypes.SchemaDiff, table *difftypes.TableDiff, semantics identifier.Semantics, holders columnKeyHolders, taken *takeoverLedger, keys autoIncrementKeys) (*difftypes.TableDiff, error) {
	// Column drops can change the shape of the keys they belong to. Let the
	// column-change phase release those keys before it drops their columns.
	if len(table.ColumnsRemoved) != 0 || !hasPrimaryKeyAddition(diff, table.TableName, semantics) || slices.ContainsFunc(table.ColumnsModified, startsCounting) {
		return table, nil
	}
	at := slices.IndexFunc(table.ColumnsModified, keyrelease.GivesUpAutoIncrementKey)
	if at < 0 {
		return table, nil
	}
	stop := table.ColumnsModified[at]
	stop.Changes = maps.Clone(stop.Changes)
	delete(stop.Changes, "primary_key")
	waiting := *table
	waiting.ColumnsModified = []difftypes.ColumnDiff{stop}
	nodes, err := p.modifyExistingColumns(nil, diff, &waiting, semantics, holders, taken, keys)
	keys.starts[keys.tableKey(table.TableName)] = nodes
	keys.stopsWithPrimary[keys.tableKey(table.TableName)] = true
	held := *table
	held.ColumnsModified = slices.Delete(slices.Clone(table.ColumnsModified), at, at+1)
	return &held, err
}

// affectedForeignKey identifies a foreign key that a MySQL/MariaDB column
// change forces the planner to drop before the column modifications and,
// depending on ownership, recreate afterward (issue #694).
//
// MySQL and MariaDB reject ALTER TABLE ... MODIFY on a column that participates
// in a foreign key — as either the referencing or the referenced column (MySQL
// errno 3780, MariaDB errno 1832). The recreation is driven from the schema the
// planner was handed — the target schema on the up path, the introspected
// pre-change schema on the down path — so referencing and referenced column
// types stay in lockstep and the recreated constraint cannot fail as
// incompatible. See planColumnTypeForeignKeyChanges for how the drop and re-add
// are split with the constraint machinery.
type affectedForeignKey struct {
	// table is the referencing (owning) table that carries the constraint and
	// is therefore where DROP/ADD FOREIGN KEY runs.
	table string
	// name is the constraint name.
	name string
	// columns are the local (referencing) columns.
	columns []string
	// ref describes the referenced table, columns, and referential actions.
	ref *ast.ForeignKeyRef
}

// constraintHostKey is the comparison value the DIFF carries for a constraint.
//
// It was this planner's own derivation, folding nothing on the argument that
// both spellings arrived already normalized. The criterion that comment named
// -- the diff carrying its identities rather than its spellings -- is met, so
// the derivation is gone and the carried value is the key
// (stokaro/ptah#1345, stokaro/ptah#1663).
type constraintHostKey = difftypes.ConstraintIdentity

// columnTypeForeignKeyPlan holds the foreign-key statements the planner emits
// around column changes on MySQL/MariaDB (issue #694).
//
//   - drops are the DROP FOREIGN KEY statements emitted BEFORE the column
//     modifications, for every affected foreign key that already exists.
//   - readds are the ADD CONSTRAINT ... FOREIGN KEY statements emitted AFTER the
//     modifications, only for keys the constraint machinery does not itself
//     recreate.
//   - dropped is the set of "table.name" keys already dropped here, so
//     addNewConstraints and removeConstraints suppress their own now-redundant
//     drop of the same key. MySQL accepts no IF EXISTS guard on constraint
//     drops, so a duplicate drop would abort the migration.
type columnTypeForeignKeyPlan struct {
	drops   []ast.Node
	readds  []ast.Node
	dropped map[constraintHostKey]struct{}
}

// planColumnTypeForeignKeyChanges determines which foreign keys a column change
// forces the planner to drop before the modifications and recreate afterward
// (issue #694), and how ownership of the drop and re-add is split with the
// constraint machinery.
//
// A foreign key is affected when one of its referencing or referenced columns is
// changing type, or when the forward plan removes a column from the key's host
// table. MySQL/MariaDB require the FK to be dropped before either operation. A
// nullability or default change keeps the referential type match and is left to
// a bare MODIFY.
//
// Ownership is resolved per (table, name) — never the bare name, which a foreign
// key shared across host tables would conflate (issue #197/#207):
//
//   - ADDED-ONLY (the (table, name) is in the diff's FK additions but not its
//     removals): a brand-new key on an existing column. It does not exist yet,
//     so it is NOT pre-dropped; addNewConstraints adds it after the
//     modifications.
//   - MODIFY (in both additions and removals) or REMOVED-ONLY (in removals): the
//     key exists, so it is pre-dropped here. addNewConstraints owns the re-add
//     (with the new definition) for a MODIFY; a REMOVED-ONLY key has no re-add.
//   - Neither (not in the FK constraint diff at all): a pure column-type change
//     on an unchanged key. This planner owns both the pre-drop and the
//     post-MODIFY re-add.
func (p *Planner) planColumnTypeForeignKeyChanges(diff *difftypes.SchemaDiff) columnTypeForeignKeyPlan {
	plan := columnTypeForeignKeyPlan{dropped: make(map[constraintHostKey]struct{})}
	if diff == nil {
		return plan
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	blockingChanges := foreignKeyBlockingColumnChangesByTable(diff, semantics, p.targetDialect() == platform.MySQL)
	if len(blockingChanges) == 0 {
		return plan
	}

	addedHosts, removedHosts := foreignKeyConstraintDiffHosts(diff, semantics)
	drops, readds := collectColumnTypeForeignKeyActions(
		diff,
		blockingChanges,
		addedHosts,
		removedHosts,
		semantics,
	)

	serverNamed := heldServerNamedForeignKeys(diff, drops, semantics)
	for _, fk := range drops {
		drop := difftypes.ConstraintRemovalInfo{Name: fk.name, TableName: fk.table, Type: "FOREIGN KEY"}
		if held, found := serverNamed.held[constraintscope.Identity(semantics, fk.table, fk.name)]; found {
			drop = serverNamed.removal(fk.table, held)
		}
		plan.drops = append(plan.drops, p.dropConstraintNode(drop))
		plan.dropped[constraintscope.Identity(semantics, fk.table, fk.name)] = struct{}{}
	}
	heldDisabled := p.heldDisabledConstraints(diff, semantics)
	scope := tablelookup.ScopeOf(p.targetDialect(), semantics.DefaultSchema)
	for _, fk := range readds {
		held, serverNamed := serverNamed.held[constraintscope.Identity(semantics, fk.table, fk.name)]
		name, disabled := fk.name, heldDisabled[constraintscope.Identity(semantics, fk.table, fk.name)]
		if serverNamed {
			// The server names the key again, as it named the key the
			// database holds, and the next comparison pairs the two again.
			// Added back under the name read, the key would hold a name in
			// the server's pattern recorded as its author's, which no other
			// database holds and no later lookup of server-named keys finds.
			name, disabled = "", held.Disabled
		}
		if table := findGeneratedTable(diff.DeclaredTables, fk.table, semantics); table != nil {
			fk.ref.Table = tablelookup.WrittenReference(diff.DeclaredTables, *table, fk.ref.Table, scope)
		}
		readd := p.createForeignKeyAlterStatement(fk.table, name, fk.columns, fk.ref)
		plan.readds = append(plan.readds, readd)
		if !disabled {
			continue
		}
		for _, operation := range readd.Operations {
			if add, ok := operation.(*ast.AddConstraintOperation); ok {
				add.Disabled = true
			}
		}
		disable := &ast.DisableConstraintOperation{ConstraintName: fk.name}
		if serverNamed {
			disable = &ast.DisableConstraintOperation{
				ConstraintName: held.Name, GeneratedName: true, Added: true,
				Columns: slices.Clone(fk.columns), ForeignTable: fk.ref.Table,
			}
		}
		plan.readds = append(plan.readds, &ast.AlterTableNode{Name: fk.table, Operations: []ast.AlterOperation{disable}})
	}
	return plan
}

// serverNamedForeignKeys holds what [heldServerNamedForeignKeys] answers:
// the foreign key the database holds, whose name the server chose, for each
// foreign key a plan drops around a column change, and every foreign key the
// tables of those keys hold.
type serverNamedForeignKeys struct {
	// held is the server-named key the database holds for a dropped key,
	// keyed as the plan keys the dropped key.
	held map[constraintHostKey]catalog.Constraint
	// tables is every foreign key the database holds on a table of a dropped
	// key, keyed by the table's identity.
	tables map[string][]catalog.Constraint
	// semantics compares the names of tables and columns.
	semantics identifier.Semantics
}

// heldServerNamedForeignKeys answers, for each foreign key of fks, the key
// the database holds for it on a table the diff modifies when the server
// chose that key's name. A key under fk's name is the one, and when the key
// under that name is one its author named, fk has no server-named key: the
// comparison paired the declaration with it by name. Only a key no name
// claims is found by fk's columns and the table it references, which is the
// pairing the comparison makes for a declaration that leaves the key unnamed
// ([catalog.Constraint.GeneratedName]), and a key another fk claims by name
// or by its columns is not found twice. A plan that moves the key out of the
// way of a column change finds it by its columns and that table when it drops
// it, since another database holding the same key named it otherwise, and
// adds it back unnamed.
func heldServerNamedForeignKeys(diff *difftypes.SchemaDiff, fks []affectedForeignKey, semantics identifier.Semantics) serverNamedForeignKeys {
	found := serverNamedForeignKeys{
		held:      make(map[constraintHostKey]catalog.Constraint),
		tables:    make(map[string][]catalog.Constraint),
		semantics: semantics,
	}
	for _, tableDiff := range diff.TablesModified {
		table := semantics.QualifiedTableIdentityKey(tableDiff.TableName)
		for _, held := range tableDiff.Current.Constraints {
			if strings.EqualFold(held.Type, "FOREIGN KEY") {
				found.tables[table] = append(found.tables[table], held)
			}
		}
	}
	type member struct{ table, name string }
	claimed := make(map[member]bool)
	decided := make(map[constraintHostKey]bool)
	for _, fk := range fks {
		table := semantics.QualifiedTableIdentityKey(fk.table)
		for _, held := range found.tables[table] {
			if semantics.ColumnIdentityKey(held.Name) != semantics.ColumnIdentityKey(fk.name) {
				continue
			}
			key := constraintscope.Identity(semantics, fk.table, fk.name)
			claimed[member{table, held.Name}], decided[key] = true, true
			if held.GeneratedName {
				found.held[key] = held
			}
			break
		}
	}
	for _, fk := range fks {
		key := constraintscope.Identity(semantics, fk.table, fk.name)
		if decided[key] || fk.ref == nil {
			continue
		}
		table := semantics.QualifiedTableIdentityKey(fk.table)
		columns := identityKeys(fk.columns, semantics)
		referenced := semantics.QualifiedTableIdentityKey(fk.ref.Table)
		for _, held := range found.tables[table] {
			if !held.GeneratedName || claimed[member{table, held.Name}] ||
				semantics.QualifiedTableIdentityKey(held.QualifiedForeignTableName()) != referenced ||
				!slices.Equal(identityKeys(held.ColumnNamesOrDefault(), semantics), columns) {
				continue
			}
			claimed[member{table, held.Name}] = true
			found.held[key] = held
			break
		}
	}
	return found
}

// removal is the removal of held, a server-named foreign key of table the
// plan drops, as the lookup that finds it by its columns and the table it
// references. Where the table holds other server-named keys on the same
// columns to the same table, the lookup finds them too, so the removal finds
// held in the state it is in, counts the twins in that state, and counts how
// many of them the plan keeps: the ones it drops no key for. The path that
// removes a key with no column change counts its twins the same way.
func (s serverNamedForeignKeys) removal(table string, held catalog.Constraint) difftypes.ConstraintRemovalInfo {
	removal := difftypes.ConstraintRemovalInfo{
		Name: held.Name, TableName: table, Type: "FOREIGN KEY", GeneratedName: true,
		Columns: held.ColumnNamesOrDefault(), ForeignTable: held.QualifiedForeignTableName(),
	}
	dropped := make(map[string]bool, len(s.held))
	for _, other := range s.held {
		dropped[other.QualifiedTableName()+"\x00"+other.Name] = true
	}
	twins, inState, kept := 0, 0, 0
	for _, other := range s.tables[s.semantics.QualifiedTableIdentityKey(table)] {
		if !other.GeneratedName || other.Name == held.Name ||
			other.QualifiedForeignTableName() != held.QualifiedForeignTableName() ||
			!slices.Equal(other.ColumnNamesOrDefault(), held.ColumnNamesOrDefault()) {
			continue
		}
		twins++
		if other.Disabled != held.Disabled || other.NotValid != held.NotValid {
			continue
		}
		inState++
		if !dropped[other.QualifiedTableName()+"\x00"+other.Name] {
			kept++
		}
	}
	if twins > 0 {
		removal.TwinState, removal.Disabled, removal.NotValid = true, held.Disabled, held.NotValid
		removal.Twins, removal.TwinsKept = inState, kept
	}
	return removal
}

// identityKeys answers the identity key of each column of names.
func identityKeys(names []string, semantics identifier.Semantics) []string {
	keys := make([]string, 0, len(names))
	for _, name := range names {
		keys = append(keys, semantics.ColumnIdentityKey(name))
	}
	return keys
}

// heldDisabledConstraints answers the CHECKs and foreign keys a table the diff
// modifies holds disabled, on a target with [capability.DisabledConstraints].
// A foreign key the plan drops and adds back around a column change comes back
// disabled when the database holds it so: added checked, the ADD fails with
// error 547 on a row the key refuses, and without one the key comes back
// enabled where the database kept it disabled. The plan's validations and
// disables then act on the state the database holds.
func (p *Planner) heldDisabledConstraints(diff *difftypes.SchemaDiff, semantics identifier.Semantics) map[constraintHostKey]bool {
	if !p.capabilities().Has(capability.DisabledConstraints) {
		return nil
	}
	held := make(map[constraintHostKey]bool)
	for _, table := range diff.TablesModified {
		for _, constraint := range table.Current.Constraints {
			if constraint.Disabled {
				held[constraintscope.Identity(semantics, table.TableName, constraint.Name)] = true
			}
		}
	}
	return held
}

// releaseForeignKeysOverMovedKeys adds to plan the foreign keys the diff removes
// or changes that reference a table whose primary key the plan moves or removes.
// They leave ahead of it: MySQL answers `DROP PRIMARY KEY, ADD PRIMARY KEY (code)`
// with Error 1553 while one of them still stands over the old key. Measured on
// MySQL 8.4 and 26.10; MariaDB 12.3 takes the move with the foreign key in place,
// and the order costs it nothing. A foreign key the diff changes comes back with
// the other additions, after the move.
//
// The same holds for a table that loses a column, where the foreign key may be on that
// table or reference it: `DROP COLUMN` answers Error 1829 on MySQL 8.4 and Error 1553 on
// MariaDB 12.3 while a foreign key references the column, and the keys and indexes
// [keyrelease.UnderColumnDrops] finds leave ahead of the column changes, where one may
// still serve the foreign key.
//
// The foreign keys of a table also leave ahead of the rebuild of the index under one
// key's name: `DROP INDEX k, ADD INDEX k (b)` answers Error 1553 while a foreign key over
// `a` holds k. Measured on MySQL 8.4 and MariaDB 12.3. A rollback of a key moved over
// another key the plan keeps has this shape, and the server may have built k for two
// keys that both move. The same holds for a table with an index under the name of a
// foreign key the plan adds, which leaves at that addition, ahead of the plan's
// constraint removals: every key the plan moves or removes may still stand on it, and
// the server answers Error 1553 to its drop while one does.
func (p *Planner) releaseForeignKeysOverMovedKeys(diff *difftypes.SchemaDiff, plan *columnTypeForeignKeyPlan) {
	if diff == nil || !p.isMySQLFamily() {
		return
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	losesKey := make(map[string]bool)
	for _, info := range diff.ConstraintsRemoved {
		if strings.EqualFold(info.Type, "PRIMARY KEY") {
			losesKey[semantics.QualifiedTableIdentityKey(info.TableName)] = true
		}
	}
	losesColumn := keyrelease.TablesLosingColumns(diff, semantics)
	rebuilt := indexscope.NewConflictSetWithSemantics(semantics, diff.IndexRemovals())
	dropsKeyIndexEarly := tablesDroppingAnIndexAtAnAddition(diff, p.targetDialect(), semantics)
	for _, info := range diff.ForeignKeysRemovedWithTables {
		ownIndex := difftypes.IndexRef{Name: info.Name, TableName: info.TableName}
		if rebuilt.Contains(ownIndex) && slices.Contains(diff.IndexAdditions(), ownIndex) {
			dropsKeyIndexEarly[semantics.QualifiedTableIdentityKey(info.TableName)] = true
		}
	}
	for _, info := range diff.ForeignKeysRemovedWithTables {
		foreign := semantics.QualifiedTableIdentityKey(info.ForeignTable)
		host := semantics.QualifiedTableIdentityKey(info.TableName)
		if _, done := plan.dropped[info.Identity]; done ||
			(!losesKey[foreign] && !losesColumn[foreign] && !losesColumn[host] && !dropsKeyIndexEarly[host]) {
			continue
		}
		plan.drops = append(plan.drops, p.dropConstraintNode(difftypes.ConstraintRemovalInfo{
			Name: info.Name, TableName: info.TableName, Type: "FOREIGN KEY",
		}))
		plan.dropped[info.Identity] = struct{}{}
	}
}

// releaseForeignKeysOverDroppedKeys adds to plan, on SQL Server, the foreign
// keys the diff removes or changes that reference a table whose primary key
// or unique constraint the diff removes. SQL Server refuses to drop a key a
// foreign key references with error 3725, and the plan drops a key it moves to
// other columns at the additions, before the removals, so the foreign keys
// leave first, with the drops step 4 writes. One the diff changes comes back
// with the additions, after the key it references: the plan adds keys ahead of
// foreign keys. A key the diff renames in place keeps its columns and its
// index, and a foreign key over it stays where it is
// ([difftypes.ConstraintAdditionInfo.RenamedFrom]).
func (p *Planner) releaseForeignKeysOverDroppedKeys(diff *difftypes.SchemaDiff, plan *columnTypeForeignKeyPlan) {
	if diff == nil || p.targetDialect() != platform.SQLServer {
		return
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	renamed := make(map[constraintHostKey]bool)
	for _, add := range diff.ConstraintsAdded {
		if add.RenamedFrom != "" {
			renamed[constraintscope.Identity(semantics, add.TableName, add.RenamedFrom)] = true
		}
	}
	losesKey := make(map[string]bool)
	for _, info := range diff.ConstraintsRemoved {
		kind := strings.ToUpper(strings.TrimSpace(info.Type))
		if (kind == "PRIMARY KEY" || kind == "UNIQUE") && !renamed[info.Identity] {
			losesKey[semantics.QualifiedTableIdentityKey(info.TableName)] = true
		}
	}
	for _, info := range diff.ForeignKeysRemovedWithTables {
		if _, done := plan.dropped[info.Identity]; done || !losesKey[semantics.QualifiedTableIdentityKey(info.ForeignTable)] {
			continue
		}
		plan.drops = append(plan.drops, p.dropConstraintNode(difftypes.ConstraintRemovalInfo{
			Name: info.Name, TableName: info.TableName, Type: "FOREIGN KEY",
		}))
		plan.dropped[info.Identity] = struct{}{}
	}
}

// releaseForeignKeysOverColumnKeyDrops adds to plan the foreign keys the diff
// removes or changes that reference a column alone whose own key the column
// change drops. They leave ahead of the column changes, where Oracle's
// `DROP UNIQUE (code)` goes: the server answers ORA-02273 while a foreign key
// still references the key. Where the diff keeps such a foreign key, the plan
// is refused before this runs, since the referenced column is no longer
// declared unique.
func (p *Planner) releaseForeignKeysOverColumnKeyDrops(diff *difftypes.SchemaDiff, plan *columnTypeForeignKeyPlan) {
	if diff == nil || !dropsColumnKeyWithColumnChange(p.targetDialect()) {
		return
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	losesKey := make(map[string]map[string]bool)
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsModified {
			change, changed := column.Changes["unique"]
			if !changed || !previousColumnNullable(change) {
				continue
			}
			key := semantics.QualifiedTableIdentityKey(table.TableName)
			if losesKey[key] == nil {
				losesKey[key] = make(map[string]bool)
			}
			losesKey[key][semantics.ColumnIdentityKey(column.ColumnName)] = true
		}
	}
	for _, info := range diff.ForeignKeysRemovedWithTables {
		if _, done := plan.dropped[info.Identity]; done || len(info.ForeignColumns) != 1 ||
			!losesKey[semantics.QualifiedTableIdentityKey(info.ForeignTable)][semantics.ColumnIdentityKey(info.ForeignColumns[0])] {
			continue
		}
		plan.drops = append(plan.drops, p.dropConstraintNode(difftypes.ConstraintRemovalInfo{
			Name: info.Name, TableName: info.TableName, Type: "FOREIGN KEY",
		}))
		plan.dropped[info.Identity] = struct{}{}
	}
}

// dropsColumnKeyWithColumnChange reports whether dialect's renderer drops the
// key a column loses in the statement that changes the column, rather than
// with the constraint removals. Oracle's does, with `DROP UNIQUE (column)`,
// because the key the server named for a column is not in the read under a
// name the plan could drop.
func dropsColumnKeyWithColumnChange(dialect string) bool {
	return dialect == platform.Oracle
}

// collectColumnTypeForeignKeyActions returns, deduped per (table, name) and
// sorted deterministically, the foreign keys to pre-drop and the subset this
// planner also re-adds. See planColumnTypeForeignKeyChanges for the ownership
// rules.
func collectColumnTypeForeignKeyActions(
	diff *difftypes.SchemaDiff,
	typeChanged map[string]map[string]struct{},
	addedHosts, removedHosts map[constraintHostKey]struct{},
	semantics identifier.Semantics,
) (drops, readds []affectedForeignKey) {
	seen := make(map[constraintHostKey]struct{})
	foreignKeyRemovalDetails := foreignKeyRemovalDetailsByHost(diff, semantics)

	// Existing foreign keys drawn from the schema handed to the planner: the
	// target schema on the up path, the introspected pre-change schema on the
	// down path. This covers unchanged and modified keys. Added-only keys are
	// not in the database yet, so they are not pre-dropped here.
	for _, fk := range declaredForeignKeys(diff) {
		if !foreignKeyValid(fk) || !foreignKeyTouchesTypeChange(fk, typeChanged, semantics) {
			continue
		}
		hostKey := constraintscope.Identity(semantics, fk.table, fk.name)
		if _, done := seen[hostKey]; done {
			continue
		}
		_, added := addedHosts[hostKey]
		_, removed := removedHosts[hostKey]
		if !removed && (added || foreignKeyOnNewColumn(diff, fk, semantics)) {
			continue // added-only: nothing to pre-drop
		}
		seen[hostKey] = struct{}{}
		drops = append(drops, fk)
		if !added && !removed {
			// Not in the FK constraint diff at all: own the re-add too.
			readds = append(readds, fk)
		}
	}

	// Removed-only foreign keys are not in the schema handed to the planner, so
	// they are drawn from the removal list. They exist in the database and, when
	// their table has a column-type change, must be pre-dropped before the bare
	// MODIFY the server would otherwise reject; they have no re-add.
	for _, info := range diff.ConstraintsRemoved {
		if !strings.EqualFold(info.Type, "FOREIGN KEY") {
			continue
		}
		hostKey := info.Identity
		if _, done := seen[hostKey]; done {
			continue
		}
		details, detailed := foreignKeyRemovalDetails[info.Identity]
		// A MODIFY is handled from the schema above, which reads the columns the key
		// moves to. The columns it holds now may be the ones that change, and only the
		// removal knows them.
		if _, added := addedHosts[hostKey]; added && !detailed {
			continue
		}
		if detailed && !foreignKeyRemovalTouchesBlockingChange(details, typeChanged, semantics) {
			continue
		}
		seen[hostKey] = struct{}{}
		drops = append(drops, affectedForeignKey{table: info.TableName, name: info.Name})
	}

	sortAffectedForeignKeys(drops)
	sortAffectedForeignKeys(readds)
	return drops, readds
}

// foreignKeyOnNewColumn covers field-level keys represented by their table or
// column addition instead of an independent constraint addition.
func foreignKeyOnNewColumn(diff *difftypes.SchemaDiff, fk affectedForeignKey, semantics identifier.Semantics) bool {
	host := semantics.QualifiedTableIdentityKey(fk.table)
	for _, table := range diff.TablesAdded {
		if semantics.QualifiedTableIdentityKey(table.Name) == host {
			return true
		}
	}
	for _, table := range diff.TablesModified {
		if semantics.QualifiedTableIdentityKey(table.TableName) != host {
			continue
		}
		return slices.ContainsFunc(table.ColumnsAdded, func(column schemamodel.Field) bool {
			return slices.ContainsFunc(fk.columns, func(name string) bool {
				return semantics.ColumnIdentityKey(name) == semantics.ColumnIdentityKey(column.Name)
			})
		})
	}
	return false
}

// foreignKeyValid reports whether a candidate foreign key carries the fields
// needed to both drop and recreate it.
func foreignKeyValid(fk affectedForeignKey) bool {
	return fk.table != "" && fk.name != "" && fk.ref != nil && len(fk.columns) > 0
}

func sortAffectedForeignKeys(fks []affectedForeignKey) {
	slices.SortFunc(fks, func(a, b affectedForeignKey) int {
		if c := strings.Compare(a.table, b.table); c != 0 {
			return c
		}
		return strings.Compare(a.name, b.name)
	})
}

// foreignKeyConstraintDiffHosts returns the (table, name) hosts — keyed
// "table\x00name" — of the foreign keys the constraint machinery adds and
// removes for this diff. Keying on (table, name), never the bare name, is
// essential: a foreign-key name shared across tables (an embedded
// inline-relation mixin, issue #197/#207) can be a modification on one host and
// untouched on another, and only the modified host defers its re-add to the
// constraint machinery.
func foreignKeyConstraintDiffHosts(
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
) (added, removed map[constraintHostKey]struct{}) {
	added = make(map[constraintHostKey]struct{})
	removed = make(map[constraintHostKey]struct{})
	for _, info := range diff.ConstraintsAdded {
		if strings.EqualFold(info.Type, "FOREIGN KEY") {
			added[info.Identity] = struct{}{}
		}
	}
	for _, info := range diff.ConstraintsRemoved {
		if strings.EqualFold(info.Type, "FOREIGN KEY") {
			removed[info.Identity] = struct{}{}
		}
	}
	return added, removed
}

// declaredForeignKeys reads the foreign keys of the schema this plan runs
// against off the diff.
//
// The enumeration itself is [difftypes.ForeignKeyDeclarationsOf], which the
// comparison runs over the declaration and the reversal over the pre-change
// schema. The planner is handed the answer for its own direction and does not
// re-derive it, which is what lets a rollback drop the keys the database had
// rather than the ones the change was moving to (stokaro/ptah#2315).
func declaredForeignKeys(diff *difftypes.SchemaDiff) []affectedForeignKey {
	if diff == nil {
		return nil
	}
	candidates := make([]affectedForeignKey, 0, len(diff.DeclaredForeignKeys))
	for _, declared := range diff.DeclaredForeignKeys {
		candidates = append(candidates, affectedForeignKey{
			table:   declared.TableName,
			name:    declared.Name,
			columns: declared.Columns,
			// A fresh reference per key: the statement builder names the
			// constraint by writing into it, so a shared one would be renamed
			// under every key that followed.
			ref: &ast.ForeignKeyRef{
				Table:       declared.ForeignTable,
				Column:      declared.ForeignColumn,
				Columns:     declared.ForeignColumns,
				OnDelete:    declared.OnDelete,
				OnUpdate:    declared.OnUpdate,
				Match:       declared.Match,
				Deferrable:  declared.Deferrable,
				Initially:   declared.Initially,
				NotEnforced: declared.NotEnforced,
			},
		})
	}
	return candidates
}

// foreignKeyBlockingColumnChangesByTable returns the columns whose change a
// foreign key over them refuses, keyed table -> set of column names: a change
// of the SQL type, a change of the collation, and a removal. A collation
// change counts because the server compares the two ends' collations as part
// of their type: MySQL 8.4 and 26.10 answer `MODIFY COLUMN code varchar(10)
// COLLATE utf8mb4_bin` on either end with Error 3780, and MariaDB 11.8 and
// 12.3 with Error 1832, whichever end changes first. A change of a column's
// character set is a change of its collation. Nullability, default,
// uniqueness, and similar changes do not disturb a foreign key's referential
// type match.
func foreignKeyBlockingColumnChangesByTable(
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
	releaseAutoIncrement bool,
) map[string]map[string]struct{} {
	result := make(map[string]map[string]struct{})
	for _, tableDiff := range diff.TablesModified {
		tableIdentity := semantics.QualifiedTableIdentityKey(tableDiff.TableName)
		for _, colDiff := range tableDiff.ColumnsModified {
			// MySQL refuses removal on either end of a retained key
			// with error 1832 or 1833. MariaDB accepts the MODIFY directly.
			removesAuto := releaseAutoIncrement && colDiff.Changes["auto_increment"] == "true -> false"
			if !removesAuto && strings.TrimSpace(colDiff.Changes["type"]) == "" && strings.TrimSpace(colDiff.Changes["collation"]) == "" {
				continue
			}
			columns := result[tableIdentity]
			if columns == nil {
				columns = make(map[string]struct{})
				result[tableIdentity] = columns
			}
			columns[semantics.ColumnIdentityKey(colDiff.ColumnName)] = struct{}{}
		}
		if len(tableDiff.ColumnsRemoved) > 0 {
			columns := result[tableIdentity]
			if columns == nil {
				columns = make(map[string]struct{})
				result[tableIdentity] = columns
			}
			for _, column := range tableDiff.ColumnsRemoved {
				columns[semantics.ColumnIdentityKey(column.Name)] = struct{}{}
			}
		}
	}
	return result
}

// foreignKeyTouchesTypeChange reports whether any of the foreign key's local or
// referenced columns is changing type.
func foreignKeyTouchesTypeChange(
	fk affectedForeignKey,
	typeChanged map[string]map[string]struct{},
	semantics identifier.Semantics,
) bool {
	localChanges := typeChanged[semantics.QualifiedTableIdentityKey(fk.table)]
	for _, column := range fk.columns {
		if _, ok := localChanges[semantics.ColumnIdentityKey(column)]; ok {
			return true
		}
	}
	referencedChanges := typeChanged[semantics.QualifiedTableIdentityKey(fk.ref.Table)]
	for _, column := range fk.ref.ReferencedColumns() {
		if _, ok := referencedChanges[semantics.ColumnIdentityKey(column)]; ok {
			return true
		}
	}
	return false
}

func foreignKeyRemovalTouchesBlockingChange(
	info difftypes.ForeignKeyRemovalInfo,
	changes map[string]map[string]struct{},
	semantics identifier.Semantics,
) bool {
	localChanges := changes[semantics.QualifiedTableIdentityKey(info.TableName)]
	for _, column := range info.Columns {
		if _, changed := localChanges[semantics.ColumnIdentityKey(column)]; changed {
			return true
		}
	}
	referencedChanges := changes[semantics.QualifiedTableIdentityKey(info.ForeignTable)]
	for _, column := range info.ForeignColumns {
		if _, changed := referencedChanges[semantics.ColumnIdentityKey(column)]; changed {
			return true
		}
	}
	return false
}

func foreignKeyRemovalDetailsByHost(
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
) map[constraintHostKey]difftypes.ForeignKeyRemovalInfo {
	details := make(map[constraintHostKey]difftypes.ForeignKeyRemovalInfo, len(diff.ForeignKeysRemovedWithTables))
	for _, info := range diff.ForeignKeysRemovedWithTables {
		if len(info.Columns) == 0 || info.ForeignTable == "" || len(info.ForeignColumns) == 0 {
			continue
		}
		details[info.Identity] = info
	}
	return details
}

func (p *Planner) addNewIndexes(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	additions difftypes.IndexChanges,
	uniquesRebuilt keyrelease.Releases,
	autoIncrement autoIncrementKeys,
	separated map[difftypes.IndexRef]struct{},
) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	replacements := indexscope.NewConflictSetWithSemantics(semantics, rebuiltRemovals(diff, uniquesRebuilt, autoIncrement, separated))
	guardedDrops := p.capabilities().Has(capability.DropIndexIfExists)
	constraintBacked := diff.ConstraintBackedIndexRemovalSet()
	droppedAhead := p.indexesUnderTypeChanges(diff).IndexSet()
	for _, info := range uniquesRebuilt.Constraints {
		constraintBacked[difftypes.IndexRef{Name: info.Name, TableName: info.TableName}] = struct{}{}
	}
	// The declaration travels WITH the addition (stokaro/ptah#2315).
	for _, change := range additions {
		ref := difftypes.IndexRef{Name: change.Index.Name, TableName: change.TableName}
		if autoIncrement.adds(ref) {
			continue
		}
		indexNode := modelast.FromIndex(change.Index)
		indexNode.Table = ref.TableName
		indexNode.IfNotExists = false
		result = append(result, noteOf(change)...)
		removals := slices.Collect(replacements.Matches(ref))
		// An index rebuilt under its own name is dropped and added in one
		// statement: `ALTER TABLE t DROP INDEX k, ADD INDEX k (...)`. MySQL
		// 8.4.11 refuses a DROP INDEX alone on an index a foreign key needs
		// (ERROR 1553) and takes the pair, and the pair leaves no moment
		// without the index. The pinned community binary writes the
		// two as separate statements and fails there (stokaro/ptah#3853).
		if p.replacesIndexInOneStatement(removals, ref, semantics) {
			_, ownedByConstraint := constraintBacked[removals[0]]
			result = append(result, &ast.AlterTableNode{
				Name: ref.TableName,
				Operations: []ast.AlterOperation{&ast.ReplaceIndexOperation{
					Index: indexNode, DropsUniqueConstraint: ownedByConstraint,
				}},
			})
			continue
		}
		for _, removal := range removals {
			if _, ahead := droppedAhead[removal]; ahead || p.droppedByViewChange(diff, removal) {
				continue
			}
			dropIndexNode := ast.NewDropIndex(removal.Name).SetTable(removal.TableName)
			if guardedDrops {
				dropIndexNode.SetIfExists()
			}
			if _, ownedByConstraint := constraintBacked[removal]; ownedByConstraint {
				dropIndexNode.SetEnforcesUniqueConstraint()
			}
			result = append(result, dropIndexNode)
		}
		result = append(result, indexNode)
	}
	return result
}

// splitIndexAdditions answers the index additions a column drop would break, and the
// others. An addition that rebuilds an index under its own name drops the old one, and
// that index may have left with a column the plan drops, so the drop answers `Error
// 1091: Can't DROP`, measured on MySQL 8.4 and MariaDB 12.3. It goes ahead of the column
// drops: the new index reads only columns the table keeps or has gained by then.
func (p *Planner) splitIndexAdditions(
	diff *difftypes.SchemaDiff,
	uniquesRebuilt keyrelease.Releases,
	autoIncrement autoIncrementKeys,
	separated map[difftypes.IndexRef]struct{},
) (ahead, others difftypes.IndexChanges) {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	replacements := indexscope.NewConflictSetWithSemantics(semantics, rebuiltRemovals(diff, uniquesRebuilt, autoIncrement, separated))
	for _, change := range diff.IndexesAdded {
		switch {
		case len(change.Replaces) > 0:
			// Written with the removals it takes over from; see [indexesTakingOver].
		case replacements.Contains(difftypes.IndexRef{Name: change.Index.Name, TableName: change.TableName}):
			ahead = append(ahead, change)
		default:
			others = append(others, change)
		}
	}
	return ahead, others
}

// uniquesRebuiltAsIndexes answers the removed UNIQUE constraints of diff under the name
// of an index the plan adds on their table, on MySQL and MariaDB, where a UNIQUE is an
// index of its name. The index rebuilds the key in one statement, `ALTER TABLE t DROP
// INDEX u, ADD INDEX u (a)`, as an index rebuilt under its own name is: dropped ahead
// of the addition, the key leaves a foreign key that stands on it without an index,
// and the server answers Error 1553. Measured on MySQL 8.4 and 26.10 and MariaDB 12.3,
// with the rollback of a column that took its own UNIQUE under the name of an index a
// foreign key stood on. A key released ahead of the column changes for another reason
// is left to that; see [keyrelease.NamesIndexesTake] for the order the other dialects
// of this planner keep.
func (p *Planner) uniquesRebuiltAsIndexes(diff *difftypes.SchemaDiff, released keyrelease.Releases) keyrelease.Releases {
	switch platform.NormalizeDialect(p.targetDialect()) {
	case platform.MySQL, platform.MariaDB:
		return keyrelease.NamesIndexesTake(diff, p.targetDialect()).Without(released)
	default:
		return keyrelease.Releases{}
	}
}

// rebuiltRemovals is the removals an index addition under the same name rebuilds: the
// removed indexes, and the UNIQUE constraints rebuilt as indexes, but the ones the statement
// of an AUTO_INCREMENT column drops, which leaves the addition a statement of its own.
func rebuiltRemovals(diff *difftypes.SchemaDiff, uniquesRebuilt keyrelease.Releases, autoIncrement autoIncrementKeys, separated map[difftypes.IndexRef]struct{}) []difftypes.IndexRef {
	removals := diff.IndexRemovals()
	for _, info := range uniquesRebuilt.Constraints {
		removals = append(removals, difftypes.IndexRef{Name: info.Name, TableName: info.TableName})
	}
	return slices.DeleteFunc(removals, func(ref difftypes.IndexRef) bool {
		_, released := separated[ref]
		return released || autoIncrement.drops(ref)
	})
}

// indexesTakingOver writes each index that takes over from removed ones in the
// statement that drops them; see [difftypes.IndexChange.Replaces]. A foreign key the
// plan removes may stand on one of them, so this runs after the constraint removals,
// and a foreign key the plan keeps is never left without an index. A statement that
// went ahead with a released index or with a foreign key's addition is not written
// again.
func indexesTakingOver(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	namedByForeignKeys, released map[difftypes.IndexRef]struct{},
	taken *takeoverLedger,
	autoIncrement autoIncrementKeys,
) []ast.Node {
	for _, change := range diff.IndexesAdded {
		if len(change.Replaces) == 0 || autoIncrement.adds(difftypes.IndexRef{Name: change.Index.Name, TableName: change.TableName}) {
			continue
		}
		if !slices.ContainsFunc(change.Replaces, func(ref difftypes.IndexRef) bool {
			_, named := namedByForeignKeys[ref]
			return named
		}) && !writtenAtRelease(change, released) {
			result = append(result, indexTakingOverNodes(diff, change, taken)...)
		}
	}
	return result
}

// indexTakingOverNodes is the statement that drops what change takes over from and
// adds its index, after the note the comparison gave the addition; see [noteOf].
func indexTakingOverNodes(diff *difftypes.SchemaDiff, change difftypes.IndexChange, taken *takeoverLedger) []ast.Node {
	return append(noteOf(change), indexTakingOverNode(diff, change, taken))
}

// noteOf is the comment that says why the plan adds change's index, where the
// comparison gave a reason the declaration does not show; see
// [difftypes.IndexChange.Note].
func noteOf(change difftypes.IndexChange) []ast.Node {
	if change.Note == "" {
		return nil
	}
	return []ast.Node{ast.NewComment(change.Note)}
}

// indexTakingOverNode is the statement that drops what change takes over from and adds
// its index. What the statement of another addition dropped already is left out, and
// where that is all of it, the statement only adds the index; see [takeoverLedger].
func indexTakingOverNode(diff *difftypes.SchemaDiff, change difftypes.IndexChange, taken *takeoverLedger) ast.Node {
	constraintBacked := diff.ConstraintBackedIndexRemovalSet()
	uniques := make(map[difftypes.IndexRef]struct{})
	for _, info := range diff.ConstraintsRemoved {
		if strings.EqualFold(info.Type, "UNIQUE") {
			uniques[difftypes.IndexRef{Name: info.Name, TableName: info.TableName}] = struct{}{}
		}
	}
	index := modelast.FromIndex(change.Index)
	index.Table = change.TableName
	index.IfNotExists = false
	replaced := taken.claim(change.Replaces)
	if len(replaced) == 0 {
		return index
	}
	op := &ast.ReplaceIndexOperation{Index: index}
	for _, ref := range replaced {
		op.Drops = append(op.Drops, ref.Name)
		_, ownedByConstraint := constraintBacked[ref]
		_, uniqueConstraint := uniques[ref]
		op.DropsUniqueConstraint = op.DropsUniqueConstraint || ownedByConstraint || uniqueConstraint
	}
	return &ast.AlterTableNode{Name: change.TableName, Operations: []ast.AlterOperation{op}}
}

// tablesDroppingAnIndexAtAnAddition keys the tables with an index a foreign key the plan
// adds takes the name of, which leaves at that addition, alone or in the statement of an
// index that takes over from it; see [indexesNamedByForeignKeys].
func tablesDroppingAnIndexAtAnAddition(diff *difftypes.SchemaDiff, dialect string, semantics identifier.Semantics) map[string]bool {
	tables := make(map[string]bool)
	for ref := range indexesNamedByForeignKeys(diff, dialect) {
		tables[semantics.QualifiedTableIdentityKey(ref.TableName)] = true
	}
	return tables
}

// indexTakingOverFrom answers the addition that takes over from ref, if one does.
func indexTakingOverFrom(diff *difftypes.SchemaDiff, ref difftypes.IndexRef) (difftypes.IndexChange, bool) {
	for _, change := range diff.IndexesAdded {
		if slices.Contains(change.Replaces, ref) {
			return change, true
		}
	}
	return difftypes.IndexChange{}, false
}

// replacesIndexInOneStatement reports whether the addition of ref rebuilds one
// removed index under its own name on the MySQL family, which takes the pair
// in one ALTER TABLE. SQL Server, which this planner serves too, drops and
// creates an index with statements of their own.
func (p *Planner) replacesIndexInOneStatement(
	removals []difftypes.IndexRef, ref difftypes.IndexRef, semantics identifier.Semantics,
) bool {
	switch platform.NormalizeDialect(p.targetDialect()) {
	case platform.MySQL, platform.MariaDB:
	default:
		return false
	}
	return len(removals) == 1 && semantics.IndexIdentityKey(removals[0].Name) == semantics.IndexIdentityKey(ref.Name)
}

// changeIndexVisibility shows or hides from the optimizer each index whose
// visibility the comparison found changed, in place; see
// [difftypes.SchemaDiff.IndexVisibilityChanged].
func changeIndexVisibility(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	for _, change := range diff.IndexVisibilityChanged {
		result = append(result, &ast.AlterTableNode{
			Name: change.TableName,
			Operations: []ast.AlterOperation{&ast.AlterIndexVisibilityOperation{
				IndexName: change.Name, Invisible: change.Invisible,
			}},
		})
	}
	return result
}

func (p *Planner) removeIndexes(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	released map[difftypes.IndexRef]struct{},
	taken *takeoverLedger,
	autoIncrement autoIncrementKeys,
) []ast.Node {
	replacements := indexscope.NewConflictSetWithSemantics(
		diff.EffectiveIdentifierSemantics(p.targetDialect()),
		diff.IndexAdditions(),
	)
	rebuiltAsConstraint := diff.IndexRemovalsRebuiltAsUniqueConstraints()
	namedByForeignKeys := indexesNamedByForeignKeys(diff, p.targetDialect())
	result = indexesTakingOver(result, diff, namedByForeignKeys, released, taken, autoIncrement)
	takenOver := diff.IndexesTakenOver()
	for _, ref := range diff.IndexRemovals() {
		if _, written := takenOver[ref]; written || replacements.Contains(ref) || autoIncrement.drops(ref) {
			continue
		}
		if p.isMySQLFamily() && p.tableGoes(diff, ref.TableName) || p.droppedByViewChange(diff, ref) {
			continue
		}
		// A removal a UNIQUE constraint addition rebuilds was already emitted
		// ahead of that addition, which is the only order the server accepts;
		// dropping it again here would land after the add and delete the key
		// the constraint now is. A released one went ahead of the column
		// changes, for the same reason.
		_, rebuilt := rebuiltAsConstraint[ref]
		_, dropped := released[ref]
		_, named := namedByForeignKeys[ref]
		if rebuilt || dropped || named {
			continue
		}
		result = append(result, p.dropIndexNode(diff, ref))
	}
	return result
}

// tableGoes reports a table this plan drops, which takes its indexes with it. A rollback of
// a new table lists them too. Dropping one first gains nothing, and MySQL and MariaDB answer
// 1075 where it is the key of an AUTO_INCREMENT column.
func (p *Planner) tableGoes(diff *difftypes.SchemaDiff, table string) bool {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	return slices.ContainsFunc(diff.TablesRemoved, func(removal difftypes.TableRemoval) bool {
		return objectlookup.Same(removal.Name, table, semantics)
	})
}

// dropIndexNode is the DROP INDEX for the removed index ref.
func (p *Planner) dropIndexNode(diff *difftypes.SchemaDiff, ref difftypes.IndexRef) ast.Node {
	dropIndexNode := ast.NewDropIndex(ref.Name).SetTable(ref.TableName)
	// The IF EXISTS guard on DROP INDEX is capability-gated INTENT (issue
	// #226): MariaDB accepts it, MySQL has no such form. The renderer
	// additionally validates the flag against its own target set, so the
	// guard is emitted only when both layers agree. Gating here (rather than
	// always setting the flag) keeps the capability composable — disabling
	// capability.DropIndexIfExists on a planner actually changes the plan.
	if p.capabilities().Has(capability.DropIndexIfExists) {
		dropIndexNode.SetIfExists()
	}
	if _, ownedByConstraint := diff.ConstraintBackedIndexRemovalSet()[ref]; ownedByConstraint {
		dropIndexNode.SetEnforcesUniqueConstraint()
	}
	return dropIndexNode
}

// releaseKeyNames drops the removed keys released holds, each as its removal
// step would drop it; see [keyrelease.Find]. An index another takes over from goes in
// the statement that adds the other, here rather than with the removals: a foreign key
// the plan keeps stands on it, and DROP INDEX alone answers Error 1553.
func (p *Planner) releaseKeyNames(result []ast.Node, diff *difftypes.SchemaDiff, released keyrelease.Releases, taken *takeoverLedger) []ast.Node {
	for _, info := range released.Constraints {
		result = append(result, p.dropConstraintNode(info))
	}
	written := make(map[difftypes.IndexRef]struct{})
	for _, ref := range released.Indexes {
		change, over := indexTakingOverFrom(diff, ref)
		if !over {
			result = append(result, p.dropIndexNode(diff, ref))
			continue
		}
		takeover := difftypes.IndexRef{Name: change.Index.Name, TableName: change.TableName}
		if _, done := written[takeover]; !done {
			result = append(result, indexTakingOverNodes(diff, change, taken)...)
			written[takeover] = struct{}{}
		}
	}
	return result
}

// writtenAtRelease reports whether the statement of change went ahead of the column
// changes, with an index it takes over from; see [Planner.releaseKeyNames].
func writtenAtRelease(change difftypes.IndexChange, released map[difftypes.IndexRef]struct{}) bool {
	return slices.ContainsFunc(change.Replaces, func(ref difftypes.IndexRef) bool {
		_, early := released[ref]
		return early
	})
}

// removeTables drops the tables a diff removes, but those a view takes the
// name of, which a handover dropped ahead of the view ([tableHandovers]).
func (p *Planner) removeTables(result []ast.Node, diff *difftypes.SchemaDiff, handovers tableHandovers) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, tableName := range deporder.TableDropOrderWithDependencies(diff.TablesRemoved.Names(), diff.DeclaredTables, diff.DeclaredTableDependencies) {
		if handovers.handsOverTable(tableName) {
			continue
		}
		// MySQL accepts a table drop even when a retained view still reads it.
		// The view remains in the catalog but fails when queried.
		if p.targetDialect() == platform.MySQL {
			for _, view := range diff.DeclaredViewLikes.Views {
				if deporder.RelationMatcherForDialect(view.Body, p.targetDialect(), semantics)(tableName) {
					result = append(result, ast.NewComment(fmt.Sprintf(
						"WARNING: Dropping table %s leaves view %s invalid because it still reads that table.", tableName, view.Name)))
				}
			}
		}
		dropTableNode := ast.NewDropTable(tableName).SetIfExists()
		if p.describes() {
			dropTableNode.SetCascade().SetComment("WARNING: This will delete all data!")
		}

		result = append(result, dropTableNode)
	}
	return result
}

func (p *Planner) handleEnumRemovals(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	for _, enumName := range diff.EnumsRemoved {
		astCommentNode := ast.NewComment(fmt.Sprintf("WARNING: %s enum %s removal requires updating all columns that use this enum type!", p.enumDialectLabel(), enumName))
		result = append(result, astCommentNode)
	}
	return result
}

// refuseUnplannableChanges refuses, before the diff is read further, the
// changes this planner cannot write for its target: an index changed in place,
// a feature the target does not host, a role membership, a DENY on a target
// other than SQL Server, a change of a serial column's sequence, and, on
// Oracle, a collation change on a column an index, key or CHECK uses.
func (p *Planner) refuseUnplannableChanges(diff *difftypes.SchemaDiff) error {
	if err := schemaprecondition.RefuseGeneratedKindChanges(p.targetDialect(), p.capabilities(), diff); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseIndexChangesInPlace(p.targetDialect(), diff); err != nil {
		return err
	}
	if err := p.refuseUnhostedFeatureChanges(diff); err != nil {
		return err
	}
	if p.targetDialect() == platform.Oracle {
		if err := oraclecollation.RefuseKeyedColumnChange(diff); err != nil {
			return err
		}
	}
	if err := schemaprecondition.RefuseRoleMemberships(p.targetDialect(), p.capabilities(), diff); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseDenies(p.targetDialect(), diff); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseConstraintDisables(p.targetDialect(), p.capabilities(), diff); err != nil {
		return err
	}
	if err := p.refuseColumnChangeDependents(diff); err != nil {
		return err
	}
	if err := p.refuseDropsUnderForeignKeysFromOutside(diff); err != nil {
		return err
	}
	// A nil diff is refused as invalid further on, where every planner refuses it.
	if diff != nil {
		if err := p.refuseUnreadRoutinePrivileges(diff); err != nil {
			return err
		}
	}
	if err := p.refuseUnsafeGrantOptionChanges(diff); err != nil {
		return err
	}
	return schemaprecondition.RefuseSerialSequenceChanges(p.targetDialect(), diff)
}

func (p *Planner) refuseUnsafeGrantOptionChanges(diff *difftypes.SchemaDiff) error {
	if diff == nil || !p.capabilities().Has(capability.RoleManagement) {
		return nil
	}
	if err := p.refuseAWiderGrantOptionRevoke(diff); err != nil {
		return err
	}
	if !p.grantOptionCoversTheObject() {
		return nil
	}
	spellings := newColumnSpellings(diff, p.targetDialect())
	if err := spellings.refuseTwoSpellings(diff, p.targetDialect()); err != nil {
		return err
	}
	return spellings.refuseASecondSpelling(diff, p.targetDialect())
}

// prepareMigrationDiff orders key renames on a copy, then validates the diff
// in the order the plan will use.
func (p *Planner) prepareMigrationDiff(diff *difftypes.SchemaDiff) (*difftypes.SchemaDiff, keyrelease.Releases, error) {
	if diff != nil && p.isMySQLFamily() {
		diff = counterPrimaryKeyChanges(diff, diff.EffectiveIdentifierSemantics(p.targetDialect()))
	}
	if diff != nil && p.targetDialect() == platform.SQLServer {
		ordered, err := constraintscope.OrderPrimaryKeyRenames(diff.ConstraintsAdded, diff.EffectiveIdentifierSemantics(p.targetDialect()))
		if err != nil {
			return nil, keyrelease.Releases{}, err
		}
		adjusted := *diff
		adjusted.ConstraintsAdded = ordered
		diff = &adjusted
	}
	clustered, err := p.validateMigrationDiff(diff)
	return diff, clustered, err
}

// validateMigrationDiff admits the diff and resolves the constraint and index
// identities before a planning step uses them.
func (p *Planner) validateMigrationDiff(diff *difftypes.SchemaDiff) (keyrelease.Releases, error) {
	if err := p.refuseUnplannableChanges(diff); err != nil {
		return keyrelease.Releases{}, err
	}
	// One fold, at the door, beside the index resolver that has always been
	// here. A diff the comparator produced arrives with its identities
	// resolved; one an embedder built by hand does not, and the zero identity
	// is a single key -- every such constraint would pair with every other
	// (stokaro/ptah#1663).
	constraintscope.Normalize(diff, diff.EffectiveIdentifierSemantics(p.targetDialect()))
	// The identity check alone. Nothing is resolved: an addition carries its
	// own declaration (stokaro/ptah#2315).
	if err := indexscope.ValidateDiffWithSemantics(
		p.targetDialect(),
		diff.EffectiveIdentifierSemantics(p.targetDialect()),
		diff,
	); err != nil {
		return keyrelease.Releases{}, err
	}
	return p.clusteredKeysReleased(diff)
}

// refuseUnplannable refuses, before a statement is planned, a change the target
// has no statement for.
func (p *Planner) refuseUnplannable(diff *difftypes.SchemaDiff) error {
	if err := p.rejectUniqueIncludeConstraints(diff); err != nil {
		return err
	}
	if err := refuseLostSQLSecurity(diff); err != nil {
		return err
	}
	if err := refuseForeignViewDefiner(diff, p.targetDialect()); err != nil {
		return err
	}
	if err := p.refuseDropWithoutCreate(diff); err != nil {
		return err
	}
	return p.validateSequenceChanges(diff)
}

// GenerateMigrationAST generates MySQL-specific migration AST statements from schema differences.
//
// This method transforms the schema differences captured in the SchemaDiff into executable
// MySQL AST statements that can be applied to bring the database schema in line with the target
// schema. The generated AST follows MySQL-specific syntax and best practices.
//
// # Migration Order
//
// The SQL statements are generated in a specific order to avoid dependency conflicts:
//  0. On MySQL, MariaDB and SQL Server, revoke every privilege the plan takes
//     away: MySQL and MariaDB keep a table or column privilege across DROP
//     TABLE and DROP COLUMN, and it applies again to an object created under
//     the same name; on all three a revoke or a grant on a whole table reaches
//     the column privileges of the same name
//  1. Create new tables (MySQL handles enums inline, no separate enum creation needed)
//  2. Modify existing tables (add/modify/remove columns)
//  3. Add new indexes
//  4. Remove constraints
//  5. Remove indexes (safe operations)
//  6. Remove tables (dangerous - commented out by default)
//
// # MySQL-Specific Features
//
//   - Inline ENUM types in column definitions (no separate CREATE TYPE statements)
//   - AUTO_INCREMENT columns for auto-increment functionality
//   - MySQL-specific syntax for ALTER statements
//   - Engine specifications (InnoDB, MyISAM, etc.)
//
// # Parameters
//
//   - diff: The schema differences to be applied
//   - generated: The target schema parsed from Go struct annotations
//
// # Examples
//
// Basic table creation with inline enum:
//
//	diff := &differtypes.SchemaDiff{
//		TablesAdded: []string{"users"},
//	}
//
//	generated := &schemamodel.Database{
//		Tables: []schemamodel.Table{
//			{Name: "users", StructName: "User"},
//		},
//		Fields: []schemamodel.Field{
//			{Name: "id", Type: "INT AUTO_INCREMENT", StructName: "User", Primary: true},
//			{Name: "status", Type: "ENUM('active','inactive')", StructName: "User"},
//		},
//	}
//
//	nodes, err := planner.GenerateMigrationAST(ctx, runtime, diff)
//	if err != nil {
//		return err
//	}
//	// Results in:
//	// CREATE TABLE users (id INT AUTO_INCREMENT PRIMARY KEY, status ENUM('active','inactive'));
//
// Table modification with column changes:
//
//	diff := &differtypes.SchemaDiff{
//		TablesModified: []differtypes.TableDiff{
//			{
//				TableName:    "users",
//				ColumnsAdded: []string{"email"},
//				ColumnsModified: []differtypes.ColumnDiff{
//					{ColumnName: "name", Changes: map[string]string{"type": "VARCHAR(255)"}},
//		},
//		},
//		},
//	}
//	// Results in ALTER TABLE statements for adding and modifying columns
//
// # Return Value
//
// Returns a slice of AST nodes representing SQL statements or an error when
// the diff cannot be planned safely. Each node can be rendered to SQL using a
// MySQL-specific visitor.
func (p *Planner) GenerateMigrationAST(ctx context.Context, runtime featureplan.Runtime, diff *difftypes.SchemaDiff) (plannedNodes []ast.Node, planErr error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return nil, err
	}
	defer func() {
		if err := ctx.Err(); err != nil {
			plannedNodes, planErr = nil, err
		}
	}()

	diff, clusteredHandover, err := p.prepareMigrationDiff(diff)
	if err != nil {
		return nil, err
	}
	var result []ast.Node

	if err := p.refuseUnplannable(diff); err != nil {
		return nil, err
	}

	// Note: MySQL doesn't use separate enum types like PostgreSQL
	// Enums are handled inline in column definitions, so we skip enum creation steps

	// 00. On MySQL, MariaDB and SQL Server every revoke runs first, before a
	// database, a table or a column is created. See [Planner.planRevokesFirst].
	result, err = p.planRevokesFirst(result, diff)
	if err != nil {
		return nil, err
	}

	// 0. The schemas the added objects live in are created before any of
	// them, by guards put in front of the finished plan; see the end of this
	// function. SQL Server only; the reason a schema is not created on the
	// other dialects of this planner is on [Planner.planSchemaPreconditions].
	// On MySQL and MariaDB a comparison of a whole server creates and changes
	// databases instead; see [Planner.planServerSchemas].
	result, err = p.planServerSchemas(result, diff)
	if err != nil {
		return nil, err
	}

	// 0. An owner's prerequisites, objects any other object may be stored on
	// or read and that read nothing themselves, are created here, before
	// every other object; see [Planner.hostsPrerequisites].
	prerequisiteCreation := len(result)

	// 0a. Name the declared objects this target cannot host, before anything
	// else that emits SQL, mirroring the order `schema render` emits them in.
	result = p.reportUnsupportedObjects(result, diff)

	// 0a. Plan the sequences this target does host, before tables: a column
	// DEFAULT may draw from one, and SQL Server enforces that dependency in
	// both directions.
	result = append(result, mssqlindex.Before(diff.FullText)...)
	result = p.planSequences(result, diff)

	// 0a2. Plan the roles this target does manage, before tables, because a
	// grant names a role that has to exist.
	result = p.planRoles(result, diff)

	// 0a3. An owner's types are created here, before tables: a column may be
	// declared with a domain as its type. The span sits after the roles and
	// before the routines that may name a type.
	if len(diff.DefinedTypes) > 0 && !mssqltypes.Enabled(p.targetDialect()) {
		return nil, fmt.Errorf("alias and table types are unsupported for %s", p.targetDialect())
	}
	result = append(result, mssqltypes.Creates(diff.DefinedTypes)...)
	typeCreation := featurehost.Span{Start: len(result), End: len(result)}

	// 0b. Build routine changes beside the relations they may read or be
	// called by. Their creation order is settled together after the view phase.
	routineStart := len(result)
	result = p.planFunctions(result, diff)

	// 1. Add enum change warnings (MySQL limitations)
	result = p.addEnumChangeWarnings(result, diff)

	// 2. Handle enum modifications (MySQL limitations)
	result = p.handleEnumModifications(result, diff)

	// 3. Add new tables, after the views that give a new table their name
	// are dropped; see [viewHandovers].
	handovers := p.planViewHandovers(diff)
	result = append(result, handovers.drops...)
	result = p.addNewTables(result, diff)

	// 4. Modify existing tables. On MySQL/MariaDB a column-type change on a
	// column that participates in a foreign key — as the referencing OR the
	// referenced column — is rejected while the constraint exists (MySQL
	// errno 3780, MariaDB errno 1832). The affected foreign keys are dropped
	// before any column modification and, where the constraint machinery does
	// not already own the re-add, recreated after every modification so the
	// change lands cleanly and both ends of the key stay type-compatible
	// (issue #694). A foreign key whose definition also changes (an ON DELETE
	// drift, issue #189) has its pre-MODIFY drop owned here but its re-add left
	// to addNewConstraints, which runs after the modifications; fkPlan.dropped
	// tells that machinery — and removeConstraints — to suppress their own now
	// redundant drop of the same (table, name).
	//
	// On SQL Server the CHECKs over a column whose type or collation changes
	// are planned first: a key that holds the name one of them comes back
	// under, and that step 4a drops, takes the foreign keys the diff removes
	// that reference its table along with the drops here.
	checks := p.planColumnChangeChecks(diff)
	fkPlan := p.planColumnTypeForeignKeyChanges(diff)
	p.releaseForeignKeysOverMovedKeys(diff, &fkPlan)
	p.releaseForeignKeysOverDroppedKeys(diff, &fkPlan)
	p.releaseForeignKeysOverColumnKeyDrops(diff, &fkPlan)
	p.releaseForeignKeysOverHeldKeys(diff, &fkPlan)
	p.releaseForeignKeysOverReplacements(diff, &fkPlan)
	checks.holders = p.releaseForeignKeysOverNameHolders(diff, &fkPlan, checks.holders)
	result = append(result, fkPlan.drops...)

	// 4.05. On SQL Server, the CHECKs over a column whose type or collation
	// changes leave ahead of the column changes and come back after them; see
	// [Planner.planColumnChangeChecks].
	result = append(result, checks.drops...)

	// 4a. Drop a removed key that holds the name a column's own UNIQUE takes,
	// before the column changes below add that key. Otherwise the server names
	// the column's key `x_2`, and the next comparison plans the key again.
	// Steps 6 and 6.7 skip what this drops.
	// A holder a foreign key still stands on goes in the statement that gives the
	// column its key instead; see [columnKeyHolders]. A removed constraint of
	// another table that holds the name a CHECK of step 4.05 comes back under
	// goes here too, on SQL Server, where constraint names are per schema.
	nameHolders := keyrelease.Find(diff, p.targetDialect())
	released := nameHolders.
		With(keyrelease.PrimaryKeysUnderColumnChanges(diff, p.targetDialect())).
		With(p.uniqueKeysUnderColumnChanges(diff)).
		With(keyrelease.UnderColumnDrops(diff, p.targetDialect())).
		With(keyrelease.UnderColumnKeys(diff, p.targetDialect())).
		With(p.primaryKeysUnderColumnDrops(diff)).
		With(p.indexesUnderTypeChanges(diff)).
		With(clusteredHandover).
		With(keyrelease.Releases{Constraints: checks.holders})
	uniquesRebuilt := p.uniquesRebuiltAsIndexes(diff, released)
	released = released.With(keyrelease.NamesIndexesTake(diff, p.targetDialect()).Without(uniquesRebuilt))
	autoIncrement := p.autoIncrementKeysOf(diff)
	incompatible := p.releaseIncompatibleIndexes(diff, fkPlan.dropped, autoIncrement)
	released = released.With(incompatible)
	taken := newTakeoverLedger(diff.EffectiveIdentifierSemantics(p.targetDialect()))
	released, stopped := p.holdAutoIncrementKeys(diff, autoIncrement, released, taken)
	result = append(result, stopped...)
	holders := p.columnKeyHoldersOf(diff, nameHolders, fkPlan.dropped)
	result = p.releaseKeyNames(result, diff, released.Without(holders.all), taken)

	// 4b. A column the removed primary key of its table lists is dropped in the
	// statement that drops the key; see [keyColumnDrops].
	keyColumns := p.keyColumnDropsOf(diff, released, autoIncrement, taken)
	result, columnDrops, err := p.modifyExistingTables(result, diff, released, holders, taken, autoIncrement, keyColumns)
	if err != nil {
		return nil, err
	}

	result = append(result, fkPlan.readds...)
	result = append(result, checks.readds...)

	// 4.3. On SQL Server, drop each removed CHECK or foreign key whose name a
	// feature object the plan declares takes, ahead of the views; see
	// [Planner.constraintsDroppedAhead].
	constraintsAhead := p.constraintsDroppedAhead(diff)
	result = p.dropConstraintsAhead(result, diff, constraintsAhead, checks.dropped, fkPlan.dropped)
	windows := featurehost.Windows{Creation: len(result), Release: p.releaseWindow(prerequisiteCreation)}

	// 4.4. Drop each table a view takes the name of, with the foreign keys the
	// plan removes; see [tableHandovers].
	tableHandover := p.planTableHandovers(diff, fkPlan.dropped)
	result = append(result, tableHandover.drops...)

	// 4.5. Add and modify views/triggers after tables exist.
	result, err = p.createViewsAndOrderRoutines(ctx, result, routineStart, diff, &windows)
	if err != nil {
		return nil, err
	}

	// 4.6. Create, replace and remove triggers in one block, after the columns
	// a new body uses exist and before the columns an old body reads go away.
	result = p.planTriggers(result, tableHandover.withoutTheirTriggers(diff))

	// 4.7. Drop the columns step 4 held back. Dependent feature operations
	// join the plan just before them: after the tables, columns, routines,
	// views and triggers a dependent object may name are created or changed,
	// and before any column, view, table or routine it names is removed. Their
	// owner orders its creations and drops among themselves.
	windows.Dependent = len(result)
	separated := incompatible.IndexSet()
	rebuiltAhead, otherIndexes := p.splitIndexAdditions(diff, uniquesRebuilt, autoIncrement, separated)
	result = p.addNewIndexes(result, diff, rebuiltAhead, uniquesRebuilt, autoIncrement, separated)
	columnDrops, diff = p.dropWithReaders(diff, columnDrops, &handovers)
	result = append(result, columnDrops...)

	// 5. Add new indexes
	result = p.addNewIndexes(result, diff, otherIndexes, uniquesRebuilt, autoIncrement, separated)
	result = changeIndexVisibility(result, diff)

	// 5.5. Add new constraints (must be done after tables and columns exist).
	// fkPlan.dropped suppresses the drop half of any FK modification whose
	// pre-MODIFY drop was already emitted at step 4, and the keys
	// DroppedWithColumns finds the drop of a key step 4.7 took with its column, and
	// released the drop of a key step 4a took ahead of the column changes.
	alreadyDropped := make(map[constraintHostKey]struct{}, len(fkPlan.dropped))
	maps.Copy(alreadyDropped, fkPlan.dropped)
	maps.Copy(alreadyDropped, checks.dropped)
	maps.Copy(alreadyDropped, constraintsAhead)
	maps.Copy(alreadyDropped, keyrelease.DroppedWithColumns(diff, p.targetDialect()))
	maps.Copy(alreadyDropped, keyrelease.UniquesTakenOver(diff, p.targetDialect()))
	maps.Copy(alreadyDropped, released.ConstraintSet())
	maps.Copy(alreadyDropped, uniquesRebuilt.ConstraintSet())
	maps.Copy(alreadyDropped, keyColumns.keysDroppedWithColumns())
	maps.Copy(alreadyDropped, autoIncrement.droppedConstraints(diff))
	if p.isMySQLFamily() {
		// Step 4 dropped each of these between the two changes of its column.
		maps.Copy(alreadyDropped, autoIncrement.primaryKeysDroppedByStopping(diff, p.targetDialect()))
	}
	leftovers := p.replacementLeftovers(diff, diff.EffectiveIdentifierSemantics(p.targetDialect()))
	leftovers = append(leftovers, p.primaryKeyRemovalsBeforeAdditions(diff, diff.EffectiveIdentifierSemantics(p.targetDialect()))...)
	leftovers = appendNewRemovals(leftovers, p.keyRemovalsBeforeForeignKeys(diff, diff.EffectiveIdentifierSemantics(p.targetDialect())))
	// 5.4. A key the plan adds over the column list another key holds goes
	// after that key, on a server that holds one key per list. A primary key
	// both answer is dropped here once: addNewConstraints skips a leftover
	// already dropped.
	holderDrops, holdersDropped := p.keyHolderDrops(diff, diff.EffectiveIdentifierSemantics(p.targetDialect()), alreadyDropped)
	result = append(result, holderDrops...)
	maps.Copy(alreadyDropped, holdersDropped)
	restoredKeys, restoredDropped := p.columnKeysRestored(diff, diff.EffectiveIdentifierSemantics(p.targetDialect()), alreadyDropped)
	result = append(result, restoredKeys...)
	maps.Copy(alreadyDropped, restoredDropped)
	result, err = p.addNewConstraints(result, diff, alreadyDropped, leftovers, released.IndexSet(), taken, keyColumns, autoIncrement)
	if err != nil {
		return nil, err
	}
	for _, leftover := range leftovers {
		alreadyDropped[leftover.Identity] = struct{}{}
	}
	validated := len(result)
	result = validateConstraints(result, diff)
	checks.retarget(result[validated:])

	// 5.6. Add field-level foreign keys after referenced
	// unique indexes and constraints have been created.
	result = p.addForeignKeysForNewColumns(result, diff)
	result = p.addForeignKeyConstraintsForNewTables(result, diff)

	// 5.65. Disable the constraints the declaration disables, once every
	// constraint the plan adds exists.
	disabled := len(result)
	result = disableConstraints(result, diff)
	checks.retarget(result[disabled:])

	// 5.7. Grant privileges once the objects they name exist.
	result = append(result, mssqlindex.After(diff.FullText)...)
	result, diff, err = p.planColumnRevokes(result, diff)
	if err != nil {
		return nil, err
	}
	result, err = p.planGrants(result, diff)
	if err != nil {
		return nil, err
	}

	// 6. Remove constraints before indexes. MySQL-family servers keep the
	// backing index after DROP FOREIGN KEY when the index was auto-created, so
	// rollback plans may need to drop both. The FK must go first. fkPlan.dropped
	// suppresses any removed-only FK already dropped at step 4, and the keys
	// DroppedWithColumns finds a key that went with its column at step 4.7.
	maps.Copy(alreadyDropped, released.ConstraintSet())
	maps.Copy(alreadyDropped, autoIncrement.primaryKeysDroppedByStopping(diff, p.targetDialect()))
	maps.Copy(alreadyDropped, tableHandover.foreignKeys)
	result = p.removeConstraints(result, diff, alreadyDropped)

	// 6.6. Remove view-like objects before dependent tables. Triggers were
	// removed at step 4.6.
	result = p.removeMaterializedViews(result, diff, handovers)
	result = p.removeViews(result, diff, handovers)

	// 6.7. Remove indexes after constraints so FK-backed indexes can be dropped.
	result = p.removeIndexes(result, diff, released.IndexSet(), taken, autoIncrement)

	// 6.8. Change the columns that no key can hold once they have changed.
	result = append(result, autoIncrement.changesBehindKeys(diff)...)

	// 7. Remove tables (dangerous!)
	windows.Removal = len(result)
	// The span starts where the routine ordering above starts, the one
	// position that ordering leaves where it was.
	windows.Lifecycle = p.lifecycleSpan(routineStart, windows.Removal)
	result = p.removeTables(result, diff, tableHandover)
	if p.dropsRoutinesLate() {
		result = p.removeRoutines(result, diff)
	}

	// 7a. Remove sequences after the tables whose defaults drew from them.
	result = p.removeSequences(result, diff)
	// After the tables, the routines and the sequences, whose names a feature
	// object the plan creates may take too.
	windows.Reclaim = p.reclaimWindow(len(result))

	// 7a2. An owner's types are dropped here, after the tables whose columns
	// were typed by them: Oracle answers ORA-11502 to a domain that still has
	// dependents.
	typeRemoval := featurehost.Span{Start: len(result), End: len(result)}
	if p.hostsTypes() {
		windows.Types = &featurehost.TypeWindows{Creation: typeCreation, Removal: typeRemoval}
	}

	// 7b. Revoke, then drop the roles, after the tables their grants named.
	result = p.removeGrantsAndRoles(result, diff)

	// 8. Handle enum removals (MySQL-specific warnings)
	result = p.handleEnumRemovals(result, diff)

	// 9. Drop the databases a comparison of a whole server removed, after
	// every object in them and every key into them is gone.
	result = append(result, mssqltypes.Drops(diff.DefinedTypes)...)
	result = p.removeServerSchemas(result, diff)

	// 10. An owner's prerequisites are dropped last, after every object that
	// was stored on them or read them.
	if p.hostsPrerequisites() {
		windows.Prerequisites = &featurehost.PrerequisiteWindows{Creation: prerequisiteCreation, Removal: len(result)}
	}

	result, created, err := p.scheduleFeatures(ctx, runtime, diff, result, windows)
	if err != nil {
		return nil, err
	}
	result = p.planSchemaPreconditions(result, diff, created)
	result = p.changeSchemaComments(result, diff)
	result = p.dropRemovedSchemas(result, diff)
	if !p.describes() {
		guards.Settle(result, guards.Options{HarmlessRaw: harmlessRawStatement})
	}
	warnLeftOutIdentityStarts(ctx, diff)
	return result, nil
}

// harmlessRawStatement reports a raw statement that removes no object: the
// LOCK TABLES and UNLOCK TABLES a trigger swap writes around the swap, and the
// DENY and GRANT a replaced routine gets back ([Planner.deniesGivenBack],
// [Planner.routinePrivilegesGivenBack]).
func harmlessRawStatement(raw *ast.RawSQLNode) bool {
	statement := strings.TrimSpace(raw.SQL)
	return strings.HasPrefix(statement, "LOCK TABLES") || strings.HasPrefix(statement, "UNLOCK TABLES") ||
		strings.HasPrefix(statement, "DENY ") || strings.HasPrefix(statement, "GRANT ")
}

// rejectUniqueIncludeConstraints refuses a covering UNIQUE this plan would have
// to create on a target that has no INCLUDE clause for one.
//
// It asks the diff, and only the diff. The question is about what this plan
// does: a constraint the plan creates cannot be created covering, and one the
// plan does not touch is not this plan's to refuse. Every way a covering UNIQUE
// reaches a statement here is an addition record -- a new table's table-level
// constraints arrive as additions too, measured through the comparison rather
// than assumed.
//
// A declaration holding such a constraint that this plan does not act on is a
// document that cannot target this family at all, which is a wider fact than a
// plan: `ptah schema render` drops the clause on five dialects without saying
// so, and stokaro/ptah#2538 is where that belongs -- at the point a declaration
// meets a target, covering every producer rather than this one path.
func (p *Planner) rejectUniqueIncludeConstraints(diff *difftypes.SchemaDiff) error {
	if diff == nil {
		return nil
	}
	for _, add := range diff.ConstraintsAdded {
		if !strings.EqualFold(add.Type, "UNIQUE") || len(add.IncludeColumns) == 0 {
			continue
		}
		return p.uniqueIncludeUnsupportedError(add.Name)
	}
	return nil
}

func (p *Planner) uniqueIncludeUnsupportedError(constraintName string) error {
	return &ptaherr.CapabilityError{
		Dialect: p.targetDialect(),
		Feature: "unique constraint include columns",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf(
			"%s does not support PostgreSQL INCLUDE columns on UNIQUE constraints; remove include columns from constraint %s or target PostgreSQL",
			p.enumDialectLabel(),
			constraintName,
		),
	}
}

func (p *Planner) rejectMaterializedViews(diff *difftypes.SchemaDiff) error {
	if len(diff.MaterializedViewsAdded) == 0 &&
		len(diff.MaterializedViewsModified) == 0 &&
		len(diff.MaterializedViewsRemoved) == 0 {
		return nil
	}
	// A target that has the object is planned rather than refused.
	//
	// This planner serves four engines and only one of them owns materialized
	// views: measured, MaterializedViews is false on the MySQL, MariaDB and SQL
	// Server presets and true on both Oracle presets. Keying the refusal on the
	// planner rather than on the capability made Ptah answer the same question
	// three different ways -- the preset published a check mark, the renderer
	// emitted the DDL, and this refusal told an Oracle user that MYSQL does not
	// support it (stokaro/ptah#1883).
	if p.capabilities().Has(capability.MaterializedViews) {
		return nil
	}
	// Same reason as enumDialectLabel: this planner serves more engines than
	// its package name. MySQL and MariaDB keep the joint spelling because the
	// two share the refusal and existing callers assert on it.
	engine := p.enumDialectLabel()
	if engine == "MySQL-family" {
		engine = "MySQL or MariaDB"
	}
	// The names are part of the refusal: "remove matview definitions" tells an
	// operator what kind of thing to look for, not which one, and a schema with
	// forty objects is then a search (stokaro/ptah#1628).
	message := fmt.Sprintf(
		"materialized views are not supported by %s; remove matview definitions for this target: %s",
		engine, strings.Join(changedMaterializedViewNames(diff), ", "))
	return (schemavalidation.Result{Complete: true, Diagnostics: []schemavalidation.Diagnostic{{
		Code: schemavalidation.UnsupportedFeature, Kind: "materialized view", Feature: "materialized views", Message: message,
	}}}).Err(p.targetDialect())
}

// createViews creates each view the diff adds and replaces each one whose
// query changed, a view after the views of the set its body reads. MySQL,
// MariaDB, SQL Server and Oracle check a view's query when it is created, so a
// view written before a view it reads stops the plan: `CREATE VIEW a AS SELECT
// n FROM b` before `CREATE VIEW b` fails with "Table 'b' doesn't exist".
//
// A replaced view takes part in the order: a new view reading a column the
// replacement adds follows it. Views the diff adds that read one another in a
// ring are refused by name, since no order creates them; a ring through a view
// that exists already is left in the order the diff gives, because the view it
// reads is there to be read.
func (p *Planner) createViews(result []ast.Node, diff *difftypes.SchemaDiff) ([]ast.Node, error) {
	dialect := p.targetDialect()
	semantics := diff.EffectiveIdentifierSemantics(dialect)
	nodes := make(map[string]*ast.CreateViewNode, len(diff.ViewsAdded)+len(diff.ViewsModified))
	added := make([]deporder.ViewLike, 0, len(diff.ViewsAdded))
	objects := make([]deporder.ViewLike, 0, len(diff.ViewsAdded)+len(diff.ViewsModified))
	// The view travels WITH the change, so this renders what it was handed
	// rather than looking the name back up in the desired schema.
	for _, view := range diff.ViewsAdded {
		object := deporder.ViewLike{Name: view.Name, Body: view.Body, DependsOn: view.DependsOn}
		nodes[view.Name] = modelast.FromView(view)
		added = append(added, object)
		objects = append(objects, object)
	}
	// The view this change leaves behind travels WITH it (stokaro/ptah#2315).
	for _, change := range diff.ViewsModified {
		if change.Desired.Name == "" {
			continue
		}
		node := modelast.FromView(change.Desired).SetReplace()
		node.Definer = definer.ViewClauseDefiner(change, diff.ConnectedAccount, dialect)
		nodes[change.Desired.Name] = node
		objects = append(objects, deporder.ViewLike{Name: change.Desired.Name, Body: change.Desired.Body, DependsOn: change.Desired.DependsOn})
	}
	if ring := deporder.ViewLikeCycleIn(added, dialect, semantics); len(ring) > 0 {
		return nil, fmt.Errorf("the views %s read one another in a cycle, so none of them can be created first: %s",
			strings.Join(ring, ", "), strings.Join(append(ring, ring[0]), " reads "))
	}
	for _, object := range deporder.ViewLikesForCreateIn(objects, dialect, semantics) {
		result = append(result, nodes[object.Name])
	}
	return result, nil
}

// removeViews drops the views a diff removes, but those a table takes the
// name of, which a handover dropped ahead of the table ([viewHandovers]).
func (p *Planner) removeViews(result []ast.Node, diff *difftypes.SchemaDiff, handovers viewHandovers) []ast.Node {
	for _, view := range diff.ViewsRemoved {
		if handovers.handsOverView(view.Name) {
			continue
		}
		result = append(result, ast.NewDropView(view.Name).SetIfExists())
	}
	return result
}

// addNewMaterializedViews emits the declared materialized views a diff adds.
//
// It runs beside createViews rather than inside it because the two produce
// different statements, and it is a no-op on every target whose preset does not
// carry the object: rejectMaterializedViews has already refused those.
func (p *Planner) addNewMaterializedViews(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
) []ast.Node {
	// The view travels WITH the change, so this renders what it was handed
	// rather than looking the name back up in the desired schema.
	for _, view := range diff.MaterializedViewsAdded {
		result = append(result, modelast.FromMaterializedView(view))
	}
	return result
}

// modifyExistingMaterializedViews replaces a changed materialized view.
//
// Oracle has no CREATE OR REPLACE for one -- the statement is CREATE
// MATERIALIZED VIEW and nothing else -- so a change is a drop and a create, the
// same shape the PostgreSQL planner uses for the same reason.
func (p *Planner) modifyExistingMaterializedViews(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
) []ast.Node {
	// The view travels WITH the change (stokaro/ptah#2315).
	for _, viewDiff := range diff.MaterializedViewsModified {
		if view := viewDiff.Desired; view.Name != "" {
			result = append(result, ast.NewDropMaterializedView(view.Name).SetIfExists())
			result = append(result, modelast.FromMaterializedView(view))
		}
	}
	return result
}

// removeMaterializedViews drops the materialized views a diff removes, before
// the tables they read, but those a table takes the name of, which a handover
// dropped ahead of the table ([viewHandovers]).
func (p *Planner) removeMaterializedViews(result []ast.Node, diff *difftypes.SchemaDiff, handovers viewHandovers) []ast.Node {
	for _, view := range diff.MaterializedViewsRemoved {
		if handovers.handsOverMaterializedView(view.Name) {
			continue
		}
		result = append(result, ast.NewDropMaterializedView(view.Name).SetIfExists())
	}
	return result
}

// addNewConstraints adds new table-level constraints via ALTER TABLE statements.
//
// This method processes constraints defined through Go struct annotations and creates
// appropriate ALTER TABLE ADD CONSTRAINT statements. Note that MySQL has different
// constraint support compared to PostgreSQL:
//
// # MySQL Constraint Limitations
//
//   - EXCLUDE constraints are not supported (PostgreSQL-specific)
//   - CHECK constraints have limited support in older MySQL versions
//   - Some constraint features may behave differently
//
// # Supported Constraint Types
//
//   - CHECK: Table-level CHECK constraints (MySQL 8.0.16+)
//   - UNIQUE: Table-level UNIQUE constraints spanning multiple columns
//   - PRIMARY KEY: Composite primary key constraints
//   - FOREIGN KEY: Table-level foreign key constraints
//
// # Field-Level Fallbacks
//
// The schemadiff comparator synthesizes field-level check= and foreign= drift
// into diff.ConstraintsAdded by name only — those constraints never reach
// generated.Constraints. addNewConstraints therefore falls back to resolving
// the constraint from the field annotations (mirroring the PostgreSQL planner)
// so an existing-column CHECK/FK drift is actually re-emitted instead of being
// silently dropped.
//
// # Modifications (DROP-before-ADD)
//
// A constraint name present in BOTH ConstraintsAdded and ConstraintsRemoved is
// a modification (the comparator expresses a changed constraint as remove + add
// of the same name — e.g. an on_delete change on a field-level FK, issue #189).
// The DROP is emitted here, immediately before the re-ADD, scoped to the exact
// host table(s) being re-added (issue #207); removeConstraints (which runs
// later) skips those (table, name) pairs and owns every remaining pure
// removal. MySQL accepts no IF EXISTS on constraint drops, so this
// exactly-once split between the two functions is what keeps a migration from
// aborting on a duplicate drop or colliding on a missing one.
//
// # Example Generated SQL
//
//	ALTER TABLE products ADD CONSTRAINT positive_price CHECK (price > 0);
//	ALTER TABLE users ADD CONSTRAINT uk_users_email_name UNIQUE (email, name);
//	ALTER TABLE posts DROP FOREIGN KEY fk_posts_user_id;
//	ALTER TABLE posts ADD CONSTRAINT fk_posts_user_id FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;
func (p *Planner) addNewConstraints(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	bracketDropped map[constraintHostKey]struct{},
	leftovers []difftypes.ConstraintRemovalInfo,
	releasedIndexes map[difftypes.IndexRef]struct{},
	taken *takeoverLedger,
	keyColumns keyColumnDrops,
	autoIncrement autoIncrementKeys,
) ([]ast.Node, error) {
	state := newConstraintPlanState(diff, diff.EffectiveIdentifierSemantics(p.targetDialect()))
	state.indexesNamedByForeignKeys = indexesNamedByForeignKeys(diff, p.targetDialect())
	state.diff = diff
	state.releasedIndexes = releasedIndexes
	state.taken = taken
	state.keyColumns, state.autoIncrement = keyColumns, autoIncrement

	// A foreign key whose column also changes type was already dropped before
	// the column modifications (issue #694, step 4). Seeding those (table, name)
	// keys into droppedForModify makes the re-add paths below skip the now
	// redundant drop while still emitting the ADD with the new definition —
	// MySQL has no IF EXISTS guard on constraint drops, so a duplicate drop
	// would abort the migration.
	maps.Copy(state.droppedForModify, bracketDropped)
	// A CHECK a stopped replacement left goes before every addition, the ADD
	// under its name among them ([Planner.replacementLeftovers]).
	for _, leftover := range leftovers {
		result = p.appendScopedDrop(result, leftover, state.droppedForModify, state.semantics)
	}

	addKeys := func(result []ast.Node) []ast.Node {
		return p.addPrimaryKeyConstraintsWithTables(result, diff, diff.TablesAdded.Names(), state)
	}
	// A foreign key the plan keeps needs a key on its referenced columns at every
	// moment. MySQL answers `DROP PRIMARY KEY, ADD PRIMARY KEY (code)` with Error
	// 1553 while the foreign key over the old key has nothing else to use, so a
	// UNIQUE the plan adds for it goes first. MariaDB takes either order.
	if !p.isMySQLFamily() {
		result = addKeys(result)
	}
	released := func(ref difftypes.IndexRef, _ struct{}) bool {
		_, dropped := releasedIndexes[ref]
		return dropped
	}
	rebuiltIndexes := diff.IndexRemovalsRebuiltAsUniqueConstraints()
	maps.DeleteFunc(rebuiltIndexes, released)
	maps.DeleteFunc(rebuiltIndexes, func(ref difftypes.IndexRef, _ struct{}) bool { return autoIncrement.drops(ref) })
	maps.DeleteFunc(state.indexesNamedByForeignKeys, released)
	additions := autoIncrement.withoutAutoIncrementKeys(diff, state)
	if p.targetDialect() == platform.SQLServer {
		created := diff.TablesAdded.Names()
		additions = slices.DeleteFunc(slices.Clone(additions), func(add difftypes.ConstraintAdditionInfo) bool {
			inside := add.Type == "UNIQUE" && clusteredConstraint(add.Type, add.Facets) &&
				objectlookup.Contains(created, add.TableName, state.semantics)
			if inside {
				state.handled[state.semantics.IndexIdentityKey(add.Name)] = struct{}{}
			}
			return inside
		})
	}
	result = p.addNonForeignKeyConstraintsWithTables(
		result,
		additions,
		rebuiltIndexes,
		state,
	)
	if p.isMySQLFamily() {
		result = addKeys(result)
	}
	result, err := p.addNamedConstraintsByKind(result, diff, state, nonForeignKeyConstraints)
	if err != nil {
		return nil, err
	}
	result = p.addForeignKeyConstraintsWithTables(result, diff.ConstraintsAdded, state)
	result, err = p.addNamedConstraintsByKind(result, diff, state, foreignKeyConstraints)
	if err != nil {
		return nil, err
	}
	return result, nil
}

type constraintKindFilter int

const (
	nonForeignKeyConstraints constraintKindFilter = iota
	foreignKeyConstraints
)

type constraintPlanState struct {
	// indexesNamedByForeignKeys is what [indexesNamedByForeignKeys] answers.
	indexesNamedByForeignKeys map[difftypes.IndexRef]struct{}
	// diff is the plan's diff, which says what an index takes over from.
	diff *difftypes.SchemaDiff
	// releasedIndexes is the indexes the plan drops ahead of its column changes.
	releasedIndexes map[difftypes.IndexRef]struct{}
	// taken is what the plan's statements have dropped of what additions take over
	// from.
	taken *takeoverLedger
	// keyColumns is the column drops a statement replacing a primary key holds.
	keyColumns keyColumnDrops
	// autoIncrement is the keys and the column changes that share a statement.
	autoIncrement      autoIncrementKeys
	semantics          identifier.Semantics
	removedNames       map[string]struct{}
	removalByTableName map[constraintHostKey]difftypes.ConstraintRemovalInfo
	removalsByName     map[string][]difftypes.ConstraintRemovalInfo
	addedHostsByName   map[string]map[string]struct{}
	handled            map[string]struct{}
	droppedForModify   map[constraintHostKey]struct{}
}

func newConstraintPlanState(
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
) constraintPlanState {
	// A constraint name present in BOTH ConstraintsAdded and ConstraintsRemoved
	// is a modification (the comparator expresses a changed constraint as
	// remove + add of the same name — e.g. an on_delete change on a field-level
	// FK, issue #189). Its old definition must be dropped before the re-add or
	// the ADD CONSTRAINT collides with the still-present constraint of the same
	// name (errno 1826 for FKs / 3822 for CHECKs).
	removedNames := make(map[string]struct{}, len(diff.ConstraintsRemoved))
	for _, name := range constraintscope.RemovalNames(diff) {
		removedNames[semantics.IndexIdentityKey(name)] = struct{}{}
	}

	// Removal info keyed by (table, name) so a same-name modification can be
	// dropped from each owning table with the correct FK-aware syntax before
	// being re-added. A mixin-shared FK name with on_delete/on_update drift on
	// >=2 host tables produces one ConstraintsRemoved entry per host
	// (same Name, distinct TableName); keying the map on the name alone would
	// collapse them to the last host, so only that host's old FK would be
	// dropped and the other hosts' ADD CONSTRAINT would collide with the
	// still-present same-named constraint ("Duplicate foreign key constraint
	// name", errno 1826). Keying on (table, name) keeps one removal per host so
	// each host gets its own DROP FOREIGN KEY. A single-host name still resolves
	// to exactly one entry, so #189 stays byte-identical (one DROP + one ADD).
	removalByTableName := make(map[constraintHostKey]difftypes.ConstraintRemovalInfo, len(diff.ConstraintsRemoved))
	for _, info := range diff.ConstraintsRemoved {
		removalByTableName[info.Identity] = info
	}

	// Removal info grouped by bare name, so the name-only ConstraintsAdded loop
	// below can scope a modified non-FK constraint's DROP to its concrete host
	// table(s). The comparator records every removal in
	// ConstraintsRemoved in lockstep with the bare ConstraintsRemoved
	// list, so a modified constraint's host is normally known here even though
	// the bare loop iterates names alone.
	removalsByName := make(map[string][]difftypes.ConstraintRemovalInfo, len(diff.ConstraintsRemoved))
	for _, info := range diff.ConstraintsRemoved {
		name := semantics.IndexIdentityKey(info.Name)
		removalsByName[name] = append(removalsByName[name], info)
	}

	// Hosts actually being re-ADDED under each name. A modified constraint's
	// pre-drop must hit only those hosts — NOT every host that merely has a
	// removal entry for the name. In the MIXED case (issue #207; postgres
	// sibling #206) a shared name is a modify on host A (re-added) and a PURE
	// removal on host B (not re-added): B's drop is owned by removeConstraints,
	// and MySQL has no IF EXISTS on constraint drops to absorb a duplicate, so
	// dropping B here as well would abort the migration on the second drop.
	addedHostsByName := make(map[string]map[string]struct{}, len(diff.ConstraintsAdded))
	for _, add := range diff.ConstraintsAdded {
		if add.TableName == "" {
			// An addition entry with no recorded host is hostless: a "" host
			// would match no removal entry, so keeping it here would make
			// emitModifyDropForName filter out every REAL removal host and
			// skip a required pre-drop. Treat the name as if it had no
			// recorded addition hosts at all.
			continue
		}
		name := semantics.IndexIdentityKey(add.Name)
		hosts := addedHostsByName[name]
		if hosts == nil {
			hosts = make(map[string]struct{})
			addedHostsByName[name] = hosts
		}
		hosts[semantics.QualifiedTableIdentityKey(add.TableName)] = struct{}{}
	}

	return constraintPlanState{
		semantics:          semantics,
		removedNames:       removedNames,
		removalByTableName: removalByTableName,
		removalsByName:     removalsByName,
		addedHostsByName:   addedHostsByName,
		handled:            make(map[string]struct{}),
		droppedForModify:   make(map[constraintHostKey]struct{}),
	}
}

func (p *Planner) addPrimaryKeyConstraintsWithTables(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	created []string,
	state constraintPlanState,
) []ast.Node {
	// Prefer the table-qualified additions when present. A field-level FK from an
	// embedded inline-relation mixin shares one name across every host table, and
	// down migrations restore modified CHECK/UNIQUE definitions from the
	// introspected DB schema. ConstraintsAdded carries the concrete
	// table + definition. Names handled here are recorded so the name-only loop
	// skips them.
	for _, add := range diff.ConstraintsAdded {
		if add.Type != "PRIMARY KEY" || add.TableName == "" || len(add.Columns) == 0 {
			continue
		}
		// The CREATE TABLE holds it (see [isPrimaryKeyConstraint]), or the column's own
		// statement does.
		if objectlookup.Contains(created, add.TableName, state.semantics) ||
			keyWrittenWithItsColumn(diff, add, state.semantics) || p.writesKeyWithAddedColumn(diff, add, state.semantics) ||
			state.autoIncrement.adds(difftypes.IndexRef{Name: add.Name, TableName: add.TableName}) {
			state.handled[state.semantics.IndexIdentityKey(add.Name)] = struct{}{}
			continue
		}
		// The key holds its columns already, so the name is all that moves, and
		// a foreign key over it has nothing to do. A dialect whose descriptor
		// renames a key in place ([descriptor.Comparison.PrimaryKeyRenames]) gets
		// the addition marked, and [Planner.removeConstraints] leaves the old
		// name's removal to this step.
		// A key renamed ahead of the column changes, where it held the name a
		// CHECK comes back under, is renamed once ([Planner.planColumnChangeChecks]).
		if _, renamedAhead := state.droppedForModify[constraintscope.Identity(state.semantics, add.TableName, add.RenamedFrom)]; add.RenamedFrom != "" && renamedAhead {
			state.handled[state.semantics.IndexIdentityKey(add.Name)] = struct{}{}
			continue
		}
		if add.RenamedFrom != "" {
			result = append(result, &ast.AlterTableNode{
				Name:       add.TableName,
				Operations: []ast.AlterOperation{&ast.RenameConstraintOperation{From: add.RenamedFrom, To: add.Name}},
			})
			state.handled[state.semantics.IndexIdentityKey(add.Name)] = struct{}{}
			continue
		}
		alter := withTakeovers(add.TableName, state.taken.drops(add.Replaces), &ast.AddConstraintOperation{
			Constraint: p.primaryKeyAdditionNode(diff, add),
		})
		if info, modified := state.removalByTableName[add.Identity]; modified {
			result = p.dropReplacedPrimaryKey(result, alter, info, state)
		}
		if len(alter.OneStatement) > 0 {
			alter.OneStatement = slices.Clone(alter.Operations)
		}
		warnings := state.keyColumns.withKeyReplacement(add.TableName, alter)
		result = append(result, state.autoIncrement.withStart(add.TableName, alter)...)
		result = append(append(result, alter), warnings...)
		state.handled[state.semantics.IndexIdentityKey(add.Name)] = struct{}{}
	}
	return result
}

// primaryKeyAdditionNode is the primary key add describes, with everything it carries. The
// deferral rides with the key: Oracle, which this planner also serves, defers a key
// (stokaro/ptah#3824). So does the access method, which MariaDB keeps (stokaro/ptah#3853), and
// so do the settings owners keep on the key, which the MySQL family writes in its definition.
func (p *Planner) primaryKeyAdditionNode(diff *difftypes.SchemaDiff, add difftypes.ConstraintAdditionInfo) *ast.ConstraintNode {
	primaryKey := ast.NewPrimaryKeyConstraint(add.Columns...)
	if primaryKeyNames.Get(p.targetDialect()) == "" {
		// SQL Server and Oracle keep the name, and a later file and the
		// rollback have to name it. MySQL and MariaDB name every key PRIMARY.
		primaryKey.Name = add.Name
	}
	primaryKey.Deferrable, primaryKey.Initially = add.Deferrable, add.Initially
	primaryKey.UsingMethod = add.UsingMethod
	primaryKey.Facets = p.primaryKeyFacetsForAddition(add, diff)
	primaryKey.Comment = add.Comment
	return primaryKey
}

// addNamedConstraintsByKind refuses an addition the record-driven passes could
// not render.
//
// A comparison describes every constraint it adds, the ones synthesized from a
// field's `check=` and `foreign=` included: they are folded into the same map
// before the comparison runs, so they reach the diff as records. A name arriving
// here has no body, and a diff that names a constraint it does not describe is a
// caller error.
//
// Resolving such a name against a declaration handed to the planner rests on an
// input shape -- a diff of names, planned against a schema that describes them
// -- that is withdrawn, which is what lets a planner take no declaration
// (stokaro/ptah#2315). The PostgreSQL planner made the same withdrawal first.
func (p *Planner) addNamedConstraintsByKind(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	state constraintPlanState,
	kind constraintKindFilter,
) ([]ast.Node, error) {
	wantForeignKey := kind == foreignKeyConstraints
	for _, constraintName := range constraintscope.AdditionNames(diff) {
		constraintIdentity := state.semantics.IndexIdentityKey(constraintName)
		if _, done := state.handled[constraintIdentity]; done {
			continue
		}
		if constraintRecordIsForeignKey(diff.ConstraintsAdded, constraintName) != wantForeignKey {
			continue
		}
		message := fmt.Sprintf(
			"%s: constraint %q is added without a definition the planner can render; "+
				"a diff has to describe the constraints it names",
			ptaherr.ErrInvalidSchemaDiff, constraintName,
		)
		return nil, (schemavalidation.Result{Complete: true, Diagnostics: []schemavalidation.Diagnostic{{
			Code: schemavalidation.InvalidSchema, Kind: "constraint", Object: constraintName, Message: message,
		}}}).Err(p.targetDialect())
	}
	return result, nil
}

// constraintRecordIsForeignKey answers which of the two passes a named addition
// belongs to, from the record the comparison carries for it.
//
// A record carrying no kind answers false, so such a name is refused once, by
// the non-foreign-key pass, rather than by both.
func constraintRecordIsForeignKey(additions difftypes.ConstraintAdditions, name string) bool {
	for _, add := range additions {
		if add.Name == name {
			return strings.EqualFold(add.Type, "FOREIGN KEY")
		}
	}
	return false
}

func (p *Planner) addForeignKeyConstraintsWithTables(
	result []ast.Node,
	additions difftypes.ConstraintAdditions,
	state constraintPlanState,
) []ast.Node {
	// The indexes one statement takes over from can hold the names of several foreign
	// keys the plan adds, and the statement drops them all, so it goes once, at the first
	// of those keys. Written again at the next, it answers `Error 1091: Can't DROP` on
	// MySQL 8.4 and 26.10 and MariaDB 12.3, after the keys before it are in.
	takeovers := make(map[difftypes.IndexRef]struct{})
	for _, add := range additions {
		if add.Type != "FOREIGN KEY" || add.TableName == "" {
			continue
		}
		// For a modification, emit the DROP FOREIGN KEY from this exact host
		// table before its re-add — only when this host's (table, name) is in
		// the removal set; a pure-add host gets no phantom drop.
		key := add.Identity
		if info, modified := state.removalByTableName[key]; modified {
			result = p.appendScopedDrop(result, info, state.droppedForModify, state.semantics)
		}
		ref := difftypes.IndexRef{Name: add.Name, TableName: add.TableName}
		if _, held := state.indexesNamedByForeignKeys[ref]; held {
			// A foreign key the plan keeps may stand on that index too, and its new
			// index then goes in the same statement, here rather than with the removals.
			if change, takenOver := indexTakingOverFrom(state.diff, ref); takenOver {
				takeover := difftypes.IndexRef{Name: change.Index.Name, TableName: change.TableName}
				if _, written := takeovers[takeover]; !written && !writtenAtRelease(change, state.releasedIndexes) {
					result = append(result, indexTakingOverNodes(state.diff, change, state.taken)...)
					takeovers[takeover] = struct{}{}
				}
			} else if len(state.taken.claim([]difftypes.IndexRef{ref})) > 0 {
				// A UNIQUE or a column's own UNIQUE that took the index over dropped it
				// already.
				result = append(result, ast.NewDropIndex(add.Name).SetTable(add.TableName))
			}
		}
		foreignKey := p.foreignKeyAdditionNode(add)
		result = append(result, withTakeovers(add.TableName, state.taken.drops(add.Replaces), foreignKey.Operations[0]))
		state.handled[state.semantics.IndexIdentityKey(add.Name)] = struct{}{}
	}
	return result
}

func (p *Planner) addNonForeignKeyConstraintsWithTables(
	result []ast.Node,
	additions difftypes.ConstraintAdditions,
	rebuiltIndexes map[difftypes.IndexRef]struct{},
	state constraintPlanState,
) []ast.Node {
	removalByTableName, handled, droppedForModify := state.removalByTableName, state.handled, state.droppedForModify
	semantics, taken := state.semantics, state.taken
	for _, add := range additions {
		// A record this pass owns is HANDLED whether or not it renders. The two
		// nil answers below are different facts: "the diff does not describe
		// this" is a caller error the named pass refuses, and "this target has
		// no enforced CHECK" is a capability skip that already carries its own
		// warning. Marking only the rendered ones would refuse the second
		// (stokaro/ptah#2315).
		if constraintRecordDescribes(add) {
			handled[semantics.IndexIdentityKey(add.Name)] = struct{}{}
		}
		// A CHECK the server named takes the name the author wrote in place
		// ([difftypes.ConstraintAdditionInfo.RenamedFrom]), and
		// [renamedPrimaryKeys] leaves the old name's removal alone.
		//
		// One a SQL Server column change dropped out of its way has no old
		// name left to rename, so it is added under the name the author wrote.
		_, dropped := droppedForModify[constraintscope.Identity(semantics, add.TableName, add.RenamedFrom)]
		if add.Type == "CHECK" && add.RenamedFrom != "" && !dropped {
			result = append(result, &ast.AlterTableNode{
				Name:       add.TableName,
				Operations: []ast.AlterOperation{&ast.RenameConstraintOperation{From: add.RenamedFrom, To: add.Name}},
			})
			continue
		}
		// A CHECK on a target that parses but does not enforce CHECK
		// (capability.CheckConstraintsEnforced absent -- MySQL before 8.0.16)
		// would be a silent no-op in the live schema while Ptah believes it
		// applied, so it is reported rather than emitted (issue #226). The
		// warning lives here rather than on a name-resolving path, so what the
		// target leaves out is said out loud either way (stokaro/ptah#2315).
		if add.Type == "CHECK" && constraintRecordDescribes(add) &&
			!p.capabilities().Has(capability.CheckConstraintsEnforced) {
			result = append(result, ast.NewComment(fmt.Sprintf(
				"WARNING: CHECK constraint %s skipped - %s", add.Name, p.checkNotEnforcedMessage())))
			continue
		}
		// EXCLUDE is PostgreSQL's, and no target this planner serves has it in
		// any spelling. The author asked for something the target cannot hold,
		// which is reported for the same reason as the CHECK above rather than
		// dropped in silence.
		constraint := p.constraintAdditionNode(add)
		if constraint == nil {
			continue
		}
		key := add.Identity
		info, modified := removalByTableName[key]
		if _, dropped := droppedForModify[key]; !dropped && p.addsCheckFirst(add, modified) {
			droppedForModify[key] = struct{}{}
			result = append(result, p.replacedCheck(add, constraint, p.dropConstraintNode(info))...)
			handled[semantics.IndexIdentityKey(add.Name)] = struct{}{}
			continue
		}
		if p.isMySQLFamily() && add.Type == "UNIQUE" && state.autoIncrement.replacesCounterKey(state.diff, add) {
			ref := difftypes.IndexRef{Name: add.Name, TableName: add.TableName}
			_, dropped := droppedForModify[key]
			_, index := rebuiltIndexes[ref]
			if (modified && !dropped) || index {
				droppedForModify[key] = struct{}{}
				drops := taken.drops(append(slices.Clone(add.Replaces), ref))
				result = append(result, withTakeovers(add.TableName, drops, &ast.AddConstraintOperation{Constraint: constraint}))
				continue
			}
		}
		if modified {
			result = p.appendScopedDrop(result, info, droppedForModify, semantics)
		}
		result = p.dropIndexRebuiltAsConstraint(result, add, rebuiltIndexes)
		result = append(result, withTakeovers(add.TableName, taken.drops(add.Replaces), &ast.AddConstraintOperation{Constraint: constraint}))
		handled[semantics.IndexIdentityKey(add.Name)] = struct{}{}
	}
	return result
}

// foreignKeyNamings holds each descriptor's ForeignKeyNaming, which the planner
// reads once per plan step that asks, where copying the whole descriptor
// through platform.Lookup costs more than the step.
var foreignKeyNamings = descriptortable.New(func(described descriptor.Dialect) descriptor.ForeignKeyNaming {
	return described.ForeignKeyNaming
})

// primaryKeyNames holds each descriptor's Comparison.PrimaryKeyName: the name
// the server gives every primary key, or empty where a key keeps the name it is
// declared with.
var primaryKeyNames = descriptortable.New(func(described descriptor.Dialect) string {
	return described.Comparison.PrimaryKeyName
})

// indexesNamedByForeignKeys answers the removed indexes under the name of a foreign key
// the plan adds on their table. The server builds a key an index of its name, so ADD
// CONSTRAINT answers `Error 1061: Duplicate key name` while the old index is there,
// measured on MySQL 8.4 and MariaDB 12.3, and the plan's index removals come after the
// additions. A key that starts with the old index's columns stands on it and builds
// none, and the comparison keeps such an index. The drop goes with the addition, after
// the DROP FOREIGN KEY of a key moved under its own name, which the index still serves
// until then, and [Planner.removeIndexes] leaves it alone. An index the plan adds back
// under that name is rebuilt by its own statement instead, with the key already gone;
// see [Planner.releaseForeignKeysOverMovedKeys].
func indexesNamedByForeignKeys(diff *difftypes.SchemaDiff, dialect string) map[difftypes.IndexRef]struct{} {
	// SQL Server, which this planner serves too, builds a key no index.
	if foreignKeyNamings.Get(dialect) != descriptor.ForeignKeyNamingTableNumbered {
		return nil
	}
	removed := make(map[difftypes.IndexRef]struct{}, len(diff.IndexesRemoved))
	for _, ref := range diff.IndexesRemoved {
		removed[ref] = struct{}{}
	}
	for _, ref := range diff.IndexAdditions() {
		delete(removed, ref)
	}
	named := make(map[difftypes.IndexRef]struct{})
	for _, add := range diff.ConstraintsAdded {
		ref := difftypes.IndexRef{Name: add.Name, TableName: add.TableName}
		if _, held := removed[ref]; held && strings.EqualFold(add.Type, "FOREIGN KEY") {
			named[ref] = struct{}{}
		}
	}
	return named
}

// dropIndexRebuiltAsConstraint drops the key this UNIQUE constraint addition is
// about to rebuild, before the addition rather than after it.
//
// A unique key and its constraint are one catalog row here, so
// `ADD CONSTRAINT ... UNIQUE` collides with a key of that name on that table:
// MySQL 9.7.1 answers `Error 1061 (42000): Duplicate key name 'uq_users_email'`.
// The pipeline emits constraint additions before index removals, so the drop is
// emitted here and [Planner.removeIndexes] leaves it alone; see
// [difftypes.SchemaDiff.IndexRemovalsRebuiltAsUniqueConstraints].
func (p *Planner) dropIndexRebuiltAsConstraint(
	result []ast.Node,
	add difftypes.ConstraintAdditionInfo,
	rebuiltIndexes map[difftypes.IndexRef]struct{},
) []ast.Node {
	ref := difftypes.IndexRef{Name: add.Name, TableName: add.TableName}
	if _, rebuilt := rebuiltIndexes[ref]; !rebuilt {
		return result
	}
	dropIndexNode := ast.NewDropIndex(ref.Name).SetTable(ref.TableName)
	if p.capabilities().Has(capability.DropIndexIfExists) {
		dropIndexNode.SetIfExists()
	}
	return append(result, dropIndexNode)
}

func (p *Planner) constraintAdditionNode(add difftypes.ConstraintAdditionInfo) *ast.ConstraintNode {
	if add.TableName == "" {
		return nil
	}
	name := writtenAdditionName(add)
	switch add.Type {
	case "CHECK":
		if add.CheckExpression == "" || !p.capabilities().Has(capability.CheckConstraintsEnforced) {
			return nil
		}
		return &ast.ConstraintNode{
			Type:        ast.CheckConstraint,
			Name:        name,
			Expression:  add.CheckExpression,
			Deferrable:  add.Deferrable,
			Initially:   add.Initially,
			NotEnforced: add.NotEnforced,
		}
	case "UNIQUE":
		if len(add.Columns) == 0 {
			return nil
		}
		unique := ast.NewUniqueConstraint(name, add.Columns...)
		unique.Deferrable, unique.Initially = add.Deferrable, add.Initially
		unique.Facets = add.Facets
		return unique
	default:
		return nil
	}
}

// writtenAdditionName is the name an added constraint is written with: none
// for one whose name the server chose, which a down migration restores. That
// name belongs to the database it was read from. Written out, it fails where
// another constraint already holds it, with ORA-02264 on Oracle, and keeps a
// server-chosen name on a constraint a later migration then finds by it.
func writtenAdditionName(add difftypes.ConstraintAdditionInfo) string {
	if add.GeneratedName {
		return ""
	}
	return add.Name
}

// appendScopedDrop appends a single table-qualified, type-aware constraint
// drop (ALTER TABLE <host> DROP FOREIGN KEY <name> / DROP CONSTRAINT <name>),
// deduped per (table, name) via dropped so a constraint name shared across
// host tables is dropped once per host and never twice for the same host.
// MySQL accepts no IF EXISTS on these drops, so exactly-once emission is what
// keeps a duplicate drop from aborting the migration.
func (p *Planner) appendScopedDrop(
	result []ast.Node,
	info difftypes.ConstraintRemovalInfo,
	dropped map[constraintHostKey]struct{},
	semantics identifier.Semantics,
) []ast.Node {
	dedupKey := info.Identity
	if _, done := dropped[dedupKey]; done {
		return result
	}
	dropped[dedupKey] = struct{}{}
	return append(result, p.dropConstraintNode(info))
}

// foreignKeyAdditionNode builds the ALTER TABLE ADD CONSTRAINT node for a
// table-qualified field-level FK addition (ConstraintsAdded). The
// concrete table comes from the comparator, so this is correct for FK names
// that repeat across the many tables embedding an inline-relation mixin
// (issue #197), unlike the legacy field scan keyed on a Go struct name.
func (p *Planner) foreignKeyAdditionNode(add difftypes.ConstraintAdditionInfo) *ast.AlterTableNode {
	fkRef := &ast.ForeignKeyRef{
		Table:    add.ForeignTable,
		Column:   add.ForeignColumn,
		Columns:  add.ForeignColumns,
		OnDelete: add.OnDelete,
		OnUpdate: add.OnUpdate,
		// Carried so the renderer refuses the list this family cannot write,
		// rather than the planner dropping it here. The same holds for the
		// deferral and enforcement, which neither engine takes on a foreign
		// key, and the MATCH type MySQL keeps (stokaro/ptah#3853).
		Deferrable:  add.Deferrable,
		Initially:   add.Initially,
		Match:       add.Match,
		NotEnforced: add.NotEnforced,
	}
	node := p.createForeignKeyAlterStatement(add.TableName, writtenAdditionName(add), add.Columns, fkRef)
	node.Operations[0].(*ast.AddConstraintOperation).Constraint.Facets = add.Facets
	return node
}

// checkNotEnforcedMessage says why a CHECK is skipped, naming the release
// line of the target's engine that does not enforce one: MySQL before 8.0.16,
// and MariaDB before 10.2, the floor capability.MariaDBLegacy covers.
func (p *Planner) checkNotEnforcedMessage() string {
	switch p.targetDialect() {
	case platform.SQLServer:
		return "the target does not enforce CHECK constraints"
	case platform.MariaDB:
		return "the target parses but does not enforce CHECK constraints (MariaDB < 10.2)"
	default:
		return "the target parses but does not enforce CHECK constraints (MySQL < 8.0.16)"
	}
}

// removeConstraints removes table-level constraints via ALTER TABLE statements.
//
// This method generates ALTER TABLE DROP statements for constraints that exist
// in the database but not in the generated schema.
//
// # MySQL Constraint Removal
//
// MySQL/MariaDB use a type-specific drop syntax:
//   - DROP FOREIGN KEY <name> for foreign key constraints (DROP CONSTRAINT is
//     not accepted for FKs on MySQL/MariaDB)
//   - DROP CONSTRAINT <name> for CHECK constraints (MySQL 8.0.19+ / MariaDB)
//   - DROP INDEX <name> for UNIQUE constraints
//   - DROP PRIMARY KEY for PRIMARY KEY constraints
//
// The owning table is carried on diff.ConstraintsRemoved (the bare
// ConstraintsRemoved name list does not retain it, and MySQL has no runtime
// name-only fallback like the postgres information_schema DO block).
//
// # Modification skip — keyed on (table, name), not the bare name
//
// A constraint whose (table, name) appears in BOTH the additions
// (ConstraintsAdded) and the removals is a modification: the
// comparator expresses a changed constraint as remove + add of the same name
// (e.g. an on_delete change on a field-level FK, issue #189). Those hosts are
// emitted as DROP-then-ADD by addNewConstraints, which runs earlier in the
// pipeline so the drop precedes the re-add; dropping them again here would
// remove the freshly added constraint.
//
// The skip MUST be keyed on (table, name): a shared constraint name can be a
// modify on host A and a PURE removal on host B. A bare-name skip treats B's
// removal as a modify owned by addNewConstraints and skips it, leaving B's
// stale constraint in place forever (issue #207; postgres sibling #206).
//
// A name that is re-added with NO recorded host (ConstraintsAdded carries the
// name but ConstraintsAdded has no entry — reverse/down and
// hand-built diffs) is skipped entirely: addNewConstraints already dropped
// every recorded removal host for it (see emitModifyDropForName), and MySQL
// accepts no DROP ... IF EXISTS to absorb a duplicate drop, so a second drop
// here would abort the migration. Exactly-once emission per (table, name) —
// split between the two functions and deduped inside each — is what stands in
// for postgres's IF EXISTS idempotency guard.
//
// FK removals are still emitted when the owning table is also being dropped.
// MySQL/MariaDB do not support PostgreSQL-style DROP TABLE CASCADE, and mutual
// FK cycles cannot be solved by table ordering alone. Dropping the FKs first
// gives both acyclic graphs and cycles a deterministic rollback path. Non-FK
// constraints on dropped tables stay implicit in the DROP TABLE operation.
func (p *Planner) removeConstraints(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	bracketDropped map[constraintHostKey]struct{},
) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	// (table, name) pairs being re-added — modifications owned by
	// addNewConstraints — plus, per name, how many hosts were recorded at all.
	modifyHosts := make(map[constraintHostKey]struct{}, len(diff.ConstraintsAdded))
	addedHostCounts := make(map[string]int, len(diff.ConstraintsAdded))
	for _, add := range diff.ConstraintsAdded {
		if add.TableName == "" {
			// Hostless addition entries do not count as recorded hosts —
			// mirroring addedHostsByName in addNewConstraints — so the
			// hostless-re-add rule below still engages and this side keeps
			// skipping the hosts the add side already dropped.
			continue
		}
		modifyHosts[add.Identity] = struct{}{}
		addedHostCounts[semantics.IndexIdentityKey(add.Name)]++
	}
	addedBareNames := make(map[string]struct{}, len(diff.ConstraintsAdded))
	for _, name := range constraintscope.AdditionNames(diff) {
		addedBareNames[semantics.IndexIdentityKey(name)] = struct{}{}
	}

	droppedTables := make(map[string]struct{}, len(diff.TablesRemoved))
	for _, t := range diff.TablesRemoved.Names() {
		droppedTables[semantics.QualifiedTableIdentityKey(t)] = struct{}{}
	}

	renamed := renamedPrimaryKeys(diff, semantics)
	dropped := make(map[constraintHostKey]struct{})
	for _, info := range foreignKeysFirst(diff.ConstraintsRemoved) {
		if info.TableName == "" {
			// No host recorded: there is no valid table-qualified ALTER TABLE
			// to emit and no runtime fallback on MySQL. Real comparator output
			// always carries the host.
			continue
		}
		key := info.Identity
		if _, modified := modifyHosts[key]; modified {
			// addNewConstraints owns this host's DROP-then-ADD; do not re-drop.
			continue
		}
		if _, moved := renamed[key]; moved {
			// The key addition step renamed it.
			continue
		}
		if _, preDropped := bracketDropped[key]; preDropped {
			// An earlier step dropped it: a foreign key ahead of a column-type
			// change (issue #694), or a CHECK a stopped replacement left, ahead
			// of the additions. Do not drop it a second time.
			continue
		}
		nameIdentity := semantics.IndexIdentityKey(info.Name)
		if _, added := addedBareNames[nameIdentity]; added && addedHostCounts[nameIdentity] == 0 {
			// Hostless re-add: addNewConstraints already dropped every
			// recorded removal host for this name.
			continue
		}
		if _, droppedTable := droppedTables[semantics.QualifiedTableIdentityKey(info.TableName)]; droppedTable &&
			!strings.EqualFold(info.Type, "FOREIGN KEY") {
			continue
		}
		result = p.appendScopedDrop(result, info, dropped, semantics)
	}
	return result
}

// renamedPrimaryKeys answers the removed primary keys and CHECKs an addition
// renames in place ([difftypes.ConstraintAdditionInfo.RenamedFrom]). The comparison keeps each in
// the removals, because a rollback reads it there to rename the key back, so the
// removal step has to leave it alone: after the rename the old name is gone, and on
// SQL Server its drop answers Msg 3728, `'rich_pkey' is not a constraint`.
func renamedPrimaryKeys(diff *difftypes.SchemaDiff, semantics identifier.Semantics) map[constraintHostKey]struct{} {
	renamed := make(map[constraintHostKey]struct{})
	for _, add := range diff.ConstraintsAdded {
		if add.RenamedFrom == "" {
			continue
		}
		old := add.Identity
		old.Name = semantics.IndexIdentityKey(add.RenamedFrom)
		renamed[old] = struct{}{}
	}
	return renamed
}

// foreignKeysFirst returns removals with the foreign keys ahead of the others, each
// group in the order the diff lists it. The server refuses to drop a UNIQUE key a foreign
// key stands on, with `Error 1553: needed in a foreign key constraint`, and that key may
// be on the same table or on one the diff lists earlier. Measured on MySQL 8.4 and
// MariaDB 12.3.
func foreignKeysFirst(removals difftypes.ConstraintRemovals) difftypes.ConstraintRemovals {
	ordered := slices.Clone(removals)
	slices.SortStableFunc(ordered, func(a, b difftypes.ConstraintRemovalInfo) int {
		return cmp.Compare(foreignKeyRank(a), foreignKeyRank(b))
	})
	return ordered
}

// foreignKeyRank orders a foreign key ahead of any other constraint.
func foreignKeyRank(info difftypes.ConstraintRemovalInfo) int {
	if strings.EqualFold(info.Type, "FOREIGN KEY") {
		return 0
	}
	return 1
}

// dropConstraintNode builds the ALTER TABLE drop statement for a single removed
// constraint, choosing the MySQL/MariaDB type-specific syntax and recording the
// planner's capability-derived intent (issue #226):
//
//   - FOREIGN KEY uses DROP FOREIGN KEY (never the generic clause);
//   - UNIQUE uses DROP INDEX on EVERY target (issue #195): a UNIQUE
//     constraint is backed by an index, and ALTER TABLE ... DROP INDEX is the
//     one spelling valid across the entire MySQL/MariaDB family (verified
//     live on MySQL 9.7 and MariaDB 10.11) — the generic clause would be
//     invalid SQL before MySQL 8.0.19;
//   - CHECK uses DROP CHECK when the target lacks the generic DROP CONSTRAINT
//     clause (capability.DropConstraintGeneric absent — MySQL 8.0.16–8.0.18);
//     a target with NEITHER spelling (capability.MySQLLegacy) gets a loud
//     WARNING comment instead of invalid SQL;
//   - everything else uses DROP CONSTRAINT (MySQL 8.0.19+ / MariaDB);
//   - the IF EXISTS guard is requested when the target accepts guarded drops
//     (capability.DropConstraintIfExists — MariaDB; MySQL rejects it). The
//     renderer validates the flag against its own capability set too, so a
//     stray intent flag can never reach a MySQL server. The exactly-once drop
//     discipline from issue #207 therefore stays load-bearing on MySQL, where
//     no guard exists; on MariaDB the guard is belt-and-braces on top of it.
func (p *Planner) dropConstraintNode(info difftypes.ConstraintRemovalInfo) ast.Node {
	caps := p.capabilities()
	op := &ast.DropConstraintOperation{
		ConstraintName: info.Name,
		ForeignKey:     strings.EqualFold(info.Type, "FOREIGN KEY"),
		IfExists:       caps.Has(capability.DropConstraintIfExists),
		// A name the server chose is not the name another database gives the
		// same constraint, so the renderer is handed what finds it there.
		GeneratedName:   info.GeneratedName,
		Columns:         slices.Clone(info.Columns),
		ForeignTable:    info.ForeignTable,
		CheckExpression: info.CheckExpression,
		Deferrable:      info.Deferrable,
		Initially:       info.Initially,
		TwinState:       info.TwinState,
		Disabled:        info.Disabled,
		NotValid:        info.NotValid,
		Twins:           info.Twins,
		TwinsKept:       info.TwinsKept,
	}
	switch {
	case op.ForeignKey:
		// DROP FOREIGN KEY carries the type information already.
	case strings.EqualFold(info.Type, "UNIQUE"):
		op.Unique = true
		// The UNIQUE spelling is an index drop, so its guard intent follows
		// the index-drop guard capability rather than the constraint-drop
		// one. Identical on the shipped presets (MariaDB has both, MySQL
		// neither), but a composed set may enable them independently and the
		// intent must match the chosen spelling.
		op.IfExists = caps.Has(capability.DropIndexIfExists)
	case strings.EqualFold(info.Type, "PRIMARY KEY"):
		op.PrimaryKey = true
	case strings.EqualFold(info.Type, "CHECK") && !caps.Has(capability.DropConstraintGeneric):
		if !caps.Has(capability.DropCheckClause) {
			// No generic clause and no DROP CHECK either (MySQLLegacy):
			// there is no valid spelling, so fail loudly instead of
			// emitting SQL the server rejects.
			return ast.NewComment(fmt.Sprintf("WARNING: cannot drop CHECK constraint %s on %s - the target supports neither DROP CONSTRAINT nor DROP CHECK", info.Name, info.TableName))
		}
		op.Check = true
	}
	return &ast.AlterTableNode{
		Name:       info.TableName,
		Operations: []ast.AlterOperation{op},
	}
}

// previousColumnNullable reads the value before the change out of a boolean
// change the comparison spells `before -> after`, such as nullable or unique.
func previousColumnNullable(change string) bool {
	before, _, ok := strings.Cut(change, " -> ")
	return ok && strings.TrimSpace(before) == "true"
}

// changedMaterializedViewNames lists every materialized view the diff touches,
// sorted and deduplicated so the refusal reads the same on every run.
func changedMaterializedViewNames(diff *difftypes.SchemaDiff) []string {
	names := slices.Concat(diff.MaterializedViewsAdded.Names(), diff.MaterializedViewsRemoved.Names())
	for _, view := range diff.MaterializedViewsModified {
		names = append(names, view.ViewName)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// constraintRecordDescribes reports whether an addition record says enough for
// this pass to know what the constraint is.
//
// It is the question the refusal asks, separated from whether the target can
// have the constraint at all: a CHECK with an expression is described even on a
// target that does not enforce CHECK constraints.
func constraintRecordDescribes(add difftypes.ConstraintAdditionInfo) bool {
	if add.TableName == "" {
		return false
	}
	switch add.Type {
	case "CHECK":
		return add.CheckExpression != ""
	case "UNIQUE":
		return len(add.Columns) > 0
	default:
		return false
	}
}

// dropReplacedPrimaryKey keeps a MySQL-family key present throughout its
// replacement. A separate DROP fails when AUTO_INCREMENT or an incoming
// foreign key needs the primary index, even if the next statement restores it.
func (p *Planner) dropReplacedPrimaryKey(result []ast.Node, alter *ast.AlterTableNode, info difftypes.ConstraintRemovalInfo, state constraintPlanState) []ast.Node {
	if p.targetDialect() != platform.MySQL && p.targetDialect() != platform.MariaDB {
		return p.appendScopedDrop(result, info, state.droppedForModify, state.semantics)
	}
	if _, done := state.droppedForModify[info.Identity]; done {
		return result
	}
	state.droppedForModify[info.Identity] = struct{}{}
	alter.Operations = append([]ast.AlterOperation{dropPrimaryKeyOperation(info, p.capabilities())}, alter.Operations...)
	return result
}
