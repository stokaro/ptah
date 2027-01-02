// Package clickhouse implements ClickHouse-specific migration planning.
//
// ClickHouse only honors a subset of the schema features expressible through
// Ptah's annotations: tables, columns, plain views, roles and grants, and a
// narrow set of constraints (CHECK only). Enums, custom types, extensions,
// functions and row-level security policies are PostgreSQL-shaped and have no
// direct equivalent here, so this planner emits no runnable SQL for them.
//
// Roles and grants are not in that list (stokaro/ptah#1025). ClickHouse's
// access control is its own shape rather than PostgreSQL's with different
// keywords -- a role carries no attributes at all,
// and a grant's scope is a two-part pattern with no object-type keyword -- so
// what a declaration may say is narrowed by internal/clickhouserbac before a
// plan is built, and rbac.go plans what survives. See rbac.go for the ordering
// the server forces on those statements.
//
// It does not drop them in silence. Every such object the diff carries is
// emitted as its AST node and reduced by the renderer to a
// `-- CLICKHOUSE: ... is not supported` comment naming the object, which is
// exactly what `ptah schema render --dialect clickhouse` produces for the same
// model -- the two surfaces have to give the same answer. Those comments are
// stripped before execution, so nothing unrunnable reaches the server.
//
// Common column operations join storage operations from the selected feature
// service in one dependency graph before any AST nodes are returned.
package clickhouse

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chdictionary"
	"ptah.run/internal/indexscope"
	"ptah.run/internal/modelast"
	"ptah.run/internal/planner/columnchange"
	"ptah.run/internal/planner/guards"
	"ptah.run/internal/planner/schemaprecondition"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlident"
)

// Planner implements the migration planner interface for ClickHouse.
type Planner struct {
	caps capability.Capabilities
	// statements is the statement style. This planner reads it for two
	// decisions: whether a dropped table carries the line comment that only
	// describes it, and whether a guard no earlier statement needs stays.
	statements planext.StatementStyle
	// rebuild says whether a change ClickHouse has no ALTER TABLE for creates
	// the table again, or is refused.
	rebuild tableRebuildPolicy
	// skipCheckScan plans an added CHECK without the scans of the rows the
	// table holds; see [checkChanges].
	skipCheckScan bool
}

// WithStatementStyle returns a copy of the planner that spells its statements
// in style. The receiver is not modified.
func (p *Planner) WithStatementStyle(style planext.StatementStyle) *Planner {
	cp := *p
	cp.statements = style
	return &cp
}

// WithCheckScanSkipped returns a copy of the planner that adds a CHECK
// without the SELECTs that scan the rows the table holds for one it refuses
// when skip is true, and with them when it is false. The receiver is not
// modified.
func (p *Planner) WithCheckScanSkipped(skip bool) *Planner {
	cp := *p
	cp.skipCheckScan = skip
	return &cp
}

// New returns a ClickHouse planner using the default ClickHouse 24 preset.
func New() *Planner { return NewWithCapabilities(capability.ClickHouse24()) }

// NewWithCapabilities returns a ClickHouse planner for a concrete server
// capability set. The set is cloned so later caller mutations cannot change a
// plan already being assembled. A nil set is conservative; New explicitly
// selects the default ClickHouse 24 preset.
func NewWithCapabilities(caps capability.Capabilities) *Planner {
	return &Planner{caps: caps}
}

func (p *Planner) capabilities() capability.Capabilities {
	return p.caps
}

func (p *Planner) initialDatabases(diff *difftypes.SchemaDiff) ([]ast.Node, error) {
	if diff == nil {
		return nil, ptaherr.ErrInvalidSchemaDiff
	}
	if len(diff.SchemasModified) > 0 {
		return nil, schemaprecondition.RefuseServerSchemas(platform.ClickHouse, diff)
	}
	if err := schemaprecondition.RefuseIndexChangesInPlace(platform.ClickHouse, diff); err != nil {
		return nil, err
	}
	if err := schemaprecondition.RefuseSerialSequenceChanges(platform.ClickHouse, diff); err != nil {
		return nil, err
	}
	if err := schemaprecondition.RefuseDenies(platform.ClickHouse, diff); err != nil {
		return nil, err
	}
	if err := schemaprecondition.RefuseConstraintDisables(platform.ClickHouse, p.capabilities(), diff); err != nil {
		return nil, err
	}
	if err := schemaprecondition.RefuseRoleMemberships(platform.ClickHouse, p.capabilities(), diff); err != nil {
		return nil, err
	}
	if err := schemaprecondition.RefuseSharedRowSecurity(platform.ClickHouse, diff); err != nil {
		return nil, err
	}
	var result []ast.Node
	for _, database := range diff.SchemasAdded {
		if database.Charset != "" || database.Collate != "" {
			return nil, schemaprecondition.RefuseServerSchemas(platform.ClickHouse, diff)
		}
		result = append(result, schemaprecondition.Node(database.Name, diff.SchemasAdded, diff.EffectiveIdentifierSemantics(platform.ClickHouse)))
	}
	return result, nil
}

// GenerateMigrationAST produces the AST node sequence that, when rendered
// against the ClickHouse renderer, brings the database from its current
// state (described by diff) to the target schema (described by generated).
//
// The output is ordered to satisfy ClickHouse's constraint that tables must
// be created before any subsequent ALTER references them:
//
//  1. Diagnostics for the sequences ClickHouse cannot host.
//  2. CREATE TABLE for every newly-added table, with its CHECK constraints,
//     after DROP for a view or materialized view that gives its name to one.
//  3. ALTER TABLE for every per-table column add/modify/drop, after the CHECK
//     and ASSUME drops and before their additions, with the SELECTs that scan
//     each table for the held rows an added CHECK refuses; see [checkChanges]
//     and [planAssumptions].
//  4. DROP TABLE for a removed table that gives its name to a view or
//     materialized view. Create roles, create or drop plain and materialized
//     views, and replace plain views. Revoke and grant privileges. Report
//     functions, RLS policies and triggers the model cannot express.
//  5. ADD INDEX for new data-skipping indexes.
//  6. DROP INDEX for removed indexes.
//  7. DROP TABLE for removed tables.
//
// Step 4 keeps roles ahead of grants because the server refuses a grant to a
// role it does not know (Code 511, UNKNOWN_ROLE), and keeps revokes ahead of
// grants because ClickHouse absorbs a narrower grant into a broader one in
// silence; rbac.go carries the measurements.
//
// Unsupported nodes in steps 1 and 4 emit no runnable SQL: the renderer reduces
// each to a named `-- CLICKHOUSE: ... is not supported` comment, in the order
// `schema render` produces for the same model. Plain-view, role and grant nodes
// are executable and retain what they declare.
func (p *Planner) GenerateMigrationAST(ctx context.Context, runtime featureplan.Runtime, diff *difftypes.SchemaDiff) (plannedNodes []ast.Node, planErr error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return nil, err
	}
	defer func() {
		if err := ctx.Err(); err != nil {
			plannedNodes, planErr = nil, err
		}
	}()

	result, err := p.initialDatabases(diff)
	if err != nil {
		return nil, err
	}

	// The identity check alone. Nothing is resolved: an addition carries its
	// own declaration (stokaro/ptah#2315).
	if err := indexscope.ValidateDiffWithSemantics(
		platform.ClickHouse,
		diff.EffectiveIdentifierSemantics(platform.ClickHouse),
		diff,
	); err != nil {
		return nil, err
	}

	if len(diff.EnumsAdded)+len(diff.EnumsRemoved)+len(diff.EnumsModified) > 0 {
		result = append(result, ast.NewComment("CLICKHOUSE: enum changes are ignored; declare ClickHouse Enum8/Enum16 columns inline via platform.clickhouse.type"))
	}

	rebuilds, err := p.planRebuilds(diff)
	if err != nil {
		return nil, err
	}
	handovers := p.planNameHandovers(diff)
	result = reportUnsupportedObjectsBeforeTables(result, diff)
	result = reportFunctions(result, diff, lambdaFunctions)
	result = append(result, handovers.beforeTables...)
	result = p.addNewTables(result, diff)
	projectionDrops, projectionAdds, err := planProjections(diff, rebuilds)
	if err != nil {
		return nil, err
	}
	before := slices.Concat(result, projectionDrops)
	checks := p.planCheckChanges(ctx, diff, rebuilds)
	altered, err := p.modifyExistingTables(nil, diff, rebuilds)
	if err != nil {
		return nil, err
	}
	columns, err := alterSteps(altered)
	if err != nil {
		return nil, err
	}
	assumptionDrops, assumptionAdds := planAssumptions(diff, rebuilds)
	columns = slices.Concat(checks.drops, assumptionDrops, columns, checks.additions, assumptionAdds)
	after, replacementDrops, err := planObjectsAfterTables(slices.Clone(handovers.beforeViews), diff, p.capabilities(), handovers)
	if err != nil {
		return nil, err
	}
	indexes, err := p.addNewIndexes(nil, diff, rebuilds)
	if err != nil {
		return nil, err
	}
	indexes = p.removeIndexes(indexes, diff, rebuilds)
	last := p.removeTables(nil, diff, handovers)

	nodes, err := p.scheduleStorage(ctx, runtime, diff, storagePhases{before: before, drops: replacementDrops, columns: columns, rebuilds: rebuilds, after: slices.Concat(projectionAdds, after), indexes: indexes, last: last})
	if err != nil {
		return nil, err
	}
	if p.statements == planext.StatementStyleExact {
		// An owner statement here changes a table's storage, a skipping index or
		// a row policy, and none of them removes a table or a view a later drop
		// names.
		guards.Settle(nodes, guards.Options{HarmlessOwner: func(ast.Node) bool { return true }})
	}
	for _, routine := range diff.FunctionsRemoved {
		if strings.Contains(routine.Body, "->") {
			nodes = append(nodes, ast.NewRawSQL("DROP FUNCTION IF EXISTS "+sqlident.Quote(platform.ClickHouse, routine.Name)))
		}
	}
	nodes, err = chdictionary.Arrange(nodes, diff.Dictionaries)
	if err != nil {
		return nil, err
	}
	for _, name := range diff.SchemasRemoved {
		nodes = append(nodes, ast.NewRawSQL("DROP DATABASE "+sqlident.Quote(platform.ClickHouse, name)))
	}
	return materializeIndexes(ctx, diff, nodes), nil
}

// addNewTables emits CREATE TABLE for every declared table the diff creates.
//
// Membership is asked by identity rather than as raw map lookup, for the same
// reason the SQLite planner's addTables does: `diff.TablesAdded` carries the
// comparator's spelling while `table.QualifiedName()` carries the declaration's,
// and a table whose two sides disagree got no CREATE TABLE at all -- no
// statement, no comment, and a plan that exits 0 having created nothing.
// addNewTables renders each created table from the creation the comparison
// carried for it, rather than walking the declaration and keeping the tables
// the diff named (stokaro/ptah#2315).
func (p *Planner) addNewTables(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	creations := diff.TablesAdded.Qualified(diff.DeclaredUserTypes, platform.ClickHouse).InDependencyOrder()
	for _, creation := range creations {
		// The captured creation carries prepared storage facets alongside the
		// common columns; the selected renderer owns their SQL spelling.
		tableNode := modelast.FromTableWithConstraints(creation.Table, creation.Fields, creation.Enums, platform.ClickHouse, creation.Constraints)
		withDeclaredChecks(tableNode, creation.Constraints)
		// The table's row policies are created with it: the comparison leaves
		// the children of a created table to the table's own transition.
		tableNode.OwnedObjects = creation.OwnedObjects
		result = append(result, tableNode)
	}

	return result
}

func (p *Planner) modifyExistingTables(result []ast.Node, diff *difftypes.SchemaDiff, rebuilds tableRebuilds) ([]ast.Node, error) {
	builder := objectidentity.NewBuilder(diff.EffectiveIdentifierSemantics(platform.ClickHouse))
	for _, td := range diff.TablesModified {
		if rebuilds.has(builder, td.TableName) {
			// The table is created again from its declaration, which holds
			// every column, comment and constraint this change would make.
			continue
		}
		if td.CommentChange != nil {
			result = append(result, &ast.AlterTableNode{
				Name:       td.TableName,
				Operations: []ast.AlterOperation{&ast.SetCommentOperation{Comment: td.CommentChange.Desired, HasCurrent: td.CommentChange.Current != ""}},
			})
		}
		// The column travels WITH the change, on both paths: an addition carries
		// the column it adds and a modification carries the column it renders
		// (stokaro/ptah#2315). There is no lookup left to fail.
		changes, err := orderedColumnChanges(&td, diff.DeclaredUserTypes.Enums)
		if err != nil {
			return nil, fmt.Errorf("change the columns of %s: %w", td.TableName, err)
		}
		result = append(result, changes...)
	}
	return result, nil
}

// modifiedColumn returns the statements that change one column the table keeps.
func modifiedColumn(table string, change difftypes.ColumnDiff, enums []schemamodel.Enum) ([]ast.Node, error) {
	if change.Desired.Name == "" {
		return nil, fmt.Errorf("%w: the diff carries no column definition for %s.%s", ptaherr.ErrInvalidSchemaDiff, table, change.ColumnName)
	}
	nodes := appendColumnComment(nil, table, change)
	if change.CommentChange != nil && len(change.Changes) == 0 {
		return nodes, nil
	}
	col := modelast.FromField(change.Desired, enums, platform.ClickHouse)
	// The previous default is what lets the renderer remove one: a
	// MODIFY COLUMN that names only a type keeps the default the column
	// had (stokaro/ptah#4030).
	previousDefault, defaultChanged := columnchange.PreviousDefault(change)
	return append(nodes, &ast.AlterTableNode{
		Name: table,
		Operations: []ast.AlterOperation{&ast.ModifyColumnOperation{
			Column:                col,
			PreviousType:          columnchange.PreviousType(change),
			TypeNarrows:           change.TypeNarrows,
			TypeNarrowingKnown:    change.PreviousType != "",
			PreviousNullable:      previousColumnNullable(change.Changes["nullable"]),
			HasPreviousNullable:   change.Changes["nullable"] != "",
			PreviousDefault:       previousDefault,
			HasPreviousDefault:    defaultChanged,
			PreviousGeneratedKind: change.PreviousGeneratedKind,
			Changed:               columnchange.Properties(change),
			HasChanged:            true,
		}},
	}), nil
}

func (p *Planner) addNewIndexes(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	rebuilds tableRebuilds,
) ([]ast.Node, error) {
	if len(diff.IndexesAdded) == 0 {
		return result, nil
	}
	replacements := indexscope.NewConflictSetWithSemantics(
		diff.EffectiveIdentifierSemantics(platform.ClickHouse),
		diff.IndexRemovals(),
	)
	// The declaration travels WITH the addition (stokaro/ptah#2315).
	builder := objectidentity.NewBuilder(diff.EffectiveIdentifierSemantics(platform.ClickHouse))
	for _, change := range diff.IndexesAdded {
		if rebuilds.has(builder, change.TableName) {
			// The rebuild creates every index the table declares.
			continue
		}
		ref := difftypes.IndexRef{Name: change.Index.Name, TableName: change.TableName}
		if replacements.Contains(ref) {
			result = append(result, ast.NewDropIndex(ref.Name).SetTable(ref.TableName).SetIfExists())
		}
		result = append(result, indexNode(change.Index, ref.TableName))
	}
	return result, nil
}

// indexNode is the ADD INDEX of a declared skipping index on a table. The
// structured parts travel with it: the renderer quotes a part that names a
// column and writes an expression as it is, and the key text alone cannot say
// which a part is.
func indexNode(index schemamodel.Index, tableName string) *ast.IndexNode {
	node := ast.NewIndex(index.Name, tableName, schemaprep.IndexKeyParts(index)...)
	if len(index.Parts) > 0 {
		node.SetParts(modelast.IndexParts(index.Parts))
	}
	if index.Unique {
		node.Unique = true
	}
	if index.Comment != "" {
		node.Comment = index.Comment
	}
	if index.Type != "" {
		node.Type = index.Type
	}
	// The owned skipping-index settings travel with the declaration; the
	// renderer resolves the creation defaults for any it leaves out.
	node.Facets = index.Facets
	// ClickHouse has no payload columns. The node carries them anyway, so
	// the renderer refuses the index with the message a render of the same
	// schema gives, instead of writing a skipping index without them
	// (stokaro/ptah#4112).
	node.IncludeColumns = append([]string(nil), index.IncludeColumns...)
	return node
}

func (p *Planner) removeIndexes(result []ast.Node, diff *difftypes.SchemaDiff, rebuilds tableRebuilds) []ast.Node {
	replacements := indexscope.NewConflictSetWithSemantics(
		diff.EffectiveIdentifierSemantics(platform.ClickHouse),
		diff.IndexAdditions(),
	)
	builder := objectidentity.NewBuilder(diff.EffectiveIdentifierSemantics(platform.ClickHouse))
	for _, ref := range diff.IndexRemovals() {
		if replacements.Contains(ref) || rebuilds.has(builder, ref.TableName) {
			// A table created again takes its indexes with the old table.
			continue
		}
		result = append(result, ast.NewDropIndex(ref.Name).SetTable(ref.TableName).SetIfExists())
	}
	return result
}

func (p *Planner) removeTables(result []ast.Node, diff *difftypes.SchemaDiff, handovers nameHandovers) []ast.Node {
	for _, name := range diff.TablesRemoved.Names() {
		if slices.Contains(handovers.tables, name) {
			continue
		}
		result = append(result, p.dropTable(name))
	}
	return result
}

// dropTable drops the table name, warning that its data goes with it unless
// the plan writes the exact statement style.
func (p *Planner) dropTable(name string) ast.Node {
	drop := ast.NewDropTable(name).SetIfExists()
	if p.statements != planext.StatementStyleExact {
		drop.SetComment("WARNING: dropping table will delete all data")
	}
	return drop
}

func previousColumnNullable(change string) bool {
	before, _, ok := strings.Cut(change, " -> ")
	return ok && strings.TrimSpace(before) == "true"
}

// appendColumnComment plans a column's comment change as a statement of its
// own. MODIFY COLUMN restates the type and the default and leaves the comment
// the column holds, so a change planned only as one never reaches the server
// and is planned again on every apply.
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
