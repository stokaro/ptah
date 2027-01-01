// Package sqlite plans schema migrations for SQLite.
package sqlite

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/featureplan"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/internal/defaultlit"
	"ptah.run/internal/deporder"
	"ptah.run/internal/indexscope"
	"ptah.run/internal/modelast"
	"ptah.run/internal/normalize"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/planner/guards"
	"ptah.run/internal/planner/schemaprecondition"
	"ptah.run/internal/planner/sqliterebuild"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqliteforeignkeys"
	"ptah.run/internal/tableref"
)

const DialectName = platform.SQLite

type Planner struct {
	caps capability.Capabilities
	// statements is the statement style. This planner reads it for two
	// decisions: whether a dropped table carries the line comment that only
	// describes it, and whether a guard no earlier statement needs stays.
	statements planext.StatementStyle
}

// WithStatementStyle returns a copy of the planner that spells its statements
// in style. The receiver is not modified.
func (p *Planner) WithStatementStyle(style planext.StatementStyle) *Planner {
	cp := *p
	cp.statements = style
	return &cp
}

func New() *Planner {
	return NewWithCapabilities(capability.SQLite3())
}

// NewWithCapabilities constructs a SQLite planner for a concrete server
// capability set. The set is cloned so later caller mutations cannot change
// planning behavior (stokaro/ptah#916).
func NewWithCapabilities(caps capability.Capabilities) *Planner {
	return &Planner{caps: caps}
}

// capabilities answers for a zero-value Planner too: the type is constructed
// directly in a few call sites, and a nil set there would refuse every view
// and trigger rather than plan the dialect default.
func (p *Planner) capabilities() capability.Capabilities {
	if p.caps.Len() == 0 {
		return capability.SQLite3()
	}
	return p.caps
}

func (p *Planner) GenerateMigrationAST(ctx context.Context, runtime featureplan.Runtime, diff *difftypes.SchemaDiff) (plannedNodes []ast.Node, planErr error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return nil, err
	}
	defer func() {
		if err := ctx.Err(); err != nil {
			plannedNodes, planErr = nil, err
		}
	}()

	if err := p.validateDiff(diff); err != nil {
		return nil, err
	}
	semantics := diff.EffectiveIdentifierSemantics(DialectName)
	rebuilds, err := planTableRebuilds(diff, semantics)
	if err != nil {
		return nil, err
	}

	result, pending := freeRebuildNames(diff, rebuilds)
	diff = &pending
	addedTables, err := p.addTables(diff, semantics)
	if err != nil {
		return nil, err
	}
	result = append(result, addedTables...)
	modifiedTables, err := p.modifyTables(diff, rebuilds)
	if err != nil {
		return nil, err
	}
	result = append(result, modifiedTables...)
	deferViews := tablesBecomingViews(diff, semantics)
	var late []ast.Node
	addOrDefer := func(nodes []ast.Node) {
		if deferViews {
			late = append(late, nodes...)
		} else {
			result = append(result, nodes...)
		}
	}
	addOrDefer(p.addViews(diff, semantics))
	modifiedViews, err := p.modifyViews(diff, semantics)
	if err != nil {
		return nil, err
	}
	result = append(result, modifiedViews...)
	addedTriggers, movedTriggers := p.addTriggers(diff, rebuilds, semantics)
	addOrDefer(addedTriggers)
	result = append(result, p.modifyTriggers(diff, rebuilds, semantics)...)
	addedIndexes, err := p.addIndexes(diff, rebuilds)
	if err != nil {
		return nil, err
	}
	result = append(result, addedIndexes...)
	result = append(result, p.removeIndexes(diff, rebuilds)...)
	result = append(result, p.removeTriggers(diff, semantics)...)
	addOrDefer(movedTriggers)
	result = append(result, p.removeViews(diff)...)
	removed, err := p.removeTables(diff, semantics)
	if err != nil {
		return nil, err
	}
	result = append(result, removed...)
	result = append(result, late...)
	result = withRebuildForeignKeySession(result, rebuilds)
	if p.statements == planext.StatementStyleExact {
		// A raw statement here is a pragma, a copy of a table's rows or a rename
		// of the copy, and none of them removes an object a later drop names.
		guards.Settle(result, guards.Options{HarmlessRaw: func(*ast.RawSQLNode) bool { return true }})
	}
	return result, nil
}

func (p *Planner) validateDiff(diff *difftypes.SchemaDiff) error {
	if err := schemaprecondition.RefuseServerSchemas(DialectName, diff); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseIndexChangesInPlace(DialectName, diff); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseSerialSequenceChanges(DialectName, diff); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseDenies(DialectName, diff); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseFeatureChanges(DialectName, withoutTableOptionsChanges(diff)); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseRoleMemberships(DialectName, p.capabilities(), diff); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseConstraintDisables(DialectName, p.capabilities(), diff); err != nil {
		return err
	}
	// The identity check alone. Nothing is resolved: an addition carries its
	// own declaration (stokaro/ptah#2315).
	if err := indexscope.ValidateDiffWithSemantics(
		DialectName,
		diff.EffectiveIdentifierSemantics(DialectName),
		diff,
	); err != nil {
		return err
	}
	if err := rejectUnsupportedChanges(diff); err != nil {
		return err
	}
	return p.rejectObjectsTheTargetDeclines(diff)
}

// withRebuildForeignKeySession wraps a plan that rebuilds a table in the
// foreign-key pragmas SQLite's own ALTER TABLE procedure prescribes.
//
// A rebuild drops the old table and renames a copy over it. If another table
// references the rebuilt one, the DROP is a foreign-key violation and the
// statement fails outright -- measured on SQLite 3.51: `FOREIGN KEY constraint
// failed`. Disabling enforcement for the duration is what makes the sequence
// legal, and without it a rebuild with inbound references has to be refused
// rather than planned.
//
// The pair wraps the whole plan rather than each rebuild, which is also where
// the pinned community binary puts it. One rebuild can reference a table a
// later statement rebuilds in turn, so per-rebuild pairs would re-enable
// enforcement between two halves of the same reshuffle.
//
// Applying this SQL needs more than printing it: PRAGMA foreign_keys is a
// no-op inside a transaction, so ptah's apply path lifts these two statements
// to the connection. See internal/atlasschema.applyStatements. The statements
// stay in the plan because the plan is also a file a person runs, and outside
// a transaction they do exactly what they say.
func withRebuildForeignKeySession(plan []ast.Node, rebuilds tableRebuilds) []ast.Node {
	if len(rebuilds.order) == 0 || len(plan) == 0 {
		return plan
	}
	wrapped := make([]ast.Node, 0, len(plan)+4)
	wrapped = append(wrapped,
		ast.NewDescriptiveComment("Disable foreign-key enforcement for the table rebuild below"),
		ast.NewRawSQL(sqliteforeignkeys.DisableStatement),
	)
	wrapped = append(wrapped, plan...)
	return append(wrapped,
		ast.NewDescriptiveComment("Restore foreign-key enforcement after the table rebuild"),
		ast.NewRawSQL(sqliteforeignkeys.EnableStatement),
	)
}

// withoutTableOptionsChanges is diff without the feature changes this planner
// converges by rebuilding their table ([sqliterebuild.TableRebuild]), such as
// a change of a table's options, so that every other named feature change is
// still refused for want of a handler.
func withoutTableOptionsChanges(diff *difftypes.SchemaDiff) *difftypes.SchemaDiff {
	if diff == nil {
		return nil
	}
	filtered := *diff
	filtered.TablesModified = make([]difftypes.TableDiff, len(diff.TablesModified))
	for position, table := range diff.TablesModified {
		table.FeatureChanges = slices.DeleteFunc(slices.Clone(table.FeatureChanges), sqliterebuild.IsTableRebuildChange)
		filtered.TablesModified[position] = table
	}
	return &filtered
}

func rejectUnsupportedChanges(diff *difftypes.SchemaDiff) error {
	if err := rejectUnsupportedSchemaObjects(diff); err != nil {
		return err
	}
	if err := rejectUnsupportedAccessControl(diff); err != nil {
		return err
	}
	return nil
}

// tableRebuilds is the set of existing tables whose diff cannot be expressed
// with SQLite's narrow ALTER TABLE grammar and is therefore executed as a
// create-new / copy-rows / drop-old / rename sequence.
//
// The order field keeps emission deterministic: tables reached through
// [difftypes.SchemaDiff.TablesModified] keep that slice's order, and tables reached
// only through a constraint change follow, sorted by name.
type tableRebuilds struct {
	// order holds the first spelling recorded of each table.
	order []string
	// targets is keyed by table identity ([identifier.Semantics.QualifiedTableIdentityKey]).
	// A column change spells its table as the declaration does and a removed
	// constraint as the catalog does, so `users` and `Users` are one table and
	// two strings. Keyed by the string, one plan rebuilds that table twice.
	targets map[string]rebuildTarget
	// semantics answers "is this reference the table this rebuild covers". A
	// trigger's owning table and a TableDiff's name are two different sources
	// and do not have to spell the schema the same way.
	semantics identifier.Semantics
}

// rebuildTarget records what a single table's rebuild has to account for.
type rebuildTarget struct {
	// tableName is the table's qualified name, as the diff spells it.
	tableName string
	// addedColumns are columns that exist only in the desired schema, so the
	// copy step must leave them out of the INSERT ... SELECT.
	addedColumns []string
}

func (r tableRebuilds) target(tableName string) (rebuildTarget, bool) {
	recorded := objectlookup.Find(r.order, tableName, r.semantics, identity)
	if recorded == nil {
		return rebuildTarget{}, false
	}
	target, ok := r.targets[r.semantics.QualifiedTableIdentityKey(*recorded)]
	return target, ok
}

func (r tableRebuilds) contains(tableName string) bool {
	_, ok := r.target(tableName)
	return ok
}

// identity is the name-of accessor for a slice that already holds names.
func identity(name string) string { return name }

// planTableRebuilds decides which existing tables need a rebuild.
//
// SQLite's ALTER TABLE can only rename a table, rename a column, add a column,
// or drop a column. Every other shape — a column's type, nullability, default
// or generated expression, and any table constraint — has to be rewritten
// through a new table. A constraint change that cannot be attributed to a table
// is still refused, because there is nothing to rebuild.
// The enum list these render with is the DECLARATION's, not the vocabulary the
// diff carries, and the difference is not cosmetic. SQLite is one of the
// dialects `normalizeInlineEnumsForCompare` normalizes for: the comparison
// sees a declaration whose enums are nil and whose enum columns are already
// TEXT with a CHECK, so `diff.DeclaredUserTypes.Enums` is empty by design.
// This planner creates a table by iterating the DECLARATION rather than the
// creation the comparison carried, so its fields still name the enum and the
// authored list is what inlines them. Substituting the carried vocabulary
// here renders `"status" enum_user_status`, which SQLite refuses with
// `unknown datatype` -- caught by TestRoundTripGeneratedSchemaThroughSQLite.
//
// Reading the carry instead means reading it for the COLUMNS too, which is
// the table-rebuild cluster of stokaro/ptah#2315 rather than this change.
func planTableRebuilds(
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
) (tableRebuilds, error) {
	rebuilds := tableRebuilds{targets: make(map[string]rebuildTarget), semantics: semantics}
	add := func(tableName string, addedColumns []string) {
		key := semantics.QualifiedTableIdentityKey(tableName)
		target, seen := rebuilds.targets[key]
		if !seen {
			target = rebuildTarget{tableName: tableName}
			rebuilds.order = append(rebuilds.order, tableName)
		}
		target.addedColumns = append(target.addedColumns, addedColumns...)
		rebuilds.targets[key] = target
	}

	for _, table := range diff.TablesModified {
		if !sqliterebuild.NeedsTableRebuild(table) {
			continue
		}
		add(table.TableName, table.ColumnsAdded.Names())
	}

	// A column shape `ALTER TABLE ... ADD COLUMN` cannot express is a reason to
	// rebuild, exactly like a type or nullability change. It reads as a separate
	// case only because the diff calls it an addition; the table that results is
	// the same one CREATE TABLE would have written, and a table already being
	// rebuilt for another reason has always taken such a column without comment.
	// Refusing here instead told the operator a rebuild plan was required by a
	// tool that writes rebuild plans (stokaro/ptah#1707).
	for _, table := range diff.TablesModified {
		for _, field := range table.ColumnsAdded {
			// The column travels WITH the change, so its shape is read off the
			// change rather than looked back up (stokaro/ptah#2315).
			if !addedColumnNeedsRebuild(modelast.FromField(field, diff.DeclaredUserTypes.Enums, DialectName)) {
				continue
			}
			add(table.TableName, table.ColumnsAdded.Names())
			break
		}
	}

	constrained, err := existingTablesWithConstraintChanges(diff, semantics)
	if err != nil {
		return tableRebuilds{}, err
	}
	for _, tableName := range constrained {
		// The columns this table gains in the SAME diff have to travel with it.
		// A table reaches this loop when its constraint change arrived at schema
		// level (ConstraintsAdded) rather than on the TableDiff, so
		// [sqliterebuild.NeedsTableRebuild] answered false and the loop above
		// skipped it -- even though the diff also adds columns to it.
		//
		// Passing nil here made rebuildCopiedColumns copy the new column out of
		// the old table, where it does not exist. SQLite reads an unknown
		// double-quoted identifier as a STRING LITERAL, so every row received
		// the column's own name instead of NULL and `schema apply` exited 0
		// saying it succeeded (#930).
		//
		// A table the loop above already added arrives here carrying the same
		// names a second time. That is inert, not a bug worth a branch:
		// rebuildCopiedColumns turns addedColumns into a set before using it, so
		// a repeat cannot change the plan, and a guard against it would be a
		// branch no fixture could redden.
		add(tableName, addedColumnsFor(diff, tableName, semantics))
	}
	return rebuilds, nil
}

// existingTablesWithConstraintChanges returns the sorted names of tables that
// keep existing across the diff while gaining or losing a constraint. Adding
// and dropping a table already carries its constraints inline, so those are
// skipped.
// The two `Contains` questions below cross two different sources: a constraint's
// owning table comes from the declaration or from the catalog, while
// TablesAdded/TablesRemoved carry the comparator's spelling. Asking them as raw
// string membership answered "not being created" for a table the diff creates as
// `main.t` while the constraint names it `t`, and the table was then rebuilt as
// well as created. SQLite folds ASCII, so the same split opens on case alone.
func existingTablesWithConstraintChanges(
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
) ([]string, error) {
	// Keyed by IDENTITY, and holding the spelling to plan with.
	//
	// A modified constraint arrives as an addition spelled the way the
	// DESCRIPTION wrote its table and a removal spelled the way the CATALOG
	// reports it, so `widget` and `main.widget` are one table and two strings.
	// Keyed by the string, the pair asked for the table to be rebuilt TWICE:
	// two CREATE/INSERT/DROP/RENAME blocks, the second copying every row of a
	// table the first had just rewritten (stokaro/ptah#1987).
	//
	// The FIRST spelling recorded is the one carried, which makes the choice
	// deterministic rather than a function of which loop ran last. Both resolve
	// to the same table downstream -- the value is a lookup key from here on,
	// and the plan is byte-identical either way -- so this is a tie broken, not
	// a correctness rule.
	tables := make(map[string]string)
	record := func(table string) {
		key := semantics.QualifiedTableIdentityKey(table)
		if _, seen := tables[key]; !seen {
			tables[key] = table
		}
	}
	named := make(map[string]bool, len(diff.ConstraintsAdded)+len(diff.ConstraintsRemoved))
	for _, constraint := range diff.ConstraintsAdded {
		named[constraint.Name] = true
		if !objectlookup.Contains(diff.TablesAdded.Names(), constraint.TableName, semantics) {
			record(constraint.TableName)
		}
	}
	for _, constraint := range diff.ConstraintsRemoved {
		named[constraint.Name] = true
		if !objectlookup.Contains(diff.TablesRemoved.Names(), constraint.TableName, semantics) {
			record(constraint.TableName)
		}
	}
	// A change that names no host cannot be planned here: SQLite rebuilds the
	// table around a constraint, and there is no table to rebuild.
	//
	// Every name is described, so the question is asked of the record that is
	// missing a host rather than of a bare name with no record beside it.
	unattributed := slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
		return add.TableName == ""
	}) || slices.ContainsFunc(diff.ConstraintsRemoved, func(removal difftypes.ConstraintRemovalInfo) bool {
		return removal.TableName == ""
	})
	if unattributed {
		return nil, unsupportedFeaturef("changing constraints on existing tables requires a table rebuild plan")
	}
	names := slices.Collect(maps.Values(tables))
	slices.Sort(names)
	return names, nil
}

// rejectObjectsTheTargetDeclines refuses the two object kinds this planner does
// have a code path for when the target's own capability set declines them.
//
// It is separate from rejectUnsupportedChanges because the two answer different
// questions. That one is about SQLite's grammar -- there is no CREATE SEQUENCE
// to emit at any version, so the refusal cannot be lifted by a capability set.
// This one is about the server in front of us, and a set that declines views or
// triggers must not be handed statements creating them (stokaro/ptah#916).
func (p *Planner) rejectObjectsTheTargetDeclines(diff *difftypes.SchemaDiff) error {
	caps := p.capabilities()
	if !caps.Has(capability.Views) && touchesViews(diff) {
		return unsupportedFeaturef("views are not supported by the target capability set")
	}
	if !caps.Has(capability.Triggers) && touchesTriggers(diff) {
		return unsupportedFeaturef("triggers are not supported by the target capability set")
	}
	return nil
}

func touchesViews(diff *difftypes.SchemaDiff) bool {
	return len(diff.ViewsAdded) > 0 || len(diff.ViewsModified) > 0 || len(diff.ViewsRemoved) > 0
}

func touchesTriggers(diff *difftypes.SchemaDiff) bool {
	return len(diff.TriggersAdded) > 0 || len(diff.TriggersModified) > 0 || len(diff.TriggersRemoved) > 0
}

// rejectUnsupportedSchemaObjects refuses the object kinds SQLite has no grammar
// for, naming the objects it refused.
//
// The names are the point. Refusing with "functions are not supported" tells an
// operator that something in their schema is a function, which they knew; it
// does not tell them WHICH function to remove or move, and a schema with forty
// objects is then a search (stokaro/ptah#1628).
func rejectUnsupportedSchemaObjects(diff *difftypes.SchemaDiff) error {
	if names := changedNames(diff.MaterializedViewsAdded.Names(), diff.MaterializedViewsRemoved.Names(), materializedViewNames(diff)); len(names) > 0 {
		return unsupportedFeaturef("materialized views are not supported: %s", strings.Join(names, ", "))
	}
	if names := changedNames(diff.FunctionsAdded.Names(), diff.FunctionsRemoved.Names(), functionNames(diff)); len(names) > 0 {
		return unsupportedFeaturef("functions are not supported: %s", strings.Join(names, ", "))
	}
	if names := changedNames(diff.SequencesAdded.Names(), diff.SequencesRemoved.Names(), sequenceNames(diff)); len(names) > 0 {
		return unsupportedFeaturef("sequences are not supported: %s", strings.Join(names, ", "))
	}
	return nil
}

// changedNames merges the added, removed and modified name lists of one object
// kind into one sorted, deduplicated list for the refusal to print.
func changedNames(added, removed, modified []string) []string {
	names := slices.Concat(added, removed, modified)
	slices.Sort(names)
	return slices.Compact(names)
}

// rejectUnsupportedAccessControl refuses roles, grants and row-level security,
// naming the objects for the reason rejectUnsupportedSchemaObjects does.
func rejectUnsupportedAccessControl(diff *difftypes.SchemaDiff) error {
	if names := rowLevelSecurityNames(diff); len(names) > 0 {
		return unsupportedFeaturef("row-level security is not supported: %s", strings.Join(names, ", "))
	}
	if names := roleAndGrantNames(diff); len(names) > 0 {
		return unsupportedFeaturef("roles and grants are not supported: %s", strings.Join(names, ", "))
	}
	return nil
}

// rowLevelSecurityNames lists every policy and every table whose row-level
// security the diff changes.
func rowLevelSecurityNames(diff *difftypes.SchemaDiff) []string {
	names := slices.Concat(diff.RLSEnabledTablesAdded.Names(), diff.RLSEnabledTablesRemoved.Names())
	for _, policy := range slices.Concat(diff.RLSPoliciesAdded, diff.RLSPoliciesRemoved) {
		names = append(names, policy.PolicyName)
	}
	for _, policy := range diff.RLSPoliciesModified {
		names = append(names, policy.PolicyName)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// roleAndGrantNames lists every role the diff changes and every role a changed
// grant names, which is what an operator has to find in their schema.
func roleAndGrantNames(diff *difftypes.SchemaDiff) []string {
	names := slices.Concat(diff.RolesAdded.Names(), diff.RolesRemoved.Names())
	for _, role := range diff.RolesModified {
		names = append(names, role.RoleName)
	}
	for _, grant := range slices.Concat(diff.GrantsAdded, diff.GrantsRemoved) {
		names = append(names, grant.Role)
	}
	for _, grant := range slices.Concat(diff.GrantOptionsAdded, diff.GrantOptionsRevoked) {
		names = append(names, grant.Role)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// addTables renders each created table from the creation the comparison
// carried for it.
//
// Walking the DECLARATION and keeping the tables the diff names renders from
// the declaration's fields and enums as well, which makes the enum vocabulary
// unsubstitutable here: SQLite is one of the dialects the comparison normalizes
// enums away for, so the carried vocabulary is empty while the DECLARATION's
// columns still name the enum.
//
// Reading the creation settles it, because the creation carries the columns
// the comparison produced: already `TEXT` with the CHECK the enum folds to.
// The vocabulary it is qualified against is empty on this dialect and the
// qualification is a no-op, which is correct rather than incidental -- an
// inline enum has no schema to name (stokaro/ptah#2315).
func (p *Planner) addTables(
	diff *difftypes.SchemaDiff,
	_ identifier.Semantics,
) ([]ast.Node, error) {
	var result []ast.Node
	for _, creation := range diff.TablesAdded.Qualified(diff.DeclaredUserTypes, DialectName).InDependencyOrder() {
		node := modelast.FromTableWithConstraints(creation.Table, creation.Fields, creation.Enums, DialectName, creation.Constraints)
		if err := addInlineConstraints(node, creation.Table, creation.Constraints); err != nil {
			return nil, err
		}
		result = append(result, node)
	}
	return result, nil
}

func addInlineConstraints(node *ast.CreateTableNode, table schemamodel.Table, constraints []schemamodel.Constraint) error {
	for _, constraint := range constraints {
		if !constraintBelongsToTable(constraint, table) {
			continue
		}
		if strings.EqualFold(constraint.Type, "EXCLUDE") {
			return unsupportedFeaturef(
				"table %s declares EXCLUDE constraint %s: SQLite has no EXCLUDE constraint. "+
					"Express the same rule as a UNIQUE index when it compares whole values for equality, "+
					"or as a CHECK constraint or trigger when it does not",
				table.QualifiedName(), constraint.Name)
		}
		if slices.ContainsFunc(node.Constraints, func(existing *ast.ConstraintNode) bool {
			return existing.Name != "" && existing.Name == constraint.Name
		}) {
			continue
		}
		if constraint.Name == "" && constraint.Type == "FOREIGN KEY" {
			constraint = withDefaultForeignKeyName(table.Name, constraint)
		}
		constraintNode := modelast.FromConstraint(constraint)
		if constraintNode != nil {
			node.AddConstraint(constraintNode)
		}
	}
	return nil
}

func constraintBelongsToTable(constraint schemamodel.Constraint, table schemamodel.Table) bool {
	if constraint.Table != "" {
		return constraint.Table == table.QualifiedName()
	}
	return constraint.StructName == table.StructName
}

func withDefaultForeignKeyName(tableName string, constraint schemamodel.Constraint) schemamodel.Constraint {
	columnName := "foreign_key"
	if len(constraint.Columns) > 0 {
		columnName = constraint.Columns[0]
	}
	constraint.Name = schemaprep.GenerateForeignKeyName(tableName, columnName)
	return constraint
}

func (p *Planner) modifyTables(
	diff *difftypes.SchemaDiff,
	rebuilds tableRebuilds,
) ([]ast.Node, error) {
	var result []ast.Node
	emitted := make(map[string]bool, len(rebuilds.order))
	for _, tableDiff := range diff.TablesModified {
		if target, ok := rebuilds.target(tableDiff.TableName); ok {
			nodes, err := p.rebuildTable(target, tableDiff.Desired, tableDiff.Current, diff)
			if err != nil {
				return nil, err
			}
			result = append(result, nodes...)
			emitted[target.tableName] = true
			continue
		}
		for _, field := range tableDiff.ColumnsAdded {
			result = append(result, &ast.AlterTableNode{
				Name: tableDiff.TableName,
				Operations: []ast.AlterOperation{&ast.AddColumnOperation{
					Column: modelast.FromField(field, diff.DeclaredUserTypes.Enums, DialectName),
				}},
			})
		}
	}
	// Tables reached only through a constraint change never appear in
	// TablesModified, so they are emitted after the column-driven ones.
	for _, tableName := range rebuilds.order {
		target, ok := rebuilds.target(tableName)
		if !ok || emitted[target.tableName] {
			continue
		}
		// A table reached only through a CONSTRAINT change never appears in
		// TablesModified, so there is no modification carrying its
		// declaration. The constraint records do not carry one either --
		// that is stokaro/ptah#2315's constraint cluster -- so this path
		// still assembles it from the declaration.
		declared := declarationForRebuild(diff, tableName)
		nodes, err := p.rebuildTable(target, declared, observationForRebuild(diff, tableName), diff)
		if err != nil {
			return nil, err
		}
		result = append(result, nodes...)
	}
	return result, nil
}

// rebuildTable emits the create-new / copy-rows / drop-old / rename sequence
// that stands in for the ALTER TABLE forms SQLite does not have. The new table
// is rendered from the desired definition, so one rebuild covers column type,
// nullability, default, generated-expression and constraint changes at once,
// as well as dropped and added columns.
// rebuildTable creates the table afresh under a temporary name, copies into
// it, drops the original and renames, then puts its indexes and triggers
// back.
//
// Everything it declares comes off the modification, rather than from four
// filters over the whole declaration -- columns, constraints, indexes, triggers
// -- one per kind, each with its own rule for which of them belong to this
// table (stokaro/ptah#2315).
func (p *Planner) rebuildTable(
	target rebuildTarget,
	declared schemacapture.TableDeclaration,
	observed schemacapture.TableObservation,
	diff *difftypes.SchemaDiff,
) ([]ast.Node, error) {
	if !declared.HasTable() {
		return nil, unsupportedFeaturef(
			"rebuilding table %s requires its desired definition, and the diff carries none for it. "+
				"Declare the table, or drop it instead of changing it",
			target.tableName)
	}
	table := &declared.Table
	tempName, err := availableRebuildTableName(*table, diff)
	if err != nil {
		return nil, err
	}
	semantics := diff.EffectiveIdentifierSemantics(DialectName)
	carried := outOfScopeOf(diff, *table, semantics)

	createNode := modelast.FromTable(*table, declared.Fields, declared.Enums, DialectName)
	if err := addInlineConstraints(createNode, *table, declared.Constraints); err != nil {
		return nil, err
	}
	newColumns := rebuiltColumns(declared, carried.columns, semantics)
	dropped := droppedColumns(observed, newColumns, semantics)
	carriedCopies, inlineKey, err := carryColumns(createNode, *table, carried, observed.Table.Columns, dropped, semantics)
	if err != nil {
		return nil, err
	}
	if err := carryConstraints(createNode, *table, carried.constraints, inlineKey, newColumns, dropped, semantics); err != nil {
		return nil, err
	}
	named, err := dependentsOf(diff, *table, dropped, semantics)
	if err != nil {
		return nil, err
	}
	createNode.Name = qualifyLikeTable(*table, tempName)

	columns, err := rebuildCopiedColumns(*table, declared.Fields, target.addedColumns)
	if err != nil {
		return nil, err
	}
	columns = append(columns, carriedCopies...)
	if len(columns) == 0 {
		return nil, unsupportedFeaturef(
			"rebuilding table %s would retain none of its columns, so the rebuilt table has nothing to copy and "+
				"every existing row would be lost. Drop and recreate the table instead, which says the same thing "+
				"and says it out loud",
			table.QualifiedName())
	}

	rebuild := sqliterebuild.CopyStatement{New: createNode.Name, Old: table.QualifiedName()}
	nodes := []ast.Node{
		ast.NewDescriptiveComment("SQLite table rebuild for changes ALTER TABLE cannot express on " + table.QualifiedName()),
	}
	if named {
		nodes = append(nodes,
			ast.NewDescriptiveComment("Leave the views and triggers that name "+table.QualifiedName()+" as they are during the rename"),
			ast.NewDescriptiveComment("The plan cannot read the connection's legacy_alter_table, so it sets it off after the rename; "+
				"Ptah puts back the value it found when it runs the plan"),
			ast.NewRawSQL(legacyAlterOn),
		)
	}
	nodes = append(nodes, createNode)
	if keepsSequence(slices.Concat(observed.Table.Columns, carried.columns), createNode) {
		nodes = append(nodes,
			ast.NewDescriptiveComment("Keep the AUTOINCREMENT high-water mark of "+table.QualifiedName()+" through the rebuild"),
			ast.NewRawSQL(rebuild.KeepSequence()),
		)
	}
	nodes = append(nodes,
		ast.NewRawSQL(rebuild.CopyRows(quoteIdentifierList(copiedColumnNames(columns)), copiedColumnSelectList(columns))),
		ast.NewDropTable(table.QualifiedName()),
		ast.NewRawSQL(rebuild.Rename()),
	)
	if named {
		nodes = append(nodes, ast.NewRawSQL(legacyAlterOff))
	}
	nodes = append(nodes, p.recreateTableIndexes(*table, declared.Indexes)...)
	kept, err := recreateKeptIndexes(declared, slices.Concat(observed.Indexes, carried.indexes), newColumns, dropped, diff)
	if err != nil {
		return nil, err
	}
	nodes = append(nodes, kept...)
	triggers, err := recreateTriggers("table", table.QualifiedName(), declared.Triggers)
	if err != nil {
		return nil, err
	}
	nodes = append(nodes, triggers...)
	carriedTriggers, err := carryTriggers("table", table.QualifiedName(), table.Name, carried.triggers, dropped, semantics)
	if err != nil {
		return nil, err
	}
	nodes = append(nodes, carriedTriggers...)
	return nodes, nil
}

// rebuiltColumns is the identity of every column the rebuilt table holds: the
// declared ones and the ones an exclude selector keeps out of scope.
func rebuiltColumns(declared schemacapture.TableDeclaration, carried []catalog.Column, semantics identifier.Semantics) map[string]bool {
	columns := make(map[string]bool, len(declared.Fields)+len(carried))
	for _, field := range declared.Fields {
		if field.StructName == declared.Table.StructName {
			columns[semantics.ColumnIdentityKey(field.Name)] = true
		}
	}
	for _, column := range carried {
		columns[semantics.ColumnIdentityKey(column.Name)] = true
	}
	return columns
}

// droppedColumns names the columns of the old table the rebuilt one does not
// hold.
func droppedColumns(observed schemacapture.TableObservation, kept map[string]bool, semantics identifier.Semantics) map[string]bool {
	dropped := make(map[string]bool)
	for _, column := range observed.Table.Columns {
		if !kept[semantics.ColumnIdentityKey(column.Name)] {
			dropped[column.Name] = true
		}
	}
	return dropped
}

// rebuildTableNameAttempts bounds the search below. A schema holding
// new_t and every numbered variant up to this many is not a schema
// this planner should keep guessing at, and an unbounded loop over a name it
// controls is a hang rather than a diagnostic.
const rebuildTableNameAttempts = 100

// availableRebuildTableName picks the scratch table the rebuild moves through.
//
// The obvious name is new_<table>, the one the community binary writes, and a
// schema is allowed to contain a table by that name -- it is an ordinary
// identifier, and Ptah does not own the namespace. Refusing that asks the
// operator to rename their own table so a name Ptah chose is free. The collision
// is Ptah's to resolve, so the search continues into new_<table>_1 and upward
// until a name nothing declares and nothing is dropping is found
// (stokaro/ptah#1707).
//
// Both sources have to be asked. A name the diff DROPS is unusable even though
// the declaration no longer holds it, because the drop and the rebuild are in
// one plan and their order is not this function's to assume.
func availableRebuildTableName(
	table schemamodel.Table,
	diff *difftypes.SchemaDiff,
) (string, error) {
	base := "new_" + table.Name
	semantics := diff.EffectiveIdentifierSemantics(DialectName)
	taken := rebuildNames(diff, semantics)
	for attempt := range rebuildTableNameAttempts {
		candidate := base
		if attempt > 0 {
			candidate = base + "_" + strconv.Itoa(attempt)
		}
		if !taken[semantics.QualifiedTableIdentityKey(qualifyLikeTable(table, candidate))] {
			return candidate, nil
		}
	}
	return "", unsupportedFeaturef(
		"rebuilding table %s found no free scratch table name: %s and %d numbered variants are all taken. "+
			"Rename or drop one of them in a separate migration first",
		table.QualifiedName(), base, rebuildTableNameAttempts-1)
}

func qualifyLikeTable(table schemamodel.Table, name string) string {
	return schemamodel.QualifyTableName(table.Schema, name)
}

// keepsSequence reports whether the rebuild has an AUTOINCREMENT high-water
// mark to keep: a live column of the table has AUTOINCREMENT, in scope or kept
// out of it by a selector, so sqlite_sequence may hold its mark, and the
// rebuilt table has one too, declared or carried, so the mark still means
// something. See [sqliterebuild.CopyStatement.KeepSequence].
func keepsSequence(observed []catalog.Column, rebuilt *ast.CreateTableNode) bool {
	live := slices.ContainsFunc(observed, func(column catalog.Column) bool { return column.IsAutoIncrement })
	return live && slices.ContainsFunc(rebuilt.Columns, func(column *ast.ColumnNode) bool { return column.AutoInc })
}

// copiedColumn is one column of the rebuilt table that carries data over from
// the old table.
type copiedColumn struct {
	// name is the column name on both the old and the new table.
	name string
	// selectExpr is the expression read from the old table. It is the bare
	// quoted column name unless the desired definition needs a backfill.
	selectExpr string
}

func copiedColumnNames(columns []copiedColumn) []string {
	names := make([]string, len(columns))
	for i, column := range columns {
		names[i] = column.name
	}
	return names
}

func copiedColumnSelectList(columns []copiedColumn) string {
	parts := make([]string, len(columns))
	for i, column := range columns {
		parts[i] = column.selectExpr
	}
	return strings.Join(parts, ", ")
}

// rebuildCopiedColumns lists the columns the rebuild copies over. Columns the
// diff adds exist only in the desired schema, so they are left out of the copy
// and take their declared default in the new table; a NOT NULL addition with no
// default would violate the new table on the very first row, so it is refused
// rather than emitted.
func rebuildCopiedColumns(
	table schemamodel.Table,
	fields []schemamodel.Field,
	addedColumns []string,
) ([]copiedColumn, error) {
	added := make(map[string]bool, len(addedColumns))
	for _, name := range addedColumns {
		added[name] = true
	}

	var columns []copiedColumn
	for _, field := range fields {
		if field.StructName != table.StructName {
			continue
		}
		if strings.TrimSpace(field.GeneratedExpression) != "" {
			// SQLite computes the destination value even if the source column was writable.
			continue
		}
		if added[field.Name] {
			if err := validateRebuiltAddedColumn(table, field); err != nil {
				return nil, err
			}
			continue
		}
		columns = append(columns, copiedColumn{
			name:       field.Name,
			selectExpr: rebuildSelectExpression(field),
		})
	}
	return columns, nil
}

// rebuildSelectExpression backfills a column that the desired schema makes NOT
// NULL while giving it a default. Rows already holding NULL would otherwise
// abort the copy, so the default is substituted in flight.
func rebuildSelectExpression(field schemamodel.Field) string {
	quoted := quoteIdentifier(field.Name)
	if field.Nullable || field.Primary {
		return quoted
	}
	backfill := rebuildBackfillValue(field)
	if backfill == "" {
		return quoted
	}
	return "IFNULL(" + quoted + ", " + backfill + ") AS " + quoted
}

// rebuildBackfillValue is the default the new table gives field, written as its
// DEFAULT clause writes it, and "" where the column has none. A bare x is the
// string 'x': copied as declared, SQLite reads it as the name of a column.
func rebuildBackfillValue(field schemamodel.Field) string {
	field = schemaprep.EffectiveFieldForPlatform(field, DialectName)
	if value := field.Default; (field.DefaultSet || strings.TrimSpace(value) != "") && !isNullLiteral(value) {
		return defaultlit.ForAffinity(normalize.SQLiteAffinity(schemaprep.WrittenSQLiteType(field)), value)
	}
	if value := strings.TrimSpace(field.DefaultExpr); value != "" && !isNullLiteral(value) {
		return value
	}
	return ""
}

func validateRebuiltAddedColumn(table schemamodel.Table, field schemamodel.Field) error {
	if field.Nullable || field.Primary || field.AutoInc {
		return nil
	}
	if strings.TrimSpace(field.GeneratedExpression) != "" {
		return nil
	}
	if rebuildBackfillValue(field) != "" {
		return nil
	}
	return unsupportedFeaturef(
		"rebuilding table %s cannot add NOT NULL column %s without a default: the rows copied from the old "+
			"table have no value for it, so the new table's NOT NULL is violated as the copy runs. "+
			"Give the column a default, or declare it nullable",
		table.QualifiedName(),
		field.Name,
	)
}

// recreateTableIndexes renders the indexes the rebuild has to put back.
//
// They arrive already filtered to this table, so the struct-to-table map is
// this table alone: an index declared on the struct without naming a table
// resolves through it, and there is no other table it could resolve to.
func (p *Planner) recreateTableIndexes(table schemamodel.Table, indexes []schemamodel.Index) []ast.Node {
	tableMap := map[string]string{table.StructName: table.QualifiedName()}
	nodes := make([]ast.Node, 0, len(indexes))
	for _, index := range indexes {
		nodes = append(nodes, modelast.FromIndexWithTableMapping(index, tableMap))
	}
	return nodes
}

// recreateKeptIndexes puts back the indexes the plan leaves in place: observed,
// not declared, and not removed, as with an index `diff.skip: [drop_index]`
// keeps. DROP TABLE takes them with it, and the plan has said they stay.
//
// The catalog's own text is the statement, because it is the only form that
// holds everything a SQLite index can say, such as a collation or an expression
// key. A constraint's automatic index has no text, and the rebuilt table's
// declaration creates it.
//
// An index an exclude selector keeps out of scope is put back the same way:
// the plan has said nothing about it, so it stays as it is.
//
// An index over a column the rebuilt table leaves out cannot be kept, so the
// plan refuses it by name. columns is the identity of every column the rebuilt
// table holds, and dropped names the live columns it leaves out. A key
// expression and a WHERE clause are read from the stored statement, so an
// index that reads a dropped column there is refused too, rather than left to
// fail at CREATE INDEX after the old table is gone.
func recreateKeptIndexes(
	declared schemacapture.TableDeclaration,
	observed []catalog.Index,
	columns, dropped map[string]bool,
	diff *difftypes.SchemaDiff,
) ([]ast.Node, error) {
	semantics := diff.EffectiveIdentifierSemantics(DialectName)
	leaving := make(map[string]bool, len(declared.Indexes))
	for _, index := range declared.Indexes {
		leaving[semantics.IndexIdentityKey(index.Name)] = true
	}
	for _, ref := range diff.IndexRemovals() {
		leaving[semantics.IndexIdentityKey(ref.Name)] = true
	}

	var nodes []ast.Node
	for _, index := range observed {
		if index.Definition == "" || leaving[semantics.IndexIdentityKey(index.Name)] {
			continue
		}
		for _, column := range indexKeyColumns(index) {
			if !columns[semantics.ColumnIdentityKey(column)] {
				return nil, unsupportedFeaturef(
					"rebuilding table %s cannot keep index %s: the rebuilt table has no column %s. "+
						"Keep the column, or remove the index in a separate migration first",
					declared.Table.QualifiedName(), index.Name, column)
			}
		}
		for _, column := range slices.Sorted(maps.Keys(dropped)) {
			if indexReads(index.Definition, column, semantics) {
				return nil, unsupportedFeaturef(
					"rebuilding table %s cannot keep index %s: its statement reads column %s, which the rebuilt table drops. "+
						"Keep the column, or remove the index in a separate migration first",
					declared.Table.QualifiedName(), index.Name, column)
			}
		}
		nodes = append(nodes, ast.NewRawSQL(strings.TrimRight(index.Definition, "; \t\r\n")+";"))
	}
	return nodes, nil
}

// indexKeyColumns lists the plain columns of an index's key. Without Parts the
// reader could not pair the key's texts with their kinds, and Columns may hold
// an expression's text, so nothing can be said about them.
func indexKeyColumns(index catalog.Index) []string {
	var columns []string
	for _, part := range index.Parts {
		if part.Expr == "" {
			columns = append(columns, part.Name)
		}
	}
	return columns
}

// recreateTriggers renders the declared triggers a replacement has to put back.
func recreateTriggers(kind, relation string, triggers []schemamodel.Trigger) ([]ast.Node, error) {
	var nodes []ast.Node
	for _, trigger := range triggers {
		if triggerBodyContainsCreateTrigger(trigger.Body) {
			return nil, unsupportedFeaturef(
				"rebuilding %s %s cannot recreate trigger %s: its body is itself a CREATE TRIGGER "+
					"statement, so recreating it would nest one trigger inside another. Declare the body as "+
					"the statements the trigger runs, without the CREATE TRIGGER header",
				kind, relation, trigger.Name,
			)
		}
		nodes = append(nodes, modelast.FromTrigger(trigger))
	}
	return nodes, nil
}

func triggerBodyContainsCreateTrigger(body string) bool {
	return strings.HasPrefix(strings.ToUpper(strings.TrimSpace(body)), "CREATE TRIGGER")
}

func quoteIdentifierList(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = quoteIdentifier(name)
	}
	return strings.Join(quoted, ", ")
}

func quoteIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// addedColumnNeedsRebuild reports whether a column can only arrive through a
// rebuild, because `ALTER TABLE ... ADD COLUMN` accepts far less than
// CREATE TABLE does.
//
// Every shape here is one SQLite documents as rejected for ADD COLUMN and
// accepts inside CREATE TABLE, so each is a reason to enter the rebuild path
// rather than a reason to refuse. What the rebuild itself still cannot do is a
// separate question, asked by [validateRebuiltAddedColumn] once the table is
// being rebuilt.
func addedColumnNeedsRebuild(column *ast.ColumnNode) bool {
	switch {
	case column.Primary, column.Unique, column.AutoInc:
		return true
	case !column.Nullable && !hasNonNullLiteralDefault(column.Default):
		return true
	case column.ForeignKey != nil && !hasNullDefault(column.Default):
		return true
	case !isAllowedAddedColumnDefault(column.Default):
		return true
	case strings.EqualFold(strings.TrimSpace(column.GeneratedKind), "STORED"):
		return true
	default:
		return false
	}
}

func hasNonNullLiteralDefault(defaultValue *ast.DefaultValue) bool {
	return defaultValue != nil && defaultValue.HasLiteral() && !isNullLiteral(defaultValue.Value)
}

func hasNullDefault(defaultValue *ast.DefaultValue) bool {
	return defaultValue == nil || defaultValue.HasLiteral() && isNullLiteral(defaultValue.Value)
}

func isAllowedAddedColumnDefault(defaultValue *ast.DefaultValue) bool {
	if defaultValue == nil {
		return true
	}
	if !defaultValue.HasLiteral() {
		return false
	}
	value := strings.TrimSpace(defaultValue.Value)
	if strings.HasPrefix(value, "(") {
		return false
	}
	switch strings.ToUpper(value) {
	case "CURRENT_TIME", "CURRENT_DATE", "CURRENT_TIMESTAMP":
		return false
	default:
		return true
	}
}

func isNullLiteral(value string) bool {
	return strings.EqualFold(strings.TrimSpace(value), "NULL")
}

func (p *Planner) addIndexes(
	diff *difftypes.SchemaDiff,
	rebuilds tableRebuilds,
) ([]ast.Node, error) {
	var result []ast.Node
	indexRemovals := indexscope.NewConflictSetWithSemantics(
		diff.EffectiveIdentifierSemantics(platform.SQLite),
		diff.IndexRemovals(),
	)
	// The declaration travels WITH the addition (stokaro/ptah#2315).
	for _, change := range diff.IndexesAdded {
		ref := difftypes.IndexRef{Name: change.Index.Name, TableName: change.TableName}
		// A rebuilt table drops every index with the old table and recreates
		// the desired set from scratch, so repeating them here would emit the
		// same CREATE INDEX twice.
		if rebuilds.contains(ref.TableName) {
			continue
		}
		index := change.Index
		for removal := range indexRemovals.Matches(ref) {
			result = append(result, ast.NewDropIndex(removal.Name).SetTable(removal.TableName).SetIfExists())
		}
		index.TableName = ref.TableName
		result = append(result, modelast.FromIndex(index))
	}
	return result, nil
}

func (p *Planner) removeIndexes(diff *difftypes.SchemaDiff, rebuilds tableRebuilds) []ast.Node {
	var result []ast.Node
	indexAdditions := indexscope.NewConflictSetWithSemantics(
		diff.EffectiveIdentifierSemantics(platform.SQLite),
		diff.IndexAdditions(),
	)
	for _, ref := range diff.IndexRemovals() {
		if indexAdditions.Contains(ref) {
			continue
		}
		// DROP TABLE already took this index with it.
		if rebuilds.contains(ref.TableName) {
			continue
		}
		result = append(result, ast.NewDropIndex(ref.Name).SetTable(ref.TableName).SetIfExists())
	}
	return result
}

func (p *Planner) removeTables(diff *difftypes.SchemaDiff, semantics identifier.Semantics) ([]ast.Node, error) {
	references := diff.TablesRemoved.ObservedReferences(semantics)
	ordered := deporder.TableDropOrderWithObservedDependencies(diff.TablesRemoved.Names(), nil, nil, references)
	// An unresolved cycle keeps input order. Refuse it before executing any
	// drops, since SQLite checks child rows when it drops their parent.
	seen := make(map[string]bool, len(ordered))
	result := make([]ast.Node, 0, len(ordered))
	for _, tableName := range ordered {
		for _, parent := range references[tableName] {
			if seen[parent] {
				return nil, fmt.Errorf("cannot drop SQLite tables %q and %q in a foreign key cycle: remove the constraint first", tableName, parent)
			}
		}
		seen[tableName] = true
		drop := ast.NewDropTable(tableName).SetIfExists()
		if p.statements != planext.StatementStyleExact {
			drop.SetComment("WARNING: This will delete all data!")
		}
		result = append(result, drop)
	}
	return result, nil
}

func (p *Planner) addViews(
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
) []ast.Node {
	var result []ast.Node
	// The view travels WITH the change, so this renders what it was handed
	// rather than looking the name back up in the desired schema.
	for _, view := range diff.ViewsAdded {
		result = append(result, modelast.FromView(view))
	}
	return result
}

func (p *Planner) modifyViews(
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
) ([]ast.Node, error) {
	var result []ast.Node
	changed := make(map[string]bool, len(diff.TriggersAdded)+len(diff.TriggersModified))
	for _, trigger := range diff.TriggersAdded {
		changed[objectNameKey(trigger.TriggerName, trigger.TableName, semantics)] = true
	}
	for _, trigger := range diff.TriggersModified {
		changed[objectNameKey(trigger.TriggerName, trigger.TableName, semantics)] = true
	}
	// The view this change leaves behind travels WITH it, in the direction
	// being planned: the declaration going up, the database's own view coming
	// down (stokaro/ptah#2315). A change carrying none is skipped, which is
	// what the failed lookup did.
	for _, viewDiff := range diff.ViewsModified {
		if viewDiff.Desired.Name == "" {
			continue
		}
		result = append(result, modelast.FromView(viewDiff.Desired).SetReplace())
		triggers, err := restoreViewTriggers(viewDiff.Desired.Name, diff, changed, semantics)
		if err != nil {
			return nil, err
		}
		result = append(result, triggers...)
	}
	return result, nil
}

// restoreViewTriggers puts back what DROP VIEW took implicitly. Added and
// modified triggers already have steps of their own, and removed triggers
// are absent from the declaration.
func restoreViewTriggers(view string, diff *difftypes.SchemaDiff, changed map[string]bool, semantics identifier.Semantics) ([]ast.Node, error) {
	key := semantics.QualifiedTableIdentityKey(view)
	var held []catalog.Trigger
	for _, trigger := range diff.CurrentOutOfScope.Triggers {
		if semantics.QualifiedTableIdentityKey(trigger.QualifiedTable()) == key {
			held = append(held, trigger)
		}
	}
	var declared []schemamodel.Trigger
	for _, trigger := range diff.DeclaredTriggers {
		if semantics.QualifiedTableIdentityKey(trigger.Table) != key || changed[objectNameKey(trigger.Name, trigger.Table, semantics)] {
			continue
		}
		// In a rollback a captured trigger can also appear in the prior
		// schema. Prefer the catalog statement, which retains its clauses.
		if slices.ContainsFunc(held, func(candidate catalog.Trigger) bool {
			return semantics.TableIdentityKey(candidate.Name) == semantics.TableIdentityKey(trigger.Name)
		}) {
			continue
		}
		declared = append(declared, trigger)
	}
	nodes, err := recreateTriggers("view", view, declared)
	if err != nil {
		return nil, err
	}
	carried, err := carryTriggers("view", view, view, held, nil, semantics)
	if err != nil {
		return nil, err
	}
	return append(nodes, carried...), nil
}

func (p *Planner) removeViews(diff *difftypes.SchemaDiff) []ast.Node {
	result := make([]ast.Node, 0, len(diff.ViewsRemoved))
	for _, view := range diff.ViewsRemoved {
		result = append(result, ast.NewDropView(view.Name).SetIfExists())
	}
	return result
}

// addTriggers renders the triggers the diff adds, as added: those whose name
// no removed trigger holds, and moved: those whose name a removed trigger
// frees. SQLite keeps one trigger namespace per schema, so a
// trigger that moves to another table under its name has to be created after
// the old one is dropped. Measured on sqlite3 3.54.0: CREATE TRIGGER g ... ON
// u while a trigger g is on t answers `trigger g already exists`, so a plan
// that writes the create first fails on every apply (stokaro/ptah#7183).
func (p *Planner) addTriggers(
	diff *difftypes.SchemaDiff,
	rebuilds tableRebuilds,
	semantics identifier.Semantics,
) (added, moved []ast.Node) {
	freed := freedTriggerNames(diff, semantics)
	for _, ref := range diff.TriggersAdded {
		// A rebuilt table recreates every desired trigger already; CREATE
		// TRIGGER carries no IF NOT EXISTS here, so a second copy would fail.
		if rebuilds.contains(ref.TableName) {
			continue
		}
		// The definition travels WITH the entry (stokaro/ptah#2315).
		switch {
		case ref.Desired.Name == "":
		case freed[objectNameKey(ref.TriggerName, ref.TableName, semantics)]:
			moved = append(moved, modelast.FromTrigger(ref.Desired))
		default:
			added = append(added, modelast.FromTrigger(ref.Desired))
		}
	}
	return added, moved
}

func (p *Planner) modifyTriggers(
	diff *difftypes.SchemaDiff,
	rebuilds tableRebuilds,
	semantics identifier.Semantics,
) []ast.Node {
	var result []ast.Node
	for _, triggerDiff := range diff.TriggersModified {
		if rebuilds.contains(triggerDiff.TableName) {
			continue
		}
		if triggerDiff.Desired.Name != "" {
			result = append(result, modelast.FromTrigger(triggerDiff.Desired).SetReplace())
		}
	}
	return result
}

// freedTriggerNames is the set of trigger names the diff's removals free, keyed
// by [objectNameKey].
func freedTriggerNames(diff *difftypes.SchemaDiff, semantics identifier.Semantics) map[string]bool {
	freed := make(map[string]bool, len(diff.TriggersRemoved))
	for _, ref := range diff.TriggersRemoved {
		freed[objectNameKey(ref.TriggerName, ref.TableName, semantics)] = true
	}
	return freed
}

// objectNameKey is the key of the trigger name on table, in the schema of
// its table, compared as SQLite compares names: in either ASCII letter case.
func objectNameKey(name, table string, semantics identifier.Semantics) string {
	ref, _ := tableref.Parse(table)
	return semantics.QualifiedTableIdentityKey(tableref.CanonicalExact(ref.Schema, name))
}

func (p *Planner) removeTriggers(diff *difftypes.SchemaDiff, semantics identifier.Semantics) []ast.Node {
	replacedViews := make(map[string]bool, len(diff.ViewsModified))
	for _, view := range diff.ViewsModified {
		if view.Desired.Name != "" {
			replacedViews[semantics.QualifiedTableIdentityKey(view.Desired.Name)] = true
		}
	}
	result := make([]ast.Node, 0, len(diff.TriggersRemoved))
	for _, ref := range diff.TriggersRemoved {
		// DROP VIEW already removed the trigger. An explicit DROP after the
		// replacement would fail if its existence guard was omitted.
		if replacedViews[semantics.QualifiedTableIdentityKey(ref.TableName)] {
			continue
		}
		result = append(result, ast.NewDropTrigger(ref.TriggerName, ref.TableName).SetIfExists())
	}
	return result
}

func unsupportedFeaturef(format string, args ...any) error {
	message := fmt.Sprintf("sqlite: "+format, args...)
	return (schemavalidation.Result{Complete: true, Diagnostics: []schemavalidation.Diagnostic{{
		Code: schemavalidation.UnsupportedFeature, Kind: "schema", Feature: message, Message: message,
	}}}).Err(DialectName)
}

// addedColumnsFor returns the columns tableName gains in this diff, or nil.
//
// planTableRebuilds needs it for a table whose constraint change is recorded at
// schema level: such a table is in TablesModified with its ColumnsAdded, but
// [sqliterebuild.NeedsTableRebuild] does not select it, so the rebuild would
// otherwise be planned without knowing which columns are new.
//
// tableName arrives from a constraint's owning table and the TableDiff names
// come from the comparator, so the two are matched by identity rather than as
// text. A raw `==` here answered "no added columns" whenever the two spelled the
// schema differently, and that answer is the #930 corruption itself: the rebuild
// then copies the new column out of the old table, where SQLite reads the
// unknown double-quoted identifier as a STRING LITERAL and writes the column's
// own name into every row.
func addedColumnsFor(diff *difftypes.SchemaDiff, tableName string, semantics identifier.Semantics) []string {
	table := objectlookup.Find(
		diff.TablesModified,
		tableName,
		semantics,
		func(candidate difftypes.TableDiff) string { return candidate.TableName },
	)
	if table == nil {
		return nil
	}
	return table.ColumnsAdded.Names()
}

// The four helpers below turn one object kind's "modified" list into names.
// They exist because each modified-diff type spells its name field
// differently -- ViewName, Name, FunctionName, SequenceName -- so one generic
// helper would take a closure per call site and read worse than four lines.

func materializedViewNames(diff *difftypes.SchemaDiff) []string {
	names := make([]string, 0, len(diff.MaterializedViewsModified))
	for _, view := range diff.MaterializedViewsModified {
		names = append(names, view.ViewName)
	}
	return names
}

func functionNames(diff *difftypes.SchemaDiff) []string {
	names := make([]string, 0, len(diff.FunctionsModified))
	for _, function := range diff.FunctionsModified {
		names = append(names, function.FunctionName)
	}
	return names
}

func sequenceNames(diff *difftypes.SchemaDiff) []string {
	names := make([]string, 0, len(diff.SequencesModified))
	for _, sequence := range diff.SequencesModified {
		names = append(names, sequence.SequenceName)
	}
	return names
}

// declarationForRebuild answers with the declaration a rebuild renders from.
//
// A modification carries it. A table reached only through a constraint change
// has no modification, so it comes from the carry the comparison fills for
// exactly those hosts -- and the reversal fills from the pre-change schema, so
// a rollback rebuilds the table that database had rather than the one the
// change was moving to.
//
// The lookup is [objectlookup.Find] over the carry, the same three-tier rule
// the declaration scan it replaces used. A host arrives spelled the way its
// record wrote it, which is not always the way the declaration spells the
// table.
func declarationForRebuild(
	diff *difftypes.SchemaDiff,
	tableName string,
) schemacapture.TableDeclaration {
	for _, tableDiff := range diff.TablesModified {
		if tableDiff.TableName == tableName && tableDiff.Desired.HasTable() {
			return tableDiff.Desired
		}
	}
	semantics := diff.EffectiveIdentifierSemantics(DialectName)
	declared := objectlookup.Find(
		diff.DeclaredConstraintHosts, tableName, semantics,
		func(host schemacapture.TableDeclaration) string { return host.Table.QualifiedName() },
	)
	if declared == nil {
		return schemacapture.TableDeclaration{}
	}
	return *declared
}

// observationForRebuild is the observed side of [declarationForRebuild] for a
// table reached only through a constraint change.
func observationForRebuild(diff *difftypes.SchemaDiff, tableName string) schemacapture.TableObservation {
	semantics := diff.EffectiveIdentifierSemantics(DialectName)
	observed := objectlookup.Find(
		diff.ObservedConstraintHosts, tableName, semantics,
		func(host schemacapture.TableObservation) string { return host.Table.QualifiedName() },
	)
	if observed == nil {
		return schemacapture.TableObservation{}
	}
	return *observed
}
