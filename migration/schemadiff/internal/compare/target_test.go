package compare_test

import (
	"cmp"
	"slices"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/membershipplan"
	"ptah.run/migration/schemadiff/internal/compare"
)

// builtinRules returns the comparison rules the built-in runtime registers for
// dialect, so a test of an engine's index or expression reading compares with
// the rules a comparison for that engine is given. An unnamed dialect has no
// target and gets no rules, as a comparison that names none does.
func builtinRules(c *qt.C, dialect string) schemacomparison.Rules {
	c.Helper()
	if dialect == "" {
		return schemacomparison.Rules{}
	}
	rules, err := builtintest.Runtime().ComparisonRules(dialect)
	c.Assert(err, qt.IsNil)
	return rules
}

// target gives the comparison of each object kind what a comparison for a
// built-in engine gives it: the engine's identifier rules, capabilities and
// comparison rules. No server is asked, so nothing holds a server's spelling,
// and no table is prepared. A test of either passes it to the entry point
// itself.
type target struct {
	options   config.CompareOptions
	semantics identifier.Semantics
	caps      capability.Capabilities
	rules     schemacomparison.Rules
}

// on is the target of dialect, which a built-in engine serves.
func on(c *qt.C, dialect string) target {
	c.Helper()
	served := provided(dialect)
	served.rules = builtinRules(c, dialect)
	return served
}

// provided is the target of dialect, which a provider outside this repository's
// built-in engines serves, such as YDB. It has no comparison rules to give.
func provided(dialect string) target {
	return target{
		options:   config.CompareOptions{Dialect: dialect},
		semantics: identifier.ForDialect(dialect),
		caps:      capability.ForDialect(dialect),
	}
}

// under is the target with the identifier rules a connection resolved.
func (t target) under(semantics identifier.Semantics) target {
	t.semantics = semantics
	return t
}

// withChecks is the target with the spellings a server gave the CHECK
// expressions.
func (t target) withChecks(checks map[string]config.CheckExpression) target {
	t.options.CheckExpressions = checks
	return t
}

// withPrimaryKeys returns database with the constraint row a read reports for the
// primary key of each table, which is over the table's id column.
func withPrimaryKeys(database *catalog.Database) *catalog.Database {
	described := *database
	described.Constraints = slices.Clone(database.Constraints)
	for _, table := range database.Tables {
		described.Constraints = append(described.Constraints, catalog.Constraint{
			Name: table.Name + "_pkey", TableName: table.Name, Type: "PRIMARY KEY", ColumnNames: []string{"id"},
		})
	}
	return &described
}

func (t target) tables(c *qt.C, desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	c.Helper()
	facts, err := compare.ResolveColumnFacts(c.Context(), desired, current, t.options.Dialect, t.semantics, t.caps, nil, t.rules)
	c.Assert(err, qt.IsNil)
	compare.TablesAndColumnsWithTableContext(desired, current, diff, t.options.Dialect, t.semantics, compare.CoverageOf(desired, current),
		compare.TableContext{ColumnRules: t.rules.Columns, OwnerColumns: facts, GeneratedExpressions: t.rules.GeneratedExpressions}, t.caps)
}

// table compares one table, declared with the fields and types of desired, and
// returns its changes, none where it has none.
func (t target) table(c *qt.C, declared schemamodel.Table, held catalog.Table, desired *schemamodel.Database) difftypes.TableDiff {
	c.Helper()
	document := *desired
	document.Tables = []schemamodel.Table{declared}
	diff := &difftypes.SchemaDiff{}
	t.tables(c, &document, &catalog.Database{Tables: []catalog.Table{held}}, diff)
	c.Assert(diff.TablesAdded, qt.HasLen, 0)
	c.Assert(diff.TablesRemoved, qt.HasLen, 0)
	return slices.Concat(diff.TablesModified, []difftypes.TableDiff{{TableName: declared.QualifiedName()}})[0]
}

// column compares one column of a table that holds no other.
func (t target) column(c *qt.C, declared schemamodel.Field, held catalog.Column) difftypes.ColumnDiff {
	c.Helper()
	name := cmp.Or(declared.Name, held.Name, "c")
	declared.StructName, declared.Name, held.Name = "T", name, name
	table := t.table(c, schemamodel.Table{StructName: "T", Name: "t"}, catalog.Table{Name: "t", Columns: []catalog.Column{held}},
		&schemamodel.Database{Fields: []schemamodel.Field{declared}})
	c.Assert(table.ColumnsAdded, qt.HasLen, 0)
	c.Assert(table.ColumnsRemoved, qt.HasLen, 0)
	return slices.Concat(table.ColumnsModified, []difftypes.ColumnDiff{{ColumnName: name, Changes: make(map[string]string)}})[0]
}

func (t target) enums(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	compare.EnumsWithSemantics(desired, current, diff, t.semantics)
}

// enum compares the values of one type both sides hold.
func (t target) enum(c *qt.C, declared schemamodel.Enum, held catalog.Enum) difftypes.EnumDiff {
	c.Helper()
	diff := &difftypes.SchemaDiff{}
	t.enums(&schemamodel.Database{Enums: []schemamodel.Enum{declared}}, &catalog.Database{Enums: []catalog.Enum{held}}, diff)
	c.Assert(diff.EnumsAdded, qt.HasLen, 0)
	c.Assert(diff.EnumsRemoved, qt.HasLen, 0)
	return slices.Concat(diff.EnumsModified, []difftypes.EnumDiff{{EnumName: declared.QualifiedName()}})[0]
}

func (t target) indexes(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	compare.IndexesWithSemantics(desired, current, diff, t.options.Dialect, t.semantics, nil, t.caps, t.rules, nil)
}

func (t target) functions(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	compare.FunctionsWithSemantics(desired, current, diff, t.options.Dialect, t.semantics, nil, t.rules.Routines, t.caps)
}

// function compares one routine both sides hold.
func (t target) function(c *qt.C, declared schemamodel.Function, held catalog.Function) difftypes.FunctionDiff {
	c.Helper()
	diff := &difftypes.SchemaDiff{}
	t.functions(&schemamodel.Database{Functions: []schemamodel.Function{declared}}, &catalog.Database{Functions: []catalog.Function{held}}, diff)
	c.Assert(diff.FunctionsAdded, qt.HasLen, 0)
	c.Assert(diff.FunctionsRemoved, qt.HasLen, 0)
	return slices.Concat(diff.FunctionsModified, []difftypes.FunctionDiff{{FunctionName: declared.Name, Changes: make(map[string]string)}})[0]
}

func (t target) sequences(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	compare.SequencesWithRules(desired, current, diff, compare.CoverageOf(desired, current), t.options.Dialect, t.semantics, t.rules)
}

// viewRules is the rule the target reads views by: its own, or its answer about
// each pair of queries where it decides them itself. The request leaves out the
// columns of the declared tables, which only a query with a `*` needs.
func (t target) viewRules(c *qt.C, desired *schemamodel.Database, current *catalog.Database) schemacomparison.Views {
	c.Helper()
	if t.rules.ViewQueries == nil {
		return t.rules.Views
	}
	pairs := compare.ViewQueryPairs(desired, current, t.options.Dialect, t.semantics)
	answers, err := t.rules.ViewQueries.EquivalentViewQueries(c.Context(), schemacomparison.ViewQueriesRequest{
		Target: t.options.Dialect, Identifiers: t.semantics, Capabilities: t.caps, Pairs: pairs,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(answers, qt.HasLen, len(pairs))
	return compare.AnsweredViewQueries(pairs, answers, t.options.Dialect)
}

func (t target) views(c *qt.C, desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	c.Helper()
	compare.ViewsWithSemantics(desired, current, diff, t.options.Dialect, t.semantics, nil, compare.ViewSession{}, t.viewRules(c, desired, current))
}

// view compares one view both sides hold. A declaration without a schema is read
// in the schema the view is held in, as on a connection whose default it is. A
// view that does not change has no entry in a diff, and returns one without
// changes.
func (t target) view(c *qt.C, declared schemamodel.View, held catalog.View) difftypes.ViewDiff {
	c.Helper()
	declared.Name = cmp.Or(declared.Name, held.Name, "v")
	held.Name = cmp.Or(held.Name, declared.Name)
	t.semantics.DefaultSchema = cmp.Or(held.Schema, t.semantics.DefaultSchema)
	diff := &difftypes.SchemaDiff{}
	t.views(c, &schemamodel.Database{Views: []schemamodel.View{declared}}, &catalog.Database{Views: []catalog.View{held}}, diff)
	c.Assert(diff.ViewsAdded, qt.HasLen, 0)
	c.Assert(diff.ViewsRemoved, qt.HasLen, 0)
	return slices.Concat(diff.ViewsModified, []difftypes.ViewDiff{{
		ViewName: declared.Name, Changes: make(map[string]string), Desired: declared, PreviousBody: held.Body, PreviousOptions: held.Options,
		PreviousSecurity: held.Security,
	}})[0]
}

func (t target) materializedViews(
	c *qt.C, desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff,
) {
	c.Helper()
	compare.MaterializedViewsWithSemantics(desired, current, diff, t.options.Dialect, t.semantics, nil, compare.ViewSession{}, t.viewRules(c, desired, current))
}

// materializedView compares one materialized view both sides hold.
func (t target) materializedView(
	c *qt.C, declared schemamodel.MaterializedView, held catalog.MaterializedView,
) difftypes.MaterializedViewDiff {
	c.Helper()
	diff := &difftypes.SchemaDiff{}
	t.materializedViews(c, &schemamodel.Database{MaterializedViews: []schemamodel.MaterializedView{declared}},
		&catalog.Database{MatViews: []catalog.MaterializedView{held}}, diff)
	c.Assert(diff.MaterializedViewsAdded, qt.HasLen, 0)
	c.Assert(diff.MaterializedViewsRemoved, qt.HasLen, 0)
	return slices.Concat(diff.MaterializedViewsModified, []difftypes.MaterializedViewDiff{{
		ViewName: declared.Name, Changes: make(map[string]string), Desired: declared, PreviousBody: held.Body, PreviousOptions: held.Options,
	}})[0]
}

func (t target) triggers(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	compare.TriggersWithSemanticsAndConditions(desired, current, diff, t.options.Dialect, t.semantics, nil)
}

func (t target) policies(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	compare.RLSPoliciesWithSemantics(desired, current, diff, t.semantics, t.options.Dialect, compare.CoverageOf(desired, current))
}

func (t target) rowSecurity(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	compare.RLSEnabledTablesWithSemantics(desired, current, diff, t.semantics, t.options.Dialect)
}

func (t target) grants(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	t.grantsOn(desired, current, diff, compare.OwnedObjects{})
}

// grantsOn compares the grants of a target whose owners manage objects.
func (t target) grantsOn(
	desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff, objects compare.OwnedObjects,
) {
	options := compare.GrantOptionsOf(t.options.Dialect)
	options.Objects = objects
	options.Memberships = membershipplan.Read(desired, t.semantics, t.caps)
	compare.GrantsWithOptions(desired, current, diff, t.semantics, options)
}

func (t target) constraints(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	options := t.options
	compare.ConstraintsWithRules(desired, current, diff, &options, t.semantics, t.rules.Constraints)
}
