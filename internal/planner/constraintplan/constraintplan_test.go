package constraintplan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/planner/constraintplan"
)

// plan returns the state for diff, whose records carry no identity yet.
func plan(diff *difftypes.SchemaDiff, dialect string) constraintplan.State {
	constraintscope.Normalize(diff, diff.EffectiveIdentifierSemantics(dialect))
	return constraintplan.New(diff, dialect)
}

// A drop several steps have a reason for is written once, for each table and for
// each kind of constraint that holds the name. MySQL keeps the names of the kinds
// apart.
func TestDrops_ClaimOncePerConstraint(t *testing.T) {
	c := qt.New(t)
	drops := make(constraintplan.Drops)
	orders := difftypes.ConstraintIdentity{Table: "orders", Name: "tenant"}
	users := difftypes.ConstraintIdentity{Table: "users", Name: "tenant"}

	c.Assert(drops.Has(orders, "FOREIGN KEY"), qt.IsFalse)
	c.Assert(drops.Claim(orders, "FOREIGN KEY"), qt.IsTrue)
	c.Assert(drops.Claim(orders, "foreign key"), qt.IsFalse)
	c.Assert(drops.Has(orders, "FOREIGN KEY"), qt.IsTrue)
	c.Assert(drops.Claim(users, "FOREIGN KEY"), qt.IsTrue)
	c.Assert(drops.Claim(orders, "CHECK"), qt.IsTrue)
	c.Assert(drops.Claim(orders, "UNIQUE"), qt.IsTrue)
	c.Assert(drops.Claim(orders, "PRIMARY KEY"), qt.IsFalse)
}

// An addition replaces the removal on its own table. The names are folded as the
// target folds them, which MySQL does for a constraint and PostgreSQL does not.
func TestState_Replaced(t *testing.T) {
	removal := difftypes.ConstraintRemovalInfo{Name: "FK_Tenant", TableName: "orders", Type: "FOREIGN KEY"}
	tests := []struct {
		name, dialect string
		addition      difftypes.ConstraintAdditionInfo
		want          bool
	}{
		{name: "the same constraint", dialect: platform.Postgres, want: true,
			addition: difftypes.ConstraintAdditionInfo{Name: "FK_Tenant", TableName: "orders"}},
		{name: "the same table with its schema", dialect: platform.Postgres, want: true,
			addition: difftypes.ConstraintAdditionInfo{Name: "FK_Tenant", TableName: "public.orders"}},
		{name: "another table", dialect: platform.Postgres,
			addition: difftypes.ConstraintAdditionInfo{Name: "FK_Tenant", TableName: "users"}},
		{name: "another case on PostgreSQL", dialect: platform.Postgres,
			addition: difftypes.ConstraintAdditionInfo{Name: "fk_tenant", TableName: "orders"}},
		{name: "another case on MySQL", dialect: platform.MySQL, want: true,
			addition: difftypes.ConstraintAdditionInfo{Name: "fk_tenant", TableName: "orders"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{
				ConstraintsAdded:   difftypes.ConstraintAdditions{test.addition},
				ConstraintsRemoved: difftypes.ConstraintRemovals{removal},
			}
			state := plan(diff, test.dialect)

			c.Assert(len(state.Replaced(diff.ConstraintsAdded[0])) > 0, qt.Equals, test.want)
		})
	}
}

// A key the plan renames in place gives its name up with the rename, so an addition
// that takes the name replaces nothing. A removal the rename does not name is
// replaced as any other.
func TestState_ReplacedLeavesOutARenamedKey(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		ConstraintsAdded: difftypes.ConstraintAdditions{
			{Name: "k1", TableName: "t", Type: "PRIMARY KEY", Columns: []string{"id"}, RenamedFrom: "q1"},
			{Name: "q1", TableName: "t", Type: "CHECK", CheckExpression: "u > 0"},
		},
		ConstraintsRemoved: difftypes.ConstraintRemovals{{Name: "q1", TableName: "t", Type: "PRIMARY KEY"}, {Name: "k1", TableName: "t", Type: "UNIQUE"}},
	}
	state := plan(diff, platform.Oracle)

	c.Assert(state.Replaced(diff.ConstraintsAdded[1]), qt.HasLen, 0)
	c.Assert(state.Replaced(diff.ConstraintsAdded[0]), qt.DeepEquals, []difftypes.ConstraintRemovalInfo{diff.ConstraintsRemoved[1]})
}

// Every constraint under the name is replaced, the one of the addition's type
// first.
func TestState_ReplacedNamesEveryKind(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		ConstraintsAdded: difftypes.ConstraintAdditions{{Name: "c1", TableName: "t", Type: "FOREIGN KEY"}},
		ConstraintsRemoved: difftypes.ConstraintRemovals{
			{Name: "c1", TableName: "t", Type: "CHECK"}, {Name: "c1", TableName: "t", Type: "FOREIGN KEY"}, {Name: "c1", TableName: "u", Type: "CHECK"},
		},
	}
	state := plan(diff, platform.MySQL)

	replaced := state.Replaced(diff.ConstraintsAdded[0])

	c.Assert(replaced, qt.HasLen, 2)
	c.Assert(replaced[0].Type, qt.Equals, "FOREIGN KEY")
	c.Assert(replaced[1].Type, qt.Equals, "CHECK")
}

// A planned addition answers for a record of its name alone, spelled as the
// target reads the same name.
func TestState_RefuseUnplanned_HappyPath(t *testing.T) {
	unique := difftypes.ConstraintAdditionInfo{Name: "parent", TableName: "children", Type: "UNIQUE", Columns: []string{"parent_id"}}
	foreignKey := difftypes.ConstraintAdditionInfo{Name: "parent", TableName: "children", Type: "FOREIGN KEY", ForeignTable: "parents"}
	tests := []struct {
		name, dialect, bare string
		described           difftypes.ConstraintAdditionInfo
	}{
		{name: "a UNIQUE on PostgreSQL", dialect: platform.Postgres, bare: "parent", described: unique},
		{name: "a UNIQUE on MySQL", dialect: platform.MySQL, bare: "Parent", described: unique},
		{name: "a foreign key on PostgreSQL", dialect: platform.Postgres, bare: "parent", described: foreignKey},
		{name: "a foreign key on MySQL", dialect: platform.MySQL, bare: "Parent", described: foreignKey},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{ConstraintsAdded: difftypes.ConstraintAdditions{{Name: test.bare}, test.described, {Name: test.bare}}}
			state := plan(diff, test.dialect)
			state.MarkPlanned(test.described)

			c.Assert(state.RefuseUnplanned(diff.ConstraintsAdded, test.dialect), qt.IsNil)
		})
	}
}

func TestState_RefuseUnplanned_FailurePath(t *testing.T) {
	foreignKey := difftypes.ConstraintAdditionInfo{Name: "c1", TableName: "a", Type: "FOREIGN KEY"}
	tests := []struct {
		name      string
		dialect   string
		additions difftypes.ConstraintAdditions
		planned   difftypes.ConstraintAdditions
	}{
		{name: "no step planned it", dialect: platform.Postgres, additions: difftypes.ConstraintAdditions{{Name: "c1"}}},
		{name: "a name in another case on PostgreSQL", dialect: platform.Postgres, planned: difftypes.ConstraintAdditions{foreignKey},
			additions: difftypes.ConstraintAdditions{{Name: "C1", TableName: "a", Type: "FOREIGN KEY"}, foreignKey}},
		{name: "a CHECK under the name of a planned foreign key", dialect: platform.MySQL, planned: difftypes.ConstraintAdditions{foreignKey},
			additions: difftypes.ConstraintAdditions{foreignKey, {Name: "C1", TableName: "b", Type: "CHECK"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			state := plan(&difftypes.SchemaDiff{ConstraintsAdded: test.additions}, test.dialect)
			for _, planned := range test.planned {
				state.MarkPlanned(planned)
			}

			err := state.RefuseUnplanned(test.additions, test.dialect)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, `(?i)invalid schema diff: constraint "c1" is added without a definition the planner can render; `+
				`a diff has to describe the constraints it names`)
		})
	}
}

func TestRebuiltIndexDrop(t *testing.T) {
	c := qt.New(t)
	addition := difftypes.ConstraintAdditionInfo{Name: "uq_email", TableName: "users", Type: "UNIQUE"}
	rebuilt := map[difftypes.IndexRef]struct{}{{Name: "uq_email", TableName: "users"}: {}}
	with, without := capability.ForDialect(platform.Postgres), capability.ForDialect(platform.MySQL)
	elsewhere := map[difftypes.IndexRef]struct{}{{Name: "uq_email", TableName: "accounts"}: {}}

	c.Assert(constraintplan.RebuiltIndexDrop(addition, rebuilt, without), qt.DeepEquals,
		ast.Node(ast.NewDropIndex("uq_email").SetTable("users")))
	c.Assert(constraintplan.RebuiltIndexDrop(addition, rebuilt, with), qt.DeepEquals,
		ast.Node(ast.NewDropIndex("uq_email").SetTable("users").SetIfExists()))
	c.Assert(constraintplan.RebuiltIndexDrop(addition, elsewhere, with), qt.IsNil)
}
