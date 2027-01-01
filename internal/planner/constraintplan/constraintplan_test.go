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

// A drop several steps have a reason for is written once, for each table that
// holds a constraint of the name.
func TestDrops_ClaimOncePerTable(t *testing.T) {
	c := qt.New(t)
	drops := make(constraintplan.Drops)
	orders := difftypes.ConstraintIdentity{Table: "orders", Name: "fk_tenant"}
	users := difftypes.ConstraintIdentity{Table: "users", Name: "fk_tenant"}

	c.Assert(drops.Has(orders), qt.IsFalse)
	c.Assert(drops.Claim(orders), qt.IsTrue)
	c.Assert(drops.Claim(orders), qt.IsFalse)
	c.Assert(drops.Has(orders), qt.IsTrue)
	c.Assert(drops.Claim(users), qt.IsTrue)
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

			_, replaced := state.Replaced(diff.ConstraintsAdded[0])

			c.Assert(replaced, qt.Equals, test.want)
		})
	}
}

// A planned addition answers for a record of its name alone, spelled as the
// target reads the same name.
func TestState_RefuseUnplanned_HappyPath(t *testing.T) {
	tests := []struct{ name, dialect, bare string }{
		{name: "PostgreSQL", dialect: platform.Postgres, bare: "uq_parent"},
		{name: "MySQL", dialect: platform.MySQL, bare: "UQ_Parent"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			described := difftypes.ConstraintAdditionInfo{
				Name: "uq_parent", TableName: "children", Type: "UNIQUE", Columns: []string{"parent_id"},
			}
			diff := &difftypes.SchemaDiff{ConstraintsAdded: difftypes.ConstraintAdditions{{Name: test.bare}, described}}
			state := plan(diff, test.dialect)
			state.MarkPlanned(described)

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
	}{
		{name: "no step planned it", dialect: platform.Postgres, additions: difftypes.ConstraintAdditions{{Name: "c1"}}},
		{name: "a name in another case on PostgreSQL", dialect: platform.Postgres,
			additions: difftypes.ConstraintAdditions{{Name: "C1", TableName: "a", Type: "FOREIGN KEY"}, foreignKey}},
		{name: "a CHECK under the name of a planned foreign key", dialect: platform.MySQL,
			additions: difftypes.ConstraintAdditions{foreignKey, {Name: "C1", TableName: "b", Type: "CHECK"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			state := plan(&difftypes.SchemaDiff{ConstraintsAdded: test.additions}, test.dialect)
			state.MarkPlanned(foreignKey)
			left := difftypes.ConstraintAdditions{}
			left = append(left, test.additions...)

			err := state.RefuseUnplanned(left, test.dialect)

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
