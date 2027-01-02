package changenode_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/planner/changenode"
)

func TestAppendComments(t *testing.T) {
	c := qt.New(t)
	before := []ast.Node{ast.NewComment("before")}
	change := &difftypes.CommentChange{Current: "old", Desired: ""}

	c.Assert(changenode.AppendColumnComment(before, "t", difftypes.ColumnDiff{ColumnName: "a"}), qt.DeepEquals, before)
	c.Assert(changenode.AppendTableComment(before, difftypes.TableDiff{TableName: "t"}), qt.DeepEquals, before)
	c.Assert(changenode.AppendColumnComment(before, "t", difftypes.ColumnDiff{ColumnName: "a", CommentChange: change}), qt.DeepEquals,
		append(before[:1:1], &ast.AlterTableNode{Name: "t", Operations: []ast.AlterOperation{
			&ast.SetCommentOperation{Column: "a", HasCurrent: true},
		}}))
	c.Assert(changenode.AppendTableComment(before, difftypes.TableDiff{
		TableName: "t", CommentChange: &difftypes.CommentChange{Desired: "new"},
	}), qt.DeepEquals, append(before[:1:1], &ast.AlterTableNode{Name: "t", Operations: []ast.AlterOperation{
		&ast.SetCommentOperation{Comment: "new"},
	}}))
}

func TestAppendIndexVisibility(t *testing.T) {
	c := qt.New(t)

	nodes := changenode.AppendIndexVisibility(nil, []difftypes.IndexVisibilityChange{
		{Name: "i1", TableName: "t", Invisible: true}, {Name: "i2", TableName: "t"},
	})

	c.Assert(nodes, qt.DeepEquals, []ast.Node{
		&ast.AlterTableNode{Name: "t", Operations: []ast.AlterOperation{&ast.AlterIndexVisibilityOperation{IndexName: "i1", Invisible: true}}},
		&ast.AlterTableNode{Name: "t", Operations: []ast.AlterOperation{&ast.AlterIndexVisibilityOperation{IndexName: "i2"}}},
	})
}

// The statement names the options that changed and no other.
func TestAlterSequence(t *testing.T) {
	desired := schemamodel.Sequence{
		Name: "s", Schema: "app", AsType: "bigint", Start: new(int64(5)), Increment: new(int64(-1)),
		MinValue: new(int64(1)), MaxValue: new(int64(99)), Cache: new(int64(20)), CachePerSession: true, Cycle: true, OwnedBy: "t.id",
	}
	tests := []struct {
		name    string
		desired schemamodel.Sequence
		changes map[string]string
		want    *ast.AlterSequenceNode
	}{
		{name: "nothing", desired: desired, want: ast.NewAlterSequence("s").SetSchema("app")},
		{name: "the limits", desired: desired, changes: map[string]string{"minvalue": "", "maxvalue": ""},
			want: ast.NewAlterSequence("s").SetSchema("app").SetMinValue(1).SetMaxValue(99)},
		{name: "the type, the cache and the cycle", desired: desired, changes: map[string]string{"as": "", "cache": "", "cycle": ""},
			want: ast.NewAlterSequence("s").SetSchema("app").SetAs("bigint").SetCache(20).SetCachePerSession(true).SetCycle(true)},
		{name: "a restart ahead", desired: desired, changes: map[string]string{"start": "1 -> 5"},
			want: ast.NewAlterSequence("s").SetSchema("app").SetStart(5).SetKeepReachedStart(true)},
		{name: "a restart of a sequence that turns around", desired: desired,
			changes: map[string]string{"start": "1 -> 5", "increment": "1 -> -1"},
			want:    ast.NewAlterSequence("s").SetSchema("app").SetStart(5).SetIncrement(-1)},
		{name: "an owner", desired: desired, changes: map[string]string{"owned_by": ""},
			want: ast.NewAlterSequence("s").SetSchema("app").SetOwnedBy("t.id")},
		{name: "no owner left", desired: schemamodel.Sequence{Name: "s"}, changes: map[string]string{"owned_by": "t.id -> "},
			want: ast.NewAlterSequence("s").SetOwnedBy("NONE")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(changenode.AlterSequence(test.desired, test.changes), qt.DeepEquals, test.want)
		})
	}
}

func TestSequenceSummary(t *testing.T) {
	c := qt.New(t)
	c.Assert(changenode.SequenceSummary(difftypes.SequenceDiff{Changes: map[string]string{"start": "", "cache": ""}}), qt.Equals, "cache, start")
}

func TestGrantColumns(t *testing.T) {
	c := qt.New(t)
	c.Assert(changenode.GrantColumns(difftypes.GrantRef{}), qt.IsNil)
	c.Assert(changenode.GrantColumns(difftypes.GrantRef{Column: "a"}), qt.DeepEquals, []string{"a"})
}
