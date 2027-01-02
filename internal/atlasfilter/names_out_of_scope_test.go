package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/atlasfilter"
)

// namesOutOfScopeRead holds a kept table t, a table u whose CHECK is
// t_n_check and whose DEFAULT is DF_u_m, and a view, a function, a sequence
// and a trigger, each of which holds a name in the object namespace of dbo.
func namesOutOfScopeRead() *catalog.Database {
	return &catalog.Database{
		Tables: []catalog.Table{
			{Schema: "dbo", Name: "t", Columns: []catalog.Column{{Name: "id"}, {Name: "n"}}},
			{Schema: "dbo", Name: "u", Columns: []catalog.Column{{Name: "id"}, {Name: "m", DefaultConstraintName: "DF_u_m"}}},
		},
		Constraints: []catalog.Constraint{
			{Schema: "dbo", TableName: "u", Name: "t_n_check", Type: "CHECK", CheckClause: new("([m]>(0))")},
		},
		Views:     []catalog.View{{Schema: "dbo", Name: "v_hidden"}},
		Functions: []catalog.Function{{Schema: "dbo", Name: "f_hidden"}},
		Sequences: []catalog.Sequence{{Schema: "dbo", Name: "s_hidden"}},
		Triggers:  []catalog.Trigger{{Schema: "dbo", Table: "t", Name: "tr_hidden"}},
	}
}

// TestScopeDatabase_NamesWhatASelectionHides_HappyPath hides objects that
// hold a name beside the constraints of dbo on SQL Server. The plan changes
// none of them, so a constraint name Ptah derives has to pass over each:
// measured on SQL Server 2025, ADD CONSTRAINT t_n_check fails with error 2714
// beside the CHECK t_n_check of a table --exclude u hides. The description
// names them out of scope, the constraint and the DEFAULT of a hidden table
// among them (stokaro/ptah#7391, stokaro/ptah#7415).
func TestScopeDatabase_NamesWhatASelectionHides_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		scope atlasfilter.Scope
		want  []catalog.ObjectName
	}{
		{
			name:  "an excluded table",
			scope: atlasfilter.Scope{Exclude: []string{"u"}, Dialect: platform.SQLServer},
			want: []catalog.ObjectName{
				{Schema: "dbo", Table: "u", Name: "DF_u_m", Kind: "default"},
				{Schema: "dbo", Table: "u", Name: "t_n_check", Kind: "constraint"},
				{Schema: "dbo", Name: "u", Kind: "table"},
			},
		},
		{
			name:  "an excluded column of a kept table",
			scope: atlasfilter.Scope{Exclude: []string{"u.m"}, Dialect: platform.SQLServer},
			want:  []catalog.ObjectName{{Schema: "dbo", Table: "u", Name: "DF_u_m", Kind: "default"}},
		},
		{
			name:  "an excluded view, function, sequence and trigger",
			scope: atlasfilter.Scope{Exclude: []string{"v_hidden", "f_hidden", "s_hidden", "t.tr_hidden"}, Dialect: platform.SQLServer},
			want: []catalog.ObjectName{
				{Schema: "dbo", Name: "f_hidden", Kind: "function"},
				{Schema: "dbo", Name: "s_hidden", Kind: "sequence"},
				{Schema: "dbo", Table: "t", Name: "tr_hidden", Kind: "trigger"},
				{Schema: "dbo", Name: "v_hidden", Kind: "view"},
			},
		},
		{
			name:  "an inclusion of the kept table",
			scope: atlasfilter.Scope{Include: []string{"t", "t.tr_hidden"}, Dialect: platform.SQLServer},
			want: []catalog.ObjectName{
				{Schema: "dbo", Table: "u", Name: "DF_u_m", Kind: "default"},
				{Schema: "dbo", Name: "f_hidden", Kind: "function"},
				{Schema: "dbo", Name: "s_hidden", Kind: "sequence"},
				{Schema: "dbo", Table: "u", Name: "t_n_check", Kind: "constraint"},
				{Schema: "dbo", Name: "u", Kind: "table"},
				{Schema: "dbo", Name: "v_hidden", Kind: "view"},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := test.scope
			scope.Selections, scope.DefaultSchema = ownerSelections(), "dbo"

			filtered, err := atlasfilter.ScopeDatabase(namesOutOfScopeRead(), scope)

			c.Assert(err, qt.IsNil)
			c.Assert(filtered.NamesOutOfScope, qt.DeepEquals, test.want)
		})
	}
}

// TestScopeDatabase_NamesNothingOutOfScopeElsewhere is the control of
// [TestScopeDatabase_NamesWhatASelectionHides_HappyPath]: on PostgreSQL the name
// of a CHECK is per table and nothing a selection hides holds it, and a selection
// that hides nothing names nothing.
func TestScopeDatabase_NamesNothingOutOfScopeElsewhere(t *testing.T) {
	tests := []struct {
		name  string
		scope atlasfilter.Scope
	}{
		{name: "PostgreSQL", scope: atlasfilter.Scope{Exclude: []string{"u"}, Dialect: platform.Postgres}},
		{name: "a selection that hides nothing", scope: atlasfilter.Scope{Exclude: []string{"nosuch"}, Dialect: platform.SQLServer}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := test.scope
			scope.Selections, scope.DefaultSchema = ownerSelections(), "dbo"
			t.Setenv("PTAH_ALLOW_UNMATCHED_EXCLUDE", "1")

			filtered, err := atlasfilter.ScopeDatabase(namesOutOfScopeRead(), scope)

			c.Assert(err, qt.IsNil)
			c.Assert(filtered.NamesOutOfScope, qt.HasLen, 0)
		})
	}
}

// TestScopeDatabase_NamesTheConstraintsAKeyCannotBeRenamedTo hides a table whose
// constraints hold names a renamed primary key cannot take: every one of them on
// Oracle, and on PostgreSQL the ones with an index. CockroachDB keeps the names
// within the table.
func TestScopeDatabase_NamesTheConstraintsAKeyCannotBeRenamedTo(t *testing.T) {
	named := func(name string) catalog.ObjectName {
		return catalog.ObjectName{Schema: "app", Table: "u", Name: name, Kind: "constraint"}
	}
	tests := []struct {
		name, dialect string
		want          []catalog.ObjectName
	}{
		{name: "Oracle", dialect: platform.Oracle, want: []catalog.ObjectName{named("u_check"), named("u_pkey"), named("u_unique")}},
		{name: "PostgreSQL", dialect: platform.Postgres, want: []catalog.ObjectName{named("u_pkey"), named("u_unique")}},
		{name: "CockroachDB", dialect: platform.CockroachDB},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := &catalog.Database{
				Tables: []catalog.Table{{Schema: "app", Name: "t", Columns: []catalog.Column{{Name: "id"}}}, {Schema: "app", Name: "u", Columns: []catalog.Column{{Name: "id"}}}},
				Constraints: []catalog.Constraint{
					{Schema: "app", TableName: "u", Name: "u_unique", Type: "UNIQUE", ColumnNames: []string{"id"}},
					{Schema: "app", TableName: "u", Name: "u_check", Type: "CHECK", CheckClause: new("id > 0")},
					{Schema: "app", TableName: "u", Name: "u_pkey", Type: "PRIMARY KEY", ColumnNames: []string{"id"}},
				},
			}

			filtered, err := atlasfilter.ScopeDatabase(read, atlasfilter.Scope{Exclude: []string{"u"}, Dialect: test.dialect, Selections: ownerSelections(), DefaultSchema: "app"})

			c.Assert(err, qt.IsNil)
			c.Assert(filtered.NamesOutOfScope, qt.DeepEquals, test.want)
		})
	}
}

// TestExcludeDatabase_KeepsTheNamesAnEarlierFilterHid filters a description
// twice: the second filter keeps the names the first one hid, and a selector
// that names one of them is still answered.
func TestExcludeDatabase_KeepsTheNamesAnEarlierFilterHid(t *testing.T) {
	c := qt.New(t)
	scope := atlasfilter.Scope{Exclude: []string{"u"}, Dialect: platform.SQLServer, Selections: ownerSelections(), DefaultSchema: "dbo"}
	first, err := atlasfilter.ScopeDatabase(namesOutOfScopeRead(), scope)
	c.Assert(err, qt.IsNil)

	second, report, err := atlasfilter.ScopeDatabaseReport(first, scope)

	c.Assert(err, qt.IsNil)
	c.Assert(report.Unmatched, qt.IsNil)
	c.Assert(second.NamesOutOfScope, qt.DeepEquals, first.NamesOutOfScope)
}
