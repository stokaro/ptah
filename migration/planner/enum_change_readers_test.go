package planner_test

import (
	"cmp"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// TestGenerateSchemaDiffSQL_RefusesAKeyTheServerCannotConvert_FailurePath pins
// what the capabilities of a server decide. CockroachDB converts no column of
// the primary key, and a column of a secondary index from 26.4.
func TestGenerateSchemaDiffSQL_RefusesAKeyTheServerCannotConvert_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		caps  capability.Capabilities
		index catalog.Index
		want  string
	}{
		{name: "an index key on 25.4", caps: capability.CockroachDB25(), index: catalog.Index{Name: "by_l", TableName: "t", Columns: []string{"id", "l"}}, want: "index by_l of table t"},
		{name: "a stored column on 26.3", caps: capability.CockroachDB263(), index: catalog.Index{Name: "by_id", TableName: "t", Columns: []string{"id"}, IncludeColumns: []string{"l"}},
			want: "index by_id of table t"},
		{name: "the primary key on 26.4", caps: capability.CockroachDB264(), index: catalog.Index{Name: "t_pkey", TableName: "t", Columns: []string{"l"}, IsPrimary: true, IsUnique: true},
			want: "the primary key of table t"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := indexedLevelPlan(c, platform.CockroachDB, test.caps, test.index)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).* stops it: `+test.want+`; .*`)
		})
	}
}

// TestGenerateSchemaDiffSQL_ConvertsAKeyTheServerConverts_HappyPath is the
// control, with an index whose predicate compares the column beside them: it
// leaves before the conversion on every server.
func TestGenerateSchemaDiffSQL_ConvertsAKeyTheServerConverts_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect string
		caps          capability.Capabilities
		index         catalog.Index
	}{
		{name: "an index key on 26.4", caps: capability.CockroachDB264(), index: catalog.Index{Name: "by_l", TableName: "t", Columns: []string{"l"}}},
		{name: "a predicate on 25.4", caps: capability.CockroachDB25(), index: levelIndex("t", "open", "", false)},
		{name: "another column on 25.4", caps: capability.CockroachDB25(), index: catalog.Index{Name: "by_id", TableName: "t", Columns: []string{"id"}}},
		{name: "the primary key on PostgreSQL", dialect: platform.Postgres, caps: capability.Postgres16(),
			index: catalog.Index{Name: "t_pkey", TableName: "t", Columns: []string{"l"}, IsPrimary: true, IsUnique: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := indexedLevelPlan(c, cmp.Or(test.dialect, platform.CockroachDB), test.caps, test.index)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, convertLevel)
		})
	}
}

// indexedLevelPlan plans the loss of a value for a server with the capabilities
// given, whose table has the index.
func indexedLevelPlan(c *qt.C, dialect string, caps capability.Capabilities, index catalog.Index) (string, error) {
	c.Helper()
	runtime := must.Must(builtin.New())
	current := &catalog.Database{Tables: []catalog.Table{heldLevel("t")}, Enums: []catalog.Enum{{Name: "level", Values: []string{"a", "b", "c"}}}, Indexes: []catalog.Index{index}}
	diff, err := schemadiff.CompareWithDialect(c.Context(), declaredLevel([]string{"a", "b"}), current, dialect, runtime)
	c.Assert(err, qt.IsNil)
	return planner.GenerateSchemaDiffSQLWithOptions(c.Context(), runtime, diff, dialect, planext.Options{Capabilities: caps})
}
