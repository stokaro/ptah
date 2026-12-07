package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// uniqueIndexSubjects analyzes version 2 of a directory whose version 1
// creates t (id, c, d) on dialect, with that table and indexes as the state
// version 2 starts from where read says the run read one, and returns the
// index each data-dependent/add-unique-index finding names, empty for none.
func uniqueIndexSubjects(c *qt.C, dialect, change string, read bool, indexes ...lintext.BaselineIndex) []string {
	c.Helper()
	opts := lint.Options{
		Dialect:         dialect,
		DirFormat:       migrationfile.DirFormatAtlas,
		Selection:       lint.VersionSelection{Versions: []int64{2}, Restricted: true},
		BaselineIndexes: indexes,
		BaselineRead:    map[bool][]lintext.BaselineRead{true: {{Version: 2}}}[read],
		Baseline: map[bool][]lintext.BaselineColumn{true: {
			{Version: 2, Schema: "public", Table: "t", Name: "id"},
			{Version: 2, Schema: "public", Table: "t", Name: "c"},
			{Version: 2, Schema: "public", Table: "t", Name: "d"},
		}}[read],
	}
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"1_base.sql":   "CREATE TABLE t (id int, c int, d int);",
		"2_change.sql": change,
	}), opts)
	c.Assert(err, qt.IsNil)
	var names []string
	for _, finding := range analysis.Findings() {
		if finding.Rule != "data-dependent/add-unique-index" {
			continue
		}
		name := ""
		for _, subject := range finding.Context.Subjects {
			if subject.Kind == lint.SubjectIndex {
				name = subject.Name
			}
		}
		names = append(names, name)
	}
	return names
}

// A unique key added without a name on PostgreSQL names the index the server
// gives it, which the community Atlas binary prints: `<table>_<columns>_key`
// for ADD UNIQUE and `<table>_<columns>_idx` for CREATE UNIQUE INDEX,
// numbered past an index of the starting state that holds the name. Measured
// on v1.4.1 against PostgreSQL 17.
func TestUniqueIndex_ServerName(t *testing.T) {
	taken := lintext.BaselineIndex{Version: 2, Schema: "public", Table: "t", Name: "t_d_key", Parts: []lintext.BaselineIndexPart{{Column: "c"}}}
	for _, test := range []struct {
		name, change string
		indexes      []lintext.BaselineIndex
		want         []string
	}{
		{"ADD UNIQUE", "ALTER TABLE t ADD UNIQUE (d);", nil, []string{"t_d_key"}},
		{"ADD UNIQUE of two columns", "ALTER TABLE t ADD UNIQUE (d, c);", nil, []string{"t_d_c_key"}},
		{"ADD UNIQUE beside an index of the name", "ALTER TABLE t ADD UNIQUE (d);", []lintext.BaselineIndex{taken}, []string{"t_d_key1"}},
		{"CREATE UNIQUE INDEX", "CREATE UNIQUE INDEX ON t (d);", nil, []string{"t_d_idx"}},
		{"a key written in capitals", `ALTER TABLE T ADD UNIQUE (D);`, nil, []string{"t_d_key"}},
		{"a named key", "ALTER TABLE t ADD CONSTRAINT k UNIQUE (d);", nil, []string{"k"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := uniqueIndexSubjects(c, "postgres", test.change, true, test.indexes...)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// The server's name is left out where the run cannot tell it: a state nobody
// read, where an index of the name may exist, a table of a schema the state
// does not hold, where no name reads as free, and a target whose server names
// the index otherwise.
func TestUniqueIndex_NoServerName(t *testing.T) {
	for _, test := range []struct {
		name, dialect, change string
		read                  bool
	}{
		{"a state nobody read", "postgres", "ALTER TABLE t ADD UNIQUE (d);", false},
		{"a schema the state does not hold", "postgres", "ALTER TABLE other.t ADD UNIQUE (d);", true},
		{"MySQL", "mysql", "ALTER TABLE t ADD UNIQUE (d);", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := uniqueIndexSubjects(c, test.dialect, test.change, test.read)

			c.Assert(got, qt.DeepEquals, []string{""})
		})
	}
}

// A table written with the schema the state holds it in is named as one
// written without it.
func TestUniqueIndex_ServerNameInASchema(t *testing.T) {
	c := qt.New(t)

	got := uniqueIndexSubjects(c, "postgres", "ALTER TABLE public.t ADD UNIQUE (d);", true,
		lintext.BaselineIndex{Version: 2, Schema: "public", Table: "t", Name: "t_d_key", Parts: []lintext.BaselineIndexPart{{Column: "c"}}})

	c.Assert(got, qt.DeepEquals, []string{"t_d_key1"})
}
