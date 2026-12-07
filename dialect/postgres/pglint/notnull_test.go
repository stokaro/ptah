package pglint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/dialect/postgres/pglint"
)

// setNotNullTwice is version 2 of a directory: one statement that sets two
// columns of t NOT NULL, c written before id.
var setNotNullTwice = versioned(2, "2.up.sql", true, "ALTER TABLE t ALTER COLUMN c SET NOT NULL, ALTER id SET NOT NULL;\n")

// tableColumns is the state version 2 starts from: t holds id, c and d in
// that order.
var tableColumns = &lintext.Baseline{
	Columns: []lintext.BaselineColumn{
		{Version: 2, Schema: "public", Table: "t", Name: "id"},
		{Version: 2, Schema: "public", Table: "t", Name: "c"},
		{Version: 2, Schema: "public", Table: "t", Name: "d"},
	},
	Reads: []lintext.BaselineRead{{Version: 2}},
}

// checkSetNotNull runs locking/set-not-null over file reported on
// compatibility with baseline, and returns the request's validated result.
func checkSetNotNull(c *qt.C, compatibility string, baseline *lintext.Baseline, file lintext.File) lintext.CheckResult {
	c.Helper()
	request := lintext.CheckRequest{Target: lintext.Target{Name: "postgres"}, Names: []string{"locking/set-not-null"},
		Files: []lintext.File{file}, Compatibility: compatibility, Baseline: baseline}
	result, err := pglint.Service{}.CheckMigrations(c.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(lintext.ValidateCheck(request, result), qt.IsNil)
	return result
}

// subjectNames is the name of each subject of each finding, in order.
func subjectNames(findings []lintext.Finding) [][]string {
	names := make([][]string, 0, len(findings))
	for _, finding := range findings {
		var subjects []string
		for _, subject := range finding.Subjects {
			subjects = append(subjects, subject.Name)
		}
		names = append(names, subjects)
	}
	return names
}

// locking/set-not-null names the columns of one statement in the order of
// the table's columns where the state the version starts from holds the
// table, the order the community Atlas binary reports them in, one warning
// each. Without that state, and for a column it does not hold, the order is
// the statement's.
func TestSetNotNull_ColumnOrder(t *testing.T) {
	for _, test := range []struct {
		name     string
		baseline *lintext.Baseline
		file     lintext.File
		want     [][]string
	}{
		{"the table's order", tableColumns, setNotNullTwice, [][]string{{"id", "c"}}},
		{"no state", nil, setNotNullTwice, [][]string{{"c", "id"}}},
		{"a column the state does not hold", tableColumns,
			versioned(2, "2.up.sql", true, "ALTER TABLE t ALTER COLUMN e SET NOT NULL, ALTER d SET NOT NULL, ALTER c SET NOT NULL;\n"),
			[][]string{{"c", "d", "e"}}},
		{"another table", tableColumns,
			versioned(2, "2.up.sql", true, "ALTER TABLE u ALTER COLUMN c SET NOT NULL, ALTER id SET NOT NULL;\n"),
			[][]string{{"c", "id"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result := checkSetNotNull(c, "atlas", test.baseline, test.file)

			c.Assert(subjectNames(result.Findings), qt.DeepEquals, test.want)
		})
	}
}

// locking/set-not-null asks for the state a version starts from only on the
// compatibility surface, which reports each column on its own, and only for
// a statement that sets more than one column. The native surface asks for
// nothing, so it never announces a missing state.
func TestSetNotNull_BaselineSubjects(t *testing.T) {
	file := versioned(2, "2.up.sql", true, "ALTER TABLE t ALTER COLUMN c SET NOT NULL;\nALTER TABLE t ALTER COLUMN c SET NOT NULL, ALTER id SET NOT NULL;\n")
	for _, test := range []struct {
		name, compatibility string
		want                []lintext.BaselineSubject
	}{
		{"the compatibility surface", "atlas", []lintext.BaselineSubject{{Name: "locking/set-not-null", File: 0, Statements: []int{1}}}},
		{"the native surface", "", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result := checkSetNotNull(c, test.compatibility, nil, file)

			c.Assert(result.BaselineSubjects, qt.DeepEquals, test.want)
		})
	}
}
