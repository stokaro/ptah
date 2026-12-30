package pglint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/dialect/postgres/pglint"
	"ptah.run/internal/lintkit"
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

// Each statement can use a validated constraint from an earlier migration.
func TestSetNotNull_BaselineSubjects(t *testing.T) {
	file := versioned(2, "2.up.sql", true, "ALTER TABLE t ALTER COLUMN c SET NOT NULL;\nALTER TABLE t ALTER COLUMN c SET NOT NULL, ALTER id SET NOT NULL;\n")
	for _, test := range []struct {
		name, compatibility string
		want                []lintext.BaselineSubject
	}{
		{"the compatibility surface", "atlas", []lintext.BaselineSubject{{Name: "locking/set-not-null", File: 0, Statements: []int{0, 1}}}},
		{"the native surface", "", []lintext.BaselineSubject{{Name: "locking/set-not-null", File: 0, Statements: []int{0, 1}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result := checkSetNotNull(c, test.compatibility, nil, file)

			c.Assert(result.BaselineSubjects, qt.DeepEquals, test.want)
		})
	}
}

func TestPostgresValidatedCheck(t *testing.T) {
	const add = "ALTER TABLE t ADD CONSTRAINT nn CHECK (c IS NOT NULL) NOT VALID;"
	const validate = "ALTER TABLE t VALIDATE CONSTRAINT nn;"
	const drop = "ALTER TABLE t DROP CONSTRAINT nn;"
	const alter = "ALTER TABLE t ALTER c SET NOT NULL;"
	const key = "ALTER TABLE t ADD PRIMARY KEY (c);"
	checks := *tableColumns
	checks.Constraints = []lintext.BaselineConstraint{{Version: 2, Schema: "public", Table: "t", Kind: lintext.BaselineCheck, Name: "nn", Check: "((c IS NOT NULL))"}}
	for _, test := range []struct {
		name, sql, version string
		state              *lintext.Baseline
		want               [][]string
	}{
		{"validated", add + validate + alter, "12.0", tableColumns, make([][]string, 0)},
		{"older", add + validate + alter, "11.9", tableColumns, [][]string{{"c"}}},
		{"unvalidated", add + alter, "", tableColumns, [][]string{{"c"}}},
		{"dropped", add + validate + drop + alter, "", tableColumns, [][]string{{"c"}}},
		{"other column", add + validate + "ALTER TABLE t ALTER id SET NOT NULL, ALTER c SET NOT NULL;", "", tableColumns, [][]string{{"id"}}},
		{"starting check", alter, "", &checks, make([][]string, 0)},
		{"primary key", add + validate + key, "", tableColumns, make([][]string, 0)},
		{"prior nullability", alter + key, "", tableColumns, [][]string{{"c"}}},
		{"prior check", key, "", &checks, make([][]string, 0)},
		{"dropped check", drop + key, "", &checks, [][]string{{"c"}}},
		{"pending check", add + key, "", tableColumns, [][]string{{"c"}}},
		{"partial key", add + validate + "ALTER TABLE t ADD PRIMARY KEY (c, id);", "", tableColumns, [][]string{{"id"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := lintext.CheckRequest{
				Target:   lintext.Target{Name: "postgres", Version: test.version},
				Names:    []string{"locking/set-not-null", "locking/add-primary-key-on-nullable"},
				Files:    []lintext.File{versioned(2, "2.up.sql", true, test.sql)},
				Baseline: test.state,
			}
			result, err := pglint.Service{}.CheckMigrations(c.Context(), request)
			c.Assert(err, qt.IsNil)
			c.Assert(subjectNames(result.Findings), qt.DeepEquals, test.want)
		})
	}
}

func TestPostgresValidatedCheckStrict(t *testing.T) {
	c := qt.New(t)
	const sql = "ALTER TABLE t ADD CONSTRAINT nn CHECK (c IS NOT NULL); ALTER TABLE t ALTER c SET NOT NULL;"
	request := lintext.CheckRequest{
		Target:        lintext.Target{Name: "postgres"},
		Names:         []string{"locking/set-not-null"},
		Files:         []lintext.File{versioned(2, "2.up.sql", true, sql)},
		Compatibility: "atlas", Baseline: tableColumns,
	}
	result, err := pglint.Service{}.CheckMigrations(lintkit.WithStrictAtlas(c.Context()), request)
	c.Assert(err, qt.IsNil)
	c.Assert(subjectNames(result.Findings), qt.DeepEquals, [][]string{{"c"}})
}
