package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// addBackVersionsOf is [lint.Analysis.AddBackVersions] of a directory whose
// version 1 creates t and whose version 2 is change, both selected.
func addBackVersionsOf(c *qt.C, dialect, change string) []int64 {
	c.Helper()
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"1_base.sql":   "CREATE TABLE t (id int PRIMARY KEY, n int NULL);",
		"2_change.sql": change,
	}), lint.Options{Dialect: dialect, DirFormat: migrationfile.DirFormatAtlas})
	c.Assert(err, qt.IsNil)
	return analysis.AddBackVersions()
}

// TestAnalyzeFS_AddBackVersions_HappyPath pins the versions whose drops a
// starting state could clear: a constraint a later statement adds a
// constraint back to the same table for, written with or without the
// schema, the drop SQL Server writes for a constraint the server named, and
// a column the file adds back as generated.
func TestAnalyzeFS_AddBackVersions_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		change  string
	}{
		{
			name:    "a CHECK added back",
			dialect: "sqlserver",
			change:  "ALTER TABLE t DROP CONSTRAINT ck;\nALTER TABLE dbo.t ADD CONSTRAINT ck CHECK (n > 0);",
		},
		{
			name:    "a primary key added back",
			dialect: "postgres",
			change:  "ALTER TABLE t DROP CONSTRAINT t_pkey;\nALTER TABLE public.t ADD PRIMARY KEY (id);",
		},
		{
			name:    "a column added back as generated",
			dialect: "postgres",
			change:  "ALTER TABLE t DROP COLUMN n;\nALTER TABLE t ADD COLUMN n int GENERATED ALWAYS AS (id * 2) STORED;",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := addBackVersionsOf(c, test.dialect, test.change)

			c.Assert(got, qt.DeepEquals, []int64{2})
		})
	}
}

// TestAnalyzeFS_AddBackVersions_FailurePath pins the versions no starting
// state could clear a drop of: one nothing adds back, one added back to
// another table, one added back after the table is replaced, and a drop that
// cascades.
func TestAnalyzeFS_AddBackVersions_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		change  string
	}{
		{
			name:    "a drop nothing adds back",
			dialect: "sqlserver",
			change:  "ALTER TABLE t DROP CONSTRAINT ck;",
		},
		{
			name:    "an add to another table",
			dialect: "sqlserver",
			change:  "ALTER TABLE t DROP CONSTRAINT ck;\nALTER TABLE u ADD CONSTRAINT ck CHECK (n > 0);",
		},
		{
			name:    "an add after the table is renamed",
			dialect: "postgres",
			change:  "ALTER TABLE t DROP CONSTRAINT ck;\nALTER TABLE t RENAME TO t_old;\nCREATE TABLE t (id int, n int);\nALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);",
		},
		{
			name:    "a drop that cascades",
			dialect: "postgres",
			change:  "ALTER TABLE t DROP CONSTRAINT t_pkey CASCADE;\nALTER TABLE t ADD PRIMARY KEY (id);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := addBackVersionsOf(c, test.dialect, test.change)

			c.Assert(got, qt.HasLen, 0)
		})
	}
}

// unmetRulesOf is the rules that asked for the starting state of version 2,
// change, on a run that read none.
func unmetRulesOf(c *qt.C, dialect, change string) []string {
	c.Helper()
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"1_base.sql":   "CREATE TABLE t (id int PRIMARY KEY, a int NULL);",
		"2_change.sql": change,
	}), lint.Options{Dialect: dialect, DirFormat: migrationfile.DirFormatAtlas})
	c.Assert(err, qt.IsNil)
	var rules []string
	for _, unmet := range analysis.UnmetInputs() {
		rules = append(rules, unmet.Rule)
	}
	return rules
}

// TestAnalyzeFS_ForeignKeyAddedBackAsksForTheState_HappyPath pins that a
// foreign key dropped from t and added back under its name to the same
// table asks for the starting state, whether a statement writes the table
// with its schema or without one: on a connection whose default schema is
// app, `t` and `app.t` are one table.
func TestAnalyzeFS_ForeignKeyAddedBackAsksForTheState_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		change string
	}{
		{
			name:   "both written without the schema",
			change: "ALTER TABLE t DROP FOREIGN KEY fk_a;\nALTER TABLE t ADD CONSTRAINT fk_a FOREIGN KEY (a) REFERENCES u (id);",
		},
		{
			name:   "the add written with the schema",
			change: "ALTER TABLE t DROP FOREIGN KEY fk_a;\nALTER TABLE app.t ADD CONSTRAINT fk_a FOREIGN KEY (a) REFERENCES u (id);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := unmetRulesOf(c, "mysql", test.change)

			c.Assert(got, qt.Contains, "integrity/drop-foreign-key")
		})
	}
}

// TestAnalyzeFS_ForeignKeyAddedBackAsksForTheState_FailurePath pins that a
// foreign key added back to another table asks for no state.
func TestAnalyzeFS_ForeignKeyAddedBackAsksForTheState_FailurePath(t *testing.T) {
	c := qt.New(t)

	got := unmetRulesOf(c, "mysql", "ALTER TABLE t DROP FOREIGN KEY fk_a;\nALTER TABLE app.v ADD CONSTRAINT fk_a FOREIGN KEY (a) REFERENCES u (id);")

	c.Assert(got, qt.Not(qt.Contains), "integrity/drop-foreign-key")
}
