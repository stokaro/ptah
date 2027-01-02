package lint_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
)

// lintBlocks lints a directory whose second version is second, against a state
// that holds the table users with the columns id and email, and the view v.
func lintBlocks(c *qt.C, dialect, second string) lint.Analysis {
	c.Helper()
	column := func(name string) lintext.BaselineColumn {
		return lintext.BaselineColumn{Version: 2, Table: "users", Name: name}
	}
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"0000000001_users.up.sql":  "CREATE TABLE users (id int, email varchar(20));\nCREATE VIEW v AS SELECT 1 AS a;\n",
		"0000000002_change.up.sql": second,
	}), lint.Options{
		Dialect:         dialect,
		Selection:       lint.VersionSelection{Versions: []int64{2}, Restricted: true},
		Baseline:        []lintext.BaselineColumn{column("id"), column("email")},
		BaselineObjects: []lintext.BaselineObject{{Version: 2, Kind: lintext.BaselineView, Name: "v"}},
		BaselineRead:    []lintext.BaselineRead{{Version: 2, Listed: []lintext.BaselineObjectKind{lintext.BaselineView}}},
	})
	c.Assert(err, qt.IsNil)
	return analysis
}

// gateFindings are the rules of [lint.DefaultGateRules] that analysis reports.
func gateFindings(analysis lint.Analysis) []string {
	return slices.DeleteFunc(rulesOf(analysis.Findings()), func(rule string) bool { return !slices.Contains(lint.DefaultGateRules(), rule) })
}

// TestAnalyzeFS_DropInABlockOfAnAbsentObject puts the drop of an object the
// starting state does not hold in a block, plainly and behind a condition that
// asks for the object. A condition or an exception handler decides whether such
// a drop runs, so it drops nothing where its object is absent, as one written
// IF EXISTS does.
func TestAnalyzeFS_DropInABlockOfAnAbsentObject(t *testing.T) {
	for _, test := range []struct{ name, dialect, second string }{
		{"a table", "postgres", "DO $$ BEGIN DROP TABLE IF EXISTS legacy; END $$;\n"},
		{"a column", "postgres", "DO $$ BEGIN ALTER TABLE users DROP COLUMN IF EXISTS old; END $$;\n"},
		{"a view", "postgres", "DO $$ BEGIN DROP VIEW IF EXISTS old_v; END $$;\n"},
		{"a guarded table", "postgres",
			"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_tables WHERE tablename = 'legacy') THEN DROP TABLE legacy; END IF; END $$;\n"},
		{"a guarded column", "postgres",
			"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_attribute WHERE attname = 'old') THEN ALTER TABLE users DROP COLUMN old; END IF; END $$;\n"},
		{"a table of a literal", "postgres",
			"DO $$ BEGIN IF to_regclass('legacy') IS NOT NULL THEN EXECUTE 'DROP TABLE legacy'; END IF; END $$;\n"},
		{"a guarded table on MariaDB", "mariadb",
			"IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'legacy') THEN DROP TABLE legacy; END IF;\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(gateFindings(lintBlocks(c, test.dialect, test.second)), qt.HasLen, 0)
		})
	}
}

// TestAnalyzeFS_DropInABlockOfAHeldObject is the control of
// [TestAnalyzeFS_DropInABlockOfAnAbsentObject]: the starting state holds the
// object, or the text does not say which object it is.
func TestAnalyzeFS_DropInABlockOfAHeldObject(t *testing.T) {
	for _, test := range []struct{ name, dialect, second, want string }{
		{"a table", "postgres", "DO $$ BEGIN DROP TABLE IF EXISTS users; END $$;\n", "destructive/drop-table"},
		{"a column", "postgres", "DO $$ BEGIN ALTER TABLE users DROP COLUMN IF EXISTS email; END $$;\n", "destructive/drop-column"},
		{"a view", "postgres", "DO $$ BEGIN DROP VIEW IF EXISTS v; END $$;\n", "destructive/drop-object"},
		{"a guarded table", "postgres",
			"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_tables WHERE tablename = 'users') THEN DROP TABLE users; END IF; END $$;\n",
			"destructive/drop-table"},
		{"a table of a name the block computes", "postgres",
			"DO $$ DECLARE n text := current_setting('app.t'); BEGIN EXECUTE 'DROP TABLE ' || n; END $$;\n", "destructive/drop-table"},
		{"a guarded table on MariaDB", "mariadb",
			"IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'users') THEN DROP TABLE users; END IF;\n",
			"destructive/drop-table"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(gateFindings(lintBlocks(c, test.dialect, test.second)), qt.DeepEquals, []string{test.want})
		})
	}
}

// TestAnalyzeFS_BlockAsksForTheStartingState reads which versions an analysis
// wants the starting state of: a drop in a block asks as one beside it does.
func TestAnalyzeFS_BlockAsksForTheStartingState(t *testing.T) {
	for _, test := range []struct {
		name, second string
		want         []int64
	}{
		{"a drop", "DROP TABLE IF EXISTS legacy;\n", []int64{2}},
		{"a drop in a block", "DO $$ BEGIN DROP TABLE IF EXISTS legacy; END $$;\n", []int64{2}},
		{"a guarded drop in a block", "DO $$ BEGIN IF to_regclass('legacy') IS NOT NULL THEN DROP TABLE legacy; END IF; END $$;\n", []int64{2}},
		{"a block that drops nothing", "DO $$ BEGIN RAISE NOTICE 'DROP TABLE legacy'; END $$;\n", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
				"0000000001_users.up.sql":  "CREATE TABLE users (id int);\n",
				"0000000002_change.up.sql": test.second,
			}), lint.Options{Dialect: "postgres", Selection: lint.VersionSelection{Versions: []int64{2}, Restricted: true}})

			c.Assert(err, qt.IsNil)
			c.Assert(analysis.BaselineVersions(), qt.DeepEquals, test.want)
		})
	}
}
