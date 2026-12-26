package lint_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
)

// lintObserved lints a directory whose second version is second in a run that
// observed changes.
func lintObserved(c *qt.C, second string, changes ...lint.ObservedChange) lint.Analysis {
	c.Helper()
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"0000000001_users.up.sql":  "CREATE TABLE users (id int, email text);\n",
		"0000000002_change.up.sql": second,
	}), lint.Options{
		Dialect:   "postgres",
		Selection: lint.VersionSelection{Versions: []int64{2}, Restricted: true},
		Disabled:  []string{"file-form/missing-down"},
		Observed:  append(make([]lint.ObservedChange, 0), changes...),
	})
	c.Assert(err, qt.IsNil)
	return analysis
}

// TestAnalyzeFS_ObservedChangeReplacesTheText judges a statement whose words do
// not show what it runs by what the run observed: a drop the text spells and
// the database did not see is no finding, and one that the text hides is, on
// the statement that made it and under the directive above it.
func TestAnalyzeFS_ObservedChangeReplacesTheText(t *testing.T) {
	users := func(index int) lint.ObservedChange {
		return lint.ObservedChange{Version: 2, Index: index, SQL: []string{`DROP TABLE "users"`}}
	}
	for _, test := range []struct {
		name, second string
		observed     []lint.ObservedChange
		want         []string
	}{
		{name: "a block that dropped nothing", second: "DO $$ BEGIN IF false THEN DROP TABLE users; END IF; END $$;\n",
			want: make([]string, 0)},
		{name: "a block that dropped a table its text does not name", second: "SELECT 1;\nDO $$ BEGIN EXECUTE reverse('sresu ELBAT PORD'); END $$;\n",
			observed: []lint.ObservedChange{users(0)}, want: []string{"0000000002_change.up.sql:2:destructive/drop-table"}},
		{name: "a function", second: "SELECT f();\n",
			observed: []lint.ObservedChange{users(0)}, want: []string{"0000000002_change.up.sql:1:destructive/drop-table"}},
		{name: "a procedure behind a block", second: "DO $$ BEGIN NULL; END $$;\nSELECT 1;\nCALL p();\n",
			observed: []lint.ObservedChange{users(1)}, want: []string{"0000000002_change.up.sql:3:destructive/drop-table"}},
		{name: "a block under a directive", second: "-- ptah:nolint destructive/drop-table\nDO $$ BEGIN DROP TABLE users; END $$;\n",
			observed: []lint.ObservedChange{users(0)}, want: make([]string, 0)},
		{name: "a table the file made", second: "CREATE TABLE t (a int);\nDO $$ BEGIN DROP TABLE t; END $$;\n",
			observed: []lint.ObservedChange{{Version: 2, SQL: []string{`DROP TABLE "t"`}}}, want: make([]string, 0)},
		{name: "a change of another version", second: "DO $$ BEGIN NULL; END $$;\n",
			observed: []lint.ObservedChange{{Version: 1, SQL: []string{`DROP TABLE "users"`}}}, want: make([]string, 0)},
		{name: "a statement whose words show what it does", second: "DROP TABLE users;\n",
			want: []string{"0000000002_change.up.sql:1:destructive/drop-table"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sites := slices.DeleteFunc(findingSites(lintObserved(c, test.second, test.observed...).Findings()), func(site string) bool {
				return !strings.HasSuffix(site, ":destructive/drop-table")
			})
			c.Assert(sites, qt.DeepEquals, test.want)
		})
	}
}

// TestAnalyzeFS_ObservedChangeReachesTheOwnersRules gives a rule that the
// engine's owner checks the change a block made, and no statement that the
// block only holds.
func TestAnalyzeFS_ObservedChangeReachesTheOwnersRules(t *testing.T) {
	const block = "DO $$ BEGIN IF true THEN ALTER TABLE users ALTER COLUMN email SET NOT NULL; END IF; END $$;\n"
	for _, test := range []struct {
		name     string
		observed []lint.ObservedChange
		want     []string
	}{
		{name: "changed", want: []string{"locking/set-not-null"},
			observed: []lint.ObservedChange{{Version: 2, SQL: []string{`ALTER TABLE "users" ALTER COLUMN "email" SET NOT NULL`}}}},
		{name: "unchanged", want: make([]string, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(rulesOf(lintObserved(c, block, test.observed...).Findings()), qt.DeepEquals, test.want)
		})
	}
}

// TestAnalyzeFS_ObservedChangeAsksForTheStartingState asks for the state a file
// starts from before the changes of its statements are known.
func TestAnalyzeFS_ObservedChangeAsksForTheStartingState(t *testing.T) {
	c := qt.New(t)

	c.Check(lintObserved(c, "CALL p();\n").BaselineVersions(), qt.DeepEquals, []int64{2})
	c.Check(lintObserved(c, "INSERT INTO users (id) VALUES (1);\n").BaselineVersions(), qt.HasLen, 0)
}

// TestAnalyzeFS_RefusesAnObservedChangeOfSeveralStatements refuses an entry that
// is not one statement, whose second one no finding would show.
func TestAnalyzeFS_RefusesAnObservedChangeOfSeveralStatements(t *testing.T) {
	c := qt.New(t)

	_, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"0000000001_change.up.sql": "SELECT 1;\nCALL p();\n",
	}), lint.Options{Dialect: "postgres", Observed: []lint.ObservedChange{{Version: 1, SQL: []string{"DROP TABLE a; DROP TABLE b"}}}})

	c.Assert(err, qt.ErrorMatches, `.*0000000001_change\.up\.sql: line 2: an observed change holds 2 statements instead of one: DROP TABLE a; DROP TABLE b`)
}
