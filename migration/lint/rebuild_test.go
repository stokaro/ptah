package lint_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp/cmpopts"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
)

// A table rebuild as Ptah's SQLite planner writes it: it drops the old table
// and renames the copy over it.
const (
	sqliteItems = "CREATE TABLE items (id INTEGER PRIMARY KEY, n INTEGER, label TEXT);\n"

	sqliteRebuild = "PRAGMA foreign_keys = off;\n" +
		"-- SQLite table rebuild for changes ALTER TABLE cannot express on items\n" +
		"CREATE TABLE \"new_items\" (\n  \"id\" INTEGER PRIMARY KEY,\n  \"n\" TEXT NOT NULL,\n  \"label\" TEXT\n);\n" +
		"INSERT INTO \"new_items\" (\"id\", \"n\", \"label\") SELECT \"id\", \"n\", \"label\" FROM \"items\";\n" +
		"DROP TABLE \"items\";\n" +
		"ALTER TABLE \"new_items\" RENAME TO \"items\";\n" +
		"PRAGMA foreign_keys = on;\n"

	// sqliteRebuildAddingFlag is the rebuild that also adds flag, which the
	// copy fills with a constant: items has no flag column to lose.
	sqliteRebuildAddingFlag = "CREATE TABLE \"new_items\" (\"id\" INTEGER PRIMARY KEY, \"n\" TEXT NOT NULL, \"label\" TEXT, \"flag\" INTEGER);\n" +
		"INSERT INTO \"new_items\" (\"id\", \"n\", \"label\", \"flag\") SELECT \"id\", \"n\", \"label\", 0 FROM \"items\";\n" +
		"DROP TABLE \"items\";\n" +
		"ALTER TABLE \"new_items\" RENAME TO \"items\";\n"
)

// sqliteCopy is the copy step of sqliteRebuild with its SELECT list
// replaced.
func sqliteCopy(selectList string) string {
	return strings.Replace(sqliteRebuild, `SELECT "id", "n", "label" FROM`, "SELECT "+selectList+" FROM", 1)
}

// rebuildCase is a directory whose second version is the statement sequence
// under test.
type rebuildCase struct {
	name    string
	dialect string
	first   string
	second  string
	// baseline is the columns of items the dev database reports before the
	// second version, empty for a run without one.
	baseline []string
}

// destructiveSites lints c's directory and keeps the findings of the rules a
// rebuild meets: the dropped table, the rename and the retired name.
func destructiveSites(c *qt.C, test rebuildCase) []string {
	c.Helper()
	opts := lint.Options{Dialect: test.dialect}
	for _, name := range test.baseline {
		opts.Baseline = append(opts.Baseline, lintext.BaselineColumn{Version: 2, Table: "items", Name: name})
	}
	findings, err := lint.LintFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"0000000001_items.up.sql":  test.first,
		"0000000002_change.up.sql": test.second,
	}), opts)
	c.Assert(err, qt.IsNil)
	return slices.DeleteFunc(findingSites(findings), func(site string) bool {
		return !strings.HasSuffix(site, ":destructive/drop-table") && !strings.HasSuffix(site, ":rollout/rename") && !strings.HasSuffix(site, ":rollout/drop-table")
	})
}

// The rebuild keeps every row under the old name, so neither its drop nor its
// renames are reported: not when the old table's columns are unknown, and not
// when they are known and the copy carries each of them.
func TestTableRebuild_IsNotADrop(t *testing.T) {
	tests := []rebuildCase{
		{name: "SQLite, without a dev database", dialect: "sqlite", first: sqliteItems, second: sqliteRebuild},
		{
			name: "SQLite, with the dev database's columns", dialect: "sqlite", first: sqliteItems, second: sqliteRebuild,
			baseline: []string{"id", "n", "label"},
		},
		{
			name: "a copy qualified by an alias", dialect: "sqlite", first: sqliteItems,
			second:   strings.Replace(sqliteCopy(`i."id", i."n", i."label"`), `FROM "items";`, `FROM "items" AS i;`, 1),
			baseline: []string{"id", "n", "label"},
		},
		{
			name: "a copy that fills a column the dev database shows is new", dialect: "sqlite", first: sqliteItems,
			second: sqliteRebuildAddingFlag, baseline: []string{"id", "n", "label"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(destructiveSites(c, test), qt.HasLen, 0)
		})
	}
}

// Each row is a drop the rebuild shape does not cover, and the rules report
// it as they report any drop.
func TestTableRebuild_ReportsWhatIsNotARebuild(t *testing.T) {
	tests := []struct {
		rebuildCase
		want []string
	}{
		{
			rebuildCase: rebuildCase{name: "a plain drop", dialect: "sqlite", first: sqliteItems,
				second: "DROP TABLE items;\n"},
			want: []string{"0000000002_change.up.sql:1:destructive/drop-table", "0000000002_change.up.sql:1:rollout/drop-table"},
		},
		{
			rebuildCase: rebuildCase{name: "a copy that leaves out a column the dev database shows", dialect: "sqlite",
				first: sqliteItems, second: strings.Replace(sqliteRebuild,
					`("id", "n", "label") SELECT "id", "n", "label"`, `("id", "n") SELECT "id", "n"`, 1),
				baseline: []string{"id", "n", "label"}},
			want: []string{"0000000002_change.up.sql:9:destructive/drop-table", "0000000002_change.up.sql:9:rollout/drop-table"},
		},
		{
			rebuildCase: rebuildCase{name: "a copy that writes NULL into a column the dev database shows",
				dialect: "sqlite", first: sqliteItems, second: sqliteCopy(`"id", "n", NULL`),
				baseline: []string{"id", "n", "label"}},
			want: []string{"0000000002_change.up.sql:9:destructive/drop-table", "0000000002_change.up.sql:9:rollout/drop-table"},
		},
		{
			rebuildCase: rebuildCase{name: "a copy that writes NULL into a column, without a dev database",
				dialect: "sqlite", first: sqliteItems, second: sqliteCopy(`"id", "n", NULL`)},
			want: []string{"0000000002_change.up.sql:9:destructive/drop-table", "0000000002_change.up.sql:9:rollout/drop-table"},
		},
		{
			rebuildCase: rebuildCase{name: "a copy that swaps two columns", dialect: "sqlite", first: sqliteItems,
				second: sqliteCopy(`"id", "label", "n"`), baseline: []string{"id", "n", "label"}},
			want: []string{"0000000002_change.up.sql:9:destructive/drop-table", "0000000002_change.up.sql:9:rollout/drop-table"},
		},
		{
			rebuildCase: rebuildCase{name: "a copy that writes a constant into a column", dialect: "sqlite", first: sqliteItems,
				second: sqliteCopy(`"id", "n", 'x'`), baseline: []string{"id", "n", "label"}},
			want: []string{"0000000002_change.up.sql:9:destructive/drop-table", "0000000002_change.up.sql:9:rollout/drop-table"},
		},
		{
			rebuildCase: rebuildCase{name: "a copy that fills a column with a constant, without a dev database to show it is new",
				dialect: "sqlite", first: sqliteItems, second: sqliteRebuildAddingFlag},
			want: []string{"0000000002_change.up.sql:3:destructive/drop-table", "0000000002_change.up.sql:3:rollout/drop-table"},
		},
		{
			rebuildCase: rebuildCase{name: "a copy that keeps some rows", dialect: "sqlite", first: sqliteItems,
				second: strings.Replace(sqliteRebuild, `FROM "items";`, `FROM "items" WHERE "id" > 10;`, 1)},
			want: []string{"0000000002_change.up.sql:9:destructive/drop-table", "0000000002_change.up.sql:9:rollout/drop-table"},
		},
		{
			rebuildCase: rebuildCase{name: "a copy that folds equal rows", dialect: "sqlite", first: sqliteItems,
				second: strings.Replace(sqliteRebuild, `SELECT "id"`, `SELECT DISTINCT "id"`, 1)},
			want: []string{"0000000002_change.up.sql:9:destructive/drop-table", "0000000002_change.up.sql:9:rollout/drop-table"},
		},
		{
			rebuildCase: rebuildCase{name: "a write to the old table between the copy and the drop", dialect: "sqlite",
				first: sqliteItems, second: strings.Replace(sqliteRebuild, "DROP TABLE \"items\";\n",
					"INSERT INTO items (id, n) VALUES (99, 1);\nDROP TABLE \"items\";\n", 1)},
			want: []string{"0000000002_change.up.sql:10:destructive/drop-table", "0000000002_change.up.sql:10:rollout/drop-table"},
		},
		{
			rebuildCase: rebuildCase{name: "a copy of another table", dialect: "sqlite",
				first:  sqliteItems + "CREATE TABLE archive (id INTEGER PRIMARY KEY, n INTEGER, label TEXT);\n",
				second: strings.Replace(sqliteRebuild, `FROM "items";`, `FROM "archive";`, 1)},
			want: []string{"0000000002_change.up.sql:9:destructive/drop-table", "0000000002_change.up.sql:9:rollout/drop-table"},
		},
		{
			rebuildCase: rebuildCase{name: "a copy into another table than the one just created", dialect: "sqlite",
				first:  sqliteItems + "CREATE TABLE archive (id INTEGER PRIMARY KEY, n TEXT, label TEXT);\n",
				second: strings.Replace(sqliteRebuild, `INSERT INTO "new_items"`, `INSERT INTO "archive"`, 1)},
			want: []string{"0000000002_change.up.sql:9:destructive/drop-table", "0000000002_change.up.sql:9:rollout/drop-table"},
		},
		{
			rebuildCase: rebuildCase{name: "a copy into a table the file did not just create", dialect: "sqlite",
				first: sqliteItems + "CREATE TABLE \"new_items\" (id INTEGER PRIMARY KEY, n TEXT, label TEXT);\n",
				second: "INSERT INTO \"new_items\" (\"id\", \"n\", \"label\") SELECT \"id\", \"n\", \"label\" FROM \"items\";\n" +
					"DROP TABLE \"items\";\nALTER TABLE \"new_items\" RENAME TO \"items\";\n"},
			want: []string{
				"0000000002_change.up.sql:2:destructive/drop-table", "0000000002_change.up.sql:2:rollout/drop-table", "0000000002_change.up.sql:3:rollout/rename",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(destructiveSites(c, test.rebuildCase), qt.DeepEquals, test.want)
		})
	}
}

// Without a dev database the copy is not checked against the old table's
// columns, and the run says so.
func TestTableRebuild_AsksForTheStartingStateItCannotRead(t *testing.T) {
	tests := []struct {
		rebuildCase
		want []string
	}{
		{
			// The copy declares n NOT NULL, and only the old table's columns
			// show whether n accepted NULL, so rewrite/set-not-null asks too.
			rebuildCase: rebuildCase{name: "SQLite without a dev database", dialect: "sqlite", first: sqliteItems, second: sqliteRebuild},
			want:        []string{"destructive/drop-table", "rewrite/set-not-null"},
		},
		{
			rebuildCase: rebuildCase{name: "SQLite with the dev database's columns", dialect: "sqlite", first: sqliteItems,
				second: sqliteRebuild, baseline: []string{"id", "n", "label"}},
		},
		{
			// Only the old table's columns show that flag is new, so the drop
			// the text reports still asks for them.
			rebuildCase: rebuildCase{name: "a copy that fills a column with a constant, without a dev database",
				dialect: "sqlite", first: sqliteItems, second: sqliteRebuildAddingFlag},
			want: []string{"destructive/drop-table", "rewrite/set-not-null"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			opts := lint.Options{Dialect: test.dialect}
			for _, name := range test.baseline {
				opts.Baseline = append(opts.Baseline, lintext.BaselineColumn{Version: 2, Table: "items", Name: name})
			}
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
				"0000000001_items.up.sql":  test.first,
				"0000000002_change.up.sql": test.second,
			}), opts)
			c.Assert(err, qt.IsNil)

			var rules []string
			for _, unmet := range analysis.UnmetInputs() {
				rules = append(rules, unmet.Rule)
			}
			c.Assert(rules, qt.DeepEquals, test.want)
		})
	}
}

// The compatibility surface reports the rebuild's drop as it reports any
// drop: the analyzer it is compatible with was not measured on this shape.
func TestTableRebuild_IsADropOnTheCompatibilitySurface(t *testing.T) {
	c := qt.New(t)
	findings, err := lint.LintFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"0000000001_items.up.sql":  sqliteItems,
		"0000000002_change.up.sql": sqliteRebuild,
	}), lint.Options{Dialect: "sqlite", Compatibility: lint.CompatibilityProfileAtlas})

	c.Assert(err, qt.IsNil)
	c.Assert(findingSites(findings), qt.Contains, "0000000002_change.up.sql:9:destructive/drop-table")
}

func TestTableRebuild_AtlasSQLiteReportsOnlyLostColumns(t *testing.T) {
	tests := []struct {
		name   string
		second string
		want   []string
	}{
		{name: "full copy", second: sqliteRebuild},
		{name: "lost label", second: strings.Replace(sqliteRebuild,
			`("id", "n", "label") SELECT "id", "n", "label"`,
			`("id", "n") SELECT "id", "n"`, 1),
			want: []string{"0000000002_change.up.sql:3:destructive/drop-column"}},
		{name: "NULL written into label", second: sqliteCopy(`"id", "n", NULL`),
			want: []string{"0000000002_change.up.sql:3:destructive/drop-column"}},
		{name: "n and label swapped", second: sqliteCopy(`"id", "label", "n"`),
			want: []string{"0000000002_change.up.sql:3:destructive/drop-column", "0000000002_change.up.sql:3:destructive/drop-column"}},
		{name: "a new column filled with a constant", second: sqliteRebuildAddingFlag},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
				"0000000001_items.up.sql":  sqliteItems,
				"0000000002_change.up.sql": test.second,
			}), lint.Options{
				Dialect: "sqlite", Compatibility: lint.CompatibilityProfileAtlas,
				Baseline: []lintext.BaselineColumn{
					{Version: 2, Table: "items", Name: "id"},
					{Version: 2, Table: "items", Name: "n"},
					{Version: 2, Table: "items", Name: "label"},
				},
			})
			c.Assert(err, qt.IsNil)
			got := slices.DeleteFunc(findingSites(analysis.Findings()), func(site string) bool {
				return !strings.HasPrefix(site, "0000000002_change.up.sql:") ||
					(!strings.HasSuffix(site, ":destructive/drop-table") && !strings.HasSuffix(site, ":destructive/drop-column") &&
						!strings.HasSuffix(site, ":rollout/rename") && !strings.HasSuffix(site, ":rollout/drop-table"))
			})
			// DeleteFunc leaves an empty slice where nothing is kept, and a row
			// that wants no finding says so with nil.
			c.Assert(got, qt.CmpEquals(cmpopts.EquateEmpty()), test.want)
		})
	}
}

// The community binary folds a copy into one table change only when the copy
// is named new_ and the table's name. Measured on v1.4.0, a full copy named
// tmp_items reports `Dropping table "items"` (DS102) at the DROP TABLE and
// exits 1, and a copy under that name that leaves label out reports the same
// table drop and no column drop. The new_ rows are the control: the same
// steps under the folded name report nothing, or the lost column alone.
func TestTableRebuild_AtlasSQLiteFoldsOnlyANewPrefixCopy(t *testing.T) {
	tmpRebuild := strings.ReplaceAll(sqliteRebuild, `"new_items"`, `"tmp_items"`)
	tests := []struct {
		name   string
		second string
		want   []string
	}{
		{name: "full copy named new_items", second: sqliteRebuild},
		{
			name: "copy named new_items that leaves label out",
			second: strings.Replace(sqliteRebuild,
				`("id", "n", "label") SELECT "id", "n", "label"`, `("id", "n") SELECT "id", "n"`, 1),
			want: []string{"0000000002_change.up.sql:3:destructive/drop-column"},
		},
		{
			name: "full copy named tmp_items", second: tmpRebuild,
			want: []string{"0000000002_change.up.sql:9:destructive/drop-table"},
		},
		{
			name: "copy named tmp_items that leaves label out",
			second: strings.Replace(tmpRebuild,
				`("id", "n", "label") SELECT "id", "n", "label"`, `("id", "n") SELECT "id", "n"`, 1),
			want: []string{"0000000002_change.up.sql:9:destructive/drop-table"},
		},
		{
			name:   "full copy named items_new",
			second: strings.ReplaceAll(sqliteRebuild, `"new_items"`, `"items_new"`),
			want:   []string{"0000000002_change.up.sql:9:destructive/drop-table"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
				"0000000001_items.up.sql":  sqliteItems,
				"0000000002_change.up.sql": test.second,
			}), lint.Options{
				Dialect: "sqlite", Compatibility: lint.CompatibilityProfileAtlas,
				Baseline: []lintext.BaselineColumn{
					{Version: 2, Table: "items", Name: "id"},
					{Version: 2, Table: "items", Name: "n"},
					{Version: 2, Table: "items", Name: "label"},
				},
			})
			c.Assert(err, qt.IsNil)
			got := slices.DeleteFunc(findingSites(analysis.Findings()), func(site string) bool {
				return !strings.HasPrefix(site, "0000000002_change.up.sql:") ||
					(!strings.HasSuffix(site, ":destructive/drop-table") && !strings.HasSuffix(site, ":destructive/drop-column") &&
						!strings.HasSuffix(site, ":rollout/rename"))
			})
			c.Assert(got, qt.CmpEquals(cmpopts.EquateEmpty()), test.want)
		})
	}
}

// Native lint keeps its own rebuild recognition: a full copy under any name
// keeps every row under the old name, and its drop is no drop there.
func TestTableRebuild_NativeFoldsACopyUnderAnyName(t *testing.T) {
	c := qt.New(t)
	sites := destructiveSites(c, rebuildCase{
		dialect: "sqlite", first: sqliteItems,
		second:   strings.ReplaceAll(sqliteRebuild, `"new_items"`, `"tmp_items"`),
		baseline: []string{"id", "n", "label"},
	})
	c.Assert(sites, qt.HasLen, 0)
}

// A table rebuild whose copy declares a column NOT NULL without a DEFAULT
// fails on the first row the copy writes NULL into it, when the old column
// accepts NULL. Native lint reads that from every rebuild it recognizes; the
// Atlas profile reads it from the replacements the community binary folds,
// which v1.4.0 reports as LT101 for a new_ copy and not for a copy under
// another name.
func TestTableRebuild_ReportsAColumnMadeNotNull(t *testing.T) {
	tmpRebuild := strings.ReplaceAll(sqliteRebuild, `"new_items"`, `"tmp_items"`)
	tests := []struct {
		name          string
		compatibility lint.CompatibilityProfile
		second        string
		notNull       []string
		want          []string
	}{
		{
			name: "native, a new_ copy", second: sqliteRebuild,
			want: []string{"0000000002_change.up.sql:3:rewrite/set-not-null"},
		},
		{
			name: "native, a tmp_ copy", second: tmpRebuild,
			want: []string{"0000000002_change.up.sql:3:rewrite/set-not-null"},
		},
		{
			name: "Atlas profile, a new_ copy", compatibility: lint.CompatibilityProfileAtlas, second: sqliteRebuild,
			want: []string{"0000000002_change.up.sql:3:rewrite/set-not-null"},
		},
		{name: "Atlas profile, a tmp_ copy", compatibility: lint.CompatibilityProfileAtlas, second: tmpRebuild},
		{name: "native, n NOT NULL before the rebuild", second: sqliteRebuild, notNull: []string{"n"}},
		{
			name: "Atlas profile, n NOT NULL before the rebuild", compatibility: lint.CompatibilityProfileAtlas,
			second: sqliteRebuild, notNull: []string{"n"},
		},
		{name: "native, a DEFAULT on n", second: strings.Replace(sqliteRebuild, `"n" TEXT NOT NULL,`, `"n" TEXT NOT NULL DEFAULT '',`, 1)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			opts := lint.Options{Dialect: "sqlite", Compatibility: test.compatibility}
			for _, name := range []string{"id", "n", "label"} {
				opts.Baseline = append(opts.Baseline, lintext.BaselineColumn{
					Version: 2, Table: "items", Name: name, NotNull: slices.Contains(test.notNull, name),
				})
			}
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
				"0000000001_items.up.sql":  sqliteItems,
				"0000000002_change.up.sql": test.second,
			}), opts)
			c.Assert(err, qt.IsNil)
			got := slices.DeleteFunc(findingSites(analysis.Findings()), func(site string) bool {
				return !strings.HasSuffix(site, ":rewrite/set-not-null")
			})
			c.Assert(got, qt.CmpEquals(cmpopts.EquateEmpty()), test.want)
		})
	}
}

func TestTableRebuild_RejectsTemporaryCopiesAndNamesakes(t *testing.T) {
	const copySQL = "INSERT INTO users_new (id, email) SELECT id, email FROM %s;\n"
	const swap = "DROP TABLE users;\nALTER TABLE users_new RENAME TO users;\n"
	tests := []struct {
		name, dialect, declaration, copied string
	}{
		{"SQLite temporary copy", "sqlite", "CREATE TEMPORARY TABLE users_new", "users"},
		{"PostgreSQL global temporary copy", "postgres", "CREATE GLOBAL TEMP TABLE users_new", "users"},
		{"MySQL temporary copy", "mysql", "CREATE TEMPORARY TABLE users_new", "users"},
		{"PostgreSQL table in another schema", "postgres", "CREATE TABLE users_new", "staging.users"},
		{"PostgreSQL quoted namesake", "postgres", "CREATE TABLE users_new", `"Users"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql := test.declaration + "(id INTEGER, email TEXT);\n" + fmt.Sprintf(copySQL, test.copied) + swap
			got := destructiveSites(c, rebuildCase{
				dialect: test.dialect,
				first:   "CREATE TABLE users (id INTEGER, email TEXT);",
				second:  sql,
			})
			c.Assert(got, qt.Contains, "0000000002_change.up.sql:3:destructive/drop-table")
		})
	}
}
