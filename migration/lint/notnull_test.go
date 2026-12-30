package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// notNullFS is the fixture: a table whose column may or may not be nullable
// today, which only the dev database knows, then the migration under test.
func notNullFS(migration string) map[string]string {
	return map[string]string{
		"1_base.sql":   "CREATE TABLE orders (id int NOT NULL, total int);",
		"2_change.sql": migration,
	}
}

func notNullColumn(name, columnType string, notNull bool) lintext.BaselineColumn {
	return lintext.BaselineColumn{Version: 2, Table: "orders", Name: name, ColumnType: columnType, NotNull: notNull}
}

func analyzeNotNull(c *qt.C, dialect, migration string, baseline ...lintext.BaselineColumn) lint.Analysis {
	c.Helper()
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(notNullFS(migration)), lint.Options{
		Dialect:   dialect,
		DirFormat: migrationfile.DirFormatAtlas,
		Selection: lint.VersionSelection{Versions: []int64{2}, Restricted: true},
		Baseline:  baseline,
	})
	c.Assert(err, qt.IsNil)
	return analysis
}

// TestNullableMadeNotNullRule_ReportsTheColumnsThatWereNullable pins data-dependent/set-not-null
// to the engines whose spelling restates the column, with the consequence
// each was measured to have.
func TestNullableMadeNotNullRule_ReportsTheColumnsThatWereNullable(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		migration string
		want      []string
	}{
		{
			name:      "MySQL MODIFY",
			dialect:   "mysql",
			migration: "ALTER TABLE orders MODIFY total INT NOT NULL;",
			want: []string{
				"MODIFY COLUMN orders.total makes a nullable column NOT NULL: a row holding NULL fails the rebuild under the strict SQL mode MySQL defaults to (Invalid use of NULL value)",
				"silently rewritten to the type's implicit default (0, '', or the zero date) when strict mode is off",
				"UPDATE orders SET total = ... WHERE total IS NULL",
			},
		},
		{
			name:      "MySQL MODIFY with a DEFAULT, which helps no existing row",
			dialect:   "mysql",
			migration: "ALTER TABLE orders MODIFY COLUMN total INT NOT NULL DEFAULT 0;",
			want:      []string{"a DEFAULT in the same clause applies to new rows only"},
		},
		{
			name:      "MySQL CHANGE",
			dialect:   "mysql",
			migration: "ALTER TABLE orders CHANGE total amount INT NOT NULL;",
			want:      []string{"CHANGE COLUMN orders.total makes a nullable column NOT NULL"},
		},
		{
			name:      "MariaDB names its own error",
			dialect:   "mariadb",
			migration: "ALTER TABLE orders MODIFY total INT NOT NULL;",
			want:      []string{"strict SQL mode MariaDB defaults to (Data truncated for column)"},
		},
		{
			name:      "SQL Server ALTER COLUMN in Ptah's own spelling",
			dialect:   "sqlserver",
			migration: "ALTER TABLE [orders] ALTER COLUMN [total] int NOT NULL;",
			want:      []string{"ALTER COLUMN [orders].[total] makes a nullable column NOT NULL"},
		},
		{
			name:      "SQL Server ALTER COLUMN",
			dialect:   "sqlserver",
			migration: "ALTER TABLE orders ALTER COLUMN total int NOT NULL;",
			want: []string{
				"ALTER COLUMN orders.total makes a nullable column NOT NULL: SQL Server scans the table once to check every row",
				"Msg 515, Cannot insert the value NULL into column",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeNotNull(c, test.dialect, test.migration, notNullColumn("total", "int", false))
			c.Assert(rulesOf(analysis.Findings()), qt.Contains, "data-dependent/set-not-null")
			message := messageOf(analysis.Findings(), "data-dependent/set-not-null")
			for _, want := range test.want {
				c.Assert(message, qt.Contains, want)
			}
		})
	}
}

func TestNullableMadeNotNullRule_StaysQuietWhereNoRowCanChange(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		migration string
		column    lintext.BaselineColumn
	}{
		{
			name:      "the column is NOT NULL already",
			dialect:   "mysql",
			migration: "ALTER TABLE orders MODIFY total INT NOT NULL;",
			column:    notNullColumn("total", "int", true),
		},
		{
			name:      "the clause does not say NOT NULL",
			dialect:   "mysql",
			migration: "ALTER TABLE orders MODIFY total BIGINT;",
			column:    notNullColumn("total", "int", false),
		},
		{
			name:      "the clause says NULL",
			dialect:   "mysql",
			migration: "ALTER TABLE orders MODIFY total INT NULL;",
			column:    notNullColumn("total", "int", false),
		},
		{
			name:      "a column the baseline does not know",
			dialect:   "mysql",
			migration: "ALTER TABLE orders MODIFY other INT NOT NULL;",
			column:    notNullColumn("total", "int", false),
		},
		{
			name:      "SQL Server, the column is NOT NULL already",
			dialect:   "sqlserver",
			migration: "ALTER TABLE orders ALTER COLUMN total int NOT NULL;",
			column:    notNullColumn("total", "int", true),
		},
		{
			name:      "the PostgreSQL spelling belongs to locking/set-not-null",
			dialect:   "postgres",
			migration: "ALTER TABLE orders ALTER COLUMN total SET NOT NULL;",
			column:    notNullColumn("total", "integer", false),
		},
		{
			name:      "the PostgreSQL TYPE word under a SQL Server run restates no column",
			dialect:   "sqlserver",
			migration: "ALTER TABLE orders ALTER COLUMN total TYPE int NOT NULL;",
			column:    notNullColumn("total", "int", false),
		},
		{
			// SQL Server has no SET NOT NULL; the statement fails to parse
			// there, which is not what this rule is about.
			name:      "the PostgreSQL spelling under a SQL Server run restates no column",
			dialect:   "sqlserver",
			migration: "ALTER TABLE orders ALTER COLUMN total SET NOT NULL;",
			column:    notNullColumn("total", "int", false),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeNotNull(c, test.dialect, test.migration, test.column)
			c.Assert(rulesOf(analysis.Findings()), qt.Not(qt.Contains), "data-dependent/set-not-null")
		})
	}
}

// TestNullableMadeNotNullRule_NamesItsInputWhenTheRunSuppliesNone: the text
// cannot tell a column made NOT NULL from one that was, so without the
// schema state the rule says nothing and the run names it as unmet.
func TestNullableMadeNotNullRule_NamesItsInputWhenTheRunSuppliesNone(t *testing.T) {
	c := qt.New(t)

	analysis := analyzeNotNull(c, "mysql", "ALTER TABLE orders MODIFY total INT NOT NULL;")

	c.Assert(rulesOf(analysis.Findings()), qt.Not(qt.Contains), "data-dependent/set-not-null")
	var unmet []string
	for _, input := range analysis.UnmetInputs() {
		unmet = append(unmet, input.Rule)
	}
	c.Assert(unmet, qt.Contains, "data-dependent/set-not-null")
	c.Assert(analysis.BaselineVersions(), qt.DeepEquals, []int64{2})
}

// TestNullableMadeNotNullRule_IsDisabledByItsName: the name data-dependent/set-not-null
// reaches every engine's rule that reports the hazard, this one included.
func TestNullableMadeNotNullRule_IsDisabledByItsName(t *testing.T) {
	c := qt.New(t)

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(notNullFS("ALTER TABLE orders MODIFY total INT NOT NULL;")), lint.Options{
		Dialect:   "mysql",
		DirFormat: migrationfile.DirFormatAtlas,
		Selection: lint.VersionSelection{Versions: []int64{2}, Restricted: true},
		Baseline:  []lintext.BaselineColumn{notNullColumn("total", "int", false)},
		Disabled:  []string{"data-dependent/set-not-null"},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(rulesOf(analysis.Findings()), qt.Not(qt.Contains), "data-dependent/set-not-null")
}

func TestMigrationChecksRefineFindings(t *testing.T) {
	const drop = "DROP TABLE orders;"
	const empty = "SELECT NOT EXISTS (SELECT 1 FROM orders) AS is_empty;"
	const txtar = "-- atlas:txtar\n\n-- checks.sql --\n-- atlas:assert DS102\n"
	const up = "\n-- migration.sql --\n"
	for _, tc := range []struct {
		name, dialect, sql, rule string
		guarded                  bool
	}{
		{"txtar", "postgres", txtar + empty + up + drop, "destructive/drop-table", true},
		{"txtar sqlite", "sqlite", txtar + empty + up + drop, "destructive/drop-table", true},
		{"code alone", "postgres", txtar + "SELECT true;" + up + drop, "destructive/drop-table", false},
		{"another table", "postgres", txtar + "SELECT NOT EXISTS (SELECT 1 FROM users);" + up + drop, "destructive/drop-table", false},
		{"weaker predicate", "postgres", txtar + "SELECT NOT EXISTS (SELECT 1 FROM orders) OR true;" + up + drop, "destructive/drop-table", false},
		{"oneof", "postgres", "-- atlas:txtar\n\n-- checks.sql --\n-- atlas:assert oneof\n" + empty + "\nSELECT true;" + up + drop, "destructive/drop-table", false},
		{"native", "postgres", `-- +ptah check name="clear" assert="SELECT count(*) = 0 FROM orders" on_fail=abort` + "\n" + drop, "destructive/drop-table", true},
		{"postcondition", "postgres", `-- +ptah check phase=after assert="SELECT count(*) = 0 FROM orders"` + "\n" + drop, "destructive/drop-table", false},
		{"intervening write", "postgres", txtar + empty + up + "INSERT INTO orders VALUES(1,2); " + drop, "destructive/drop-table", false},
		{"null data", "postgres", txtar + "SELECT NOT EXISTS (SELECT 1 FROM orders WHERE total IS NOT NULL);" + up + "ALTER TABLE orders DROP COLUMN total;", "destructive/drop-column", true},
		{"different column", "postgres", txtar + "SELECT NOT EXISTS (SELECT 1 FROM orders WHERE id IS NOT NULL);" + up + "ALTER TABLE orders DROP COLUMN total;", "destructive/drop-column", false},
		{"set not null", "postgres", txtar + "SELECT NOT EXISTS (SELECT 1 FROM orders WHERE total IS NULL);" + up + "ALTER TABLE orders ALTER COLUMN total SET NOT NULL;", "locking/set-not-null", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeNotNull(c, tc.dialect, tc.sql)
			byRule := make(map[string][]bool)
			for _, f := range analysis.Findings() {
				byRule[f.Rule] = append(byRule[f.Rule], f.Severity == lint.SeverityInfo)
			}
			c.Assert(byRule[tc.rule], qt.DeepEquals, []bool{tc.guarded}, qt.Commentf("%#v", analysis.Findings()))
		})
	}
}
