package lint_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlserverexec"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// constraintDropRules keeps the constraint-drop rule codes of codes: the
// untyped DROP CONSTRAINT rule and the typed CD family.
func constraintDropRules(codes []string) []string {
	var kept []string
	for _, code := range codes {
		if strings.HasPrefix(code, "integrity/drop-") && code != "integrity/drop-not-null" {
			kept = append(kept, code)
		}
	}
	return kept
}

// analyzeAddedBack lints change as version 2 of a two-version directory of
// dialect, against a starting state that holds state, and returns the
// constraint-drop rule codes it reports.
func analyzeAddedBack(c *qt.C, dialect, change string, state ...lintext.BaselineConstraint) []string {
	c.Helper()
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"1_base.sql":   "SELECT 1;",
		"2_change.sql": change,
	}), lint.Options{
		Dialect:             dialect,
		DirFormat:           migrationfile.DirFormatAtlas,
		Selection:           lint.VersionSelection{Versions: []int64{2}, Restricted: true},
		BaselineConstraints: state,
		BaselineRead:        []lintext.BaselineRead{{Version: 2}},
	})
	c.Assert(err, qt.IsNil)
	return constraintDropRules(rulesOf(analysis.Findings()))
}

// The constraints the starting states of the rows below hold. Each check
// carries the condition as the server returns it, and each key its columns.
var (
	heldCheckAB = lintext.BaselineConstraint{
		Version: 2, Schema: "dbo", Table: "t", Name: "ck_ab", Kind: lintext.BaselineCheck, Check: "([a]<[b])",
	}
	// heldUncheckedN is a CHECK the server holds without having checked
	// every row: added WITH NOCHECK, or disabled.
	heldUncheckedN = lintext.BaselineConstraint{
		Version: 2, Schema: "dbo", Table: "t", Name: "ck_n", Kind: lintext.BaselineCheck, Check: "([n]>(0))", NotValid: true,
	}
	heldUncheckedAB = lintext.BaselineConstraint{
		Version: 2, Schema: "dbo", Table: "t", Name: "ck_ab", Kind: lintext.BaselineCheck, Check: "([a]<[b])", NotValid: true,
	}
	heldTrustedN = lintext.BaselineConstraint{
		Version: 2, Schema: "dbo", Table: "t", Name: "ck_n", Kind: lintext.BaselineCheck, Check: "([n]>(0))",
	}
	heldForeignKey = lintext.BaselineConstraint{
		Version: 2, Schema: "dbo", Table: "orders", Name: "fk_orders_customer", Kind: lintext.BaselineForeignKey,
		Columns: []string{"customer_id"}, ForeignSchema: "dbo", ForeignTable: "customers", ForeignColumns: []string{"id"},
	}
	heldUnique = lintext.BaselineConstraint{
		Version: 2, Schema: "dbo", Table: "t", Name: "uq_code", Kind: lintext.BaselineUnique, Columns: []string{"code"},
	}
	heldMySQLKey = lintext.BaselineConstraint{
		Version: 2, Table: "c", Name: "PRIMARY", Kind: lintext.BaselinePrimaryKey, Columns: []string{"id", "k"},
	}
	heldMySQLCheck = lintext.BaselineConstraint{
		Version: 2, Table: "c", Name: "ck_c", Kind: lintext.BaselineCheck, Check: "(`u_id` > 0)",
	}
	heldPostgresChecks = []lintext.BaselineConstraint{
		{Version: 2, Table: "t", Name: "a", Kind: lintext.BaselineCheck, Check: "(n > 0)"},
		{Version: 2, Table: "t", Name: "b", Kind: lintext.BaselineCheck, Check: "(n < 9)"},
	}
)

// TestAnalyzeFS_ConstraintAddedBack_HappyPath pins the drops an up file adds
// back as the starting state holds them. A planner drops a CHECK or a key
// around a column type change and adds it back under the same name, because
// SQL Server refuses ALTER COLUMN while the constraint reads the column and
// MySQL refuses the change under a foreign key. The add-back is the same kind
// with the same definition: a CHECK the same condition, spaces and
// parentheses around the whole aside, and a key the same columns. Nothing is
// lost, so the drop is not reported (stokaro/ptah#7379). A CHECK the server
// holds unchecked may come back WITH NOCHECK, which checks no row either, and
// WITH CHECK, which checks every row; a key comes back checked whatever the
// statement says (stokaro/ptah#7470). A SQL Server ADD list adds every
// constraint in it (stokaro/ptah#7475).
func TestAnalyzeFS_ConstraintAddedBack_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		state   []lintext.BaselineConstraint
		sql     string
	}{
		{
			name:    "a SQL Server CHECK around a column type change",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldCheckAB},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\n" +
				"ALTER TABLE [dbo].[t] ALTER COLUMN [a] bigint NULL;\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK ([a] < [b]);",
		},
		{
			name:    "a SQL Server CHECK held unchecked, added back unchecked",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldUncheckedN},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_n];\n" +
				"ALTER TABLE [dbo].[t] WITH NOCHECK ADD CONSTRAINT [ck_n] CHECK (([n]>(0)));",
		},
		{
			name:    "a SQL Server CHECK held unchecked, added back unchecked and disabled again",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldUncheckedN},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_n];\n" +
				"ALTER TABLE [dbo].[t] ALTER COLUMN [n] bigint NULL;\n" +
				"ALTER TABLE [dbo].[t] WITH NOCHECK ADD CONSTRAINT [ck_n] CHECK (([n]>(0)));\n" +
				"ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [ck_n];",
		},
		{
			name:    "a SQL Server CHECK held unchecked, added back checked",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldUncheckedN},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_n];\n" +
				"ALTER TABLE [dbo].[t] WITH CHECK ADD CONSTRAINT [ck_n] CHECK (([n]>(0)));",
		},
		{
			name:    "a SQL Server list of two drops, both added back in a list",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldCheckAB, heldTrustedN},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab], CONSTRAINT [ck_n];\n" +
				"ALTER TABLE [dbo].[t] ALTER COLUMN [n] bigint NULL;\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK ([a] < [b]), CONSTRAINT [ck_n] CHECK (([n]>(0)));",
		},
		{
			name:    "a SQL Server unique constraint added back with NOCHECK, which checks a key anyway",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldUnique},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [uq_code];\n" +
				"ALTER TABLE [dbo].[t] WITH NOCHECK ADD CONSTRAINT [uq_code] UNIQUE ([code]);",
		},
		{
			name:    "a SQL Server unique constraint on the same column",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldUnique},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [uq_code];\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [uq_code] UNIQUE NONCLUSTERED ([CODE]);",
		},
		{
			name:    "two drops in one statement, both added back",
			dialect: "postgres",
			state:   heldPostgresChecks,
			sql: "ALTER TABLE t DROP CONSTRAINT a, DROP CONSTRAINT b;\n" +
				"ALTER TABLE t ADD CONSTRAINT b CHECK (n < 9), ADD CONSTRAINT a CHECK (n > 0);",
		},
		{
			name:    "a MySQL CHECK",
			dialect: "mysql",
			state:   []lintext.BaselineConstraint{heldMySQLCheck},
			sql:     "ALTER TABLE c DROP CHECK ck_c;\nALTER TABLE c ADD CONSTRAINT ck_c CHECK (`u_id` > 0);",
		},
		{
			name:    "a MySQL primary key on the same columns",
			dialect: "mysql",
			state:   []lintext.BaselineConstraint{heldMySQLKey},
			sql:     "ALTER TABLE c DROP PRIMARY KEY;\nALTER TABLE c ADD PRIMARY KEY (id, k);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBack(c, test.dialect, test.sql, test.state...)

			c.Assert(got, qt.IsNil)
		})
	}
}

// TestAnalyzeFS_ConstraintAddedBack_FailurePath pins the drops an add-back
// under the same name does not restore. The name alone says nothing: a
// foreign key added back as CHECK (1 = 1) leaves orphan rows unchecked. So
// each of these is still reported: an add-back of another kind, a CHECK with
// a weaker condition, a primary key on other columns, a constraint the state
// does not hold, and the shapes no add-back pairs with (stokaro/ptah#7379). A
// trusted CHECK or foreign key added back WITH NOCHECK keeps a row the file
// wrote in between that the constraint refuses, so it does not restore the
// constraint either (stokaro/ptah#7470).
// A SQL Server DROP CONSTRAINT list drops every name in it, so an add-back of
// the first alone leaves the drop reported (stokaro/ptah#7475).
func TestAnalyzeFS_ConstraintAddedBack_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		state   []lintext.BaselineConstraint
		sql     string
		want    []string
	}{
		{
			name:    "a SQL Server foreign key added back as a CHECK",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldForeignKey},
			sql: "ALTER TABLE dbo.orders DROP CONSTRAINT fk_orders_customer;\n" +
				"ALTER TABLE dbo.orders ADD CONSTRAINT fk_orders_customer CHECK (1 = 1);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a SQL Server unique constraint added back as a CHECK",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldUnique},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [uq_code];\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [uq_code] CHECK ([code] IS NOT NULL);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a SQL Server unique constraint added back on another column",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldUnique},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [uq_code];\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [uq_code] UNIQUE ([a]);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a SQL Server CHECK added back weaker and unchecked",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldCheckAB},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\n" +
				"ALTER TABLE [dbo].[t] WITH NOCHECK ADD CONSTRAINT [ck_ab] CHECK ([a] < [b] + 100);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a trusted SQL Server CHECK added back unchecked",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldTrustedN},
			sql: "ALTER TABLE t DROP CONSTRAINT ck_n;\n" +
				"ALTER TABLE t WITH NOCHECK ADD CONSTRAINT ck_n CHECK (([n]>(0)));",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a trusted SQL Server CHECK added back unchecked second in a list",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldUncheckedAB, heldTrustedN},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab], [ck_n];\n" +
				"ALTER TABLE [dbo].[t] WITH NOCHECK ADD CONSTRAINT [ck_ab] CHECK ([a] < [b]), CONSTRAINT [ck_n] CHECK (([n]>(0)));",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a SQL Server list of two drops, one added back",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldCheckAB, heldTrustedN},
			sql:     "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab], [ck_n];\nALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK ([a] < [b]);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a SQL Server list of two drops naming CONSTRAINT twice, one added back",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldCheckAB, heldTrustedN},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab], CONSTRAINT IF EXISTS [ck_n];\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK ([a] < [b]);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a trusted SQL Server foreign key added back unchecked",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldForeignKey},
			sql: "ALTER TABLE [dbo].[orders] DROP CONSTRAINT [fk_orders_customer];\n" +
				"ALTER TABLE [dbo].[orders] WITH NOCHECK ADD CONSTRAINT [fk_orders_customer] " +
				"FOREIGN KEY ([customer_id]) REFERENCES [dbo].[customers] ([id]);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a SQL Server CHECK the state does not hold",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldUnique},
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK ([a] < [b]);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a SQL Server CHECK the server named, dropped by its definition",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldCheckAB},
			sql:     sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([a]<[b])"}.Statement(),
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "not added back",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldCheckAB},
			sql:     "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\nALTER TABLE [dbo].[t] ALTER COLUMN [a] bigint NULL;",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "added back under another name",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldCheckAB},
			sql:     "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\nALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ba] CHECK ([a] < [b]);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "added on another table",
			dialect: "sqlserver",
			state:   []lintext.BaselineConstraint{heldCheckAB},
			sql:     "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\nALTER TABLE [dbo].[u] ADD CONSTRAINT [ck_ab] CHECK ([a] < [b]);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "added before the drop",
			dialect: "postgres",
			state:   heldPostgresChecks,
			sql:     "ALTER TABLE t ADD CONSTRAINT a CHECK (n > 0);\nALTER TABLE t DROP CONSTRAINT a;",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "one of two drops added back",
			dialect: "postgres",
			state:   heldPostgresChecks,
			sql:     "ALTER TABLE t DROP CONSTRAINT a, DROP CONSTRAINT b;\nALTER TABLE t ADD CONSTRAINT a CHECK (n > 0);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a MySQL CHECK added back weaker",
			dialect: "mysql",
			state:   []lintext.BaselineConstraint{heldMySQLCheck},
			sql:     "ALTER TABLE c DROP CHECK ck_c;\nALTER TABLE c ADD CONSTRAINT ck_c CHECK (`u_id` > -1);",
			want:    []string{"integrity/drop-check"},
		},
		{
			name:    "a MySQL primary key on another column",
			dialect: "mysql",
			state:   []lintext.BaselineConstraint{heldMySQLKey},
			sql:     "ALTER TABLE c DROP PRIMARY KEY;\nALTER TABLE c ADD PRIMARY KEY (k);",
			want:    []string{"integrity/drop-primary-key"},
		},
		{
			name:    "a MySQL primary key not added back",
			dialect: "mysql",
			state:   []lintext.BaselineConstraint{heldMySQLKey},
			sql:     "ALTER TABLE c DROP PRIMARY KEY;\nALTER TABLE c ADD UNIQUE (id);",
			want:    []string{"integrity/drop-primary-key"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBack(c, test.dialect, test.sql, test.state...)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestLintFS_ConstraintAddedBack_WithoutState pins that a run that reads no
// starting state reports every drop an add-back follows, since it cannot say
// the add-back restores what the drop removed. migrations up reads none, so
// the apply gate keeps asking for --allow-destructive (stokaro/ptah#7379).
func TestLintFS_ConstraintAddedBack_WithoutState(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{
			name:    "a SQL Server CHECK around a column type change",
			dialect: "sqlserver",
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\n" +
				"ALTER TABLE [dbo].[t] ALTER COLUMN [a] bigint NULL;\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK ([a] < [b]);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a SQL Server foreign key added back as a CHECK",
			dialect: "sqlserver",
			sql: "ALTER TABLE dbo.orders DROP CONSTRAINT fk_orders_customer;\n" +
				"ALTER TABLE dbo.orders ADD CONSTRAINT fk_orders_customer CHECK (1 = 1);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a MySQL primary key on the same columns",
			dialect: "mysql",
			sql:     "ALTER TABLE c DROP PRIMARY KEY;\nALTER TABLE c ADD PRIMARY KEY (id, k);",
			want:    []string{"integrity/drop-primary-key"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := constraintDropRules(lintOneDialect(c, test.dialect, test.sql))

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// unmetDropRules lists the constraint-drop rules analysis names as having run
// without the input they declared.
func unmetDropRules(analysis lint.Analysis) []string {
	var rules []string
	for _, unmet := range analysis.UnmetInputs() {
		if strings.HasPrefix(unmet.Rule, "integrity/drop-") && !slices.Contains(rules, unmet.Rule) {
			rules = append(rules, unmet.Rule)
		}
	}
	return rules
}

// TestAnalyzeFS_ForeignKeyDropNeedsNoBaseline pins that the foreign key drop
// rule asks for the starting state only for a drop the file adds a key back
// for under the same name, the only drop the state could exempt. A drop with
// no add-back is reported without it: a run without a dev database does not
// name the rule as having run without the baseline, and a run with one replays
// no version for it (stokaro/ptah#7471). The CHECK rule beside it still asks,
// which shows the run would report a rule that does, and a drop the file adds
// back makes the foreign key rule ask too (stokaro/ptah#7484).
func TestAnalyzeFS_ForeignKeyDropNeedsNoBaseline(t *testing.T) {
	tests := []struct {
		name         string
		sql          string
		wantFindings []string
		wantUnmet    []string
		wantVersions []int64
	}{
		{
			name:         "a foreign key drop",
			sql:          "ALTER TABLE t DROP FOREIGN KEY fk;",
			wantFindings: []string{"integrity/drop-foreign-key"},
		},
		{
			name:         "a CHECK drop beside it",
			sql:          "ALTER TABLE t DROP FOREIGN KEY fk;\nALTER TABLE t DROP CHECK ck;",
			wantFindings: []string{"integrity/drop-foreign-key", "integrity/drop-check"},
			wantUnmet:    []string{"integrity/drop-check"},
			wantVersions: []int64{1},
		},
		{
			name:         "a foreign key drop the file adds back",
			sql:          "ALTER TABLE t DROP FOREIGN KEY fk;\nALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (p_id) REFERENCES p (id);",
			wantFindings: []string{"integrity/drop-foreign-key"},
			wantUnmet:    []string{"integrity/drop-foreign-key"},
			wantVersions: []int64{1},
		},
		{
			name:         "a foreign key drop the file adds another key for",
			sql:          "ALTER TABLE t DROP FOREIGN KEY fk;\nALTER TABLE t ADD CONSTRAINT fk2 FOREIGN KEY (p_id) REFERENCES p (id);",
			wantFindings: []string{"integrity/drop-foreign-key"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
				"0000000001_x.up.sql":   test.sql + "\n",
				"0000000001_x.down.sql": "-- restore\n",
			}), lint.Options{Dialect: "mysql"})
			c.Assert(err, qt.IsNil)

			c.Assert(constraintDropRules(rulesOf(analysis.Findings())), qt.DeepEquals, test.wantFindings)
			c.Assert(unmetDropRules(analysis), qt.DeepEquals, test.wantUnmet)
			c.Assert(analysis.BaselineVersions(), qt.DeepEquals, test.wantVersions)
		})
	}
}

func TestAddBackArrayCondition(t *testing.T) {
	c := qt.New(t)
	held := lintext.BaselineConstraint{Version: 2, Table: "t", Name: "ck", Kind: lintext.BaselineCheck, Check: "(s = ANY (ARRAY['a b'::text, 'b'::text]))"}
	change := "ALTER TABLE t DROP CONSTRAINT ck; ALTER TABLE t ADD CONSTRAINT ck CHECK "
	c.Assert(analyzeAddedBack(c, "postgres", change+"("+held.Check+");", held), qt.HasLen, 0)
	c.Assert(analyzeAddedBack(c, "postgres", change+"(s = ANY (ARRAY['ab'::text, 'b'::text]));", held), qt.HasLen, 1)
	held.Check = "[my col] > 0"
	c.Assert(analyzeAddedBack(c, "sqlserver", change+"([mycol] > 0);", held), qt.HasLen, 1)
}

func TestTemporaryHelpersPreserveExistingData(t *testing.T) {
	for _, tc := range []struct {
		sql, rule string
		warn      bool
	}{
		{"CREATE SCHEMA helper; DROP SCHEMA helper;", "destructive/drop-object", false},
		{"CREATE SCHEMA IF NOT EXISTS helper; DROP SCHEMA helper;", "destructive/drop-object", true},
		{"CREATE SCHEMA helper; DROP SCHEMA helper CASCADE;", "destructive/drop-object", true},
		{"CREATE TYPE helper AS ENUM ('a'); DROP TYPE helper;", "destructive/drop-object", false},
		{"CREATE FUNCTION helper(x int) RETURNS int LANGUAGE sql AS 'SELECT 1'; DROP FUNCTION helper(integer);", "destructive/drop-object", false},
		{"CREATE FUNCTION helper(x int) RETURNS int LANGUAGE sql AS 'SELECT 1'; DROP FUNCTION helper(text);", "destructive/drop-object", true},
		{"CREATE OR REPLACE FUNCTION helper() RETURNS int LANGUAGE sql AS 'SELECT 1'; DROP FUNCTION helper();", "destructive/drop-object", true},
		{"CREATE TABLE t(id int); TRUNCATE t;", "destructive/truncate-table", false},
		{"ALTER TABLE t ADD CONSTRAINT ck CHECK(id>0); ALTER TABLE t DROP CONSTRAINT ck;", "integrity/drop-untyped-constraint", false},
		{"ALTER TABLE t ADD CONSTRAINT ck CHECK(id>0); ALTER TABLE x DROP CONSTRAINT ck;", "integrity/drop-untyped-constraint", true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeUnique(c, "postgres", tc.sql)
			c.Assert(slices.Contains(rulesOf(analysis.Findings()), tc.rule), qt.Equals, tc.warn)
		})
	}
}
