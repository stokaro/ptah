package lint_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
)

// TestLintFS_SQLServerDropListKinds pins how a SQL Server ALTER TABLE DROP
// list is read. In T-SQL the kind after DROP is CONSTRAINT unless COLUMN is
// written, and each name of the list drops what the item before it drops, so
// `DROP x` drops the constraint x and `DROP COLUMN a, CONSTRAINT ck` drops a
// column and a constraint (stokaro/ptah#7476). MySQL and PostgreSQL read
// `DROP x` as a column drop, which the last rows keep.
func TestLintFS_SQLServerDropListKinds(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{
			name:    "a bare name after DROP on SQL Server",
			dialect: "sqlserver",
			sql:     "ALTER TABLE dbo.tt DROP c3;",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a constraint after a column in one DROP list",
			dialect: "sqlserver",
			sql:     "ALTER TABLE dbo.tt DROP COLUMN a, CONSTRAINT ck;",
			want:    []string{"destructive/drop-column", "integrity/drop-untyped-constraint", "rollout/drop-column"},
		},
		{
			name:    "a column after a constraint in one DROP list",
			dialect: "sqlserver",
			sql:     "ALTER TABLE dbo.tt DROP CONSTRAINT ck, COLUMN a;",
			want:    []string{"destructive/drop-column", "integrity/drop-untyped-constraint", "rollout/drop-column"},
		},
		{
			name:    "two columns in one DROP list",
			dialect: "sqlserver",
			sql:     "ALTER TABLE dbo.tt DROP COLUMN a, b;",
			want:    []string{"destructive/drop-column", "rollout/drop-column"},
		},
		{
			name:    "a bare name after DROP on MySQL",
			dialect: "mysql",
			sql:     "ALTER TABLE tt DROP c3;",
			want:    []string{"destructive/drop-column", "rollout/drop-column"},
		},
		{
			name:    "a bare name after DROP on PostgreSQL",
			dialect: "postgres",
			sql:     "ALTER TABLE tt DROP c3;",
			want:    []string{"destructive/drop-column", "rollout/drop-column"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := lintOneDialect(c, test.dialect, test.sql)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestLintFS_SQLServerDropListSubjects pins the objects each drop finding of
// a mixed SQL Server DROP list names: the column finding names the columns
// alone, and the constraint finding names the constraints alone.
func TestLintFS_SQLServerDropListSubjects(t *testing.T) {
	c := qt.New(t)
	findings, err := lint.LintFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"0000000001_x.up.sql":   "ALTER TABLE dbo.tt DROP COLUMN a, b, CONSTRAINT ck, dk;\n",
		"0000000001_x.down.sql": "-- restore\n",
	}), lint.Options{Dialect: "sqlserver"})
	c.Assert(err, qt.IsNil)
	dropFindings := slices.DeleteFunc(findings, func(finding lint.Finding) bool {
		return finding.Rule != "destructive/drop-column" && finding.Rule != "integrity/drop-untyped-constraint"
	})

	c.Assert(subjectsOf(dropFindings), qt.DeepEquals, [][]lint.Subject{
		{
			{Kind: lint.SubjectColumn, Name: "a", Parent: "dbo.tt"},
			{Kind: lint.SubjectColumn, Name: "b", Parent: "dbo.tt"},
		},
		{
			{Kind: lint.SubjectConstraint, Name: "ck", Parent: "dbo.tt"},
			{Kind: lint.SubjectConstraint, Name: "dk", Parent: "dbo.tt"},
		},
	})
}

// TestLintFS_SQLServerDropListOfAClauseWord pins that a SQL Server DROP list
// ends only at another DROP. SQL Server accepts, as a constraint name without
// brackets, each word another dialect opens an ALTER TABLE clause with; read
// as the end of the list, `owner` in `DROP CONSTRAINT ck_a, owner` was not
// dropped, and an add-back of ck_a alone exempted the statement.
func TestLintFS_SQLServerDropListOfAClauseWord(t *testing.T) {
	words := []string{
		"owner", "lock", "force", "rename", "modify", "change", "reset", "replica", "validate", "enable",
		"disable", "algorithm", "attach", "detach", "inherit", "cluster", "period",
	}
	for _, word := range words {
		t.Run(word, func(t *testing.T) {
			c := qt.New(t)
			findings, err := lint.LintFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
				"0000000001_x.up.sql":   "ALTER TABLE dbo.tt DROP CONSTRAINT ck_a, " + word + ";\n",
				"0000000001_x.down.sql": "-- restore\n",
			}), lint.Options{Dialect: "sqlserver"})
			c.Assert(err, qt.IsNil)
			dropFindings := slices.DeleteFunc(findings, func(finding lint.Finding) bool {
				return finding.Rule != "integrity/drop-untyped-constraint"
			})

			c.Assert(subjectsOf(dropFindings), qt.DeepEquals, [][]lint.Subject{{
				{Kind: lint.SubjectConstraint, Name: "ck_a", Parent: "dbo.tt"},
				{Kind: lint.SubjectConstraint, Name: word, Parent: "dbo.tt"},
			}})
		})
	}
}

// TestAnalyzeFS_SQLServerDropListOfAClauseWordAddedBack_FailurePath pins the
// regression the reading caused: two CHECKs dropped in one list, the second
// named by a word another dialect opens a clause with, and only the first
// added back. The second is lost, so the drop stays reported.
func TestAnalyzeFS_SQLServerDropListOfAClauseWordAddedBack_FailurePath(t *testing.T) {
	c := qt.New(t)
	state := []lintext.BaselineConstraint{
		{Version: 2, Table: "t", Name: "ck_a", Kind: lintext.BaselineCheck, Check: "([n]<(100))"},
		{Version: 2, Table: "t", Name: "owner", Kind: lintext.BaselineCheck, Check: "([n]>(0))"},
	}

	got := analyzeAddedBackOptions(c, "ALTER TABLE t DROP CONSTRAINT ck_a, owner;\n"+
		"ALTER TABLE t ADD CONSTRAINT ck_a CHECK (([n]<(100)));", readIn("sqlserver", "dbo", state...))

	c.Assert(got, qt.DeepEquals, []string{"integrity/drop-untyped-constraint"})
}
