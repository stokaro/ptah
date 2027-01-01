package lint_test

import (
	"io/fs"
	"slices"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// atlasGapDroppedTableMessageTail is what every BC103 message says after it has
// named the table. It is spelled out here rather than read from the package, so
// a reworded production message fails a test instead of agreeing with itself.
const atlasGapDroppedTableMessageTail = "application versions already deployed against the old schema " +
	"still query, so each of them starts failing the moment this migration commits -- a rollout break " +
	"that lands even on an empty table, which no backup mitigates; deploy code that no longer reads it " +
	"first, then drop it in a later release"

func TestAnalyzeFSDialectAliasesRunTheCanonicalRules(t *testing.T) {
	for _, dialect := range []string{"postgres", "postgresql", "pgx", "Postgres"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			files := fstest.MapFS{
				"1_index.up.sql":   {Data: []byte("CREATE INDEX users_age ON users (age);\n")},
				"1_index.down.sql": {Data: []byte("DROP INDEX users_age;\n")},
			}

			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), files, lint.Options{Dialect: dialect})

			c.Assert(err, qt.IsNil)
			c.Check(analysis.Target().Dialect, qt.Equals, "postgres")
			names := make([]string, 0, len(analysis.Findings()))
			for _, finding := range analysis.Findings() {
				names = append(names, finding.Rule)
			}
			c.Check(names, qt.Contains, "locking/create-index")
			c.Check(names, qt.Contains, "locking/drop-index")
		})
	}
}

func TestAnalyzeFS_VersionSelectionPreservesCompleteSnapshot(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_create.sql": "CREATE TABLE users (id INTEGER);",
		"2_drop.sql":   "DROP TABLE users;",
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Selection: lint.VersionSelection{
			Versions:   []int64{2},
			Restricted: true,
		},
	})

	c.Assert(err, qt.IsNil)
	files := analysis.Files()
	c.Assert(files, qt.HasLen, 2)
	c.Assert(files[0].Name, qt.Equals, "1_create.sql")
	c.Assert(files[0].Selected, qt.IsFalse)
	c.Assert(files[1].Name, qt.Equals, "2_drop.sql")
	c.Assert(files[1].Selected, qt.IsTrue)
	selected := analysis.SelectedFiles()
	c.Assert(selected, qt.HasLen, 1)
	c.Assert(selected[0].Name, qt.Equals, "2_drop.sql")
	c.Assert(rulesOf(analysis.Findings()), qt.DeepEquals, []string{"destructive/drop-table", "rollout/drop-table"})
	c.Assert(fstest.TestFS(analysis.SnapshotFS(), "1_create.sql", "2_drop.sql"), qt.IsNil)
}

func TestAnalyzeFS_ExplicitEmptyVersionSelectionSelectsNothing(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_create.sql": "CREATE TABLE users (id INTEGER);",
		"2_drop.sql":   "DROP TABLE users;",
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Selection: lint.VersionSelection{Restricted: true},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(analysis.Files(), qt.HasLen, 2)
	c.Assert(analysis.SelectedFiles(), qt.HasLen, 0)
	c.Assert(analysis.Findings(), qt.HasLen, 0)
}

func TestAnalyzeFS_DataDependentExemptsSameFileCreatedTable(t *testing.T) {
	tests := []struct {
		name  string
		sql   string
		rules []string
	}{
		{
			// Adding a NOT NULL column to a table created earlier in the same
			// file targets an empty table, so the add cannot fail on data.
			name:  "same-file created table is exempt",
			sql:   "CREATE TABLE users (id INTEGER);\nALTER TABLE users ADD COLUMN tenant_id INTEGER NOT NULL;\n",
			rules: make([]string, 0),
		},
		{
			name:  "pre-existing table still reports",
			sql:   "ALTER TABLE users ADD COLUMN tenant_id INTEGER NOT NULL;\n",
			rules: []string{"data-dependent/add-not-null-column"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			fsys := fixture(map[string]string{"1_users.sql": tc.sql})

			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
				DirFormat: migrationfile.DirFormatAtlas,
				Dialect:   "sqlite",
			})

			c.Assert(err, qt.IsNil)
			c.Assert(rulesOf(analysis.Findings()), qt.DeepEquals, tc.rules)
		})
	}
}

func TestAnalyzeFS_DataDependentReportsColumnAddedToLaterCreatedTable(t *testing.T) {
	c := qt.New(t)
	// The CREATE follows the ALTER, so the table is not yet known to be empty
	// when the column is added; the finding must still fire.
	fsys := fixture(map[string]string{
		"1_users.sql": "ALTER TABLE users ADD COLUMN tenant_id INTEGER NOT NULL;\nCREATE TABLE users (id INTEGER);\n",
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Dialect:   "sqlite",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(rulesOf(analysis.Findings()), qt.DeepEquals, []string{"data-dependent/add-not-null-column"})
}

func TestAnalyzeFS_RejectsUnknownCompatibilityProfile(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_select.sql": "SELECT 1;",
	})

	_, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		Compatibility: lint.CompatibilityProfile("unknown"),
		DirFormat:     migrationfile.DirFormatAtlas,
	})

	c.Assert(err, qt.ErrorMatches, `unsupported lint compatibility profile "unknown"`)
}

func TestAnalyzeFS_ReturnedDataCannotMutateSnapshot(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_drop.sql": "DROP TABLE users;",
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
	})
	c.Assert(err, qt.IsNil)

	files := analysis.Files()
	files[0].Statements[0].Words[0] = "MUTATED"
	files[0].Statements[0].SQL = "MUTATED"
	findings := analysis.Findings()
	findings[0].Context.Subjects[0].Name = "MUTATED"
	source, err := fs.ReadFile(analysis.SnapshotFS(), "1_drop.sql")
	c.Assert(err, qt.IsNil)
	source[0] = 'X'

	freshFiles := analysis.Files()
	c.Assert(freshFiles[0].Statements[0].Words[0], qt.Equals, "DROP")
	c.Assert(freshFiles[0].Statements[0].SQL, qt.Equals, "DROP TABLE users")
	freshFindings := analysis.Findings()
	c.Assert(freshFindings[0].Context.Subjects[0].Name, qt.Equals, "users")
	freshSource, err := fs.ReadFile(analysis.SnapshotFS(), "1_drop.sql")
	c.Assert(err, qt.IsNil)
	c.Assert(string(freshSource), qt.Equals, "DROP TABLE users;")
}

// TestAnalyzeFS_RoutineBodyCannotBeMutated changes the words of a routine's
// body in what the analysis returns and in the file a custom rule receives.
// Neither reaches the analysis, whose next caller reads the body as written.
func TestAnalyzeFS_RoutineBodyCannotBeMutated(t *testing.T) {
	c := qt.New(t)
	clearing := lint.Rule{Name: "design/zz201", Title: "clears bodies", Severity: lint.SeverityInfo,
		CheckFile: func(file *lint.File) []lint.Finding {
			file.Statements[0].Routine.BodyWords[0] = "CLEARED"
			return nil
		}}

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"1_f.sql": "CREATE FUNCTION f() RETURNS uuid LANGUAGE sql IMMUTABLE AS $$ SELECT gen_random_uuid() $$;",
	}), lint.Options{Dialect: "postgres", DirFormat: migrationfile.DirFormatAtlas, ExtraRules: []lint.Rule{clearing}})
	c.Assert(err, qt.IsNil)

	c.Assert(analysis.Files()[0].Statements[0].Routine.BodyWords[0], qt.Equals, "SELECT")
	analysis.Files()[0].Statements[0].Routine.BodyWords[0] = "MUTATED"
	analysis.SelectedFiles()[0].Statements[0].Routine.BodyWords[0] = "MUTATED"
	c.Assert(analysis.Files()[0].Statements[0].Routine.BodyWords[0], qt.Equals, "SELECT")
}

// TestAnalyzeFS_AddedBackCannotBeMutated changes the lists of the constraints
// the analysis returns. The next caller reads them as the state holds them.
func TestAnalyzeFS_AddedBackCannotBeMutated(t *testing.T) {
	c := qt.New(t)
	state := []lintext.BaselineConstraint{
		{Version: 2, Table: "t", Name: "uq", Kind: lintext.BaselineUnique, Columns: []string{"a", "b"}},
		{Version: 2, Table: "t", Name: "fk", Kind: lintext.BaselineForeignKey, Columns: []string{"a"}, ForeignTable: "p", ForeignColumns: []string{"id"},
			OnDelete: "NO ACTION", OnUpdate: "NO ACTION"},
	}
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"2_change.sql": "ALTER TABLE t DROP CONSTRAINT uq; ALTER TABLE t ADD CONSTRAINT uq UNIQUE (a, b);\n" +
			"ALTER TABLE t DROP CONSTRAINT fk; ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES p (id);",
	}), lint.Options{Dialect: "postgres", DirFormat: migrationfile.DirFormatAtlas, ConstraintsAtStart: state})
	c.Assert(err, qt.IsNil)
	want := analysis.AddedBack()
	c.Assert(want, qt.HasLen, 2)

	returned := analysis.AddedBack()
	returned[0].Columns[0], returned[1].Columns[0], returned[1].ForeignColumns[0] = "MUTATED", "MUTATED", "MUTATED"

	c.Assert(analysis.AddedBack(), qt.DeepEquals, want)
}

func TestAnalyzeFS_SameLineStatementsHaveStableContexts(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_hazards.sql": "DROP TABLE users; ALTER TABLE accounts DROP COLUMN legacy;\n",
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
	})
	c.Assert(err, qt.IsNil)

	files := analysis.Files()
	c.Assert(files, qt.HasLen, 1)
	c.Assert(files[0].Statements, qt.HasLen, 2)
	first := files[0].Statements[0]
	second := files[0].Statements[1]
	c.Assert(files[0].SQL[first.Span.Start:first.Span.End], qt.Equals, first.SQL)
	c.Assert(files[0].SQL[second.Span.Start:second.Span.End], qt.Equals, second.SQL)
	findings := analysis.Findings()
	// Both statements sit on one line, so the order within it is by rule name
	// rather than by statement, and the statement each finding belongs to is
	// what the context still has to carry.
	c.Assert(rulesOf(findings), qt.DeepEquals, []string{"destructive/drop-column", "destructive/drop-table", "rollout/drop-column", "rollout/drop-table"})
	c.Assert(statementIndexesOf(findings), qt.DeepEquals, []int{1, 0, 1, 0})
}

// subjectsOf collects each finding's subjects, keeping finding order. Comparing
// the nested slice in one assertion pins how many findings there are, how many
// objects each carries, and their order together; a per-finding loop of
// separate assertions can stay green while the findings are split the wrong way.
func subjectsOf(findings []lint.Finding) [][]lint.Subject {
	subjects := make([][]lint.Subject, 0, len(findings))
	for _, finding := range findings {
		subjects = append(subjects, finding.Context.Subjects)
	}
	return subjects
}

// messagesOf collects finding messages, keeping finding order.
func messagesOf(findings []lint.Finding) []string {
	messages := make([]string, 0, len(findings))
	for _, finding := range findings {
		messages = append(messages, finding.Message)
	}
	return messages
}

// filesOf collects the file path each finding points at, keeping finding order.
func filesOf(findings []lint.Finding) []string {
	paths := make([]string, 0, len(findings))
	for _, finding := range findings {
		paths = append(paths, finding.File)
	}
	return paths
}

// linesOf collects the source line each finding points at, keeping finding
// order.
func linesOf(findings []lint.Finding) []int {
	lines := make([]int, 0, len(findings))
	for _, finding := range findings {
		lines = append(lines, finding.Line)
	}
	return lines
}

// statementIndexesOf collects the analyzed statement each finding belongs to.
func statementIndexesOf(findings []lint.Finding) []int {
	indexes := make([]int, 0, len(findings))
	for _, finding := range findings {
		indexes = append(indexes, finding.Context.StatementIndex)
	}
	return indexes
}

// subjectNamesOf collects the name of each finding's first subject.
func subjectNamesOf(findings []lint.Finding) []string {
	names := make([]string, 0, len(findings))
	for _, finding := range findings {
		names = append(names, finding.Context.Subjects[0].Name)
	}
	return names
}

func TestAnalyzeFS_MultiTargetDropReportsOnlyUnsafeTables(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_cleanup.sql": "CREATE TABLE staging (id INTEGER); DROP TABLE staging, users, audit_log;",
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
	})
	c.Assert(err, qt.IsNil)

	findings := analysis.Findings()
	c.Assert(rulesOf(findings), qt.DeepEquals, []string{"destructive/drop-table", "destructive/drop-table", "rollout/drop-table", "rollout/drop-table"})
	c.Assert(statementIndexesOf(findings), qt.DeepEquals, []int{1, 1, 1, 1})
	c.Assert(subjectsOf(findings), qt.DeepEquals, [][]lint.Subject{
		{{Kind: lint.SubjectTable, Name: "audit_log"}},
		{{Kind: lint.SubjectTable, Name: "users"}},
		{{Kind: lint.SubjectTable, Name: "audit_log"}},
		{{Kind: lint.SubjectTable, Name: "users"}},
	})
}

func TestAnalyzeFS_DropTableSubjectsPreserveIdentifierSpelling(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_cleanup.sql": `DROP TABLE ONLY "Users", ONLY public."users" *;`,
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Dialect:   "postgres",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(subjectsOf(analysis.Findings()), qt.DeepEquals, [][]lint.Subject{
		{{Kind: lint.SubjectTable, Name: `"Users"`}},
		{{Kind: lint.SubjectTable, Name: `public."users"`}},
		{{Kind: lint.SubjectTable, Name: `"Users"`}},
		{{Kind: lint.SubjectTable, Name: `public."users"`}},
	})
}

// TestAnalyzeFS_MultiTargetDropReportsEveryDroppedTable pins what a DROP TABLE
// with several targets analyzes into: one finding per destroyed table per
// consequence, each carrying exactly the table it is about. A drop carries two
// consequences -- the rows it destroys and the name deployed clients still
// query -- so the per-target split has to hold for each of them separately.
//
// The three tables are created in one order (mid, zeta, alpha), dropped in a
// second (zeta, alpha, mid), and sort into a third (alpha, mid, zeta), so
// source order, creation order and reverse creation order each give a different
// answer here. Two tables cannot separate those three candidates; this is the
// smallest fixture that can.
//
// The single-target row is the control. It is green both before and after this
// behavior existed, which is what shows the multi-target row is measuring
// target count rather than something the two fixtures share.
func TestAnalyzeFS_MultiTargetDropReportsEveryDroppedTable(t *testing.T) {
	tests := []struct {
		name  string
		drop  string
		rules []string
		want  [][]lint.Subject
	}{
		{
			name:  "single target is one finding per consequence",
			drop:  "DROP TABLE zeta;",
			rules: []string{"destructive/drop-table", "rollout/drop-table"},
			want: [][]lint.Subject{
				{{Kind: lint.SubjectTable, Name: "zeta"}},
				{{Kind: lint.SubjectTable, Name: "zeta"}},
			},
		},
		{
			name:  "every target is its own finding, ordered by name",
			drop:  "DROP TABLE zeta, alpha, mid;",
			rules: []string{"destructive/drop-table", "destructive/drop-table", "destructive/drop-table", "rollout/drop-table", "rollout/drop-table", "rollout/drop-table"},
			want: [][]lint.Subject{
				{{Kind: lint.SubjectTable, Name: "alpha"}},
				{{Kind: lint.SubjectTable, Name: "mid"}},
				{{Kind: lint.SubjectTable, Name: "zeta"}},
				{{Kind: lint.SubjectTable, Name: "alpha"}},
				{{Kind: lint.SubjectTable, Name: "mid"}},
				{{Kind: lint.SubjectTable, Name: "zeta"}},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			fsys := fixture(map[string]string{
				"1_init.sql": "CREATE TABLE mid (id INTEGER);\nCREATE TABLE zeta (id INTEGER);\nCREATE TABLE alpha (id INTEGER);",
				"2_drop.sql": test.drop,
			})

			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{DirFormat: migrationfile.DirFormatAtlas})

			c.Assert(err, qt.IsNil)
			findings := analysis.Findings()
			c.Assert(rulesOf(findings), qt.DeepEquals, test.rules)
			c.Assert(subjectsOf(findings), qt.DeepEquals, test.want)
		})
	}
}

// TestAnalyzeFS_MultiTargetDropNamesEachTableInItsMessage pins that the
// per-target findings are distinguishable by message alone. Renderers that read
// only the message -- the native text report, GitHub annotations, and SARIF,
// whose result fingerprint is derived from rule, file, line and message -- would
// otherwise emit N indistinguishable copies of one statement, and a consumer
// that de-duplicates by fingerprint would drop every table but one.
func TestAnalyzeFS_MultiTargetDropNamesEachTableInItsMessage(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_init.sql": "CREATE TABLE zeta (id INTEGER);\nCREATE TABLE alpha (id INTEGER);",
		"2_drop.sql": `DROP TABLE zeta, public."Alpha";`,
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Dialect:   "postgres",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(messagesOf(analysis.Findings()), qt.DeepEquals, []string{
		`DROP TABLE permanently deletes table public."Alpha" and every row in it; ` +
			"take a verified backup first and consider a rename-and-retire window instead",
		"DROP TABLE permanently deletes table zeta and every row in it; " +
			"take a verified backup first and consider a rename-and-retire window instead",
		`dropping table public."Alpha" retires a name ` + atlasGapDroppedTableMessageTail,
		"dropping table zeta retires a name " + atlasGapDroppedTableMessageTail,
	})
}

// TestAnalyzeFS_MultiTargetDropOrdersByLogicalName pins the sort key against the
// two candidates that reproduce all-lowercase unqualified fixtures identically:
// a case-folding comparison, and a comparison of the reference as written.
//
// Each list appears twice because the statement carries two consequences, and
// seeing the same sequence both times is the second thing this pins: the two
// reports derive their order from one sort, so a comma list cannot be reported
// in one order as data loss and another as a compatibility break.
func TestAnalyzeFS_MultiTargetDropOrdersByLogicalName(t *testing.T) {
	tests := []struct {
		name string
		drop string
		want []string
	}{
		{
			// Byte-wise, "Mid" and "Zeta" lead. Case-folded, alpha leads.
			name: "uppercase sorts ahead of lowercase",
			drop: `DROP TABLE "Zeta", alpha, "Mid";`,
			want: []string{`"Mid"`, `"Zeta"`, "alpha", `"Mid"`, `"Zeta"`, "alpha"},
		},
		{
			// By logical name: aaa then bbb. By the reference as written,
			// "public.aaa" would sort after "bbb".
			name: "qualification is not part of the key",
			drop: "DROP TABLE public.aaa, bbb;",
			want: []string{"public.aaa", "bbb", "public.aaa", "bbb"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			fsys := fixture(map[string]string{"1_drop.sql": test.drop})

			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
				DirFormat: migrationfile.DirFormatAtlas,
				Dialect:   "postgres",
			})

			c.Assert(err, qt.IsNil)
			c.Assert(subjectNamesOf(analysis.Findings()), qt.DeepEquals, test.want)
		})
	}
}

// TestAnalyzeFS_UnparsableDropTargetsStillReport keeps the fail-closed path
// intact: a DROP TABLE whose target list cannot be read to the end still
// reports, as one subject-less finding per consequence. Splitting per target
// must not turn "no target recovered" into "nothing to report", and neither
// consequence may be the one that goes quiet -- an unreadable target list is
// exactly as much a rollout break as a readable one.
func TestAnalyzeFS_UnparsableDropTargetsStillReport(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{"1_drop.sql": "DROP TABLE IF EXISTS;"})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{DirFormat: migrationfile.DirFormatAtlas})

	c.Assert(err, qt.IsNil)
	findings := analysis.Findings()
	c.Assert(rulesOf(findings), qt.DeepEquals, []string{"destructive/drop-table", "rollout/drop-table"})
	c.Assert(subjectsOf(findings), qt.DeepEquals, [][]lint.Subject{nil, nil})
	c.Assert(messagesOf(findings), qt.DeepEquals, []string{
		"DROP TABLE permanently deletes the table and every row in it; " +
			"take a verified backup first and consider a rename-and-retire window instead",
		"dropping the table retires a name " + atlasGapDroppedTableMessageTail,
	})
}

// TestAnalyzeFS_MultiClauseAddNotNullReportsEveryColumn is the ADD-side analogue
// of [TestAnalyzeFS_MultiTargetDropReportsEveryDroppedTable]: each added column
// fails against existing rows independently, so each is its own finding. Unlike
// dropped tables these keep clause order, which is why the fixture writes them
// out of alphabetical order -- sorting them would fail this test.
func TestAnalyzeFS_MultiClauseAddNotNullReportsEveryColumn(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_init.sql": "CREATE TABLE t (id INTEGER);",
		"2_add.sql":  "ALTER TABLE t ADD COLUMN zeta int NOT NULL, ADD COLUMN alpha int NOT NULL;",
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Dialect:   "postgres",
	})

	c.Assert(err, qt.IsNil)
	findings := analysis.Findings()
	c.Assert(rulesOf(findings), qt.DeepEquals, []string{"data-dependent/add-not-null-column", "data-dependent/add-not-null-column"})
	c.Assert(subjectsOf(findings), qt.DeepEquals, [][]lint.Subject{
		{{Kind: lint.SubjectColumn, Name: "zeta", Parent: "t", DataType: "int"}},
		{{Kind: lint.SubjectColumn, Name: "alpha", Parent: "t", DataType: "int"}},
	})
	c.Assert(messagesOf(findings), qt.DeepEquals, []string{
		"adding NOT NULL column zeta without a DEFAULT fails or blocks on populated tables; " +
			"add it nullable, backfill, then enforce NOT NULL in a later migration",
		"adding NOT NULL column alpha without a DEFAULT fails or blocks on populated tables; " +
			"add it nullable, backfill, then enforce NOT NULL in a later migration",
	})
}

func TestAnalyzeFS_SQLiteBracketedDropTableRetainsFindingContext(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_cleanup.sql": "DROP TABLE [Users];",
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Dialect:   "sqlite",
	})

	c.Assert(err, qt.IsNil)
	findings := analysis.Findings()
	c.Assert(rulesOf(findings), qt.DeepEquals, []string{"destructive/drop-table", "rollout/drop-table"})
	c.Assert(subjectsOf(findings), qt.DeepEquals, [][]lint.Subject{
		{{Kind: lint.SubjectTable, Name: "[Users]"}},
		{{Kind: lint.SubjectTable, Name: "[Users]"}},
	})
}

func TestAnalyzeFS_ColumnFindingsExposeStructuredSubjects(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_change.sql": `ALTER TABLE public."Users" DROP COLUMN "Legacy", ADD COLUMN "TenantID" UUID NOT NULL;`,
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Dialect:   "postgres",
	})

	c.Assert(err, qt.IsNil)
	findings := analysis.Findings()
	c.Assert(rulesOf(findings), qt.DeepEquals, []string{"data-dependent/add-not-null-column", "destructive/drop-column", "rollout/drop-column"})
	// The retired name reaches the rollout-break finding as a structured
	// subject too, and identically to the data-loss one: a renderer that reads
	// a finding's primary subject must be able to name the column whichever of
	// the two consequences it is showing.
	c.Assert(subjectsOf(findings), qt.DeepEquals, [][]lint.Subject{
		{{Kind: lint.SubjectColumn, Name: `"TenantID"`, Parent: `public."Users"`, DataType: "UUID"}},
		{{Kind: lint.SubjectColumn, Name: `"Legacy"`, Parent: `public."Users"`}},
		{{Kind: lint.SubjectColumn, Name: `"Legacy"`, Parent: `public."Users"`}},
	})
}

func TestAnalyzeFS_AtlasCompatibilityMapsStatementSuppressions(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_suppressed.sql": `-- atlas:nolint DS102
DROP TABLE users;
-- atlas:nolint DS103
ALTER TABLE accounts DROP COLUMN legacy;
-- atlas:nolint MF103
ALTER TABLE accounts ADD COLUMN tenant_id INTEGER NOT NULL;
`,
	})

	_, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Dialect:   "sqlite",
	})
	c.Assert(err, qt.ErrorMatches, `1_suppressed.sql: the comment above line 2: atlas:nolint is an Atlas directive that ptah-compat reads; .*`)

	atlas, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		Compatibility:  lint.CompatibilityProfileAtlas,
		AtlasSelectors: atlasStub,
		DirFormat:      migrationfile.DirFormatAtlas,
		Dialect:        "sqlite",
	})
	c.Assert(err, qt.IsNil)
	c.Assert(atlas.Findings(), qt.HasLen, 0)
}

func TestAnalyzeFS_AtlasFileSuppressionIsCompatibilityScoped(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_suppressed.sql": `-- atlas:nolint destructive

DROP TABLE users;
ALTER TABLE accounts DROP COLUMN legacy;
`,
	})

	native, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(rulesOf(native.Findings()), qt.DeepEquals, []string{"destructive/drop-table", "rollout/drop-table", "destructive/drop-column", "rollout/drop-column"})

	atlas, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		Compatibility:  lint.CompatibilityProfileAtlas,
		AtlasSelectors: atlasStub,
		DirFormat:      migrationfile.DirFormatAtlas,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(atlas.Findings(), qt.HasLen, 0)
}

// TestAnalyzeFS_AtlasAnalyzerSuppressionsApplyOnBothSurfaces checks that an
// Atlas analyzer name silences the native rules that analyzer owns, on the
// native surface as well as the compatibility one.
//
// Scoping the three analyzer names to the compatibility surface asserts the
// opposite for the native column: `-- atlas:nolint concurrent_index` then
// silences locking/create-index under `ptah-compat migrate lint` and does
// nothing under `ptah migrations lint`, while `-- atlas:nolint PG101` did the
// reverse. Each selector worked on exactly one of the two commands and they
// disagreed about which. Analyzer names name rule families rather than printed
// codes, so they mean the same thing on both surfaces; the code namespace is
// what stays surface-specific, and TestAnalyzeFS_AtlasNoLintSelectorsAgree
// pins the pair together.
//
// The rename is the one row that still differs, and it differs for a reason
// that is not about selectors: the two surfaces classify a rename under
// different families. `destructive` owns DS and CD on both surfaces, and the
// compatibility surface calls a rename destructive/drop-column while the native surface calls it
// BC101 (#1120, measured against the pinned community binary — `-- atlas:nolint
// destructive` above a column rename silences it there and `-- atlas:nolint
// incompatible` above the same rename leaves data-dependent/alter-column-type reported). The rename row is
// therefore also the non-interference control that resolving analyzer names
// natively did not widen `destructive` past DS and CD into BC. The per-selector
// behavior itself is pinned in
// TestAnalyzeFS_RenameIsSuppressedByTheDestructiveSelectorOnly.
//
// Reverting the change prints the native column as
// []string{"locking/create-index", "rollout/rename", "rollout/drop-table", "destructive/drop-table", "transaction/explicit-transaction"} instead of
// []string{"rollout/rename", "rollout/drop-table"}.
func TestAnalyzeFS_AtlasAnalyzerSuppressionsApplyOnTheCompatibilitySurfaceOnly(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_index.sql": `-- atlas:nolint concurrent_index
CREATE INDEX idx_users_id ON users (id);
`,
		"2_rename.sql": `-- atlas:nolint destructive
ALTER TABLE users RENAME COLUMN old_name TO new_name;
`,
		"3_drop.sql": `-- atlas:nolint destructive
DROP TABLE legacy_users;
`,
		"4_transaction.sql": `-- atlas:nolint nestedtx
BEGIN;
`,
	})

	_, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Dialect:   "postgres",
	})
	c.Assert(err, qt.ErrorMatches, `1_index.sql: the comment above line 2: atlas:nolint is an Atlas directive that ptah-compat reads; .*`)

	atlas, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		Compatibility:  lint.CompatibilityProfileAtlas,
		AtlasSelectors: atlasStub,
		DirFormat:      migrationfile.DirFormatAtlas,
		Dialect:        "postgres",
	})
	c.Assert(err, qt.IsNil)
	c.Assert(atlas.Findings(), qt.HasLen, 0)
}

func TestAnalyzeFS_AtlasAnalyzerFileHeaderSuppressesMappedFamilies(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_suppressed.sql": `-- atlas:nolint concurrent_index,destructive,nestedtx

CREATE INDEX idx_users_id ON users (id);
ALTER TABLE users RENAME COLUMN old_name TO new_name;
BEGIN;
`,
	})

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		Compatibility:  lint.CompatibilityProfileAtlas,
		AtlasSelectors: atlasStub,
		DirFormat:      migrationfile.DirFormatAtlas,
		Dialect:        "postgres",
	})

	c.Assert(err, qt.IsNil)
	files := analysis.Files()
	c.Assert(files, qt.HasLen, 1)
	c.Assert(files[0].Ignored, qt.IsFalse)
	c.Assert(analysis.Findings(), qt.HasLen, 0)
}

// TestAnalyzeFS_BareAtlasHeaderMarksOnlyCompatibilityFileIgnored checks that
// the whole-file Atlas header form applies to the compatibility surface only.
//
// A native column asserting zero findings would contradict the test's own name:
// the file is not marked Ignored, and reading the header line a second time as
// a statement-local directive for the statement below it reports nothing
// anyway. A suppression directive separated from a statement by a blank line
// does not attach to it, so the native surface reports the DROP TABLE the
// header does not cover. Reverting that prints an empty findings slice here.
func TestAnalyzeFS_BareAtlasHeaderMarksOnlyCompatibilityFileIgnored(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_ignored.sql": `-- atlas:nolint

DROP TABLE users;
`,
	})

	native, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
	})
	c.Assert(err, qt.IsNil)
	nativeFiles := native.Files()
	c.Assert(nativeFiles, qt.HasLen, 1)
	c.Assert(nativeFiles[0].Ignored, qt.IsFalse)
	c.Assert(rulesOf(native.Findings()), qt.DeepEquals, []string{"destructive/drop-table", "rollout/drop-table"})

	atlas, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		Compatibility:  lint.CompatibilityProfileAtlas,
		AtlasSelectors: atlasStub,
		DirFormat:      migrationfile.DirFormatAtlas,
	})
	c.Assert(err, qt.IsNil)
	atlasFiles := atlas.Files()
	c.Assert(atlasFiles, qt.HasLen, 1)
	c.Assert(atlasFiles[0].Ignored, qt.IsTrue)
	c.Assert(atlas.Findings(), qt.HasLen, 0)
}

func TestAnalyzeFS_CustomRuleCannotMutateCompletedAnalysis(t *testing.T) {
	c := qt.New(t)
	fsys := fixture(map[string]string{
		"1_select.sql": "SELECT 1;",
	})
	retainedContext := &lint.FindingContext{
		StatementIndex: 0,
		Subjects: []lint.Subject{
			{Kind: lint.SubjectTable, Name: "users"},
		},
	}

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		ExtraRules: []lint.Rule{
			{
				Name:     "design/zz101",
				Title:    "custom finding",
				Severity: lint.SeverityWarning,
				CheckFile: func(file *lint.File) []lint.Finding {
					return []lint.Finding{
						{
							Rule:     "design/zz101",
							Title:    "custom finding",
							Severity: lint.SeverityWarning,
							File:     file.Path,
							Line:     file.Statements[0].Line,
							Message:  "custom finding",
							Context:  retainedContext,
						},
					}
				},
			},
		},
	})
	c.Assert(err, qt.IsNil)

	retainedContext.Subjects[0].Name = "mutated"
	findings := analysis.Findings()
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Context.Subjects[0].Name, qt.Equals, "users")
}

func TestAnalyzeFS_CapturesAtlasTemplateInputsOnce(t *testing.T) {
	c := qt.New(t)
	fsys := &changingSQLFS{
		files: fstest.MapFS{
			"atlas.sum": {
				Data: []byte("h1:test\n"),
			},
			"1_template.sql": {
				Data: []byte(`{{ template "shared/drop" . }}`),
			},
			"shared/drop.sql": {
				Data: []byte(`{{ define "shared/drop" }}DROP TABLE users;{{ end }}`),
			},
		},
		reads: make(map[string]int),
	}

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(rulesOf(analysis.Findings()), qt.DeepEquals, []string{"destructive/drop-table", "rollout/drop-table"})
	c.Assert(fsys.reads, qt.DeepEquals, map[string]int{
		"1_template.sql":  1,
		"atlas.sum":       1,
		"shared/drop.sql": 1,
	})
	c.Assert(analysis.Files(), qt.HasLen, 1)
	c.Assert(fstest.TestFS(
		analysis.SnapshotFS(),
		"1_template.sql",
		"atlas.sum",
		"shared/drop.sql",
	), qt.IsNil)
}

type changingSQLFS struct {
	files fstest.MapFS
	reads map[string]int
}

func (f *changingSQLFS) Open(name string) (fs.File, error) {
	return f.files.Open(name)
}

func (f *changingSQLFS) ReadFile(name string) ([]byte, error) {
	f.reads[name]++
	contents, err := fs.ReadFile(f.files, name)
	responses := [][]byte{contents, []byte("SELECT 1;")}
	return slices.Clone(responses[min(f.reads[name]-1, 1)]), err
}
