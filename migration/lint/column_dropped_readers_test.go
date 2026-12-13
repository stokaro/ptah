package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// dropEmailAnalysis lints one migration that drops a column, with the readers
// the caller resolved from the state that version starts from.
func dropEmailAnalysis(c *qt.C, dependents []lintext.BaselineDependent) lint.Analysis {
	c.Helper()
	return columnReaderAnalysis(c, "ALTER TABLE users DROP COLUMN email;", dependents)
}

func columnReaderAnalysis(c *qt.C, sql string, dependents []lintext.BaselineDependent) lint.Analysis {
	c.Helper()
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"1_drop.sql": sql,
	}), lint.Options{
		Dialect:            "postgres",
		DirFormat:          migrationfile.DirFormatAtlas,
		BaselineDependents: dependents,
	})
	c.Assert(err, qt.IsNil)
	return analysis
}

// TestColumnDroppedWithReaders_UsesTheViewAtTheDropStatement checks a view
// rebuilt within the same file against the column it reads at that point.
func TestColumnDroppedWithReaders_UsesTheViewAtTheDropStatement(t *testing.T) {
	dependents := []lintext.BaselineDependent{
		{Version: 1, Table: "users", Column: "email", Dependent: "active_users", Kind: "view"},
	}
	tests := []struct {
		name, sql string
		want      int
	}{
		{
			name: "view rebuilt without the column",
			sql:  "DROP VIEW active_users; CREATE VIEW active_users AS SELECT name FROM users; ALTER TABLE users DROP COLUMN email;",
		},
		{
			name: "view remains dropped",
			sql:  "DROP VIEW active_users; ALTER TABLE users DROP COLUMN email;",
		},
		{
			name: "quoted view and column names",
			sql:  `DROP VIEW "active_users"; CREATE VIEW "active_users" AS SELECT "name" FROM "users"; ALTER TABLE "users" DROP COLUMN "email";`,
		},
		{
			name: "one view in a drop list is rebuilt",
			sql:  "DROP VIEW IF EXISTS other_users, active_users; CREATE VIEW active_users AS SELECT name FROM users; ALTER TABLE users DROP COLUMN email;",
		},
		{
			name: "replacement still reads the column",
			sql:  "DROP VIEW active_users; CREATE VIEW active_users AS SELECT email FROM users; ALTER TABLE users DROP COLUMN email;",
			want: 1,
		},
		{
			name: "replacement selects every column",
			sql:  "DROP VIEW active_users; CREATE VIEW active_users AS SELECT * FROM users; ALTER TABLE users DROP COLUMN email;",
			want: 1,
		},
		{
			name: "replacement has an unproved clause",
			sql:  "DROP VIEW active_users; CREATE VIEW active_users AS SELECT name FROM users WHERE name <> ''; ALTER TABLE users DROP COLUMN email;",
			want: 1,
		},
		{
			name: "replacement selects the whole row",
			sql:  "DROP VIEW active_users; CREATE VIEW active_users AS SELECT users FROM users; ALTER TABLE users DROP COLUMN email;",
			want: 1,
		},
		{
			name: "another view was rebuilt",
			sql:  "DROP VIEW other_users; CREATE VIEW other_users AS SELECT name FROM users; ALTER TABLE users DROP COLUMN email;",
			want: 1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := columnReaderAnalysis(c, test.sql, dependents)
			c.Assert(messagesFor(analysis, "dependency/drop-column-in-use"), qt.HasLen, test.want)
		})
	}
}

// messagesFor returns the messages one rule reported across the analysis.
func messagesFor(analysis lint.Analysis, code string) []string {
	messages := make([]string, 0)
	for _, finding := range findingsFor(analysis.Findings(), code) {
		messages = append(messages, finding.Message)
	}
	return messages
}

// TestColumnDroppedWithReaders_NamesWhatBreaks is #1270's criterion 9.
//
// `DROP COLUMN email` under a view that selects it reported destructive/drop-column alone and
// never named the view, so the operator learned about it when the migration
// ran. The reader is resolved from the state the version starts from, because a
// view body is not in the file that drops the column.
func TestColumnDroppedWithReaders_NamesWhatBreaks(t *testing.T) {
	c := qt.New(t)

	analysis := dropEmailAnalysis(c, []lintext.BaselineDependent{
		{Version: 1, Table: "users", Column: "email", Dependent: "active_users", Kind: "view"},
	})

	messages := messagesFor(analysis, "dependency/drop-column-in-use")
	c.Assert(messages, qt.HasLen, 1)
	c.Assert(messages[0], qt.Contains, "view active_users")
	c.Assert(messages[0], qt.Contains, "email")
}

// TestColumnDroppedWithReaders_NamesEveryReader keeps the answer complete.
//
// Dropping the column breaks all of them, and a finding naming one would send
// the operator to fix that one and run into the next.
func TestColumnDroppedWithReaders_NamesEveryReader(t *testing.T) {
	c := qt.New(t)

	analysis := dropEmailAnalysis(c, []lintext.BaselineDependent{
		{Version: 1, Table: "users", Column: "email", Dependent: "active_users", Kind: "view"},
		{Version: 1, Table: "users", Column: "email", Dependent: "notify", Kind: "function"},
	})

	messages := messagesFor(analysis, "dependency/drop-column-in-use")
	c.Assert(messages, qt.HasLen, 1)
	c.Assert(messages[0], qt.Contains, "view active_users")
	c.Assert(messages[0], qt.Contains, "function notify")
}

// TestColumnDroppedWithReaders_SaysNothingWhenNothingReadsIt is the control.
//
// A rule that fired on every drop would pass the tests above and make the
// finding worthless: the whole point is that it separates a column something
// depends on from one nothing does.
func TestColumnDroppedWithReaders_SaysNothingWhenNothingReadsIt(t *testing.T) {
	c := qt.New(t)

	analysis := dropEmailAnalysis(c, []lintext.BaselineDependent{
		{Version: 1, Table: "users", Column: "created_at", Dependent: "active_users", Kind: "view"},
	})

	c.Assert(messagesFor(analysis, "dependency/drop-column-in-use"), qt.HasLen, 0)
	c.Assert(messagesFor(analysis, "destructive/drop-column"), qt.Not(qt.HasLen), 0)
}

// TestColumnDroppedWithReaders_ReportsItsInputWhenTheRunSuppliesNone is the
// property the input declaration exists for.
//
// A run with no dev database resolves no readers. Reporting nothing and exiting
// 0 is the failure mode RuleInput was introduced to remove: the rule finds
// less, and only the unmet-input list says why.
func TestColumnDroppedWithReaders_ReportsItsInputWhenTheRunSuppliesNone(t *testing.T) {
	c := qt.New(t)

	analysis := dropEmailAnalysis(c, nil)

	c.Assert(messagesFor(analysis, "dependency/drop-column-in-use"), qt.HasLen, 0)
	c.Assert(analysis.UnmetInputs(), qt.Not(qt.HasLen), 0)
}

// TestColumnDroppedWithReaders_SaysWhatItCannotJudge drops a column beside a
// view whose reads are not known: its definition could not be read, and
// neither could the server's records of what it depends on. The finding says
// the rule cannot judge the view, on the channel of every other finding;
// silent, the drop would read as one nothing stands in the way of. The view
// dropped earlier in the file no longer stands there.
func TestColumnDroppedWithReaders_SaysWhatItCannotJudge(t *testing.T) {
	undecided := []lintext.BaselineDependent{
		{Version: 1, Dependent: "dbo.ve", Kind: "view", Undecided: "its definition is encrypted"},
	}
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "the view stands", sql: "ALTER TABLE users DROP COLUMN email;",
			want: []string{"cannot judge whether dropping email breaks view dbo.ve: dbo.ve: its definition is encrypted"}},
		{name: "the view is dropped first", sql: "DROP VIEW dbo.ve; ALTER TABLE users DROP COLUMN email;", want: make([]string, 0)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			analysis := columnReaderAnalysis(c, test.sql, undecided)

			c.Assert(messagesFor(analysis, "dependency/drop-column-in-use"), qt.DeepEquals, test.want)
		})
	}
}

// TestColumnDroppedWithReaders_AnUndecidedViewFailsClosed holds the
// cannot-judge finding to the rule's error: the view may read the column, and
// a run that passed would let the drop break it with nothing said.
func TestColumnDroppedWithReaders_AnUndecidedViewFailsClosed(t *testing.T) {
	c := qt.New(t)

	analysis := dropEmailAnalysis(c, []lintext.BaselineDependent{
		{Version: 1, Dependent: "dbo.ve", Kind: "view", Undecided: "its definition is encrypted"},
	})

	findings := findingsFor(analysis.Findings(), "dependency/drop-column-in-use")
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Severity, qt.Equals, lint.SeverityError)
}
