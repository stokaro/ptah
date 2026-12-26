package repaircommand_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/repaircommand"
)

func TestRepair_HappyPath(t *testing.T) {
	tests := []struct {
		name           string
		version, flags string
		runner         repaircommand.Runner
		selection      repaircommand.Selection
		want           string
	}{
		{name: "plain", version: "2", want: "'ptah migrations repair --version 2'"},
		{
			name: "resume", version: "000001", flags: " --resume-from 2",
			want: "'ptah migrations repair --version 000001 --resume-from 2'",
		},
		{
			name: "own transactions", version: "v1", flags: " --force", runner: repaircommand.GolangMigrate,
			want: "'ptah migrations repair --version v1 --force --runner golang-migrate'",
		},
		{name: "dash", version: "-5", want: "'ptah migrations repair --version -5'"},
		{
			name: "space", version: "release candidate", flags: " --force",
			want: "'ptah migrations repair --version 'release candidate' --force'",
		},
		{name: "semicolon", version: "1;rm", want: "'ptah migrations repair --version '1;rm''"},
		{name: "single quote", version: "it's", want: `'ptah migrations repair --version 'it'\''s''`},
		{name: "dollar", version: "$HOME", want: "'ptah migrations repair --version '$HOME''"},
		{
			name: "atlas selection", version: "v1", flags: " --force", runner: repaircommand.GolangMigrate,
			selection: repaircommand.AtlasDirectory + repaircommand.AtlasTable,
			want: "'ptah migrations repair --version v1 --force --runner golang-migrate " +
				"--dir-format atlas --revision-format atlas'",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(repaircommand.Repair(tt.version, tt.flags, tt.runner, tt.selection), qt.Equals, tt.want)
		})
	}
}

func TestReconciled_HappyPath(t *testing.T) {
	c := qt.New(t)
	c.Assert(repaircommand.Reconciled("2", repaircommand.DefaultRunner, ""), qt.Equals,
		"'ptah migrations repair --version 2 --force'")
	c.Assert(repaircommand.Reconciled("2", repaircommand.GolangMigrate, ""), qt.Equals,
		"'ptah migrations repair --version 2 --force --runner golang-migrate'")
}

// TestSetPrevious_HappyPath carries each selection last.
func TestSetPrevious_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		selection repaircommand.Selection
		want      string
	}{
		{name: "defaults", want: "'ptah migrations set --version <previous>'"},
		{name: "table", selection: repaircommand.AtlasTable, want: "'ptah migrations set --version <previous> --revision-format atlas'"},
		{
			name: "both", selection: repaircommand.AtlasDirectory + repaircommand.AtlasTable,
			want: "'ptah migrations set --version <previous> --dir-format atlas --revision-format atlas'",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(repaircommand.SetPrevious(tt.selection), qt.Equals, tt.want)
		})
	}
}

// TestRepeatableRepair_HappyPath writes the identity as one shell word and
// carries the selection last.
func TestRepeatableRepair_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		identity  string
		selection repaircommand.Selection
		want      string
	}{
		{name: "plain", identity: "user_names", want: "'ptah migrations repair --repeatable user_names'"},
		{
			name: "atlas table", identity: "v1", selection: repaircommand.AtlasTable,
			want: "'ptah migrations repair --repeatable v1 --revision-format atlas'",
		},
		{
			name: "atlas directory and table", identity: "v1",
			selection: repaircommand.AtlasDirectory + repaircommand.AtlasTable,
			want:      "'ptah migrations repair --repeatable v1 --dir-format atlas --revision-format atlas'",
		},
		{name: "space", identity: "user names", want: "'ptah migrations repair --repeatable 'user names''"},
		{name: "single quote", identity: "it's", want: `'ptah migrations repair --repeatable 'it'\''s''`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(repaircommand.RepeatableRepair(tt.identity, tt.selection), qt.Equals, tt.want)
		})
	}
}

// TestRepeatableRepairTemplate_HappyPath names the placeholder where the
// identity goes and carries the selection last.
func TestRepeatableRepairTemplate_HappyPath(t *testing.T) {
	c := qt.New(t)
	c.Assert(repaircommand.RepeatableRepairTemplate(""), qt.Equals,
		"'ptah migrations repair --repeatable <identity>'")
	c.Assert(repaircommand.RepeatableRepairTemplate(repaircommand.AtlasTable), qt.Equals,
		"'ptah migrations repair --repeatable <identity> --revision-format atlas'")
}

// TestRepeatableRollbackRepair_HappyPath names the placeholder where the
// identity goes and carries --force before the selection: a rollback refusal
// names records whose files are normally still in the directory, and the
// repair removes such a row only when forced.
func TestRepeatableRollbackRepair_HappyPath(t *testing.T) {
	c := qt.New(t)
	c.Assert(repaircommand.RepeatableRollbackRepair(""), qt.Equals,
		"'ptah migrations repair --repeatable <identity> --force'")
	c.Assert(repaircommand.RepeatableRollbackRepair(repaircommand.AtlasDirectory+repaircommand.AtlasTable), qt.Equals,
		"'ptah migrations repair --repeatable <identity> --force --dir-format atlas --revision-format atlas'")
}

// TestFailedStatementEndings_HappyPath names one command for each answer the
// operator can find in the database.
func TestFailedStatementEndings_HappyPath(t *testing.T) {
	const byHand = "if the statement did its work, or once you have finished it by hand, use "
	tests := []struct {
		name   string
		failed repaircommand.FailedStatement
		want   string
	}{
		{
			name:   "a statement before the last",
			failed: repaircommand.FailedStatement{Version: "1", Index: 2, Total: 3},
			want: "if it kept nothing of statement 2, use 'ptah migrations repair --version 1 --resume-from 2' to run the " +
				"statement again; " + byHand + "'ptah migrations repair --version 1 --resume-from 3'",
		},
		{
			name:   "the last statement",
			failed: repaircommand.FailedStatement{Version: "1", Index: 3, Total: 3},
			want: "if it kept nothing of statement 3, use 'ptah migrations repair --version 1 --resume-from 3' to run the " +
				"statement again; " + byHand + "'ptah migrations repair --version 1 --force'",
		},
		{
			name: "an unknown outcome, in the Atlas table",
			failed: repaircommand.FailedStatement{
				Version: "1", Index: 1, Total: 2, Unknown: true, Selection: repaircommand.AtlasTable,
			},
			want: "if it kept nothing of statement 1, use 'ptah migrations repair --version 1 --resume-from 1 --force " +
				"--revision-format atlas' to run the statement again; " + byHand +
				"'ptah migrations repair --version 1 --resume-from 2 --force --revision-format atlas'",
		},
		{
			name: "a row that does not say what the database kept",
			failed: repaircommand.FailedStatement{
				Version: "1", Index: 1, Total: 3, Unsaid: true, Selection: repaircommand.AtlasTable,
			},
			want: "if it kept nothing of statement 1 and of the ones after it, use 'ptah migrations repair --version 1 " +
				"--resume-from 1 --revision-format atlas' to run the file from there; otherwise finish the file yourself, " +
				"then use 'ptah migrations repair --version 1 --force --revision-format atlas'",
		},
		{
			name:   "the first statement of a changed file",
			failed: repaircommand.FailedStatement{Version: "1", Index: 1, Total: 2, Changed: true},
			want: "if it kept nothing of statement 1, use 'ptah migrations repair --version 1 --resume-from 1' to run the " +
				"statement again; " + byHand + "'ptah migrations repair --version 1 --force'",
		},
		{
			name:   "a later statement of a changed file",
			failed: repaircommand.FailedStatement{Version: "1", Index: 2, Total: 3, Changed: true},
			want: "finish what statement 2 left undone, run the rest of the file yourself, then use " +
				"'ptah migrations repair --version 1 --force'",
		},
		{
			name:   "a file that opens its own transactions",
			failed: repaircommand.FailedStatement{Version: "1", Index: 1, Total: 2, Runner: repaircommand.GolangMigrate},
			want: "finish what statement 1 left undone, run the rest of the file yourself, then use " +
				"'ptah migrations repair --version 1 --force --runner golang-migrate'",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.failed.Endings(), qt.Equals, test.want)
		})
	}
}
