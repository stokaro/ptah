package dirtyhint_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/dirtyhint"
	"ptah.run/internal/clisurface"
	"ptah.run/internal/repaircommand"
	"ptah.run/migration/migrator"
)

// The hint has to read `applied` rather than print one remedy for every dirty
// row: a migration that recorded nothing wants a retry, and pointing it at
// repair records SQL that never ran (stokaro/ptah#3452). An interrupted
// statement leaves applied=0 as well and wants neither, because the row cannot
// say whether it committed. Every command a hint names is one the command it
// names accepts over that row: a plain repair refuses a body it cannot show
// ran, and a resume refuses a body that opens its own transactions.
func TestRecovery(t *testing.T) {
	tests := []struct {
		name            string
		ownTransactions bool
		nativeFormat    string
		revision        migrator.MigrationRevision
		want            string
	}{
		{
			name:         "a unit of a native format was in flight",
			nativeFormat: "docfix.json",
			revision: migrator.MigrationRevision{
				Version: 2,
				Applied: 1,
				Total:   3,
				Error:   "statement execution outcome is unknown after process interruption",
			},
			want: "Whether unit 2 of 3 took effect is unknown, and nothing after it ran. The provider checks a unit " +
				"of this migration again before it runs it, so run 'ptah migrations repair --version 2 --resume-from 2': " +
				"the provider finishes the unit or refuses it and says why.",
		},
		{
			name:         "the provider could not tell whether a unit of a native format took effect",
			nativeFormat: "docfix.json",
			revision: migrator.MigrationRevision{
				Version: 2,
				Applied: 0,
				Total:   3,
				Error:   "the provider cannot tell whether the unit took effect: the store stopped answering",
			},
			want: "Whether unit 1 of 3 took effect is unknown, and nothing after it ran. The provider checks a unit " +
				"of this migration again before it runs it, so run 'ptah migrations repair --version 2 --resume-from 1': " +
				"the provider finishes the unit or refuses it and says why.",
		},
		{
			name:         "a down unit of a native format was in flight",
			nativeFormat: "docfix.json",
			revision: migrator.MigrationRevision{
				Version:   2,
				Applied:   1,
				Total:     2,
				Direction: migrator.MigrationDirectionDown,
				Error:     "statement execution outcome is unknown after process interruption",
			},
			want: "Whether down unit 2 of 2 took effect is unknown, and nothing after it ran. The provider checks a " +
				"unit of this migration again before it runs it, so run 'ptah migrations repair --version 2 " +
				"--resume-from 2' to finish the rollback: the provider finishes the unit or refuses it and says why.",
		},
		{
			name: "the provider could not tell whether a SQL statement took effect",
			revision: migrator.MigrationRevision{
				Version: 2,
				Applied: 0,
				Total:   3,
				Error:   "the provider cannot tell whether the unit took effect: the server stopped answering",
			},
			want: "Whether statement 1 of 3 took effect is unknown, and nothing after it ran. Inspect the database: if it " +
				"kept nothing of statement 1, use 'ptah migrations repair --version 2 --resume-from 1 --force' to run the " +
				"statement again; if the statement did its work, or once you have finished it by hand, use 'ptah " +
				"migrations repair --version 2 --resume-from 2 --force'.",
		},
		{
			name: "a statement was in flight",
			revision: migrator.MigrationRevision{
				Version: 2,
				Applied: 0,
				Total:   3,
				Error:   "statement execution outcome is unknown after process interruption",
			},
			want: "Whether statement 1 of 3 took effect is unknown, and nothing after it ran. Inspect the database: if it " +
				"kept nothing of statement 1, use 'ptah migrations repair --version 2 --resume-from 1 --force' to run the " +
				"statement again; if the statement did its work, or once you have finished it by hand, use 'ptah " +
				"migrations repair --version 2 --resume-from 2 --force'.",
		},
		{
			name: "a rollback left statements in place that no count describes",
			revision: migrator.MigrationRevision{
				Version: 2,
				Applied: 0,
				Total:   3,
				Error:   "the rollback of the migration's transaction may have left some statements in place",
			},
			want: "The migration stopped, and the rollback of its transaction may have left some statements in place. " +
				"Inspect the database. If nothing of the migration stayed, run 'ptah migrations repair --version 2 " +
				"--resume-from 1 --force' to run it again. Otherwise apply what is missing, then run 'ptah migrations " +
				"repair --version 2 --force' to record the migration applied -- rerunning it could repeat a statement " +
				"that stayed.",
		},
		{
			name: "a down migration's rollback left statements in place that no count describes",
			revision: migrator.MigrationRevision{
				Version:   2,
				Applied:   0,
				Total:     3,
				Direction: migrator.MigrationDirectionDown,
				Error:     "the rollback of the migration's transaction may have left some statements in place",
			},
			want: "The rollback stopped, and the rollback of its transaction may have left some statements in place. " +
				"Inspect the database. If nothing of the down migration stayed, run 'ptah migrations repair --version 2 " +
				"--resume-from 1 --force' to run it again. Otherwise run 'ptah migrations repair --version 2 --force' to " +
				"record the migration applied if you restored what the rollback reverted, or 'ptah migrations " +
				"set --version <previous>' (version 0 where this is the oldest migration in the directory) if " +
				"you finished the rollback by hand.",
		},
		{
			name: "a rollback statement was in flight",
			revision: migrator.MigrationRevision{
				Version:   2,
				Applied:   0,
				Total:     3,
				Direction: migrator.MigrationDirectionDown,
				Error:     "statement execution outcome is unknown after process interruption",
			},
			want: "Whether down statement 1 of 3 took effect is unknown, and nothing after it ran. Inspect the " +
				"database: if it kept nothing of statement 1, run 'ptah migrations repair --version 2 --resume-from 1 " +
				"--force' to run the statement again and finish the rollback; if the statement did its work, or once you " +
				"have finished it by hand, run 'ptah migrations repair --version 2 --resume-from 2 --force' to run the " +
				"remaining down statements; if you restored what the rollback reverted, run 'ptah migrations repair " +
				"--version 2 --force' to record the migration applied.",
		},
		{
			name: "a statement was in flight after two committed",
			revision: migrator.MigrationRevision{
				Version: 2,
				Applied: 2,
				Total:   3,
				Error:   "statement execution outcome is unknown after process interruption",
			},
			want: "Whether statement 3 of 3 took effect is unknown, and nothing after it ran. Inspect the database: if it " +
				"kept nothing of statement 3, use 'ptah migrations repair --version 2 --resume-from 3 --force' to run the " +
				"statement again; if the statement did its work, or once you have finished it by hand, use 'ptah " +
				"migrations repair --version 2 --force'.",
		},
		{
			name:     "no statement ran",
			revision: migrator.MigrationRevision{Version: 2, Applied: 0, Total: 3},
			want: "No statement of this migration reached the database. " +
				"Run 'ptah migrations up --allow-dirty' to apply it.",
		},
		{
			name:     "a rollback with no statements",
			revision: migrator.MigrationRevision{Version: 2, Applied: 0, Total: 0, Direction: migrator.MigrationDirectionDown},
			want: "Every down statement of this rollback committed and the run stopped before " +
				"removing the revision. Run 'ptah migrations repair --version 2' to finish it.",
		},
		{
			name:     "nothing ran",
			revision: migrator.MigrationRevision{Version: 2, Applied: 0, Total: 3},
			want: "No statement of this migration reached the database. " +
				"Run 'ptah migrations up --allow-dirty' to apply it.",
		},
		{
			name:     "every statement committed",
			revision: migrator.MigrationRevision{Version: 2, Applied: 3, Total: 3},
			want: "Every statement of this migration committed and the run stopped before " +
				"recording that. Run 'ptah migrations repair --version 2' to record it applied.",
		},
		{
			name: "every down statement committed",
			revision: migrator.MigrationRevision{
				Version:   2,
				Applied:   3,
				Total:     3,
				Direction: migrator.MigrationDirectionDown,
			},
			want: "Every down statement of this rollback committed and the run stopped before " +
				"removing the revision. Run 'ptah migrations repair --version 2' to finish it.",
		},
		{
			name:     "some statements ran",
			revision: migrator.MigrationRevision{Version: 2, Applied: 1, Total: 3},
			want: "This migration stopped after 1 of 3 statements. Run 'ptah migrations repair " +
				"--version 2 --resume-from 2' to run the rest, or repair with --force once you " +
				"have run them yourself.",
		},
		{
			name: "an interrupted rollback",
			revision: migrator.MigrationRevision{
				Version:   2,
				Applied:   1,
				Total:     3,
				Direction: migrator.MigrationDirectionDown,
			},
			want: "This rollback stopped after 1 of 3 down statements. Run 'ptah migrations repair " +
				"--version 2 --resume-from 2' to run the remaining down statements and remove the revision.",
		},
		{
			name: "a rollback that committed no down statement",
			revision: migrator.MigrationRevision{
				Version:   2,
				Applied:   0,
				Total:     3,
				Direction: migrator.MigrationDirectionDown,
			},
			want: "No down statement of this rollback committed, so the migration is still applied. " +
				"Run 'ptah migrations repair --version 2' to record it applied, then roll it back again.",
		},
		{
			name:            "a rollback of a file that opens its own transactions committed nothing",
			ownTransactions: true,
			revision: migrator.MigrationRevision{
				Version:   2,
				Applied:   0,
				Total:     3,
				Direction: migrator.MigrationDirectionDown,
			},
			want: "No down statement of this rollback committed, so the migration is still applied. " +
				"Run 'ptah migrations repair --version 2 --runner golang-migrate' to record it applied, " +
				"then roll it back again.",
		},
		{
			name:            "a rollback of a file that opens its own transactions stopped partway",
			ownTransactions: true,
			revision: migrator.MigrationRevision{
				Version:   2,
				Applied:   1,
				Total:     3,
				Direction: migrator.MigrationDirectionDown,
			},
			want: "This rollback committed 1 of 3 down statements, in transactions its file opens itself, " +
				"and a resume would run the rest of the file outside them. Finish the rollback by hand and " +
				"run 'ptah migrations set --version <previous>' (version 0 where this is the oldest migration " +
				"in the directory), or restore what it reverted and run 'ptah migrations repair --version 2 " +
				"--force --runner golang-migrate' to record the migration applied.",
		},
		{
			name:            "a rollback of a file that opens its own transactions committed every statement",
			ownTransactions: true,
			revision: migrator.MigrationRevision{
				Version:   2,
				Applied:   3,
				Total:     3,
				Direction: migrator.MigrationDirectionDown,
			},
			want: "Every down statement of this rollback committed and the run stopped before removing the " +
				"revision. Run 'ptah migrations repair --version 2 --runner golang-migrate' to finish it.",
		},
		{
			name:            "a file that opens its own transactions committed every statement",
			ownTransactions: true,
			revision:        migrator.MigrationRevision{Version: 2, Applied: 3, Total: 3},
			want: "Every statement of this migration committed and the run stopped before recording that. " +
				"Run 'ptah migrations repair --version 2 --runner golang-migrate' to record it applied.",
		},
		{
			name:            "a file that opens its own transactions reached nothing",
			ownTransactions: true,
			revision:        migrator.MigrationRevision{Version: 2, Applied: 0, Total: 3},
			want: "No statement of this migration reached the database. " +
				"Run 'ptah migrations up --allow-dirty --runner golang-migrate' to apply it.",
		},
		{
			name:            "a file that opens its own transactions stopped partway",
			ownTransactions: true,
			revision:        migrator.MigrationRevision{Version: 2, Applied: 1, Total: 3},
			want: "This migration stopped after 1 of 3 statements, in transactions its file opens itself. " +
				"Run 'ptah migrations up --allow-dirty --runner golang-migrate' to resume after the " +
				"transactions that committed, or run 'ptah migrations repair --version 2 --force --runner " +
				"golang-migrate' once you have run the rest yourself.",
		},
		{
			name:            "a statement of a file that opens its own transactions was in flight",
			ownTransactions: true,
			revision: migrator.MigrationRevision{
				Version: 2,
				Applied: 1,
				Total:   3,
				Error:   "statement execution outcome is unknown after process interruption",
			},
			want: "Whether statement 2 of 3 took effect is unknown, and nothing after it ran. Inspect the database: " +
				"finish what statement 2 left undone, run the rest of the file yourself, then use 'ptah migrations " +
				"repair --version 2 --force --runner golang-migrate'.",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := dirtyhint.Recovery(dirtyhint.Revision{
				Revision:        &test.revision,
				OwnTransactions: test.ownTransactions,
				NativeFormat:    test.nativeFormat,
			})

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestRecoveryReadsTheFileStatementCount names the forced repair for a run that
// stopped partway through a file whose statement count changed after it: a
// resume from the recorded statement would index into the changed file. The
// same count, and no file at all, keep the resume.
func TestRecoveryReadsTheFileStatementCount(t *testing.T) {
	resume := "This migration stopped after 1 of 2 statements. Run 'ptah migrations repair --version 1 " +
		"--resume-from 2' to run the rest, or repair with --force once you have run them yourself."
	tests := []struct {
		name  string
		count *int
		want  string
	}{
		{
			name:  "the file has another count",
			count: new(3),
			want: "This migration stopped after 1 of 2 statements, and its file now has 3, so the recorded count " +
				"does not index into it and a resume would run the wrong statements. Inspect the database and " +
				"apply what is missing, then run 'ptah migrations repair --version 1 --force' to record the " +
				"migration applied.",
		},
		{name: "the file has the recorded count", count: new(2), want: resume},
		{name: "no file", want: resume},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			revision := migrator.MigrationRevision{Version: 1, Applied: 1, Total: 2, Direction: migrator.MigrationDirectionUp}

			got := dirtyhint.Recovery(dirtyhint.Revision{
				Revision:       &revision,
				FileStatements: test.count,
			})

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestRecoveryReadsTheDownFileStatementCount names the forced repair and the
// set for a rollback that stopped partway through a down file whose statement
// count changed after it, where the same count keeps the resume.
func TestRecoveryReadsTheDownFileStatementCount(t *testing.T) {
	tests := []struct {
		name  string
		count *int
		want  string
	}{
		{
			name:  "the down file has another count",
			count: new(3),
			want: "This rollback stopped after 1 of 2 down statements, and its down file now has 3, so the recorded " +
				"count does not index into it and a resume would run the wrong statements. Inspect the database, " +
				"then run 'ptah migrations repair --version 1 --force' if you restored what the rollback reverted, " +
				"or 'ptah migrations set --version <previous>' (version 0 where this is the oldest migration in the " +
				"directory) if you finished the rollback by hand.",
		},
		{
			name:  "the down file has the recorded count",
			count: new(2),
			want: "This rollback stopped after 1 of 2 down statements. Run 'ptah migrations repair --version 1 " +
				"--resume-from 2' to run the remaining down statements and remove the revision.",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			revision := migrator.MigrationRevision{
				Version: 1, Applied: 1, Total: 2, Direction: migrator.MigrationDirectionDown,
			}

			got := dirtyhint.Recovery(dirtyhint.Revision{
				Revision:       &revision,
				FileStatements: test.count,
			})

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestRecoveryReadsAStatementThatCommitsAPart names a command for each answer
// the operator can find in the database when the failed statement can commit a
// part of its work: one that runs the statement again and one that goes on
// after it. The hint of a body that opens its own transactions, or whose count
// of statements changed, names no resume that body refuses.
func TestRecoveryReadsAStatementThatCommitsAPart(t *testing.T) {
	four := 4
	const reason = "which can commit part of its work before it fails, so the database may have kept some of it. " +
		"Inspect the database: "
	tests := []struct {
		name            string
		direction       migrator.MigrationDirection
		applied         int
		ownTransactions bool
		fileStatements  *int
		want            string
	}{
		{
			name: "a statement before the last", direction: migrator.MigrationDirectionUp, applied: 1,
			want: "This migration failed in statement 2 of 3, " + reason + "if it kept nothing of statement 2, use " +
				"'ptah migrations repair --version 1 --resume-from 2' to run the statement again; if the statement did " +
				"its work, or once you have finished it by hand, use 'ptah migrations repair --version 1 --resume-from 3'.",
		},
		{
			name: "the first statement", direction: migrator.MigrationDirectionUp, applied: 0,
			want: "This migration failed in statement 1 of 3, " + reason + "if it kept nothing of statement 1, use " +
				"'ptah migrations repair --version 1 --resume-from 1' to run the statement again; if the statement did " +
				"its work, or once you have finished it by hand, use 'ptah migrations repair --version 1 --resume-from 2'.",
		},
		{
			name: "the first statement of a file that has more statements now", direction: migrator.MigrationDirectionUp,
			applied: 0, fileStatements: &four,
			want: "This migration failed in statement 1 of 3, " + reason + "if it kept nothing of statement 1, use " +
				"'ptah migrations repair --version 1 --resume-from 1' to run the statement again; if the statement did " +
				"its work, or once you have finished it by hand, use 'ptah migrations repair --version 1 --force'.",
		},
		{
			name: "the last statement", direction: migrator.MigrationDirectionUp, applied: 2,
			want: "This migration failed in statement 3 of 3, " + reason + "if it kept nothing of statement 3, use " +
				"'ptah migrations repair --version 1 --resume-from 3' to run the statement again; if the statement did " +
				"its work, or once you have finished it by hand, use 'ptah migrations repair --version 1 --force'.",
		},
		{
			name: "a down statement before the last", direction: migrator.MigrationDirectionDown, applied: 1,
			want: "This rollback failed in down statement 2 of 3, " + reason + "if it kept nothing of statement 2, run " +
				"'ptah migrations repair --version 1 --resume-from 2' to run the statement again and finish the " +
				"rollback; if the statement did its work, or once you have finished it by hand, run 'ptah migrations " +
				"repair --version 1 --resume-from 3' to run the remaining down statements; if you restored what the " +
				"rollback reverted, run 'ptah migrations repair --version 1 --force' to record the migration applied.",
		},
		{
			name: "the last down statement", direction: migrator.MigrationDirectionDown, applied: 2,
			want: "This rollback failed in down statement 3 of 3, " + reason + "if it kept nothing of statement 3, run " +
				"'ptah migrations repair --version 1 --resume-from 3' to run the statement again and finish the " +
				"rollback; if the statement did its work, or once you have finished it by hand, run 'ptah migrations " +
				"set --version <previous>' (version 0 where this is the oldest migration in the directory); if you " +
				"restored what the rollback reverted, run 'ptah migrations repair --version 1 --force' to record the " +
				"migration applied.",
		},
		{
			name: "a body that opens its own transactions", direction: migrator.MigrationDirectionUp, applied: 1,
			ownTransactions: true,
			want: "This migration failed in statement 2 of 3, " + reason + "finish what statement 2 left undone, run the " +
				"rest of the file yourself, then use 'ptah migrations repair --version 1 --force --runner golang-migrate'.",
		},
		{
			name: "a down body that opens its own transactions", direction: migrator.MigrationDirectionDown, applied: 1,
			ownTransactions: true,
			want: "This rollback failed in down statement 2 of 3, " + reason + "if you finished the rollback by hand, " +
				"run 'ptah migrations set --version <previous>' (version 0 where this is the oldest migration in the " +
				"directory); if you restored what the rollback reverted, run 'ptah migrations repair --version 1 --force " +
				"--runner golang-migrate' to record the migration applied.",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			revision := migrator.MigrationRevision{
				Version: 1, Applied: test.applied, Total: 3, Direction: test.direction, Dirty: true,
				Error: "mssql: Invalid object name" +
					" (the statement ran outside a transaction and may have committed part of its work)",
			}

			got := dirtyhint.Recovery(dirtyhint.Revision{
				Revision:        &revision,
				OwnTransactions: test.ownTransactions,
				FileStatements:  test.fileStatements,
				CommittedPart:   true,
			})

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestRecoveryReadsARowWithoutANote does not name the statement after the
// counted ones as the one that failed: a run in one transaction counts none.
func TestRecoveryReadsARowWithoutANote(t *testing.T) {
	const again = "if it kept nothing of statement 1 and of the ones after it, use 'ptah migrations repair --version 1 " +
		"--resume-from 1%s' to run the file from there; otherwise finish the file yourself, then use " +
		"'ptah migrations repair --version 1 --force'."
	tests := []struct {
		name          string
		direction     migrator.MigrationDirection
		recorded      string
		committedPart bool
		want          string
	}{
		{
			name: "a statement that commits a part", direction: migrator.MigrationDirectionUp,
			recorded: "mssql: Invalid object name", committedPart: true,
			want: "This migration failed in a statement that can commit part of its work before it fails, and the revision " +
				"does not say what the database kept. Inspect the database: " + fmt.Sprintf(again, ""),
		},
		{
			name: "an error that leaves the outcome open", direction: migrator.MigrationDirectionUp,
			recorded: "Error 1053 (08S01): Server shutdown in progress",
			want: "The error of this migration does not say whether the statement took effect, and the revision does not say " +
				"what the database kept. Inspect the database: " + fmt.Sprintf(again, " --force"),
		},
		{
			name: "a rollback", direction: migrator.MigrationDirectionDown,
			recorded: "mssql: Invalid object name", committedPart: true,
			want: "This rollback failed in a statement that can commit part of its work before it fails, and the revision " +
				"does not say what the database kept. Inspect the database: if it kept nothing of down statement 1 and of " +
				"the ones after it, run 'ptah migrations repair --version 1 --resume-from 1' to run the down file from " +
				"there; if you finished the rollback by hand, run 'ptah migrations set --version <previous>' (version 0 " +
				"where this is the oldest migration in the directory); if you restored what the rollback reverted, run " +
				"'ptah migrations repair --version 1 --force' to record the migration applied.",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			revision := migrator.MigrationRevision{
				Version: 1, Total: 3, Direction: test.direction, Dirty: true, Error: test.recorded,
			}

			got := dirtyhint.Recovery(dirtyhint.Revision{Revision: &revision, CommittedPart: test.committedPart})

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestRecoveryUnderTheCompatibilitySurface words each hint for ptah-compat,
// which has no repair verb and whose migrate set refuses version 0. The ptah
// commands keep their Atlas revision table selection and the hint ends with
// who runs them; the retry is the ptah-compat apply, and a hint that names
// nothing else carries no note.
func TestRecoveryUnderTheCompatibilitySurface(t *testing.T) {
	const note = "; ptah-compat has no repair verb, so run the ptah migrations commands with the ptah binary."
	tests := []struct {
		name            string
		ownTransactions bool
		revision        migrator.MigrationRevision
		want            string
	}{
		{
			name:     "a rollback that stopped partway",
			revision: migrator.MigrationRevision{Version: 2, Applied: 1, Total: 3, Direction: migrator.MigrationDirectionDown},
			want: "This rollback stopped after 1 of 3 down statements. Run 'ptah migrations repair --version 2 " +
				"--resume-from 2 --revision-format atlas' to run the remaining down statements and remove the " +
				"revision" + note,
		},
		{
			name:     "a run that applied nothing",
			revision: migrator.MigrationRevision{Version: 2, Applied: 0, Total: 3},
			want: "No statement of this migration reached the database. Run 'ptah-compat migrate apply " +
				"--allow-dirty' to apply it.",
		},
		{
			name:            "a body that opens its own transactions",
			ownTransactions: true,
			revision:        migrator.MigrationRevision{Version: 2, Applied: 1, Total: 3},
			want: "This migration stopped after 1 of 3 statements, in transactions its file opens itself. Run " +
				"'ptah-compat migrate apply --allow-dirty' to resume after the transactions that committed, or " +
				"run 'ptah migrations repair --version 2 --force --runner golang-migrate --revision-format atlas' " +
				"once you have run the rest yourself" + note,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := dirtyhint.Recovery(dirtyhint.Revision{
				Revision:        &test.revision,
				OwnTransactions: test.ownTransactions,
				Selection:       repaircommand.AtlasTable,
				Surface:         clisurface.Compat,
			})

			c.Assert(got, qt.Equals, test.want)
		})
	}
}
