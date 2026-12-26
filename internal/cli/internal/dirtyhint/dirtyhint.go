// Package dirtyhint words the command that ends a dirty migration revision,
// for the commands that meet one: `ptah migrations status` prints it under the
// revision, and `ptah migrations down` adds it to its refusal to roll back past
// one, as `ptah-compat migrate down` does with and without --format.
package dirtyhint

import (
	"fmt"
	"io/fs"
	"strings"

	"ptah.run/internal/clisurface"
	"ptah.run/internal/repaircommand"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// Revision is the dirty revision a hint is about, with what the revision row
// alone cannot say.
type Revision struct {
	// Revision is the dirty row.
	Revision *migrator.MigrationRevision
	// OwnTransactions reports that the body the failed run executed opens and
	// closes transactions of its own that the golang-migrate runner runs as
	// written ([migrator.Migrator.RevisionBodyOpensOwnTransactions]). Every
	// command that runs such a body, or repairs it over committed progress,
	// needs that runner, and none resumes it from a statement.
	OwnTransactions bool
	// FileStatements is how many statements the body a resume would index into
	// holds in the directory now ([migrator.Migrator.RevisionBodyStatements]),
	// or nil when the directory holds no file for the revision. A count other
	// than the revision's Total means the file changed after the run.
	FileStatements *int
	// CommittedPart reports that the failed statement may have committed part of
	// its work ([migrator.Migrator.RevisionMayHaveCommittedPart]).
	CommittedPart bool
	// NativeFormat is the native migration format the revision's migration is
	// written in ([migrator.Migrator.RevisionBodyFormat]), or empty for SQL.
	// Its provider checks a unit again before it runs it, so a unit of
	// unknown outcome is resumed from rather than reconciled by hand.
	NativeFormat string
	// Selection is what [repaircommand.SelectionFor] returns for the inputs
	// the migrator that read the revision was built from. Every command the
	// hint names carries it, so it reads the same directory and revision
	// table.
	Selection repaircommand.Selection
	// Surface is the binary the command that prints the hint runs under. On
	// [clisurface.Compat] the retry is spelled as ptah-compat spells it, and
	// a hint that names a ptah command says the ptah binary runs it.
	Surface clisurface.Surface
}

// Recovery names the command that ends this particular dirty state, one that
// `ptah migrations repair` or `ptah migrations up` accepts over it. A rollback
// that stopped partway is not repaired by recording the migration applied --
// that would sign it off over a schema whose objects the rollback already
// dropped -- so it points at the resume that finishes the rollback instead, at
// the statement the revision says comes next.
//
// The other shapes are read off `applied`, which counts what is known to have
// committed. An interrupted statement may have committed as well without
// recording that, and the row says so. The count alone does not answer that
// shape, so its hint names the reconciliation and then the forced record,
// because a plain repair refuses to record a body it cannot show ran.
//
// `--resume-from` is offered only where a statement is left to run and the
// body can be resumed. A body that committed every statement and stopped
// before recording that has none, and so does a body with no statements at
// all, and the command refuses the offset past the end either way. Both are
// read before the direction split rather than inside each side of it. A body
// that opens its own transactions cannot be resumed at all, so its hint names
// the retry or the manual end instead.
//
// ptah-compat has no repair verb, and its `migrate set` refuses version 0, so
// a hint printed under it names those commands for the ptah binary and ends
// with [clisurface.Surface.CommandsNote].
func Recovery(dirty Revision) string {
	hint := recovery(dirty)
	if note := dirty.Surface.CommandsNote(); note != "" && strings.Contains(hint, repaircommand.CommandPrefix) {
		return strings.TrimSuffix(hint, ".") + note + "."
	}
	return hint
}

// recovery is [Recovery] before the note on who runs the commands it names.
func recovery(dirty Revision) string {
	revision := dirty.Revision
	if revision.RollbackLeftUnknown() {
		return rollbackLeftUnknownHint(dirty)
	}
	if revision.StatementOutcomeUnknown() && dirty.NativeFormat != "" {
		return unknownUnitHint(dirty)
	}
	if revision.StatementOutcomeUnknown() {
		return unknownStatementOutcomeHint(dirty)
	}
	if revision.Applied == revision.Total {
		return completedBodyHint(dirty)
	}
	if revision.Applied > 0 && dirty.fileChanged() {
		return changedFileHint(dirty)
	}
	if dirty.CommittedPart {
		return partlyCommittedHint(dirty)
	}
	if revision.Direction == migrator.MigrationDirectionDown {
		return partialRollbackHint(dirty)
	}
	if revision.Applied == 0 {
		return fmt.Sprintf("No statement of this migration reached the database. Run %s to apply it.", dirty.retry())
	}
	if dirty.OwnTransactions {
		return fmt.Sprintf(
			"This migration stopped after %d of %d statements, in transactions its file opens itself. Run %s "+
				"to resume after the transactions that committed, or run %s once you have run the rest yourself.",
			revision.Applied,
			revision.Total,
			dirty.retry(),
			dirty.reconciled(),
		)
	}
	return fmt.Sprintf(
		"This migration stopped after %d of %d statements. Run %s to run the rest, "+
			"or repair with --force once you have run them yourself.",
		revision.Applied,
		revision.Total,
		dirty.repair(fmt.Sprintf(" --resume-from %d", revision.Applied+1)),
	)
}

// repair is the quoted repair command for the revision, with flags after its
// version.
func (r Revision) repair(flags string) string {
	return repaircommand.Repair(r.Revision.VersionLabel(), flags, r.runner(), r.Selection)
}

// reconciled is the quoted repair command that records the revision applied
// once the operator has reconciled the database, the one the migrator's
// refusal to resume names for the same row.
func (r Revision) reconciled() string {
	return repaircommand.Reconciled(r.Revision.VersionLabel(), r.runner(), r.Selection)
}

// setPrevious is the quoted command that moves the revision boundary below the
// migration after the operator finished a rollback by hand.
func (r Revision) setPrevious() string {
	return repaircommand.SetPrevious(r.Selection)
}

// Reading is how a command built its migrator: the inputs it handed
// [migrator.NewFSMigrator], [migrator.Migrator.WithRevisionTableFormat] and
// [migrator.Migrator.WithMigrationsTable].
type Reading struct {
	// Dir is the migration directory.
	Dir fs.FS
	// DirFormat is the directory format the command selected.
	DirFormat migrationfile.DirFormat
	// RevisionFormat is the revision table format.
	RevisionFormat migrator.RevisionTableFormat
	// Schema is the schema of the revision table as the command was given it,
	// and empty where it named none.
	Schema string
	// Table is the name of the revision table as the command was given it,
	// and empty for the format's default name.
	Table string
}

// Selection is the field of that name for the migrator the command built as
// r says.
func (r Reading) Selection() repaircommand.Selection {
	return repaircommand.SelectionFor(repaircommand.Reading{
		Dir:        r.Dir,
		DirFormat:  r.DirFormat,
		AtlasTable: r.RevisionFormat == migrator.RevisionTableFormatAtlas,
		Schema:     r.Schema,
		Table:      r.Table,
	})
}

// BodyStatements is what [FileStatements] reads: the method of that name a
// [migrator.Migrator] has.
type BodyStatements interface {
	RevisionBodyStatements(revision migrator.MigrationRevision) (count int, ok bool)
}

// FileStatements reads the field of that name for revision out of body.
func FileStatements(body BodyStatements, revision migrator.MigrationRevision) *int {
	count, ok := body.RevisionBodyStatements(revision)
	if !ok {
		return nil
	}
	return &count
}

// fileChanged reports that the directory holds a file for the revision whose
// statement count differs from the count the revision recorded.
func (r Revision) fileChanged() bool {
	return r.FileStatements != nil && *r.FileStatements != r.Revision.Total
}

// changedFileHint names what ends a run that stopped partway through a body
// whose statement count changed after it. The statement number the revision
// records does not index into the file, so a resume from it would run the
// wrong statements, and both resumes refuse it: `ptah migrations up
// --allow-dirty` for a run, and `ptah migrations repair --resume-from` for a
// rollback. The operator reconciles the database and records the result, the
// commands those refusals name.
func changedFileHint(dirty Revision) string {
	if dirty.Revision.Direction == migrator.MigrationDirectionDown {
		return fmt.Sprintf(
			"This rollback stopped after %d of %d down statements, and its down file now has %d, so the "+
				"recorded count does not index into it and a resume would run the wrong statements. Inspect the "+
				"database, then run %s if you restored what the rollback reverted, or %s (version 0 where this "+
				"is the oldest migration in the directory) if you finished the rollback by hand.",
			dirty.Revision.Applied,
			dirty.Revision.Total,
			*dirty.FileStatements,
			dirty.reconciled(),
			dirty.setPrevious(),
		)
	}
	return fmt.Sprintf(
		"This migration stopped after %d of %d statements, and its file now has %d, so the recorded count "+
			"does not index into it and a resume would run the wrong statements. Inspect the database and "+
			"apply what is missing, then run %s to record the migration applied.",
		dirty.Revision.Applied,
		dirty.Revision.Total,
		*dirty.FileStatements,
		dirty.reconciled(),
	)
}

// runner is the runner every command a hint names for the revision carries.
func (r Revision) runner() repaircommand.Runner {
	if r.OwnTransactions {
		return repaircommand.GolangMigrate
	}
	return repaircommand.DefaultRunner
}

// retry is the quoted command that applies the migration again from where its
// revision says it stopped. ptah-compat's `migrate apply` takes neither the
// runner nor the selection: it keeps the Atlas revision table, and it runs a
// directory with the runner the directory's format names.
func (r Revision) retry() string {
	if r.Surface == clisurface.Compat {
		return "'ptah-compat migrate apply --allow-dirty'"
	}
	return "'ptah migrations up --allow-dirty" + string(r.runner()) + string(r.Selection) + "'"
}

// partialRollbackHint names what ends a rollback that stopped before its last
// down statement. A rollback that committed nothing left the migration
// applied, and recording that lets the next rollback run the whole down file
// again, inside the transactions it asks for. A rollback that committed part
// of the file is finished by the resume that runs the rest, except where the
// file opens its own transactions: a resume would run the rest outside them,
// so such a rollback is finished by hand, or undone by hand and recorded
// applied.
func partialRollbackHint(dirty Revision) string {
	revision := dirty.Revision
	if revision.Applied == 0 {
		return fmt.Sprintf(
			"No down statement of this rollback committed, so the migration is still applied. Run %s "+
				"to record it applied, then roll it back again.",
			dirty.repair(""),
		)
	}
	if dirty.OwnTransactions {
		return fmt.Sprintf(
			"This rollback committed %d of %d down statements, in transactions its file opens itself, and "+
				"a resume would run the rest of the file outside them. Finish the rollback by hand and run "+
				"%s (version 0 where this is the oldest migration in "+
				"the directory), or restore what it reverted and run %s to record the migration applied.",
			revision.Applied,
			revision.Total,
			dirty.setPrevious(),
			dirty.reconciled(),
		)
	}
	return fmt.Sprintf(
		"This rollback stopped after %d of %d down statements. Run %s to run the remaining down statements "+
			"and remove the revision.",
		revision.Applied,
		revision.Total,
		dirty.repair(fmt.Sprintf(" --resume-from %d", revision.Applied+1)),
	)
}

// partlyCommittedHint names what ends a run that failed in a statement that can
// commit a part of its work first, such as a CALL or a T-SQL block, outside a
// transaction. A run from that statement repeats what committed, and a run
// after it skips what did not, so the operator looks at the database first.
func partlyCommittedHint(dirty Revision) string {
	revision := dirty.Revision
	const reason = "which can commit part of its work before it fails, so the database may have kept some of it"
	if revision.LacksFailureNote() {
		return fmt.Sprintf("This %s failed in a statement that can commit part of its work before it fails, and the "+
			"revision does not say what the database kept. Inspect the database: %s.", dirty.noun(), dirty.endings(""))
	}
	if revision.Direction == migrator.MigrationDirectionDown {
		return fmt.Sprintf("This rollback failed in down statement %d of %d, %s. Inspect the database: %s.",
			revision.Applied+1, revision.Total, reason, dirty.rollbackEndings(""))
	}
	return fmt.Sprintf("This migration failed in statement %d of %d, %s. Inspect the database: %s.",
		revision.Applied+1, revision.Total, reason, dirty.failedStatement(false).Endings())
}

// noun is what the run that left the revision was.
func (r Revision) noun() string {
	if r.Revision.Direction == migrator.MigrationDirectionDown {
		return "rollback"
	}
	return "migration"
}

// endings names what ends the revision for each answer the operator can find
// in the database. force is " --force" where a resume needs it.
func (r Revision) endings(force string) string {
	if r.Revision.Direction == migrator.MigrationDirectionDown {
		return r.rollbackEndings(force)
	}
	return r.failedStatement(force != "").Endings()
}

// failedStatement is the up statement the run stopped in, whose outcome is
// unknown or not.
func (r Revision) failedStatement(unknown bool) repaircommand.FailedStatement {
	return repaircommand.FailedStatement{
		Version:   r.Revision.VersionLabel(),
		Index:     r.Revision.Applied + 1,
		Total:     r.Revision.Total,
		Changed:   r.fileChanged(),
		Unknown:   unknown,
		Unsaid:    r.Revision.LacksFailureNote(),
		Runner:    r.runner(),
		Selection: r.Selection,
	}
}

// rollbackEndings names what ends a rollback that stopped in a statement the
// row cannot say the outcome of, as the last part of a sentence that asks to
// inspect the database. A resume is left out for a body that cannot be resumed:
// one that opens its own transactions, and one whose statement count changed.
// force is " --force" where a resume needs it, and empty where it does not.
func (r Revision) rollbackEndings(force string) string {
	revision := r.Revision
	failed := revision.Applied + 1
	finished := r.setPrevious() + " (version 0 where this is the oldest migration in the directory)"
	restored := fmt.Sprintf("if you restored what the rollback reverted, run %s to record the migration applied", r.reconciled())
	if r.OwnTransactions || revision.Applied > 0 && r.fileChanged() {
		return fmt.Sprintf("if you finished the rollback by hand, run %s; %s", finished, restored)
	}
	resume := func(from int) string { return r.repair(fmt.Sprintf(" --resume-from %d%s", from, force)) }
	if revision.LacksFailureNote() {
		return fmt.Sprintf("if it kept nothing of down statement %d and of the ones after it, run %s to run the down file from "+
			"there; if you finished the rollback by hand, run %s; %s", failed, resume(failed), finished, restored)
	}
	rest := finished
	if failed < revision.Total && !r.fileChanged() {
		rest = resume(failed+1) + " to run the remaining down statements"
	}
	return fmt.Sprintf("if it kept nothing of statement %d, run %s to run the statement again and finish the rollback; if "+
		"the statement did its work, or once you have finished it by hand, run %s; %s", failed, resume(failed), rest, restored)
}

// completedBodyHint names what ends a revision whose body ran to its last
// statement and stopped before the run could record that. A plain repair is the
// answer in both directions and the outcome it reaches is the opposite one:
// recording the migration applied for an up body, removing the revision for a
// rollback that un-applied it.
func completedBodyHint(dirty Revision) string {
	if dirty.Revision.Direction == migrator.MigrationDirectionDown {
		return fmt.Sprintf(
			"Every down statement of this rollback committed and the run stopped before removing "+
				"the revision. Run %s to finish it.",
			dirty.repair(""),
		)
	}
	return fmt.Sprintf(
		"Every statement of this migration committed and the run stopped before recording that. "+
			"Run %s to record it applied.",
		dirty.repair(""),
	)
}

// rollbackLeftUnknownHint is the hint for a row whose transaction rolled back and
// may have left statements in place that no count describes: a schema statement
// stayed and a statement ahead of it did not, or a procedure or a trigger ended
// the transaction before the rollback.
func rollbackLeftUnknownHint(dirty Revision) string {
	if dirty.Revision.Direction == migrator.MigrationDirectionDown {
		return fmt.Sprintf(
			"The rollback stopped, and the rollback of its transaction may have left some statements in place. "+
				"Inspect the database. If nothing of the down migration stayed, run %s to run it again. "+
				"Otherwise run %s to "+
				"record the migration applied if you restored what the rollback reverted, or %s "+
				"(version 0 where this is the oldest migration in the directory) if you "+
				"finished the rollback by hand.",
			dirty.repair(" --resume-from 1 --force"),
			dirty.reconciled(),
			dirty.setPrevious(),
		)
	}
	return fmt.Sprintf(
		"The migration stopped, and the rollback of its transaction may have left some statements in place. "+
			"Inspect the database. If nothing of the migration stayed, run %s to run it again. Otherwise apply what "+
			"is missing, then run %s to record the migration applied -- rerunning it could repeat a statement that stayed.",
		dirty.repair(" --resume-from 1 --force"),
		dirty.reconciled(),
	)
}

// unknownUnitHint is the recovery of a native migration whose unit is of
// unknown outcome: the resume from that unit, which the provider checks again
// before it runs it, and either finishes or refuses with its reason.
func unknownUnitHint(dirty Revision) string {
	revision := dirty.Revision
	resume := dirty.repair(fmt.Sprintf(" --resume-from %d", revision.Applied+1))
	if revision.Direction == migrator.MigrationDirectionDown {
		return fmt.Sprintf(
			"Whether down unit %d of %d took effect is unknown, and nothing after it ran. The provider checks a "+
				"unit of this migration again before it runs it, so run %s to finish the rollback: the provider "+
				"finishes the unit or refuses it and says why.",
			revision.Applied+1,
			revision.Total,
			resume,
		)
	}
	return fmt.Sprintf(
		"Whether unit %d of %d took effect is unknown, and nothing after it ran. The provider checks a unit of "+
			"this migration again before it runs it, so run %s: the provider finishes the unit or refuses it and "+
			"says why.",
		revision.Applied+1,
		revision.Total,
		resume,
	)
}

// unknownStatementOutcomeHint names what ends a revision whose statement has an
// unknown outcome: the run was interrupted, or the server's error left it open.
// The revision's error, printed above the hint, says which. The statement may
// have committed and nothing after it ran, so the operator looks at the
// database first, and a resume needs --force.
func unknownStatementOutcomeHint(dirty Revision) string {
	revision := dirty.Revision
	if revision.LacksFailureNote() {
		return fmt.Sprintf("The error of this %s does not say whether the statement took effect, and the revision does not say "+
			"what the database kept. Inspect the database: %s.", dirty.noun(), dirty.endings(" --force"))
	}
	if revision.Direction == migrator.MigrationDirectionDown {
		return fmt.Sprintf(
			"Whether down statement %d of %d took effect is unknown, and nothing after it ran. Inspect the database: %s.",
			revision.Applied+1, revision.Total, dirty.rollbackEndings(" --force"))
	}
	return fmt.Sprintf(
		"Whether statement %d of %d took effect is unknown, and nothing after it ran. Inspect the database: %s.",
		revision.Applied+1, revision.Total, dirty.failedStatement(true).Endings())
}
