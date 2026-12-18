package migrator

import (
	"context"
	"fmt"

	"ptah.run/internal/clisurface"
	"ptah.run/internal/repaircommand"
)

// A unit of a native migration format carries its preconditions, and the
// provider checks them again whenever it runs the unit (ADR 0126). So a unit
// whose outcome is unknown is run again by a repair rather than reconciled by
// hand: `ptah migrations repair --resume-from N` sends unit N, and the
// provider either continues it, from a checkpoint of its own, or refuses it as
// not applied and says why. A provider must refuse a rerun that could repeat
// an effect. A SQL statement carries no such check, so a SQL revision of
// unknown outcome keeps its refusals, and no run resumes either kind on its
// own: `ptah migrations up --allow-dirty` refuses both.

// resumesUnknownUnit reports whether a repair resumes revision from the unit
// whose outcome it cannot tell: the migration is written in a native format,
// and the row names one unit in doubt rather than a transaction's rollback
// that left an unknown mix.
func resumesUnknownUnit(migration *Migration, revision *MigrationRevision) bool {
	return migration.nativeFormat != "" && revision != nil && inFlightOutcomeUnknown(revision.Error)
}

// refuseResumeAwayFromUnknownUnit refuses a resume of a native migration from
// any unit but the one in doubt: an earlier one runs again a unit the row
// records committed, and a later one skips the unit nobody knows the outcome
// of.
func refuseResumeAwayFromUnknownUnit(migration *Migration, revision *MigrationRevision, resumeFrom int) error {
	if resumeFrom == revision.Applied+1 {
		return nil
	}
	return fmt.Errorf(
		"migration %d stopped at unit %d, whose outcome is unknown; resume from that unit with --resume-from %d, "+
			"so that the provider checks it again before the rest runs",
		migration.versionText(),
		revision.Applied+1,
		revision.Applied+1,
	)
}

// unknownUnitRepairError refuses a repair without --resume-from over a native
// migration whose unit is of unknown outcome, and names the resume.
func unknownUnitRepairError(migration *Migration, revision *MigrationRevision) error {
	return fmt.Errorf(
		"migration %d stopped at unit %d, whose outcome is unknown; rerun with --resume-from %d to have the provider "+
			"check the unit again and run the rest, or with --force only after reconciling the migration yourself",
		migration.versionText(),
		revision.Applied+1,
		revision.Applied+1,
	)
}

// refuseAutomaticUnitRerun refuses a retry by `ptah migrations up
// --allow-dirty` of a native migration whose unit is of unknown outcome, and
// names the repair that runs the unit again.
func (m *Migrator) refuseAutomaticUnitRerun(ctx context.Context, migration *Migration, revision MigrationRevision) error {
	if !resumesUnknownUnit(migration, &revision) {
		return nil
	}
	if err := validateRevisionProgress(revision, "resume automatically"); err != nil {
		return err
	}
	return &unknownUnitError{
		version: revision.VersionLabel(), unit: revision.Applied + 1, runner: m.repairRunner(revision),
		selection: m.recoverySelection(), surface: clisurface.From(ctx),
	}
}

// unknownUnitError refuses to resume automatically a native migration whose
// unit is of unknown outcome.
type unknownUnitError struct {
	// version is the revision's version as [MigrationRevision.VersionLabel]
	// names it.
	version string
	// unit is the unit in doubt, counted from 1.
	unit int
	// runner is the runner the repair it names needs for the body.
	runner repaircommand.Runner
	// selection makes the repair it names read this directory and table.
	selection repaircommand.Selection
	// surface is the binary the caller ran, which says who runs the repair.
	surface clisurface.Surface
}

func (e *unknownUnitError) Error() string {
	return fmt.Sprintf(
		"migration %s cannot resume automatically: whether unit %d took effect is unknown; run %s, "+
			"and the provider checks the unit again before it runs it%s",
		e.version, e.unit, repaircommand.Repair(e.version, fmt.Sprintf(" --resume-from %d", e.unit), e.runner, e.selection),
		e.surface.RepairNote(),
	)
}
