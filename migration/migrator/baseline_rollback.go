package migrator

import "fmt"

// BaselineRollbackError reports a rollback to a version below an applied
// Atlas baseline that covers other migrations. The one row of the baseline
// stands for every migration at or below its version. A rollback past it
// would run the baseline's own down file and delete that row, and the
// migrations it covers would read as never applied while their objects are
// still in the database.
//
// It is returned before anything changes. [Migrator.SetRevision] at the
// current version writes a row for each covered migration, and a rollback
// below the baseline then reverts them one by one.
type BaselineRollbackError struct {
	// TargetVersion is the version the rollback was asked to stop at.
	TargetVersion int64
	// BaselineVersion is the version of the newest applied baseline.
	BaselineVersion int64
	// versionLabel names TargetVersion as its file name spells it, for an Atlas
	// file whose version is not a number; empty otherwise.
	versionLabel string
	// baselineLabel names BaselineVersion as versionLabel names TargetVersion.
	baselineLabel string
}

// Error names both versions and the ways out.
func (e *BaselineRollbackError) Error() string {
	baseline := versionText{number: e.BaselineVersion, label: e.baselineLabel}
	return fmt.Sprintf(
		"cannot roll back to version %d: it is below baseline %d, whose one revision row stands for every migration "+
			"at or below it; roll back to version %d or later, or set the revision to the current version first, "+
			"which records each of those migrations in its own row",
		versionText{number: e.TargetVersion, label: e.versionLabel}, baseline, baseline,
	)
}

// refuseRollbackBelowBaseline returns a [*BaselineRollbackError] when a
// rollback to target would delete a baseline row that is the only record of
// another migration. A baseline with no migration below it, or whose covered
// migrations each have a row, rolls back as any other migration does.
func (m *Migrator) refuseRollbackBelowBaseline(revisions []MigrationRevision, target int64) error {
	baseline := atlasRevisionBoundary(revisions)
	if target >= baseline {
		return nil
	}
	recorded := newMigrationIdentitySet(appliedRevisionVersions(revisions), revisions)
	recorded.exact = m.revisionTableFormat.isAtlas()
	for _, migration := range m.migrationsAtOrBelow(baseline) {
		if recorded.containsMigration(migration) {
			continue
		}
		return &BaselineRollbackError{
			TargetVersion: target, versionLabel: m.versionText(target).label,
			BaselineVersion: baseline, baselineLabel: m.versionText(baseline).label,
		}
	}
	return nil
}
