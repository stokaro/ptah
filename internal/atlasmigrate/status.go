package atlasmigrate

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"ptah.run/dbschema"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

type StatusOptions struct {
	Dir      string
	FS       fs.FS
	AtlasEnv string
	// RevisionsSchema is the schema of the revision table as the caller gave
	// it. Empty places Atlas's table where Atlas keeps it, and the migrator
	// refuses a history in another schema that it would read past; see
	// [migrator.Migrator.WithMigrationsTable].
	RevisionsSchema string
	// MigrationsEngine names the storage engine the revision table is created
	// with. Status creates no table, but an engine the revision table cannot
	// have is refused here as it is on apply (stokaro/ptah#2234).
	MigrationsEngine string
	// RevisionVersions maps converted numeric order keys to exact revision
	// identities. A full mapping may include baseline-squashed history; only
	// migrations present in FS become pending work.
	RevisionVersions map[int64]string

	// Identity ties the revision rows of a converted directory to its source
	// files; see [ConvertedApplySource.Identity].
	Identity SourceIdentity
	// RevisionTypes says which converted migration is a baseline, so that the row
	// of the migration it replaces is not compared with its text; see
	// [ApplyOptions.RevisionTypes].
	RevisionTypes map[int64]migrator.AtlasRevisionType
	// RepeatableVersions lists the converted versions of repeatable files, whose
	// change is no change of the history; see [ApplyOptions.RepeatableVersions].
	RepeatableVersions []int64
	// Repeatables reads a top-level R__<identity>.sql of a directory in the
	// Atlas layout as a repeatable migration rather than as the version R; see
	// [migrator.WithAtlasRepeatableMigrations]. The caller sets it only for a
	// directory it reads in that layout.
	Repeatables bool
	// NoRepeatableRecord makes the run keep no record of repeatable
	// migrations and never read one, as the community binary, which has none:
	// a table of the record's name is any other table. The strict policy sets
	// it; see [migrator.Migrator.WithoutRepeatableRecord].
	NoRepeatableRecord bool
	// StringLinearity reports a pending file as out of order by its name and
	// version string, as the community binary does; see
	// [migrator.Migrator.WithAtlasStringLinearity].
	StringLinearity bool
}

// StatusResult is the state of a database against a migration directory.
type StatusResult struct {
	Status           *migrator.MigrationStatus
	AppliedRevisions []migrator.MigrationRevision
	// HistoryError is what an apply of the directory refuses the applied history
	// with: a file that changed after it ran, as a
	// [*migrator.ChecksumMismatchError]. A caller that reports the database as
	// up to date reports this first. It is nil for a history the directory
	// accounts for.
	HistoryError error
}

func Status(ctx context.Context, conn *dbschema.DatabaseConnection, opts StatusOptions) (StatusResult, error) {
	if conn == nil {
		return StatusResult{}, fmt.Errorf("migrate status requires database connection")
	}
	if opts.Dir == "" {
		return StatusResult{}, fmt.Errorf("migrate status requires migration directory")
	}
	if opts.FS == nil {
		return StatusResult{}, fmt.Errorf("migrate status requires migration filesystem")
	}
	// A status is a read: the pinned community binary v1.3.0 creates nothing
	// on `migrate status`, measured on MySQL 8.4.11 and PostgreSQL 18
	// (stokaro/ptah#3881). With the writer in dry-run mode the migrator
	// inspects the revision table instead of creating it, and an absent table
	// reads as no revisions. Without it, the status of an empty database
	// leaves a revision table behind, with the schema or database that holds
	// it.
	writer := conn.SchemaWriter()
	restore := writer.IsDryRun()
	writer.SetDryRun(true)
	defer writer.SetDryRun(restore)
	providerOptions := []migrator.FSProviderOption{
		migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas),
		migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: opts.AtlasEnv}),
		migrator.WithAtlasRevisionVersions(opts.RevisionVersions),
		migrator.WithAtlasRevisionTypes(opts.RevisionTypes),
		migrator.WithAtlasRepeatableVersions(opts.RepeatableVersions),
		// A revision named in a refusal reads as the community binary names it.
		migrator.WithAtlasVerbatimDescriptions(),
	}
	providerOptions = append(providerOptions, opts.Identity.providerOptions()...)
	if opts.Repeatables {
		providerOptions = append(providerOptions, migrator.WithAtlasRepeatableMigrations())
	}
	mig, err := migrator.NewFSMigrator(conn, opts.FS, providerOptions...)
	if err != nil {
		return StatusResult{}, fmt.Errorf("error registering migrations: %w", err)
	}
	mig = mig.WithMigrationsTable(opts.RevisionsSchema, "").
		WithMigrationsEngine(opts.MigrationsEngine).
		WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
	if opts.StringLinearity {
		mig = mig.WithAtlasStringLinearity()
	}
	if opts.NoRepeatableRecord {
		mig = mig.WithoutRepeatableRecord()
	}
	snapshot, err := mig.GetMigrationStatusSnapshot(ctx)
	if err != nil {
		return StatusResult{}, fmt.Errorf("error getting migration status: %w", err)
	}
	result := StatusResult{Status: snapshot.Status, AppliedRevisions: snapshot.Revisions}
	if _, err := mig.VerifyAppliedChecksums(ctx); err != nil && !mig.AppliesOverMissingMigration(err) {
		if _, mismatch := errors.AsType[*migrator.ChecksumMismatchError](err); !mismatch {
			return StatusResult{}, fmt.Errorf("error verifying the applied history: %w", err)
		}
		result.HistoryError = err
	}
	return result, nil
}
