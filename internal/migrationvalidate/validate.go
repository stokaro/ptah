// Package migrationvalidate implements migration-directory validation runtime.
package migrationvalidate

import (
	"context"
	"fmt"
	"io/fs"

	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationreplay"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// Options configures a migration validation run.
type Options struct {
	// AtlasEnv selects the same SQL template branch as migrations up.
	AtlasEnv string
	// Dir names the directory being validated. When FS is nil it is also the
	// path the directory is read from; when FS is set it is display only, so a
	// caller that resolved an `oci://` reference can keep the reference in the
	// diagnostics rather than a temporary path nobody typed.
	Dir string
	// FS supplies an already-resolved immutable migration snapshot. When nil,
	// Validate reads Dir from the local filesystem.
	//
	// It exists because the integrity question is about a set of bytes rather
	// than about a path: `migrations validate --migrations-dir oci://…` resolves the
	// reference through the same puller the executing verbs use and then has
	// nothing to stat (stokaro/ptah#1499). Routing the resolved filesystem
	// through here rather than materializing it to a temporary directory keeps
	// the verified bytes the pulled bytes, with no second read in between.
	FS        fs.FS
	DirFormat migrationfile.DirFormat
	DevURL    string
	// DevServerDisposable declares the server DevURL names the run's own; see
	// [migrationreplay.Options.DevServerDisposable].
	DevServerDisposable bool
	// TxMode, when set, is the transaction mode of the `migrations up` run the
	// replay on DevURL answers for; see [migrationreplay.Options.TxMode]. Empty
	// replays the directory as applied history, which may have been applied
	// in any mode.
	TxMode migrator.MigrationTxMode
	// OwnTransactions replays the directory as one written for a runner that
	// opens no transaction around a file; see
	// [migrationreplay.Options.OwnTransactions].
	OwnTransactions bool
}

// Result is the validated integrity result plus optional dev-database replay
// metadata.
type Result struct {
	Integrity       *migratesum.Result
	DevSQLValidated bool
}

// Validate verifies the migration directory integrity first. When DevURL is
// set and the integrity check passes, it also replays the migration directory
// against that dev database to validate SQL execution semantics.
func Validate(ctx context.Context, opts Options) (Result, error) {
	integrity, err := verify(opts)
	if err != nil {
		return Result{}, err
	}

	result := Result{
		Integrity: integrity,
	}
	if !integrity.OK() || opts.DevURL == "" {
		return result, nil
	}

	if err := migrationreplay.Replay(ctx, migrationreplay.Options{
		AtlasTemplateData:   migrationfile.AtlasTemplateData{Env: opts.AtlasEnv},
		Dir:                 opts.Dir,
		FS:                  opts.FS,
		DirFormat:           migrationFormatForSum(integrity),
		DevURL:              opts.DevURL,
		DevServerDisposable: opts.DevServerDisposable,
		TxMode:              opts.TxMode,
		OwnTransactions:     opts.OwnTransactions,
	}); err != nil {
		return result, fmt.Errorf("error validating migration SQL on dev database: %w", err)
	}
	result.DevSQLValidated = true
	return result, nil
}

// verify reads the integrity file from the supplied snapshot, falling back to
// Dir on the local filesystem when no snapshot was supplied.
func verify(opts Options) (*migratesum.Result, error) {
	if opts.FS == nil {
		return migratesum.VerifyDirWithFormat(opts.Dir, opts.DirFormat)
	}
	return migratesum.VerifyWithFormat(opts.FS, opts.DirFormat)
}

func migrationFormatForSum(result *migratesum.Result) migrationfile.DirFormat {
	if result != nil && result.SumFileName == migratesum.AtlasFileName {
		return migrationfile.DirFormatAtlas
	}
	return migrationfile.DirFormatPtah
}
