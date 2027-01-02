// Package schemacapture replays a migration directory for a push that stores
// the schema of each version, and returns the file the artifact keeps them in;
// see internal/storedschema.
package schemacapture

import (
	"context"
	"io/fs"
	"time"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/storedschema"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
	"ptah.run/migration/shadow"
)

// Options say how the directory is read and where it is replayed.
type Options struct {
	// ShadowURL is the disposable database, as --shadow-db takes it.
	ShadowURL string
	// Schemas are the schemas the later checks name, or nil.
	Schemas        []string
	DirFormat      migrationfile.DirFormat
	AtlasEnv       string
	Runner         migrateflags.Runner
	ConnectTimeout time.Duration
}

// Capture replays directory once and returns the file of stored schemas.
func Capture(ctx context.Context, directory fs.FS, opts Options) ([]byte, error) {
	shadowURL, release, err := dbcli.ResolveShadowDB(ctx, opts.ShadowURL)
	if err != nil {
		return nil, err
	}
	defer release()
	runtime, err := engineruntime.Resolve(ctx, engineruntime.DatabaseURL(shadowURL))
	if err != nil {
		return nil, err
	}
	writer, err := storedschema.NewWriter(runtime.Codecs(), opts.Schemas)
	if err != nil {
		return nil, err
	}
	err = shadow.ReplayHistories(ctx, shadow.ReplayHistoriesOptions{
		Runtime:           runtime,
		ShadowDatabaseURL: shadowURL,
		Schemas:           opts.Schemas,
		ConnectTimeout:    opts.ConnectTimeout,
		Trust:             dbcli.ShadowReplayTrust(ctx),
		Histories: func(conn *dbschema.DatabaseConnection) ([]migrator.AppliedHistory, error) {
			mig, err := migrator.NewFSMigrator(conn, directory, dbcli.ReplayOptions(opts.Runner,
				migrator.WithMigrationDirFormat(opts.DirFormat),
				migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: opts.AtlasEnv}),
				migrator.WithRepeatableMigrations())...)
			if err != nil {
				return nil, err
			}
			return mig.DirectoryHistories()
		},
	}, func(history migrator.AppliedHistory, produced shadow.ReplayedSchema) error {
		return writer.Add(ctx, history, produced)
	})
	if err != nil {
		return nil, err
	}
	return writer.Finish()
}
