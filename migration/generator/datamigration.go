package generator

import (
	"fmt"
	"io/fs"

	"ptah.run/migration/migrationfile"
)

// WriteDataMigrationFiles writes an ordinary migration pair
// (NNNNNNNNNN_description.up.sql and .down.sql) into outputDir at the given
// version and rewrites the directory's ptah.sum so the new files are
// integrity-protected. It refuses to overwrite existing files — the caller
// resolves a version above the existing history — and returns the two written
// paths.
//
// Unlike WriteCheckpointFilesWithOptions it produces ordinary (non-checkpoint)
// migration files, so the generated pair is applied and rolled back like any
// hand-written migration and takes part in normal history. It is the writer for the
// declarative reference/seed data pipeline (ptah migrations data): the SQL
// bodies are the concatenated datadiff DML for every managed table.
func WriteDataMigrationFiles(outputDir string, version int64, description, upSQL, downSQL string) (upPath, downPath string, err error) {
	return WriteDataMigrationFilesFromSnapshot(outputDir, version, description, upSQL, downSQL, nil)
}

// WriteDataMigrationFilesFromSnapshot writes a pair only if the output
// directory still matches the history authorized by the caller. A nil
// snapshot asks the writer to verify any existing checksum itself.
func WriteDataMigrationFilesFromSnapshot(
	outputDir string,
	version int64,
	description, upSQL, downSQL string,
	authorized fs.FS,
) (upPath, downPath string, err error) {
	return writeMigrationPairAuthorized(outputDir, version, description, upSQL, downSQL, "migration", migrationfile.FileName, authorized)
}

func writeMigrationPairAuthorized(
	outputDir string,
	version int64,
	description, upSQL, downSQL, kind string,
	nameFor func(version int64, description, direction string) string,
	authorizedMigrationsFS fs.FS,
) (upPath, downPath string, err error) {
	if version < 1 {
		return "", "", fmt.Errorf("invalid %s version %d: migration versions start at 1", kind, version)
	}
	return writeRootedMigrationPair(
		outputDir,
		version,
		description,
		upSQL,
		downSQL,
		kind,
		nameFor,
		authorizedMigrationsFS,
	)
}
