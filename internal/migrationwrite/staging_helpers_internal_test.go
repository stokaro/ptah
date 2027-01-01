package migrationwrite

// White-box testing required: these helpers drive the unexported staging of a
// batch for the publication and recovery tests of this package.

import (
	"syscall"

	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/pathguard"
)

// stageMigrationBatchAt stages a batch in the Atlas layout, with consecutive
// versions from the given one.
func stageMigrationBatchAt(w *WriterDir, name string, version int64, contents []MigrationFileContent) (migrationBatch, error) {
	return stageMigrationBatchAtInFormat(w, name, consecutiveVersions(version, len(contents)), contents, atlasmigrateimport.FormatAtlas)
}

// detectModeWithoutHardLinks is the production mode detection on a filesystem
// that refuses every hard link.
func detectModeWithoutHardLinks(d *pathguard.OpenedDirectory, stagedName string) (publicationMode, error) {
	return detectPublicationModeWithLink(d, stagedName, func(string, string) error { return syscall.ENOTSUP })
}
