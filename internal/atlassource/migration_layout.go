package atlassource

import (
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationreplay"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/schemafile"
)

// A migration directory may be laid out as another tool writes it. Its layout
// comes from the `format` query of its URL, or from atlas.hcl's
// migration.format for env://migration.dir, as `migrate apply` reads them: the
// checksum is verified over the files that layout covers, and the files are
// converted to the Atlas layout before they are replayed. Read as an Atlas
// directory, a goose or dbmate file runs its up and down sections together and
// describes an empty schema (stokaro/ptah#8909).

// nativeLayout reports whether format is the native Atlas layout.
func nativeLayout(format atlasmigrateimport.Format) bool {
	return format == "" || format == atlasmigrateimport.FormatAtlas
}

// envDirFormat is the layout of the env's migration directory: the `format`
// query of migration.dir where it writes one, and migration.format otherwise.
//
// ptah.yaml writes migration.format as `ptah` or `auto`, which name no layout
// this reader has. They are carried on the source, which a replay refuses, so
// a command that reads no migration directory, as `--schema-file` does not,
// can still answer for what the env names.
func envDirFormat(configured string, query url.Values) (atlasmigrateimport.Format, error) {
	if len(query) == 0 && (configured == "ptah" || configured == "auto") {
		return atlasmigrateimport.Format(configured), nil
	}
	value, setting := configured, "atlas.hcl migration.format"
	for key := range query {
		if key != atlasmigrateimport.DirFormatQueryKey {
			return "", errors.New(
				"atlas.hcl migration.dir: migration directory URL query parameters other than format are not supported yet")
		}
		value, setting = query.Get(key), "atlas.hcl migration.dir"
	}
	format, known := atlasmigrateimport.ParseDirFormat(value)
	if !known {
		return "", fmt.Errorf("%s: unknown dir format %q", setting, value)
	}
	return format, nil
}

// classifyFormattedDir reads a directory URL whose `format` query names its
// layout, as `?format=goose` does: a migration directory, with or without an
// atlas.sum. It reports false for any other value, which the schema-file
// reader accepts or refuses.
func classifyFormattedDir(rawURL string) (Source, bool, error) {
	base, rawQuery, found := strings.Cut(strings.TrimSpace(rawURL), "?")
	if !found {
		return Source{}, false, nil
	}
	query, err := url.ParseQuery(rawQuery)
	if err != nil || len(query) != 1 || !query.Has(atlasmigrateimport.DirFormatQueryKey) {
		return Source{}, false, nil
	}
	path, err := schemafile.LocalFilePath(base)
	if err != nil {
		return Source{}, false, nil
	}
	resolved, err := pathguard.ResolveCLIPath(path)
	if err != nil {
		return Source{}, false, nil
	}
	if info, err := os.Stat(resolved); err != nil || !info.IsDir() {
		return Source{}, false, nil
	}
	value := query.Get(atlasmigrateimport.DirFormatQueryKey)
	format, known := atlasmigrateimport.ParseDirFormat(value)
	if !known {
		return Source{}, false, fmt.Errorf("unknown dir format %q", value)
	}
	return Source{Raw: rawURL, Kind: KindMigrationDir, Path: resolved, DirFormat: format}, true, nil
}

// captureForeignMigrationFS captures a directory of another tool's layout and
// verifies it against its atlas.sum, where it carries one, over the files that
// layout covers.
func captureForeignMigrationFS(fsys fs.FS, format atlasmigrateimport.Format) (fs.FS, error) {
	snapshot, err := atlasmigrateimport.CaptureFS(fsys, format)
	if err != nil {
		return nil, fmt.Errorf("capture migration directory: %w", err)
	}
	names, err := atlasmigrateimport.SumFileNames(snapshot, format)
	if err != nil {
		return nil, fmt.Errorf("capture migration directory: %w", err)
	}
	result, hashed, err := migratesum.VerifyAtlasFilesHashed(snapshot, names)
	if err != nil {
		return nil, fmt.Errorf("migration directory checksum verification failed: %w", err)
	}
	if hashed && !result.OK() {
		return nil, fmt.Errorf("migration directory checksum verification failed:\n%s", result.Describe())
	}
	return snapshot, nil
}

// replayView is the Atlas-layout view of a captured migration directory that a
// replay runs, with the options it runs under.
func replayView(
	snapshot fs.FS, display string, format atlasmigrateimport.Format,
) (fs.FS, []migrationreplay.SnapshotOption, error) {
	if nativeLayout(format) {
		return snapshot, nil, nil
	}
	loaded, err := atlasmigrateimport.LoadFS(snapshot, display, format)
	if err != nil {
		return nil, nil, fmt.Errorf("read migration directory as %s: %w", format, err)
	}
	converted, err := migrationsnapshot.Capture(loaded.FS())
	if err != nil {
		return nil, nil, fmt.Errorf("capture converted migration directory: %w", err)
	}
	var options []migrationreplay.SnapshotOption
	// A golang-migrate directory replays the way apply runs it.
	if format.TransactionOwner() == lintext.TransactionOwnerFile {
		options = append(options, migrationreplay.OwnTransactions())
	}
	return converted, options, nil
}

// MigrationReplaySource captures the set's migration directory in its layout,
// runs validate over it where set, and returns the Atlas-layout view a replay
// runs, with that replay's options. A snapshot [Set.PrepareMigrationSource]
// captured is used as it was validated there.
func (s Set) MigrationReplaySource(validate func(fs.FS) error) (fs.FS, []migrationreplay.SnapshotOption, error) {
	snapshot := s.migrationSnapshot
	if snapshot == nil {
		var err error
		snapshot, err = s.captureMigrationSource()
		if err != nil {
			return nil, nil, err
		}
		if validate != nil {
			if err := validate(snapshot); err != nil {
				return nil, nil, err
			}
		}
	}
	return replayView(snapshot, s.Sources[0].Raw, s.Sources[0].DirFormat)
}
