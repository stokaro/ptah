package atlas

import (
	"errors"

	"github.com/spf13/cobra"

	"ptah.run/internal/atlasargs"
	"ptah.run/internal/cli/atlas/internal/atlaslint"
	"ptah.run/internal/migrationlintreport"
	"ptah.run/migration/migrationfile"
)

// Resolve on a copy so a second virtual directory does not displace --dir.
func (project atlasProject) publishedLintFiles(cmd *cobra.Command, ref string, current atlasDirCapture, sources map[int64]atlaslint.MigrateLintSource) (map[string]bool, error) {
	if err := atlasargs.RequireDirScheme(ref); err != nil {
		return nil, err
	}
	dir, err := project.resolveMigrationDirFlag(cmd.Context(), ref)
	if err != nil {
		return nil, err
	}
	source, err := project.captureLocal(dir)
	if err != nil {
		return nil, err
	}
	prior, err := captureAtlasDirSource(source.FileSystem, current.format)
	if err != nil {
		return nil, err
	}
	covered, err := prior.coveredNames()
	if err != nil {
		return nil, err
	}
	integrity, err := atlaslint.InspectMigrateLintIntegrity(prior.gateFS(), covered)
	if err != nil {
		return nil, err
	}
	if integrity.Failed() {
		return nil, errors.New(integrity.Error)
	}
	names, err := migrationlintreport.PublishedFiles(prior.gateFS(), current.gateFS())
	if err != nil || sources == nil {
		return names, err
	}
	// Compare originals before translating the result to the names used by replay.
	converted, err := current.migrationFS("lint")
	if err != nil {
		return nil, err
	}
	files, err := migrationfile.Discover(converted, migrationfile.DirFormatAtlas)
	if err != nil {
		return nil, err
	}
	published := make(map[string]bool)
	for _, file := range files {
		published[file.Path] = names[sources[file.Version].Name]
	}
	return published, nil
}
