package projectconfig

import (
	"context"
	"path/filepath"

	"ptah.run/internal/atlasprojectpath"
)

// LoadOptions selects project config files and the env read from them.
type LoadOptions struct {
	// Context governs Atlas data-source evaluation. A nil context uses
	// context.Background.
	Context   context.Context
	PtahPath  string
	AtlasPath string
	// EnvName names the env selected from both files. An empty EnvName selects
	// none, however many envs the files declare, so the result holds their
	// top-level settings alone; [Config.DeclaredEnvs] lists the envs either
	// way.
	EnvName   string
	AtlasVars []string
	// Verb names the command doing the load, so a refusal can say which one
	// cannot take a collection env. Empty leaves the sentence general.
	Verb string
}

// Load reads Ptah and Atlas project config files and merges them with the
// documented precedence: atlas.hcl beats ptah.yaml. An explicit PtahPath is
// required to exist; an empty PtahPath uses the optional conventional
// ./ptah.yaml path.
func Load(opts LoadOptions) (Config, error) {
	configs, err := LoadCollection(opts)
	if err != nil {
		return Config{}, err
	}
	return singularAtlasConfig(configs, opts.EnvName, opts.Verb)
}

// LoadCollection reads Ptah and Atlas project config files and returns every
// selected Atlas instance merged over the Ptah config.
func LoadCollection(opts LoadOptions) ([]Config, error) {
	ptahPath := opts.PtahPath
	if ptahPath == "" {
		ptahPath = PtahFileName
	}
	atlasPath := opts.AtlasPath
	if atlasPath == "" {
		atlasPath = AtlasFileName
	}

	ptahSource := discoveredPtahConfig
	if opts.PtahPath != "" {
		ptahSource = explicitPtahConfig
	}

	ptah, err := loadPtahFile(ptahPath, opts.EnvName, ptahSource)
	if err != nil {
		return nil, err
	}
	atlas, err := LoadAtlasFileCollectionWithOptions(atlasPath, AtlasLoadOptions{
		Context: opts.Context,
		EnvName: opts.EnvName,
		Vars:    opts.AtlasVars,
		Verb:    opts.Verb,
	})
	if err != nil {
		return nil, err
	}
	configs := make([]Config, len(atlas))
	for i := range atlas {
		configs[i] = Merge(ptah, atlas[i])
		recordAtlasMigrationDir(opts.Context, atlas[i], filepath.Dir(atlasPath))
	}
	return configs, nil
}

// recordAtlasMigrationDir reports a local migration.dir that atlas.hcl
// declared, which a caller resolves against atlasDir. A rendered or remote
// directory, such as data.template_dir, has no path on disk to resolve.
func recordAtlasMigrationDir(ctx context.Context, atlas Config, atlasDir string) {
	dir := atlas.Migration.Dir
	if !atlas.presence.has(fieldMigrationDir) || dir == "" {
		return
	}
	if _, rendered := atlas.migrationDirectories[dir]; rendered {
		return
	}
	atlasprojectpath.RecordMigrationDir(ctx, dir, atlasDir)
}
