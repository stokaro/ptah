package projectconfig

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

	"ptah.run/internal/atlasprojectpath"
)

// LoadOptions selects project config files and the env read from them.
type LoadOptions struct {
	// Context governs Atlas data-source evaluation. A nil context uses
	// context.Background.
	Context context.Context
	// PtahPath is a required YAML file when set. An empty path discovers the
	// optional conventional ptah.yaml.
	PtahPath string
	// AtlasPath is a required HCL file when set. An empty path discovers the
	// optional conventional atlas.hcl.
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
// documented precedence: a named file wins over discovery, and Atlas wins
// when both are named or both are discovered.
func Load(opts LoadOptions) (Config, error) {
	configs, err := LoadCollection(opts)
	if err != nil {
		return Config{}, err
	}
	return singularAtlasConfig(configs, opts.EnvName, opts.Verb)
}

// LoadCollection reads Ptah and Atlas project config files and returns every
// selected Atlas instance merged with the Ptah config.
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

	ptah, err := loadPtahFile(ptahPath, opts.EnvName, ptahSource, allowUnmatchedPtahEnv)
	if err != nil {
		return nil, err
	}
	atlasSource := discoveredAtlasConfig
	if opts.AtlasPath != "" {
		atlasSource = explicitAtlasConfig
	}
	atlas, err := loadAtlasFileCollection(atlasPath, AtlasLoadOptions{
		Context:           opts.Context,
		EnvName:           opts.EnvName,
		Vars:              opts.AtlasVars,
		Verb:              opts.Verb,
		AllowUnmatchedEnv: true,
	}, atlasSource)
	if err != nil {
		return nil, err
	}
	if err := requireProjectEnv(opts.EnvName, ptah, atlas[0]); err != nil {
		return nil, err
	}
	configs := make([]Config, len(atlas))
	ptahWins := opts.PtahPath != "" && opts.AtlasPath == ""
	for i := range atlas {
		if ptahWins {
			configs[i] = Merge(atlas[i], ptah)
		} else {
			configs[i] = Merge(ptah, atlas[i])
		}
		if !ptahWins || !ptah.presence.has(fieldMigrationDir) {
			recordAtlasMigrationDir(opts.Context, atlas[i], filepath.Dir(atlasPath))
		}
	}
	return configs, nil
}

func requireProjectEnv(envName string, configs ...Config) error {
	if envName == "" {
		return nil
	}
	var files []string
	for _, config := range configs {
		if config.EnvName == envName {
			return nil
		}
		if config.sourceFile != "" {
			files = append(files, config.sourceFile)
		}
	}
	if len(files) == 0 {
		return nil
	}
	return fmt.Errorf("project env %q not found in %s", envName, strings.Join(files, ", "))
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
