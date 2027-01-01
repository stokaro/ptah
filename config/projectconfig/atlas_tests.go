package projectconfig

import (
	"fmt"
	"maps"
	"slices"

	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/internal/atlasregistry"
)

// AtlasTests selects the files and default variables for one family of tests.
type AtlasTests struct {
	Sources   []string
	Variables map[string]string
}

func (cfg *Config) mergeTests(base, override Config) {
	source := base.TestCases
	if override.TestCases != nil {
		source = override.TestCases
	}
	cfg.TestCases = maps.Clone(source)
	for key, value := range cfg.TestCases {
		value.Sources = slices.Clone(value.Sources)
		value.Variables = maps.Clone(value.Variables)
		cfg.TestCases[key] = value
	}
	cfg.ScriptSources = slices.Clone(base.ScriptSources)
	if override.ScriptSources != nil {
		cfg.ScriptSources = slices.Clone(override.ScriptSources)
	}
	cfg.ScriptRepo = base.ScriptRepo
	if override.ScriptRepo != nil {
		cfg.ScriptRepo = override.ScriptRepo
	}
}

func (p atlasParser) parseTests(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	if len(block.Body.Blocks) == 0 && len(block.Body.Attributes) > 0 {
		cfg.TestCases = make(map[string]AtlasTests)
		return p.tolerateUnknownBlock("env", block)
	}
	for _, name := range sortedAttributeNames(block.Body.Attributes) {
		if err := p.tolerateUnknownAttr("env.test", name, block.Body.Attributes[name]); err != nil {
			return err
		}
	}
	cfg.TestCases = make(map[string]AtlasTests)
	for _, child := range block.Body.Blocks {
		if !slices.Contains([]string{"schema", "migrate", "script", "plan"}, child.Type) || len(child.Labels) > 1 || len(child.Body.Blocks) != 0 {
			return unsupportedBlock(child)
		}
		if _, duplicate := cfg.TestCases[child.Type]; duplicate {
			return fmt.Errorf("duplicate test.%s block at %s", child.Type, child.TypeRange)
		}
		for key, attr := range child.Body.Attributes {
			if key != "src" && key != "vars" {
				return unsupportedAttr(key, attr)
			}
		}
		sources, err := p.readTestSources(child)
		if err != nil {
			return err
		}
		vars, err := p.testVarsAttr(child.Body.Attributes["vars"])
		if err != nil {
			return err
		}
		cfg.TestCases[child.Type] = AtlasTests{Sources: sources, Variables: vars}
	}
	return nil
}

func (p atlasParser) readTestSources(block *hclsyntax.Block) ([]string, error) {
	attr := block.Body.Attributes["src"]
	if attr == nil {
		return nil, nil
	}
	sources, err := p.stringOrStringListAttr("src", attr)
	if err != nil {
		return nil, err
	}
	if len(sources) == 0 || slices.Contains(sources, "") {
		return nil, fmt.Errorf("%s.src requires at least one path at %s", block.Type, attr.NameRange)
	}
	return sources, nil
}

// parseScript reads an env `script` block: `src`, the script sources the script
// verbs run without --file, and `repo`, the repository `script push` writes and
// an `atlas://` source is read from.
func (p atlasParser) parseScript(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) > 0 || len(block.Body.Blocks) > 1 || (len(block.Body.Blocks) == 0 && block.Body.Attributes["src"] == nil) {
		return unsupportedBlock(block)
	}
	for _, name := range sortedAttributeNames(block.Body.Attributes) {
		if name != "src" {
			return unsupportedAttr(name, block.Body.Attributes[name])
		}
	}
	for _, nested := range block.Body.Blocks {
		if nested.Type != "repo" {
			return unsupportedBlock(nested)
		}
		repo, err := p.parseScriptRepo(nested)
		if err != nil {
			return err
		}
		cfg.ScriptRepo = repo
	}
	sources, err := p.readTestSources(block)
	cfg.ScriptSources = sources
	return err
}

func (p atlasParser) parseScriptRepo(block *hclsyntax.Block) (*ScriptRepo, error) {
	if len(block.Labels) > 0 {
		return nil, unsupportedBlock(block)
	}
	if len(block.Body.Blocks) > 0 {
		return nil, unsupportedBlock(block.Body.Blocks[0])
	}
	var repo ScriptRepo
	var storage RepoStorage
	for _, name := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[name]
		var err error
		switch name {
		case "name":
			repo.Name, err = p.stringAttr(name, attr)
		case "url", "backup":
			err = p.parseRepoStorageAttr(name, attr, &storage)
		default:
			err = unsupportedAttr(name, attr)
		}
		if err != nil {
			return nil, err
		}
	}
	if err := atlasregistry.ValidateStorage(storage.storage()); err != nil {
		return nil, fmt.Errorf("atlas.hcl env.script.repo at %s:%d: %w",
			block.TypeRange.Filename, block.TypeRange.Start.Line, err)
	}
	if storage.URL != "" || len(storage.Backups) > 0 {
		repo.Storage = &storage
	}
	return &repo, nil
}
