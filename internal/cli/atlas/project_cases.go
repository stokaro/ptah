package atlas

import (
	"fmt"
	"maps"
	"path/filepath"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/cli/internal/testpaths"
	"ptah.run/internal/schemafile"
)

func projectPaths(flags atlasProjectFlagValues, sources []string) ([]string, error) {
	if len(sources) == 0 {
		return nil, nil
	}
	dir, err := atlasProjectConfigBaseDir(flags)
	if err != nil {
		return nil, err
	}
	paths := make([]string, 0, len(sources))
	for _, source := range sources {
		path, err := schemafile.LocalFilePath(source)
		if err != nil {
			return nil, fmt.Errorf("read project source: %w", err)
		}
		if !filepath.IsAbs(path) {
			path = filepath.Join(dir, path)
		}
		paths = append(paths, path)
	}
	return paths, nil
}

func caseVariables(flags atlasProjectFlagValues, test projectconfig.AtlasTests) ([]string, error) {
	supplied, err := atlashcl.ParseVarOverrides(flags.vars)
	if err != nil {
		return nil, err
	}
	values := maps.Clone(test.Variables)
	for name := range supplied {
		delete(values, name)
	}
	defaults, err := atlasSchemaTestScopedVars(values)
	if err != nil {
		return nil, err
	}
	return append(defaults, flags.vars...), nil
}

// Keep test variables separate from a schema source's own scoped variables.
func (project *atlasVerbArgs) configuredTests(group string, tail []string) ([]string, error) {
	test, found := project.project.TestCases[group]
	if !found {
		return tail, nil
	}
	if len(test.Variables) > 0 {
		vars, err := caseVariables(project.projectFlags, test)
		if err != nil {
			return nil, err
		}
		project.context = testpaths.WithVars(project.context, vars)
	}
	if len(tail) != 0 {
		return tail, nil
	}
	paths, err := projectPaths(project.projectFlags, test.Sources)
	if err != nil {
		return nil, err
	}
	for _, path := range paths {
		tail = append(tail, "--dir", path)
	}
	return tail, nil
}
