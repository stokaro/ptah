package dbtest

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	yaml "go.yaml.in/yaml/v3"

	"ptah.run/internal/dbtestfiles"
)

// caseFile is the top-level YAML document shape: a single cases: list.
type caseFile struct {
	Cases []Case `yaml:"cases"`
}

// ParseCases parses YAML containing a top-level cases: list and validates the
// result. Every ---separated document in the input is decoded and its cases are
// concatenated, so a multi-document file contributes all of its cases rather
// than silently only the first. Unknown fields are rejected so typos in step or
// assertion keys surface as errors rather than being silently ignored. Empty
// input yields no cases and no error.
func ParseCases(data []byte) ([]Case, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)

	var cases []Case
	for {
		var file caseFile
		err := dec.Decode(&file)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("parse test cases: %w", err)
		}
		cases = append(cases, file.Cases...)
	}
	if err := validateCases(cases); err != nil {
		return nil, err
	}
	return cases, nil
}

// LoadCases reads every *.yaml and *.yml file in dir (non-recursively), parses
// each as a [ParseCases] document, and returns the concatenated cases. Files are
// processed in lexical order by name so runs are deterministic.
func LoadCases(dir string) ([]Case, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read test-case directory %s: %w", dir, err)
	}

	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if !dbtestfiles.IsYAML(entry.Name()) {
			continue
		}
		names = append(names, entry.Name())
	}
	sort.Strings(names)

	var cases []Case
	var origins []string
	for _, name := range names {
		path := filepath.Join(dir, name)
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read test-case file %s: %w", path, err)
		}
		parsed, err := ParseCases(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		cases = append(cases, parsed...)
		for range parsed {
			origins = append(origins, name)
		}
	}
	// Deliberately not wrapped with the per-file prefix above: the union error
	// already names both colliding files, and a prefix would read as
	// `b.yaml: duplicate test case "dup" in a.yaml and b.yaml`.
	if err := validateUniqueCaseNames(cases, origins); err != nil {
		return nil, err
	}
	return cases, nil
}

// LoadCasesOfKind reads the test cases of one kind from dir, accepting both the
// native YAML documents [LoadCases] reads and Atlas-format `*.test.hcl` files.
//
// The kind is explicit rather than inferred because Atlas labels each case with
// it and the two are not interchangeable: a `test "migrate"` case drives the
// migration directory to a version, which a schema test run must not do. Native
// YAML cases carry no kind and are returned for either.
// Options reach the Atlas reader, so a caller that knows the address the cases
// will run against supplies it here and `self.dev_url` resolves. A caller that
// does not is not penalized: a document referring to `self.dev_url` is refused
// rather than resolved to an empty string, which is the same fail-closed rule
// the option itself documents.
func LoadCasesOfKind(dir string, kind AtlasTestKind, options ...AtlasTestOption) ([]Case, error) {
	paths, err := caseDocuments(dir)
	if err != nil {
		return nil, err
	}
	return loadDocuments(paths, kind, filepath.Base, options)
}

// LoadCasePaths reads files and directories in argument order as one run.
// A directory contributes its test documents in lexical order. An explicit
// path must name a test document, even when other paths supply cases.
func LoadCasePaths(paths []string, kind AtlasTestKind, options ...AtlasTestOption) ([]Case, error) {
	var documents []string
	for _, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			return nil, fmt.Errorf("read test-case path %s: %w", path, err)
		}
		if info.IsDir() {
			children, err := caseDocuments(path)
			if err != nil {
				return nil, err
			}
			documents = append(documents, children...)
			continue
		}
		if !info.Mode().IsRegular() || !testDocument(path) {
			return nil, fmt.Errorf("%s is not a test document. Name a .test.hcl, .yaml or .yml file", path)
		}
		documents = append(documents, path)
	}
	display := filepath.Base
	if len(paths) > 1 {
		display = func(path string) string { return path }
	}
	return loadDocuments(documents, kind, display, options)
}

func testDocument(name string) bool {
	return dbtestfiles.IsYAML(name) || dbtestfiles.IsAtlas(name)
}

func caseDocuments(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read test-case directory %s: %w", dir, err)
	}
	paths := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && testDocument(entry.Name()) {
			paths = append(paths, filepath.Join(dir, entry.Name()))
		}
	}
	return paths, nil
}

func loadDocuments(paths []string, kind AtlasTestKind, display func(string) string, options []AtlasTestOption) ([]Case, error) {
	var cases []Case
	var origins []string
	for _, path := range paths {
		name := display(path)
		parsed, err := readDocument(path, name, kind, options)
		if err != nil {
			return nil, err
		}
		for i := range parsed {
			for _, step := range parsed[i].allSteps() {
				if step.Script != nil {
					step.Script.resolveFile(filepath.Dir(path))
				}
			}
			if kind == AtlasTestKindPlan || kind == AtlasTestKindScript {
				if parsed[i].Atlas == nil {
					parsed[i].Atlas = &AtlasBindings{}
				}
				parsed[i].Atlas.dir = filepath.Dir(path)
			}
			origins = append(origins, name)
		}
		cases = append(cases, parsed...)
	}
	// A name can occur in two kinds. Check only the cases that will run.
	if err := validateUniqueCaseNames(cases, origins); err != nil {
		return nil, err
	}
	return cases, nil
}

func readDocument(path, name string, kind AtlasTestKind, options []AtlasTestOption) ([]Case, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read test-case file %s: %w", path, err)
	}
	var parsed []Case
	if dbtestfiles.IsAtlas(path) {
		parsed, err = ParseAtlasTestCases(data, name, kind, append([]AtlasTestOption{WithAtlasTestDir(filepath.Dir(path))}, options...)...)
	} else {
		parsed, err = ParseCases(data)
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return parsed, nil
}
