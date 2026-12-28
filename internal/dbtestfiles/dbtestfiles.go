// Package dbtestfiles keeps the test commands and the agent's scoped reader
// in agreement about which files and case names belong to a suite.
package dbtestfiles

import (
	"fmt"
	"path/filepath"
	"strings"
)

// IsYAML reports whether a file can hold native cases.
func IsYAML(name string) bool {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".yaml", ".yml":
		return true
	}
	return false
}

// IsAtlas distinguishes Atlas test files from schema definitions ending in .hcl.
func IsAtlas(name string) bool {
	return strings.HasSuffix(strings.ToLower(name), ".test.hcl")
}

type origin struct{ name, file string }

// Names indexes cases of one kind in one directory.
type Names map[string]origin

// Add rejects a repeated name. File may be empty for Go-authored cases.
// Include both raw names when only the trimmed names match.
func (names Names) Add(name, file string) error {
	key := strings.TrimSpace(name)
	first, seen := names[key]
	if !seen {
		names[key] = origin{name, file}
		return nil
	}
	where := ""
	if file != "" && first.file != "" {
		where = fmt.Sprintf(" in %s and %s", first.file, file)
	}
	if first.name == name {
		return fmt.Errorf("duplicate test case %q%s", name, where)
	}
	return fmt.Errorf("duplicate test case %q%s: %q and %q differ only in surrounding whitespace",
		key, where, first.name, name)
}
