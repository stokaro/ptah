package sqlident

import (
	"slices"
	"strings"
)

// DeclaredName returns the name of declared that name reaches: the same name,
// or else the only one that differs from it in letter case alone. Two such
// names leave no answer, because an engine that holds both keeps them apart.
//
// The reader that writes a reference as the declaration spells it and the
// check that refuses a reference to nothing both ask here. A check that took
// either of two candidates would pass a name the reader left alone, and the
// renderer would find no column under it.
func DeclaredName(declared []string, name string) (string, bool) {
	if slices.Contains(declared, name) {
		return name, true
	}
	var reached string
	found := false
	for _, candidate := range declared {
		if !strings.EqualFold(candidate, name) {
			continue
		}
		if found {
			return "", false
		}
		reached, found = candidate, true
	}
	return reached, found
}
