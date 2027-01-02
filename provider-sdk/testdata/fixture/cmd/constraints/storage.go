package main

import (
	"maps"
	"os"
	"slices"
	"strings"
)

func indexStorage() bool { return os.Getenv("FIXTURE_INDEX_STORAGE") == "true" }

// canonicalStorageParameters spells an index's settings as the fixture keeps
// them: the names in lower case, and a number without leading zeros.
func canonicalStorageParameters(declared map[string]string) map[string]string {
	if len(declared) == 0 {
		return nil
	}
	canonical := make(map[string]string, len(declared))
	for name, value := range declared {
		if trimmed := strings.TrimLeft(value, "0"); trimmed != "" {
			value = trimmed
		}
		canonical[strings.ToLower(name)] = value
	}
	return canonical
}

// storageComment opens the comment that keeps an index's settings.
const storageComment = " /* storage "

// writeStorageParameters is the comment of an index's settings, by name, or
// empty for an index without any.
func writeStorageParameters(declared map[string]string) string {
	canonical := canonicalStorageParameters(declared)
	if !indexStorage() || len(canonical) == 0 {
		return ""
	}
	settings := make([]string, 0, len(canonical))
	for _, name := range slices.Sorted(maps.Keys(canonical)) {
		settings = append(settings, name+"="+canonical[name])
	}
	return storageComment + strings.Join(settings, " ") + " */"
}

// readStorageParameters reads the settings back from the statement SQLite
// keeps for an index, or nil.
func readStorageParameters(statement string) map[string]string {
	_, rest, found := strings.Cut(statement, storageComment)
	if !found {
		return nil
	}
	text, _, _ := strings.Cut(rest, " */")
	settings := make(map[string]string)
	for setting := range strings.FieldsSeq(text) {
		name, value, _ := strings.Cut(setting, "=")
		settings[name] = value
	}
	return settings
}
