package lintnames

import (
	"slices"
	"strings"
)

var atlasAnalyzerRules = map[string][]string{
	"concurrent_index": {"locking/create-index", "transaction/concurrent-index"},
	"condrop": {
		"integrity/drop-foreign-key", "integrity/drop-check", "integrity/drop-primary-key",
		"integrity/drop-untyped-constraint",
	},
	"data_depend": {
		"correctness/immutable-calls-volatile", "data-dependent/add-not-null-column", "data-dependent/implicit-fill",
		"data-dependent/add-unique-index", "data-dependent/rebuild-index-as-unique",
		"data-dependent/set-not-null", "locking/set-not-null", "rewrite/set-not-null",
	},
	"destructive": {
		"data-dependent/alter-column-type", "dependency/drop-column-in-use",
		"destructive/clear-column", "destructive/delete-rows", "destructive/drop-column",
		"destructive/drop-object", "destructive/drop-partition", "destructive/drop-system-versioning",
		"destructive/drop-table", "destructive/remove-enum-value", "destructive/truncate-table",
		"integrity/drop-not-null", "security/disable-row-level-security", "security/no-force-row-level-security",
	},
	"incompatible": {"rollout/drop-column", "rollout/drop-table", "rollout/rename"},
	"non_linear":   {"file-form/out-of-order", "file-form/edited-migration"},
	"nestedtx":     {"transaction/explicit-transaction"},
}

// AtlasAnalyzerRules returns the Ptah rule names an Atlas analyzer selects in
// project policy and in an atlas:nolint directive.
func AtlasAnalyzerRules(name string) ([]string, bool) {
	rules, found := atlasAnalyzerRules[strings.ToLower(strings.TrimSpace(name))]
	return slices.Clone(rules), found
}
