package root_test

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/root"
)

// versionedJSON is a command line for every native command whose JSON document
// starts with contract_version and command. None of them needs a server, and
// each has to print its own document rather than the one of a failed run.
var versionedJSON = map[string][]string{
	"db capabilities":    {"--db-url", "sqlite://t.db", "--format", "json"},
	"db vulnerabilities": {"--db-url", "sqlite://t.db", "--advisory-source", "bundled", "--format", "json"},
	"migrations down":    {"--db-url", "sqlite://t.db", "--migrations-dir", "migrations", "--target", "0", "--dry-run", "--format=json"},
	"migrations drift":   {"--db-url", "sqlite://t.db", "--migrations-dir", "migrations", "--shadow-db", "sqlite://shadow.db", "--format=json"},
	"migrations lint":    {"--format", "json"},
	"migrations log":     {"--db-url", "sqlite://t.db", "--format=json"},
	"migrations status":  {"--db-url", "sqlite://t.db", "--migrations-dir", "migrations", "--format=json"},
	"migrations up":      {"--db-url", "sqlite://t.db", "--migrations-dir", "migrations", "--dry-run", "--format=json"},
	"schema apply":       {"--db-url", "sqlite://t.db", "--schema-file", "s.sql", "--dry-run", "--format=json"},
	"schema drift":       {"--db-url", "sqlite://t.db", "--schema-file", "s.sql", "--format", "json"},
	"schema lineage":     {"--schema-file", "s.sql", "--dialect", "sqlite", "--format", "json"},
	"schema plan":        {"--db-url", "sqlite://t.db", "--schema-file", "s.sql", "--output", "plan.json", "--format=json"},
	"schema security":    {"--db-url", "sqlite://t.db", "--format", "json"},
	"sql lint":           {"s.sql", "--format", "json"},
}

// The reasons a JSON mode is not in versionedJSON.
const (
	otherContract = "the document has a version of its own in another field or package"
	modelDocument = "the document is the schema model or a schema of it, and not a report"
	sideFile      = "the JSON goes to a file beside the migration"
	rolloutState  = "the run needs several databases; internal/cli/migraterollout checks the fields"
	embeddingRun  = "the run needs an embedding run on PostgreSQL; integration/inference_catchup_waiting_e2e_test.go checks the fields"
	noContract    = "the document has no versioned contract"
)

// unversionedJSON names every other native command with a JSON mode, with the
// reason it is an exception. A command leaves this list when its document gets
// the two fields, and no new report belongs in it.
var unversionedJSON = map[string]string{
	"assist context":            noContract,
	"assist explain":            noContract,
	"assist provider list":      noContract,
	"assist provider test":      noContract,
	"assist sessions delete":    noContract,
	"assist sessions list":      noContract,
	"assist sessions prune":     noContract,
	"assist sessions show":      noContract,
	"db verify":                 noContract,
	"inference catchup":         embeddingRun,
	"inference describe":        noContract,
	"inference probe":           noContract,
	"inference status":          noContract,
	"migrations generate":       sideFile,
	"migrations plan":           noContract,
	"migrations pull":           noContract,
	"migrations push":           noContract,
	"migrations rollout plan":   rolloutState,
	"migrations rollout resume": rolloutState,
	"migrations rollout run":    rolloutState,
	"migrations test":           noContract,
	"oci capabilities":          noContract,
	"oci inspect":               noContract,
	"oci referrers":             noContract,
	"oci reindex":               noContract,
	"oci resolve":               noContract,
	"oci tags":                  noContract,
	"oci verify":                noContract,
	"project adopt":             noContract,
	"project inspect":           noContract,
	"providers check":           otherContract,
	"providers install":         otherContract,
	"providers list":            otherContract,
	"schema annotations":        modelDocument,
	"schema diff":               otherContract,
	"schema inspect":            modelDocument,
	"schema pull":               noContract,
	"schema push":               noContract,
	"schema test":               noContract,
}

// printsJSON reports whether a command has a flag that selects a JSON document.
func printsJSON(cmd *cobra.Command) bool {
	flag := cmd.Flags().Lookup("format")
	return flag != nil && strings.Contains(flag.Usage, "json")
}

// jsonCommands lists every command of the native tree that prints JSON.
func jsonCommands(cmd *cobra.Command) []string {
	var names []string
	for _, child := range cmd.Commands() {
		names = append(names, jsonCommands(child)...)
	}
	if cmd.HasParent() && cmd.Runnable() && printsJSON(cmd) {
		names = append(names, strings.TrimPrefix(cmd.CommandPath(), "ptah "))
	}
	slices.Sort(names)
	return names
}

// A command that gains a JSON mode joins one of the two lists, so a new report
// without a version is a decision somebody wrote down.
func TestJSONModes_AreVersionedOrNamedExceptions(t *testing.T) {
	c := qt.New(t)
	listed := slices.Concat(slices.Collect(maps.Keys(versionedJSON)), slices.Collect(maps.Keys(unversionedJSON)))
	slices.Sort(listed)

	c.Assert(listed, qt.DeepEquals, jsonCommands(root.NewRootCommand()))
}

// A reader decides by these two fields whether it knows the document, so every
// versioned report carries them, and the command is the one that was run.
func TestVersionedJSON_CarriesVersionAndCommand(t *testing.T) {
	for _, command := range slices.Sorted(maps.Keys(versionedJSON)) {
		t.Run(command, func(t *testing.T) {
			c := qt.New(t)
			inFixtureProject(c)

			stdout, stderr, _ := runRoot(c, slices.Concat(strings.Fields(command), versionedJSON[command])...)

			var document map[string]any
			c.Assert(json.Unmarshal([]byte(stdout), &document), qt.IsNil, qt.Commentf("%s%s", stdout, stderr))
			c.Assert(document["command"], qt.Equals, command)
			c.Assert(document["contract_version"], qt.Satisfies, func(version any) bool {
				number, ok := version.(float64)
				return ok && number >= 1
			})
			_, failed := document["error"]
			c.Assert(failed, qt.IsFalse, qt.Commentf("%s", stdout))
		})
	}
}
