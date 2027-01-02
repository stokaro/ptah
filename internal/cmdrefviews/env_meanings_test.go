package cmdrefviews_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/cmdrefviews"
	"ptah.run/internal/envbinding"
)

func sharedFlagReadings() map[string]string {
	readings := make(map[string]map[string]map[string]bool)
	var walk func(*cobra.Command)
	walk = func(cmd *cobra.Command) {
		cmd.LocalFlags().VisitAll(func(flag *pflag.Flag) {
			name, bound := envbinding.Of("PTAH", flag)
			if !bound {
				return
			}
			kind := flag.Value.Type()
			usage, _, _ := strings.Cut(flag.Usage, " [env:")
			if readings[name] == nil {
				readings[name] = make(map[string]map[string]bool)
			}
			if readings[name][kind] == nil {
				readings[name][kind] = make(map[string]bool)
			}
			readings[name][kind][flag.Name+" "+usage] = true
		})
		for _, child := range cmd.Commands() {
			walk(child)
		}
	}
	walk(root.NewRootCommand())
	walk(cmdrefviews.Compat(atlascompatpolicy.Full()))
	reviewed := make(map[string]string)
	for name, types := range readings {
		var kinds []string
		n := 0
		for kind, usages := range types {
			n += len(usages)
			kinds = append(kinds, fmt.Sprintf("%s:%d", kind, len(usages)))
		}
		if n > 1 {
			slices.Sort(kinds)
			reviewed[name] = strings.Join(kinds, ", ")
		}
	}
	return reviewed
}

// TestVariableMeanings requires review when a command introduces a new flag
// type or a distinct description under a variable another flag already reads.
// Different help text can describe the same input on different commands.
func TestVariableMeanings(t *testing.T) {
	c := qt.New(t)
	// Each entry lists the types and distinct flag descriptions that use
	// this variable. Review any new reading against all commands sharing it.
	c.Assert(sharedFlagReadings(), qt.DeepEquals, map[string]string{
		"PTAH_ACTOR":                  "string:2",
		"PTAH_ACTOR_ORIGIN":           "string:2",
		"PTAH_ADVISORY_SOURCE":        "string:2",
		"PTAH_ALLOW_DESTRUCTIVE":      "bool:3",
		"PTAH_ALLOW_DIRTY":            "bool:2",
		"PTAH_ALLOW_PROD":             "bool:2",
		"PTAH_ARCHIVE_FORMAT":         "string:2",
		"PTAH_ATLAS_ENV":              "string:2",
		"PTAH_ATTACH":                 "bool:2",
		"PTAH_BACKUP":                 "stringArray:2",
		"PTAH_BASE":                   "string:2",
		"PTAH_BASELINE":               "string:2",
		"PTAH_CHECK":                  "bool:2",
		"PTAH_CHECKS":                 "string:2",
		"PTAH_CONFIG":                 "string:3",
		"PTAH_CONNECT_TIMEOUT":        "string:4",
		"PTAH_DB_URL":                 "string:13, stringArray:1",
		"PTAH_DESCRIPTION":            "string:2",
		"PTAH_DEV_URL":                "string:21",
		"PTAH_DIALECT":                "string:11, stringArray:2, stringSlice:1",
		"PTAH_DIR":                    "string:4",
		"PTAH_DIR_FORMAT":             "string:6",
		"PTAH_DISABLE":                "stringArray:2",
		"PTAH_DRY_RUN":                "bool:14",
		"PTAH_EDIT":                   "bool:8",
		"PTAH_EDITOR":                 "string:2",
		"PTAH_ENV":                    "string:2",
		"PTAH_EXCLUDE":                "stringArray:16",
		"PTAH_EXCLUDE_TABLES":         "string:1, stringSlice:1",
		"PTAH_EXEC_ORDER":             "string:2",
		"PTAH_EXIT_CODE":              "bool:3",
		"PTAH_FAIL_ON":                "string:2",
		"PTAH_FILE":                   "string:3, stringArray:2, stringSlice:1",
		"PTAH_FORCE":                  "bool:4",
		"PTAH_FORMAT":                 "string:14",
		"PTAH_FROM":                   "string:1, stringArray:1, stringSlice:2",
		"PTAH_GIT_BASE":               "string:2",
		"PTAH_IGNORE":                 "stringArray:3",
		"PTAH_IGNORE_EXTENSION":       "stringArray:2",
		"PTAH_INCLUDE":                "stringArray:14",
		"PTAH_JSON":                   "bool:7",
		"PTAH_LATEST":                 "uint:2",
		"PTAH_LIMIT":                  "uint64:2",
		"PTAH_LINT_CONFIG":            "string:2",
		"PTAH_LOCK_NAME":              "string:2",
		"PTAH_LOCK_TIMEOUT":           "duration:4, string:6",
		"PTAH_LS_LATEST":              "bool:2",
		"PTAH_MAX_TOOL_CALLS":         "int:2",
		"PTAH_MIGRATIONS_DIR":         "string:14",
		"PTAH_MIGRATIONS_ENGINE":      "string:2",
		"PTAH_MIGRATION_LOCK_TIMEOUT": "string:2",
		"PTAH_MYSQLDUMP_TO":           "string:2",
		"PTAH_NAME":                   "string:5",
		"PTAH_OUTPUT":                 "string:10",
		"PTAH_PATH":                   "string:2",
		"PTAH_PG_DUMP_TO":             "string:2",
		"PTAH_PLAN":                   "string:3",
		"PTAH_PROTECTED_TABLE":        "stringArray:4",
		"PTAH_PROVIDER_PROFILE":       "string:3",
		"PTAH_PUSH_VERSION":           "string:2",
		"PTAH_QUALIFIER":              "string:3",
		"PTAH_REASON":                 "string:2",
		"PTAH_REPLAY":                 "bool:2",
		"PTAH_REPORT":                 "string:3",
		"PTAH_RESUME":                 "string:2",
		"PTAH_REVISIONS_SCHEMA":       "string:4",
		"PTAH_REVISION_FORMAT":        "string:2",
		"PTAH_ROLLBACK_PLAN":          "bool:2",
		"PTAH_ROOT_DIR":               "string:5, stringArray:9",
		"PTAH_RUN":                    "string:4",
		"PTAH_RUN_ID":                 "string:2",
		"PTAH_RUN_REFERENCE":          "string:2",
		"PTAH_SCHEMA":                 "string:1, stringArray:1, stringSlice:9",
		"PTAH_SCHEMAS":                "string:8, stringSlice:1",
		"PTAH_SCHEMA_CMD":             "string:4",
		"PTAH_SCHEMA_FILE":            "stringArray:11",
		"PTAH_SCHEMA_FORMAT":          "string:2",
		"PTAH_SEEDS_DIR":              "string:2",
		"PTAH_SERVER_VERSION":         "string:2",
		"PTAH_SHADOW_DB":              "string:7",
		"PTAH_SHORT":                  "bool:2",
		"PTAH_SKIP_CHECKS":            "bool:3",
		"PTAH_SKIP_LINT":              "bool:2",
		"PTAH_SKIP_LOCK":              "bool:2",
		"PTAH_TAG":                    "string:1, stringArray:2",
		"PTAH_TITLE":                  "string:2",
		"PTAH_TO":                     "stringArray:2, stringSlice:2",
		"PTAH_TO_TAG":                 "string:2",
		"PTAH_TO_VERSION":             "string:3",
		"PTAH_TRACE":                  "bool:2",
		"PTAH_TRUST_REPLAY_SQL":       "bool:2",
		"PTAH_TX_MODE":                "string:5",
		"PTAH_URL":                    "string:10, stringArray:1, stringSlice:1",
		"PTAH_VAR":                    "<name>=<value>:1, stringArray:3",
		"PTAH_VERBOSE":                "bool:2",
		"PTAH_VERIFY_SUM":             "bool:6",
		"PTAH_VERSION":                "string:7, stringArray:2",
		"PTAH_WEBHOOK":                "string:2",
		"PTAH_WORKSPACE":              "string:2",
	})
}

func TestVariableBindingsByCommand(t *testing.T) {
	native := root.NewRootCommand()
	compat := cmdrefviews.Compat(atlascompatpolicy.Full())
	for _, test := range []struct {
		tree                 *cobra.Command
		path, flag, variable string
	}{
		{native, "migrations lint", "latest", "PTAH_LATEST"},
		{native, "migrations up", "limit", "PTAH_LIMIT"},
		{native, "migrations down", "limit", "PTAH_LIMIT"},
		{native, "migrations show", "version", "PTAH_VERSION"},
		{native, "migrations push", "tag", "PTAH_TAG"},
		{native, "migrations lint", "format", "PTAH_FORMAT"},
		{native, "schema approve", "plan", "PTAH_PLAN"},
		{native, "schema diff", "to", "PTAH_TO"},
		{compat, "migrate lint", "latest", "PTAH_LATEST"},
		{compat, "migrate ls", "latest", "PTAH_LS_LATEST"},
		{compat, "migrate down", "plan", "PTAH_ROLLBACK_PLAN"},
		{compat, "migrate import", "from", "PTAH_IMPORT_DIRECTORY"},
		{compat, "migrate import", "to", "PTAH_IMPORT_DESTINATION"},
		{compat, "schema push", "version", "PTAH_PUSH_VERSION"},
		{compat, "schema apply", "plan", "PTAH_PLAN"},
		{compat, "schema stats inspect", "url", "PTAH_URL"},
		{compat, "schema stats inspect", "schema", "PTAH_SCHEMA"},
		{compat, "schema stats inspect", "include", "PTAH_INCLUDE"},
		{compat, "schema stats inspect", "exclude", "PTAH_EXCLUDE"},
		{compat, "schema validate", "dev-url", "PTAH_DEV_URL"},
	} {
		t.Run(test.tree.Name()+" "+test.path+" "+test.flag, func(t *testing.T) {
			c := qt.New(t)
			cmd, _, err := test.tree.Find(strings.Fields(test.path))
			c.Assert(err, qt.IsNil)
			flag := cmd.Flags().Lookup(test.flag)
			name, bound := envbinding.Of("PTAH", flag)
			c.Assert(bound, qt.IsTrue)
			c.Assert(name, qt.Equals, test.variable)
			c.Assert(flag.Usage, qt.Contains, "[env: "+test.variable+"]")
		})
	}
}

func TestCompatExplicitOnlyFlags(t *testing.T) {
	compat := cmdrefviews.Compat(atlascompatpolicy.Full())
	for _, test := range []struct{ path, flag string }{
		{"schema stats inspect", "format"},
		{"schema validate", "url"},
		{"migrate apply", "log"},
	} {
		t.Run(test.path+" "+test.flag, func(t *testing.T) {
			c := qt.New(t)
			cmd, _, err := compat.Find(strings.Fields(test.path))
			c.Assert(err, qt.IsNil)
			flag := cmd.Flags().Lookup(test.flag)
			c.Assert(flag, qt.IsNotNil)
			_, bound := envbinding.Of("PTAH", flag)
			c.Assert(bound, qt.IsFalse)
		})
	}
}
