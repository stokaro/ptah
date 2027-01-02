package root_test

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/root"
)

// projectEnvCommandPaths lists every native command that selects a project env
// and can therefore reach the atlas.hcl evaluator's
// `requires a default or --var name=value` diagnostic.
//
// The set is pinned rather than merely counted because the defect this test
// guards was per-command: eleven of the fourteen printed advice naming a flag
// they rejected, so a test exercising only the command in the bug report would
// have passed with thirteen still broken. A new entry here is a new command
// that must also answer --var.
var projectEnvCommandPaths = []string{
	"ptah db start",
	"ptah migrations checkpoint",
	"ptah migrations down",
	"ptah migrations drift",
	"ptah migrations edit",
	"ptah migrations generate",
	"ptah migrations lint",
	"ptah migrations log",
	"ptah migrations plan",
	"ptah migrations rebase",
	"ptah migrations repair",
	"ptah migrations rm",
	"ptah migrations set",
	"ptah migrations status",
	"ptah migrations tag",
	"ptah migrations test",
	"ptah migrations up",
	"ptah migrations validate",
	"ptah project adopt",
	"ptah project inspect",
	"ptah schema apply",
	"ptah schema compare",
	"ptah schema diff",
	"ptah schema drift",
	"ptah schema inspect",
	"ptah schema lineage",
	"ptah schema lint",
	"ptah schema plan",
	"ptah schema render",
	"ptah schema validate",
	"ptah viz",
}

// TestEveryProjectEnvCommandAcceptsVar holds every project-env command to the
// rule that it also accepts the flag its own diagnostic advises.
func TestEveryProjectEnvCommandAcceptsVar(t *testing.T) {
	c := qt.New(t)

	found := projectEnvCommands(root.NewRootCommand())
	paths := make([]string, 0, len(found))
	for path := range found {
		paths = append(paths, path)
	}
	sort.Strings(paths)

	// Reported before the per-command assertions so an added or removed
	// command is named rather than hidden behind a count.
	c.Assert(paths, qt.DeepEquals, projectEnvCommandPaths)

	for _, path := range paths {
		cmd := found[path]
		flag := cmd.Flags().Lookup(dbcli.ProjectVarFlagName)
		c.Assert(flag, qt.IsNotNil, qt.Commentf(
			"%s selects a project env but does not register --%s", path, dbcli.ProjectVarFlagName,
		))
		c.Assert(flag.Hidden, qt.IsFalse, qt.Commentf(
			"%s hides --%s, so --help does not list the flag the diagnostic advises", path, dbcli.ProjectVarFlagName,
		))
		c.Assert(flag.Value.Type(), qt.Equals, "stringArray", qt.Commentf(
			"%s must accept a repeatable --%s", path, dbcli.ProjectVarFlagName,
		))
	}
}

// TestSeedEnvIsNotAProjectEnv is the negative control for the rule above.
// `ptah seed --env` names the seed environment to apply, reads no project
// config, and can never print the variable diagnostic — so it must stay out of
// the annotated set and must not grow a --var it would ignore. Without this the
// rule could be satisfied by annotating every flag spelled --env.
func TestSeedEnvIsNotAProjectEnv(t *testing.T) {
	c := qt.New(t)

	seed := findCommand(root.NewRootCommand(), "ptah seed")
	c.Assert(seed, qt.IsNotNil)

	envFlag := seed.Flags().Lookup(dbcli.EnvFlagName)
	c.Assert(envFlag, qt.IsNotNil)
	c.Assert(envFlag.Annotations[dbcli.ProjectConfigEnvAnnotation], qt.IsNil)
	c.Assert(seed.Flags().Lookup(dbcli.ProjectVarFlagName), qt.IsNil)
}

// projectEnvCommands maps the full path of every command whose --env selects a
// project env to the command itself.
func projectEnvCommands(rootCmd *cobra.Command) map[string]*cobra.Command {
	found := make(map[string]*cobra.Command)
	walkCommands(rootCmd, func(cmd *cobra.Command) {
		flag := cmd.Flags().Lookup(dbcli.EnvFlagName)
		if flag == nil || flag.Annotations[dbcli.ProjectConfigEnvAnnotation] == nil {
			return
		}
		found[commandPath(cmd)] = cmd
	})
	return found
}

func findCommand(rootCmd *cobra.Command, path string) *cobra.Command {
	var match *cobra.Command
	walkCommands(rootCmd, func(cmd *cobra.Command) {
		if commandPath(cmd) == path {
			match = cmd
		}
	})
	return match
}

func walkCommands(cmd *cobra.Command, visit func(*cobra.Command)) {
	visit(cmd)
	for _, child := range cmd.Commands() {
		walkCommands(child, visit)
	}
}

func commandPath(cmd *cobra.Command) string {
	var parts []string
	for current := cmd; current != nil; current = current.Parent() {
		parts = append([]string{strings.Fields(current.Use)[0]}, parts...)
	}
	return strings.Join(parts, " ")
}

func TestNativeSchemaVariablesReachTheFile(t *testing.T) {
	const document = `variable "label" {
  type = string
}
schema "main" {}
table "accounts" {
  schema = schema.main
  column "id" {
    type = int
  }
  column "name" {
    type = text
    default = var.label
  }
}
`
	for _, test := range []struct {
		name             string
		args             []string
		outputGlob, want string
	}{
		{"inspect", []string{"schema", "inspect", "--schema-file", "schema.hcl", "--dev-url", "sqlite://dev.db"}, "", "accounts"},
		{"diff", []string{"schema", "diff", "--from", "sqlite://live.db", "--to", "file://schema.hcl", "--dev-url", "sqlite://dev.db"}, "", "accounts"},
		{"generate", []string{"migrations", "generate", "--db-url", "sqlite://live.db", "--schema-file", "schema.hcl", "--name", "accounts", "--migrations-dir", "migrations"}, filepath.Join("migrations", "*.up.sql"), "'example'"},
		{"plan", []string{"migrations", "plan", "--db-url", "sqlite://live.db", "--schema-file", "schema.hcl"}, "", "'example'"},
	} {
		for _, source := range []struct {
			name      string
			configure func(*testing.T, []string) []string
		}{
			{"flag", func(_ *testing.T, args []string) []string { return append(args, "--var", "label=example") }},
			{"environment", func(t *testing.T, args []string) []string { t.Setenv("PTAH_VAR", "label=example"); return args }},
		} {
			t.Run(test.name+"/"+source.name, func(t *testing.T) {
				c := qt.New(t)
				t.Chdir(t.TempDir())
				c.Assert(os.WriteFile("schema.hcl", []byte(document), 0o600), qt.IsNil)
				c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
				args := source.configure(t, test.args)
				stdout, stderr, code := runRoot(c, args...)
				c.Assert(code, qt.Equals, 0, qt.Commentf("%s\n%s", stdout, stderr))
				c.Assert(stdout, qt.Contains, "accounts")
				c.Assert(emittedSchema(c, stdout, test.outputGlob), qt.Contains, test.want)
			})
		}
	}
}

// A rejected number proves the evaluator saw the value. Dropping --var
// gives a missing-variable error. Dropping --env fails before parsing HCL.
// The input must fail before schema push can contact a registry.
func TestNativeSchemaFileFlagsReachTheEvaluator(t *testing.T) {
	c := qt.New(t)
	extras := map[string][]string{
		"ptah schema render":       {"--dialect", "sqlite"},
		"ptah schema validate":     {"--dialect", "sqlite"},
		"ptah schema inspect":      {"--dev-url", "sqlite://dev.db"},
		"ptah schema lint":         {"--dialect", "sqlite"},
		"ptah schema lineage":      {"--dialect", "sqlite"},
		"ptah schema compare":      {"--db-url", "sqlite://live.db"},
		"ptah schema drift":        {"--db-url", "sqlite://live.db"},
		"ptah schema plan":         {"--db-url", "sqlite://live.db", "--dry-run"},
		"ptah schema apply":        {"--db-url", "sqlite://live.db", "--dry-run"},
		"ptah schema push":         {"oci://127.0.0.1:1/repo:test", "--plain-http", "--dialect", "sqlite"},
		"ptah schema test":         {},
		"ptah migrations plan":     {"--db-url", "sqlite://live.db"},
		"ptah migrations generate": {"--db-url", "sqlite://live.db", "--name", "accounts", "--migrations-dir", "migrations"},
		"ptah sql lint":            {"--dialect", "sqlite", "index.sql"},
		"ptah viz":                 {"--dialect", "sqlite"},
	}
	walkSourceCommands(root.NewRootCommand(), func(cmd *cobra.Command, env []string) {
		path := commandPath(cmd)
		extra, found := extras[path]
		c.Assert(found, qt.IsTrue, qt.Commentf("exercise schema flags on %s", path))
		delete(extras, path)
		args := append(strings.Fields(path)[1:], extra...)
		t.Run(path+"/file", func(t *testing.T) { checkSourceFlags(t, args, "schema.hcl") })
		for _, key := range env {
			t.Run(path+"/env", func(t *testing.T) { checkSourceFlags(t, append(args, "--env", key), "env://src") })
		}
	})
	c.Assert(extras, qt.HasLen, 0)
}

func checkSourceFlags(t *testing.T, args []string, source string) {
	t.Helper()
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
	c.Assert(os.Mkdir("tests", 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join("tests", "one.yaml"), []byte(`cases:
  - name: orders
    steps:
      - assert:
          query: "SELECT 1"
          row_count: 1
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("index.sql", []byte("CREATE INDEX i ON accounts (id);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "local" { src = "file://schema.hcl" }
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("schema.hcl", []byte(`variable "required" {
 type = number
}
schema "main" {}
table "accounts" {
 schema = schema.main
 column "id" {
  type = integer
  default = var.required
 }
}
`), 0o600), qt.IsNil)
	stdout, stderr, code := runRoot(c, append(args, "--schema-file", source, "--var", "required=bad_number")...)
	c.Assert(code, qt.Not(qt.Equals), 0)
	c.Assert(stdout+stderr, qt.Contains, `variable "required": a number is required`)
}

func walkSourceCommands(rootCmd *cobra.Command, visit func(*cobra.Command, []string)) {
	walkCommands(rootCmd, func(cmd *cobra.Command) {
		flags := cmd.Flags()
		if flags.Lookup("schema-file") == nil || (flags.Lookup("var") == nil && flags.Lookup("env") == nil) {
			return
		}
		var environments []string
		if flags.Lookup("env") != nil {
			environments = []string{"local"}
		}
		visit(cmd, environments)
	})
}

func emittedSchema(c *qt.C, stdout, glob string) string {
	c.Helper()
	if glob == "" {
		return stdout
	}
	files, err := filepath.Glob(glob)
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	data, err := os.ReadFile(files[0])
	c.Assert(err, qt.IsNil)
	return string(data)
}
