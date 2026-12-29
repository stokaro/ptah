package root_test

import (
	"os"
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
		name string
		args []string
	}{
		{"inspect", []string{"schema", "inspect", "--schema-file", "schema.hcl", "--dev-url", "sqlite://dev.db"}},
		{"diff", []string{"schema", "diff", "--from", "sqlite://live.db", "--to", "file://schema.hcl", "--dev-url", "sqlite://dev.db"}},
		{"generate", []string{"migrations", "generate", "--db-url", "sqlite://live.db", "--schema-file", "schema.hcl", "--name", "accounts", "--migrations-dir", "migrations"}},
		{"plan", []string{"migrations", "plan", "--db-url", "sqlite://live.db", "--schema-file", "schema.hcl"}},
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
			})
		}
	}
}
