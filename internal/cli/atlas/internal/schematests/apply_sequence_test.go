package schematests_test

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/schema"
	"ptah.run/internal/testutils"
)

// refusedStatement cannot run in the transaction of --tx-mode file.
const refusedStatement = "VACUUM;"

// applyPath is one of the ways an apply of SQL statements starts.
type applyPath struct {
	name    string
	command func() *cobra.Command
	args    []string
}

func compatCommand() *cobra.Command {
	return atlas.NewCompatCommandWithPolicy("atlas", atlascompatpolicy.Full())
}

// applyPaths gives a directory whose target needs one statement, and the
// commands that apply it with refusedStatement after it: computed plans through
// an editor that appends it, and saved plans that hold it.
func applyPaths(c *qt.C) (dir string, paths []applyPath) {
	c.Helper()
	dir = c.TempDir()
	c.Chdir(dir)
	c.Assert(os.WriteFile("schema.sql", []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("editor.sh", []byte("#!/bin/sh\nprintf '\\n"+refusedStatement+"\\n' >> \"$1\"\n"), 0o700), qt.IsNil) // #nosec G306 -- the editor must be executable
	c.Setenv("VISUAL", "")
	c.Setenv("EDITOR", filepath.Join(dir, "editor.sh"))
	c.Setenv("PTAH_ALLOW_NONINTERACTIVE_EDIT", "1")
	_, err := runApply(schema.NewSchemaCommand(), "", "plan", "--db-url", "sqlite://target.db", "--schema-file", "schema.sql", "--output", "saved.plan.json")
	c.Assert(err, qt.IsNil)
	plan, err := atlasschema.ReadPlanFile("saved.plan.json")
	c.Assert(err, qt.IsNil)
	plan.Statements = append(plan.Statements, atlasschema.PlanStatement{SQL: refusedStatement})
	contents, err := atlasschema.MarshalPlanFile(plan)
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile("saved.plan.json", contents, 0o600), qt.IsNil)
	return dir, []applyPath{
		{name: "native, computed", command: schema.NewSchemaCommand, args: []string{"apply", "--db-url", "sqlite://target.db", "--schema-file", "schema.sql", "--edit"}},
		{name: "native, saved", command: schema.NewSchemaCommand, args: []string{"apply", "--db-url", "sqlite://target.db", "--plan", "saved.plan.json"}},
		{name: "compat, computed", command: compatCommand, args: []string{"schema", "apply", "--url", "sqlite://target.db", "--to", "file://schema.sql", "--dev-url", "sqlite://dev.db", "--edit"}},
		{name: "compat, saved", command: compatCommand, args: []string{"schema", "apply", "--url", "sqlite://target.db", "--plan", "file://saved.plan.json"}},
	}
}

func runApply(cmd *cobra.Command, input string, args ...string) (stdout string, err error) {
	var out bytes.Buffer
	cmd.SetIn(bytes.NewBufferString(input))
	cmd.SetOut(&out)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs(args)
	err = cmd.Execute()
	return out.String(), err
}

// The checks of an apply are one sequence. What it refuses is refused on both
// command lines, for a computed and a saved plan, in a dry run and before a
// person is asked to approve.
func TestSchemaApply_EveryPathRefusesBeforeThePrompt(t *testing.T) {
	testutils.SkipWithoutPOSIXShell(t)
	c := qt.New(t)
	_, paths := applyPaths(c)
	for _, path := range paths {
		for mode, extra := range map[string][]string{"a dry run": {"--dry-run"}, "a real run": nil} {
			t.Run(path.name+"/"+mode, func(t *testing.T) {
				c := qt.New(t)
				stdout, err := runApply(path.command(), "YES\n", append(slices.Clip(path.args), extra...)...)

				c.Assert(err, qt.ErrorMatches, `(?s).*VACUUM.*`)
				c.Assert(stdout, qt.Not(qt.Contains), "Apply these schema changes?")
				conn, connectErr := dbschema.ConnectToDatabase(c.Context(), "sqlite://target.db")
				c.Assert(connectErr, qt.IsNil)
				defer dbschema.CloseAndWarn(conn)
				var tables int
				c.Assert(conn.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM sqlite_master WHERE name = 'users'").Scan(&tables), qt.IsNil)
				c.Assert(tables, qt.Equals, 0)
			})
		}
	}
}

// SQL that is not valid UTF-8 is refused where a person edited it, and nothing
// is applied.
func TestSchemaApply_RefusesAnEditThatIsNotUTF8(t *testing.T) {
	testutils.SkipWithoutPOSIXShell(t)
	c := qt.New(t)
	dir, paths := applyPaths(c)
	c.Assert(os.WriteFile(filepath.Join(dir, "editor.sh"), []byte("#!/bin/sh\nprintf 'CREATE TABLE users (id TEXT DEFAULT \\047\\377\\047);\\n' > \"$1\"\n"), 0o700), qt.IsNil) // #nosec G306 -- the editor must be executable
	for _, path := range []applyPath{paths[0], paths[2]} {
		t.Run(path.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := runApply(path.command(), "", append(slices.Clip(path.args), "--auto-approve")...)
			c.Assert(err, qt.ErrorMatches, "edited schema apply SQL is not valid UTF-8")
		})
	}
}
