package schema_test

import (
	"bytes"
	"fmt"
	"os"
	"slices"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
)

const planLoaderFlag = "--emit-plan-loader-sql"

// Let the test binary act as a schema loader without shell dependencies.
func TestMain(m *testing.M) {
	if slices.Contains(os.Args, planLoaderFlag) {
		fmt.Print("CREATE TABLE loader_output(id INTEGER PRIMARY KEY);")
		return
	}
	m.Run()
}

func TestPlanExternalProgram(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	run := func(args ...string) (string, error) {
		cmd := root.NewRootCommand()
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(append([]string{"schema", "plan", "--db-url", "sqlite://app.db", "--dry-run"}, args...))
		err := cmd.ExecuteContext(t.Context())
		return out.String(), err
	}
	const selector = planLoaderFlag
	writeSchemaSQLFile(c, ".", "ptah.yaml", "external_schema:\n  program: ["+strconv.Quote(os.Args[0])+", "+strconv.Quote(selector)+"]\n  format: sql\n")
	_, err := run("--config", "ptah.yaml")
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "does not run without permission")
	for _, args := range [][]string{
		{"--config", "ptah.yaml", "--allow-config-exec"},
		{"--schema-cmd", os.Args[0] + " " + selector},
	} {
		out, err := run(args...)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "loader_output")
	}
}
