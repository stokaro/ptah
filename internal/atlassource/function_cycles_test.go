package atlassource_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlassource"
	"ptah.run/internal/rundiag"
)

// A resolved document whose functions call each other is reported to the
// run, as a document a native command loads is.
func TestResolve_ReportsFunctionsThatCallOneAnother(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte("CREATE FUNCTION fa(a integer) RETURNS integer LANGUAGE sql AS 'SELECT fb(a)';\n"+
		"CREATE FUNCTION fb(a integer) RETURNS integer LANGUAGE sql AS 'SELECT fa(a)';\n"), 0o600), qt.IsNil)
	set, err := atlassource.ClassifySet("--to", []string{"file://" + filepath.ToSlash(path)}, atlassource.ProjectEnv{}, nil)
	c.Assert(err, qt.IsNil)
	var stream bytes.Buffer
	report := rundiag.New(rundiag.Options{Stream: &stream})

	state, err := set.Resolve(rundiag.With(c.Context(), report), atlassource.ResolveOptions{Runtime: sourceRuntime(c), Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	report.Flush()

	c.Assert(state.Schema.FunctionCycles(), qt.DeepEquals, [][]string{{"fa", "fb"}})
	c.Assert(stream.String(), qt.Equals, `warning: the functions "fa" and "fb" call one another, so one of them is created before a `+
		"function it calls; a server that checks a function body when it creates the function refuses that one\n")
}
