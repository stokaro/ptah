package root_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// functionCycleWarning names the two functions each source below declares.
const functionCycleWarning = `warning: the functions "fa" and "fb" call one another, so one of them is created before a function it ` +
	"calls; a server that checks a function body when it creates the function refuses that one\n"

// cycleSources writes one schema in which fa and fb call each other, in
// each form a command loads, and returns the flags that name it.
func cycleSources(c *qt.C) map[string][]string {
	c.Helper()
	dir := c.TempDir()
	write := func(name, text string) string {
		path := filepath.Join(dir, name)
		c.Assert(os.MkdirAll(filepath.Dir(path), 0o700), qt.IsNil)
		c.Assert(os.WriteFile(path, []byte(text), 0o600), qt.IsNil)
		return path
	}
	const fa = "CREATE FUNCTION fa(a integer) RETURNS integer LANGUAGE sql AS 'SELECT fb(a)';\n"
	const fb = "CREATE FUNCTION fb(a integer) RETURNS integer LANGUAGE sql AS 'SELECT fa(a)';\n"
	sql := write("schema.sql", fa+fb)
	yaml := write("schema.yaml", "functions:\n"+
		"  fa: {parameters: a integer, returns: integer, language: sql, body: SELECT fb(a)}\n"+
		"  fb: {parameters: a integer, returns: integer, language: sql, body: SELECT fa(a)}\n")
	entities := write("entities/f.go", "package entities\n\n"+
		"//ptah:schema:function name=\"fa\" params=\"a integer\" returns=\"integer\" language=\"sql\" body=\"SELECT fb(a)\"\n"+
		"//ptah:schema:function name=\"fb\" params=\"a integer\" returns=\"integer\" language=\"sql\" body=\"SELECT fa(a)\"\n"+
		"type F struct{}\n")
	return map[string][]string{
		"a SQL file":     {"--schema-file", sql},
		"a YAML file":    {"--schema-file", yaml},
		"Go annotations": {"--root-dir", filepath.Dir(entities)},
		"two SQL files":  {"--schema-file", write("fa.sql", fa), "--schema-file", write("fb.sql", fb)},
	}
}

// Functions that call each other are a schema some servers accept, so a
// command that loads one goes on, and says once which functions they are.
func TestCommands_WarnAboutFunctionsThatCallOneAnother(t *testing.T) {
	for _, command := range []string{"validate", "render"} {
		for _, source := range []string{"a SQL file", "a YAML file", "Go annotations", "two SQL files"} {
			t.Run(command+" "+source, func(t *testing.T) {
				c := qt.New(t)

				code, stdout, stderr := runStreams(c,
					append([]string{"schema", command, "--dialect", "postgres"}, cycleSources(c)[source]...)...)

				c.Assert(code, qt.Equals, 0, qt.Commentf("stderr:\n%s", stderr))
				c.Assert(strings.Count(stderr, "call one another"), qt.Equals, 1)
				c.Assert(stderr, qt.Contains, functionCycleWarning)
				c.Assert(stdout, qt.Not(qt.Contains), "call one another")
			})
		}
	}
}
