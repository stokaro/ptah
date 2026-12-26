package main_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// sensitiveDirs writes migration directories whose second statement is marked
// `-- atlas:sensitive` and holds secret: one that applies, one that fails, and
// one that fails outside a transaction, so its revision row stays.
func sensitiveDirs(c *qt.C, binPath, secret string) string {
	c.Helper()
	root := c.TempDir()
	table := "CREATE TABLE vault (name TEXT, word TEXT, n INTEGER CHECK (n > 0));\n\n"
	marked := func(n string) string {
		return "-- atlas:sensitive\nINSERT INTO \"vault\" VALUES ('bob', '" + secret + "', " + n + ");\n"
	}
	for name, body := range map[string]string{
		"applies": table + marked("7"),
		"fails":   table + marked("0"),
		"stays":   "-- atlas:txmode none\n\n" + table + marked("0"),
	} {
		dir := filepath.Join(root, name)
		c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(dir, "1_vault.sql"), []byte(body), 0o600), qt.IsNil)
		hash := newCompatProcess(binPath, "migrate", "hash", "--dir", "file://"+name)
		hash.Dir = root
		output, err := hash.CombinedOutput()
		c.Assert(err, qt.IsNil, qt.Commentf("%s", output))
	}
	return root
}

// Every text about a marked statement shows it without its values and still says
// what ran and why it failed. The statement itself reaches the database as
// written.
func TestCompatHidesASensitiveStatement(t *testing.T) {
	const (
		shown  = `INSERT INTO "vault" VALUES (***);`
		inJSON = `INSERT INTO \"vault\" VALUES (***);`
		reason = "CHECK constraint failed: n "
	)
	c := qt.New(t)
	binPath := buildCompatBinary(c)
	apply := func(dir string, more ...string) []string {
		return append([]string{"migrate", "apply", "--dir", "file://" + dir, "--url", "sqlite://app.db"}, more...)
	}
	status := func(dir string, more ...string) []string {
		return append([]string{"migrate", "status", "--dir", "file://" + dir, "--url", "sqlite://app.db"}, more...)
	}
	validate := []string{"migrate", "validate", "--dir", "file://../fails", "--dev-url", "sqlite://dev?mode=memory"}
	tests := []struct {
		name  string
		runs  [][]string
		exits []int
		want  []string
	}{
		{name: "a dry run", runs: [][]string{apply("../applies", "--dry-run")}, exits: []int{0}, want: []string{"-> " + shown}},
		{name: "a run", runs: [][]string{apply("../applies")}, exits: []int{0}, want: []string{"-> " + shown, "-- ok"}},
		{name: "a run as JSON", runs: [][]string{apply("../applies", "--format", "{{ json . }}")}, exits: []int{0}, want: []string{inJSON}},
		{name: "a failed run", runs: [][]string{apply("../fails")}, exits: []int{1}, want: []string{"-> " + shown, `executing statement "` + inJSON + `" from version "1"`, reason}},
		{name: "a failed run as JSON", runs: [][]string{apply("../fails", "--format", "{{ json . }}")}, exits: []int{1}, want: []string{`"Stmt":"` + inJSON + `"`, reason}},
		{name: "the status", runs: [][]string{apply("../stays"), status("../stays")}, exits: []int{1, 0}, want: []string{"SQL:   " + shown, reason}},
		{name: "the status as JSON", runs: [][]string{apply("../stays"), status("../stays", "--format", "{{ json . }}")}, exits: []int{1, 0}, want: []string{`"SQL":"` + inJSON + `"`, reason}},
		{name: "a validation", runs: [][]string{validate}, exits: []int{1}, want: []string{`executing statement "` + inJSON + `"`, reason}},
	}
	for _, secret := range []string{"s3cr%et/p@ss word", "Hunter2''Sup3r"} {
		root := sensitiveDirs(c, binPath, secret)
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				c := qt.New(t)
				workdir, err := os.MkdirTemp(root, "run")
				c.Assert(err, qt.IsNil)
				var texts strings.Builder
				for index, args := range test.runs {
					run := newCompatProcess(binPath, args...)
					run.Dir = workdir
					run.Stdout, run.Stderr = &texts, &texts
					_ = run.Run()
					c.Assert(run.ProcessState.ExitCode(), qt.Equals, test.exits[index], qt.Commentf("%s", texts.String()))
				}
				for _, want := range test.want {
					c.Assert(texts.String(), qt.Contains, want)
				}
				for _, part := range []string{"s3cr", "p@ss", "Hunter2", "Sup3r"} {
					c.Assert(texts.String(), qt.Not(qt.Contains), part)
				}
			})
		}
	}
}
