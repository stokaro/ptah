package main_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// variableProject writes an atlas.hcl whose URL takes a password from a variable.
func variableProject(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(`variable "login" {
  type = string
}
env "local" {
  url = "postgres://app:${var.login}@db/x"
}
`), 0o600), qt.IsNil)
	return dir
}

// A malformed PTAH_VAR is refused by the name of the environment variable, the
// name of the input variable or the position of the field, and the reason.
func TestCompatRefusesAVariableOfTheEnvironmentWithoutItsValue(t *testing.T) {
	c := qt.New(t)
	binPath := buildCompatBinary(c)
	dir := variableProject(c)
	inspect := []string{"schema", "inspect", "--env", "local"}
	hash := []string{"migrate", "hash", "--dir", "file://migrations"}
	tests := []struct {
		name  string
		args  []string
		value string
		want  string
	}{
		{name: "a double quote", args: inspect, value: `login=Zq7K"k9L%m`,
			want: `Error: PTAH_VAR: parse the override of variable "login": parse error on line 1, column 11: bare " in non-quoted-field; an override is a CSV record`},
		{name: "a double quote after another variable", args: inspect, value: `a=1,login=Zq7K"k9L/m`,
			want: `Error: PTAH_VAR: parse field 2 of variable override 1: parse error on line 1, column 15: bare " in non-quoted-field; an override is a CSV record`},
		{name: "a comma", args: inspect, value: "login=Zq7K,k9L@m",
			want: "Error: PTAH_VAR: field 2 of variable override 1 is not name=value; an override is a CSV record"},
		{name: "a verb that reads no project file", args: hash, value: "Zq7Kk9L",
			want: "Error: PTAH_VAR: field 1 of variable override 1 is not name=value; an override is a CSV record"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newCompatProcess(binPath, test.args...)
			run.Dir = dir
			run.Env = append(run.Environ(), "PTAH_VAR="+test.value)
			var stdout, stderr bytes.Buffer
			run.Stdout, run.Stderr = &stdout, &stderr

			err := run.Run()

			c.Assert(err, qt.ErrorMatches, "exit status 1")
			c.Assert(stdout.String(), qt.Equals, "")
			c.Assert(stderr.String(), qt.Contains, test.want)
			c.Assert(stderr.String(), qt.Not(qt.Contains), "Zq7K")
			c.Assert(stderr.String(), qt.Not(qt.Contains), "k9L")
		})
	}
}

// A value of the flag stands on the command line already, and is refused in the
// words of the pinned binary.
func TestCompatRefusesAVariableOfTheFlagWithItsValue(t *testing.T) {
	c := qt.New(t)
	run := newCompatProcess(buildCompatBinary(c), "schema", "inspect", "--env", "local", "--var", `login=x"y`)
	run.Dir = variableProject(c)
	run.Env = append(run.Environ(), "PTAH_VAR=other")

	output, err := run.CombinedOutput()

	c.Assert(err, qt.ErrorMatches, "exit status 1")
	c.Assert(string(output), qt.Contains,
		`Error: invalid argument "login=x\"y" for "--var" flag: parse error on line 1, column 8: bare " in non-quoted-field`)
}
