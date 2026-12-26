package main_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A value of --var or PTAH_VAR that does not parse is refused by the name of
// the variable or the position of the field, and no part of it is printed.
func TestPtahRefusesAVariableWithoutItsValue(t *testing.T) {
	c := qt.New(t)
	binPath := buildPtahBinary(c)
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(`variable "login" {
  type      = string
  sensitive = true
}
env "local" {
  url = "postgres://app:${var.login}@db/x"
}
`), 0o600), qt.IsNil)
	args := []string{"schema", "apply", "--env", "local"}
	tests := []struct {
		name string
		args []string
		env  []string
		want string
	}{
		{name: "a double quote in the environment", args: args, env: []string{`PTAH_VAR=login=Zq7K"k9L%m`},
			want: `error: parse the override of variable "login": parse error on line 1, column 11: bare " in non-quoted-field; `},
		{name: "a double quote after another variable", args: args, env: []string{`PTAH_VAR=a=1,login=Zq7K"k9L%m`},
			want: `error: parse field 2 of variable override 1: parse error on line 1, column 15: bare " in non-quoted-field; `},
		{name: "a double quote after a comma in the value", args: args, env: []string{`PTAH_VAR=login=other,Zq7K=k9L"x`},
			want: `error: parse field 2 of variable override 1: parse error on line 1, column 21: bare " in non-quoted-field; `},
		{name: "a comma in the environment", args: args, env: []string{"PTAH_VAR=login=Zq7K,k9L/m"},
			want: "error: field 2 of variable override 1 is not name=value; "},
		{name: "a comma in the flag", args: append([]string{"--var", "login=Zq7K@x,k9L m"}, args...),
			want: "error: field 2 of variable override 1 is not name=value; "},
		{name: "no name in the flag", args: append([]string{"--var", "=Zq7Kk9L"}, args...),
			want: "error: field 1 of variable override 1 has an empty name; "},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newPtahProcess(binPath, test.args...)
			run.Dir = dir
			run.Env = append(run.Environ(), test.env...)
			var stdout, stderr bytes.Buffer
			run.Stdout, run.Stderr = &stdout, &stderr

			err := run.Run()

			c.Assert(err, qt.ErrorMatches, "exit status 2")
			c.Assert(stdout.String(), qt.Equals, "")
			c.Assert(stderr.String(), qt.Contains, test.want)
			c.Assert(stderr.String(), qt.Not(qt.Contains), "Zq7K")
			c.Assert(stderr.String(), qt.Not(qt.Contains), "k9L")
		})
	}
}
