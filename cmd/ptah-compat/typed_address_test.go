package main_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A database URL given without its flag is refused by several printers of this
// surface, and none of them shows the password.
func TestCompatRefusesAnAddressWithoutItsPassword(t *testing.T) {
	c := qt.New(t)
	binPath := buildCompatBinary(c)
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "a positional argument", args: []string{"schema", "apply", "postgres://bob:s3cr%et/p@ss word@db/app"},
			want: `Error: unexpected positional arguments ["postgres://bob:***@db/app"]: name the database with -u/--url and the desired schema with --to` + "\n"},
		{name: "the amount", args: []string{"migrate", "apply", "postgres://bob:s3cr#et@db/app"},
			want: `Error: invalid amount argument "postgres://bob:***@db/app" (invalid syntax). Omit the argument or pass a valid integer instead` + "\n"},
		{name: "an amount that is no address", args: []string{"migrate", "apply", "three@db"},
			want: `Error: invalid amount argument "three@db" (invalid syntax). Omit the argument or pass a valid integer instead` + "\n"},
		{name: "a command", args: []string{"postgres://bob:s3cret@db/app"},
			want: `Error: unknown command "postgres://bob:***@db/app" for "atlas"` + "\nRun 'atlas --help' for usage.\n"},
		{name: "a shell of completion", args: []string{"completion", "bash", "postgres://bob:s3cret@db/app"},
			want: `Error: unknown command "postgres://bob:***@db/app" for "atlas completion bash"` + "\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newCompatProcess(binPath, test.args...)
			var stdout, stderr bytes.Buffer
			run.Stdout, run.Stderr = &stdout, &stderr

			err := run.Run()

			c.Assert(err, qt.ErrorMatches, "exit status 1")
			c.Assert(stdout.String(), qt.Equals, "")
			c.Assert(stderr.String(), qt.Equals, test.want)
		})
	}
}

// A reference that no part of the grammar reads may hold a password, so the
// refusal shows where the mistake is and not what stands there.
func TestCompatRefusesAReferenceWithoutItsCredentials(t *testing.T) {
	c := qt.New(t)
	binPath := buildCompatBinary(c)
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "a fragment of a directory", args: []string{"migrate", "validate", "--dir", "atlas://app#s3cr%25et"},
			want: `atlasregistry: "atlas://app#REDACTED" carries a fragment, which has no meaning here`},
		{name: "a fragment of a schema", args: []string{"schema", "inspect", "-u", "atlas://app#s3cret"},
			want: `--url "atlas://app#REDACTED": atlas:// registry URLs name a hosted namespace`},
		{name: "a scheme without its colon", args: []string{"migrate", "validate", "--dir", "oci//bob:s3cr%et@ghcr.io/app"},
			want: `missing scheme for dir url. Did you mean "file://oci//bob:***@ghcr.io/app"?`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			out, err := newCompatProcess(binPath, test.args...).CombinedOutput()

			c.Assert(err, qt.ErrorMatches, "exit status 1")
			c.Assert(string(out), qt.Contains, test.want)
			c.Assert(string(out), qt.Not(qt.Contains), "s3cr")
		})
	}
}
