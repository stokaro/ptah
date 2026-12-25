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
