package main_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A database URL given without its flag is refused before any connection, by
// whichever part of the program met it. The message shows the argument, so the
// mistake can be found, without the password.
func TestPtahRefusesAnAddressWithoutItsPassword(t *testing.T) {
	c := qt.New(t)
	binPath := buildPtahBinary(c)
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "a positional argument", args: []string{"migrations", "up", "postgres://bob:s3cret@db/app"},
			want: `error: unexpected positional arguments ["postgres://bob:***@db/app"]` + "\n"},
		{name: "reserved characters", args: []string{"migrations", "up", `postgres://bob:s3cr%et/p@ss "w#rd@db:5432/app`},
			want: `error: unexpected positional arguments ["postgres://bob:***@db:5432/app"]` + "\n"},
		{name: "a driver DSN", args: []string{"db", "read", "bob:s3cr/et@tcp(db:3306)/app"},
			want: `error: unexpected positional arguments ["bob:***@tcp(db:3306)/app"]` + "\n"},
		{name: "a short password", args: []string{"db", "read", "postgres://bob:x@db/xerox"},
			want: `error: unexpected positional arguments ["postgres://bob:***@db/xerox"]` + "\n"},
		{name: "a secret parameter", args: []string{"db", "read", "libsql://db/app?authToken=s3cr%2Fet&tls=1"},
			want: `error: unexpected positional arguments ["libsql://db/app?authToken=***&tls=1"]` + "\n"},
		{name: "a command", args: []string{"postgres://bob:s3cr%25et@db/app"},
			want: `error: unknown command "postgres://bob:***@db/app" for "ptah"` + "\n"},
		{name: "the value of a flag", args: []string{"migrations", "up", "--json=postgres://bob:s3cr@et@db/app"},
			want: `error: invalid argument "postgres://bob:***@db/app" for "--json" flag: strconv.ParseBool: parsing "postgres://bob:***@db/app": invalid syntax` + "\n"},
		{name: "a flag glued to its value", args: []string{"migrations", "up", "-upostgres://bob:s3cret@db/app"},
			want: `error: unknown shorthand flag: 'u' in -upostgres://bob:***@db/app` + "\n"},
		{name: "a file", args: []string{"db", "read", "db/100% done:v2@x.sql"},
			want: `error: unexpected positional arguments ["db/100% done:v2@x.sql"]` + "\n"},
		{name: "an image reference", args: []string{"db", "read", "localhost:5000/acme/app:1.2.30@sha256:0123456789abcdef"},
			want: `error: unexpected positional arguments ["localhost:5000/acme/app:1.2.30@sha256:0123456789abcdef"]` + "\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newPtahProcess(binPath, test.args...)
			var stdout, stderr bytes.Buffer
			run.Stdout, run.Stderr = &stdout, &stderr

			err := run.Run()

			c.Assert(err, qt.ErrorMatches, "exit status 2")
			c.Assert(stdout.String(), qt.Equals, "")
			c.Assert(stderr.String(), qt.Contains, test.want)
			c.Assert(stderr.String(), qt.Not(qt.Contains), "s3cr")
		})
	}
}
