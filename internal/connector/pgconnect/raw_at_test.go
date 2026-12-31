package pgconnect_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	_ "ptah.run/engine/builtin" // registers the bundled connectors
)

// Port 1 refuses a connection, so an error about the dial says that the URL was
// read.
func TestOpen_RawAtInThePassword_FailurePath(t *testing.T) {
	for _, dbURL := range []string{
		"postgres://app:Pa5@wordX9@127.0.0.1:1/shop",
		"postgresql://app:Pa5@wordX9:z@127.0.0.1:1/shop",
	} {
		t.Run(dbURL, func(t *testing.T) {
			c := qt.New(t)

			conn, err := dbschema.ConnectToDatabase(t.Context(), dbURL)

			c.Assert(err, qt.ErrorMatches, `.*the user name or password cannot be read as written; percent-encode .*`)
			c.Assert(err, qt.Not(qt.ErrorMatches), `(?s).*wordX9.*`)
			c.Assert(conn, qt.IsNil)
		})
	}
}

func TestOpen_PasswordsThatAreRead(t *testing.T) {
	for _, dbURL := range []string{
		"postgres://app:Pa5%40wordX9@127.0.0.1:1/shop",
		"postgres://app:Pa5:wordX9@127.0.0.1:1/shop",
		"cockroachdb://app:Pa5@wordX9@127.0.0.1:1/shop",
		"postgres://app:Pa5@wordX9@/shop?host=127.0.0.1&port=1",
		"postgres://app:Pa5wordX9@127.0.0.1:1,app@127.0.0.1:1/shop",
	} {
		t.Run(dbURL, func(t *testing.T) {
			c := qt.New(t)

			conn, err := dbschema.ConnectToDatabase(t.Context(), dbURL)

			c.Assert(err, qt.ErrorMatches, `(?s).*127\.0\.0\.1.*dial.*`)
			c.Assert(conn, qt.IsNil)
		})
	}
}
