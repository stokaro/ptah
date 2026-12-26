//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// longUniqueSQL is a table whose unique columns PostgreSQL names by cutting the
// table's name, since the full names do not fit 63 bytes.
const longUniqueSQL = "CREATE TABLE customer_subscription_billing_contact_preferences_audit\n" +
	"  (id int PRIMARY KEY, customer_email text UNIQUE, customer_phone text UNIQUE);\n"

// TestCompatNamesALongUniqueAsTheServerDoesE2E applies the file with
// ptah-compat and reads the keys back: they have the names the server gives the
// original statement, and a second run of the same file plans nothing.
func TestCompatNamesALongUniqueAsTheServerDoesE2E(t *testing.T) {
	const names = "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint WHERE contype = 'u'"
	c := qt.New(t)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(longUniqueSQL), 0o600), qt.IsNil)
	target, _ := scratchReplayDatabase(c)
	dev, _ := scratchReplayDatabase(c)
	server := databaseBuiltFrom(c, longUniqueSQL)
	apply := func() clirun.Result {
		return clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, "schema", "apply", "--url", target,
			"--to", "file://"+filepath.ToSlash(schema), "--dev-url", dev, "--auto-approve")
	}

	first, second := apply(), apply()

	c.Assert(first.ExitCode, qt.Equals, 0, historyComment(first))
	c.Assert(includeChildFixture{database: target}.read(c, names), qt.Equals, includeChildFixture{database: server}.read(c, names))
	c.Assert(second.ExitCode, qt.Equals, 0, historyComment(second))
	c.Assert(second.Stdout, qt.Contains, "Schema is synced")
}
