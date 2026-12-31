//go:build integration

package integration_test

import (
	"os"
	"path/filepath"

	qt "github.com/frankban/quicktest"
)

// clickHouseApplyTwice keeps both applies on the same isolated database.
func clickHouseApplyTwice(c *qt.C, url string, flags ...string) (string, func(string) [2]string) {
	c.Helper()
	database := createdDevDialectDatabase(c, url, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	file := filepath.Join(c.TempDir(), "schema.sql")
	args := append([]string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}, flags...)
	return database, func(schema string) [2]string {
		c.Helper()
		c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
		applied := runPtahIn(c, args...)
		c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
		again := runPtahIn(c, args...)
		c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
		return [2]string{applied.Stdout, again.Stdout}
	}
}
