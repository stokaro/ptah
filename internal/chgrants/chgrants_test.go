package chgrants_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chgrants"
)

// TestCheckCleanup pins the statement both the realm cleanup and the replay's
// session check run, on the quoted database it is given.
func TestCheckCleanup(t *testing.T) {
	c := qt.New(t)

	c.Assert(chgrants.CheckCleanup("`dev`"), qt.Equals,
		"CHECK GRANT SHOW DATABASES, SHOW TABLES, DROP TABLE, DROP VIEW, DROP DICTIONARY ON `dev`.*")
}
