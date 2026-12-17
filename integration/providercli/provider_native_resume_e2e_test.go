//go:build integration

package providercli_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// docfixInterrupted runs a migration of three creations whose second, of the
// collection named, the store stops answering on: the first attempt answers
// an unknown outcome and says why. The run fails, keeps the first creation
// and leaves the revision of unknown outcome. It returns the migration
// directory and what the run wrote to stderr.
func docfixInterrupted(c *qt.C, f docfixCLI, collection string) (dir, stderr string) {
	c.Helper()
	dir = filepath.Join(f.dir, "migrations")
	f.write(c, "migrations/0000000001_add.up.docfix.json", `{"format":"docfix.json/1","direction":"up","units":[`+
		`{"name":"before","operation":{"op":"create","capacity":1}},`+
		`{"name":"`+collection+`","operation":{"op":"create","capacity":7}},`+
		`{"name":"after","operation":{"op":"create","capacity":2}}]}`+"\n")
	f.write(c, "migrations/0000000001_add.down.docfix.json", `{"format":"docfix.json/1","direction":"down","units":[]}`+"\n")
	_, stderr, code := f.run(c, "migrations", "up", "--db-url", f.address(""), "--migrations-dir", dir, "--allow-destructive")
	c.Assert(code, qt.Not(qt.Equals), 0)
	c.Assert(f.revisions(c), qt.DeepEquals, []string{"1:PENDING:UP"})
	return dir, stderr
}

// TestDocfixMigrationStatus_HappyPath_AUnitOfUnknownOutcome interrupts a
// unit and reads the provider's reason back from the revision: the run
// reports it, and status shows it where the row's error stands.
func TestDocfixMigrationStatus_HappyPath_AUnitOfUnknownOutcome(t *testing.T) {
	c := qt.New(t)
	f := newDocfixCLI(c)
	const reason = "the store stopped answering during the backfill of interrupted, which keeps a checkpoint to continue from"
	dir, stderr := docfixInterrupted(c, f, "interrupted")
	c.Assert(stderr, qt.Contains, "UNKNOWN (0 units confirmed applied): "+reason)
	c.Assert(f.collections(c), qt.DeepEquals, []string{"before=1"})

	status := f.success(c, "migrations", "status", "--db-url", f.address(""), "--migrations-dir", dir)

	c.Assert(status, qt.Contains, "Dirty Migration: version=1 state=pending direction=up applied=1/3\n"+
		"Error: the provider cannot tell whether the unit took effect: "+reason+"\n")
	c.Assert(f.revisions(c), qt.DeepEquals, []string{"1:PENDING:UP"})
}
