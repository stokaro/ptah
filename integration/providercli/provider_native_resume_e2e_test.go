//go:build integration

package providercli_test

import (
	"path/filepath"
	"strings"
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

// TestDocfixMigrationRepair_HappyPath_AUnitOfUnknownOutcome interrupts a
// unit, reads the provider's reason back from the revision, and resumes from
// the unit: the provider rechecks it, continues from its checkpoint, and the
// rest of the migration runs.
func TestDocfixMigrationRepair_HappyPath_AUnitOfUnknownOutcome(t *testing.T) {
	c := qt.New(t)
	f := newDocfixCLI(c)
	const reason = "the store stopped answering during the backfill of interrupted, which keeps a checkpoint to continue from"
	dir, stderr := docfixInterrupted(c, f, "interrupted")
	c.Assert(stderr, qt.Contains, "UNKNOWN (0 units confirmed applied): "+reason)
	c.Assert(f.collections(c), qt.DeepEquals, []string{"before=1"})

	status := f.success(c, "migrations", "status", "--db-url", f.address(""), "--migrations-dir", dir)
	c.Assert(status, qt.Contains, "Dirty Migration: version=1 state=pending direction=up applied=1/3\n"+
		"Error: the provider cannot tell whether the unit took effect: "+reason+"\n")
	c.Assert(status, qt.Contains, "Whether unit 2 of 3 took effect is unknown, and nothing after it ran. The provider "+
		"checks a unit of this migration again before it runs it, so run 'ptah migrations repair --version 1 --resume-from 2'")

	f.success(c, "migrations", "repair", "--db-url", f.address(""), "--migrations-dir", dir, "--version", "1", "--resume-from", "2")

	c.Assert(f.collections(c), qt.DeepEquals, []string{"after=2", "before=1", "interrupted=7"})
	c.Assert(f.revisions(c), qt.DeepEquals, []string{"1:APPLIED:UP"})
}

// docfixInterruptedRollback applies a migration that creates a collection
// and rolls it back with a down file whose first unit, a creation, the store
// stops answering on after a checkpoint. The rollback fails, changes nothing
// and leaves the revision of unknown outcome. It returns the migration
// directory.
func docfixInterruptedRollback(c *qt.C, f docfixCLI) string {
	c.Helper()
	dir := filepath.Join(f.dir, "migrations")
	f.write(c, "migrations/0000000001_add.up.docfix.json", `{"format":"docfix.json/1","direction":"up","units":[`+
		`{"name":"before","operation":{"op":"create","capacity":1}}]}`+"\n")
	f.write(c, "migrations/0000000001_add.down.docfix.json", `{"format":"docfix.json/1","direction":"down","units":[`+
		`{"name":"interrupted","operation":{"op":"create","capacity":3}},`+
		`{"name":"before","operation":{"op":"drop"}}]}`+"\n")
	f.success(c, "migrations", "up", "--db-url", f.address(""), "--migrations-dir", dir, "--allow-destructive")
	_, _, code := f.run(c, "migrations", "down", "--db-url", f.address(""), "--migrations-dir", dir, "--limit", "1", "--confirm")
	c.Assert(code, qt.Not(qt.Equals), 0)
	c.Assert(f.collections(c), qt.DeepEquals, []string{"before=1"})
	c.Assert(f.revisions(c), qt.DeepEquals, []string{"1:PENDING:DOWN"})
	return dir
}

// TestDocfixMigrationRepair_HappyPath_ADownUnitOfUnknownOutcome resumes an
// interrupted rollback from the unit in doubt: the provider continues the
// unit from its checkpoint, the rest of the down file runs, and the revision
// goes.
func TestDocfixMigrationRepair_HappyPath_ADownUnitOfUnknownOutcome(t *testing.T) {
	c := qt.New(t)
	f := newDocfixCLI(c)
	dir := docfixInterruptedRollback(c, f)
	status := f.success(c, "migrations", "status", "--db-url", f.address(""), "--migrations-dir", dir)
	c.Assert(status, qt.Contains, "Whether down unit 1 of 2 took effect is unknown, and nothing after it ran. The "+
		"provider checks a unit of this migration again before it runs it, so run 'ptah migrations repair --version 1 "+
		"--resume-from 1' to finish the rollback")

	f.success(c, "migrations", "repair", "--db-url", f.address(""), "--migrations-dir", dir, "--version", "1", "--resume-from", "1")

	c.Assert(f.collections(c), qt.DeepEquals, []string{"interrupted=3"})
	c.Assert(f.revisions(c), qt.HasLen, 0)
}

// TestDocfixMigrationRepair_FailurePath_ADownUnitOfUnknownOutcome repairs an
// interrupted rollback without resuming it, and the repair names the resume
// instead of recording an outcome nobody knows.
func TestDocfixMigrationRepair_FailurePath_ADownUnitOfUnknownOutcome(t *testing.T) {
	c := qt.New(t)
	f := newDocfixCLI(c)
	dir := docfixInterruptedRollback(c, f)

	_, stderr, code := f.run(c, "migrations", "repair", "--db-url", f.address(""), "--migrations-dir", dir, "--version", "1")

	c.Assert(code, qt.Not(qt.Equals), 0)
	c.Assert(stderr, qt.Contains, "migration 1 stopped while rolling back, and whether down unit 1 took effect is "+
		"unknown; rerun with --resume-from 1 to have the provider check the unit again and finish the rollback")
	c.Assert(f.collections(c), qt.DeepEquals, []string{"before=1"})
	c.Assert(f.revisions(c), qt.DeepEquals, []string{"1:PENDING:DOWN"})
}

// TestDocfixMigrationRepair_FailurePath_AUnitOfUnknownOutcome runs what may
// follow a unit of unknown outcome. A resume from the unit reaches the
// provider, which refuses a rerun that would create the collection twice and
// says why, or loses the answer again, which leaves the revision of unknown
// outcome rather than failed. Every other way on is refused before the
// provider is asked: a retry by up, a repair that records the migration
// applied, and a resume from an earlier unit, which would run again a unit
// the revision records committed, or a later one.
func TestDocfixMigrationRepair_FailurePath_AUnitOfUnknownOutcome(t *testing.T) {
	tests := []struct {
		name            string
		collection      string
		args            []string
		wantErr         string
		wantCollections []string
		wantRevisions   []string
	}{
		{
			name:            "a rerun the provider refuses",
			collection:      "unrepeatable",
			args:            []string{"repair", "--version", "1", "--resume-from", "2"},
			wantErr:         "provider execution: NOT_APPLIED (0 units confirmed applied): collection unrepeatable exists",
			wantCollections: []string{"before=1", "unrepeatable=7"},
			wantRevisions:   []string{"1:FAILED:UP"},
		},
		{
			name:            "a rerun whose outcome is unknown again",
			collection:      "stalled",
			args:            []string{"repair", "--version", "1", "--resume-from", "2"},
			wantErr:         "UNKNOWN (0 units confirmed applied): the store stopped answering during the backfill of stalled",
			wantCollections: []string{"before=1"},
			wantRevisions:   []string{"1:PENDING:UP"},
		},
		{
			name:       "a retry by up",
			collection: "interrupted",
			args:       []string{"up", "--allow-dirty", "--allow-destructive"},
			wantErr: "migration 1 cannot resume automatically: whether unit 2 took effect is unknown; run " +
				"'ptah migrations repair --version 1 --resume-from 2', and the provider checks the unit again before it runs it",
			wantCollections: []string{"before=1"},
			wantRevisions:   []string{"1:PENDING:UP"},
		},
		{
			name:       "a repair that records the migration applied",
			collection: "interrupted",
			args:       []string{"repair", "--version", "1"},
			wantErr: "migration 1 stopped at unit 2, whose outcome is unknown; rerun with --resume-from 2 to have the " +
				"provider check the unit again and run the rest",
			wantCollections: []string{"before=1"},
			wantRevisions:   []string{"1:PENDING:UP"},
		},
		{
			name:       "a resume before the unit",
			collection: "interrupted",
			args:       []string{"repair", "--version", "1", "--resume-from", "1"},
			wantErr: "migration 1 stopped at unit 2, whose outcome is unknown; resume from that unit with " +
				"--resume-from 2, so that the provider checks it again before the rest runs",
			wantCollections: []string{"before=1"},
			wantRevisions:   []string{"1:PENDING:UP"},
		},
		{
			name:       "a resume past the unit",
			collection: "interrupted",
			args:       []string{"repair", "--version", "1", "--resume-from", "3"},
			wantErr: "migration 1 stopped at unit 2, whose outcome is unknown; resume from that unit with " +
				"--resume-from 2, so that the provider checks it again before the rest runs",
			wantCollections: []string{"before=1"},
			wantRevisions:   []string{"1:PENDING:UP"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := newDocfixCLI(c)
			dir, _ := docfixInterrupted(c, f, test.collection)
			args := append([]string{"migrations"}, test.args...)

			_, stderr, code := f.run(c, append(args, "--db-url", f.address(""), "--migrations-dir", dir)...)

			c.Assert(code, qt.Not(qt.Equals), 0)
			c.Assert(stderr, qt.Contains, test.wantErr)
			c.Assert(f.collections(c), qt.DeepEquals, test.wantCollections)
			c.Assert(f.revisions(c), qt.DeepEquals, test.wantRevisions)
		})
	}
}

// TestDocfixMigrations_FailurePath_ASQLUnit runs a migration file the provider
// splits into a unit of SQL, which the contract allows in a file of a declared
// format and the host does not run there. The run refuses the file before its
// first unit, naming the unit, whether the unit runs outside any transaction
// or commits with its checkpoint: the store keeps what it held and no
// revision is written.
func TestDocfixMigrations_FailurePath_ASQLUnit(t *testing.T) {
	for _, collection := range []string{"as-sql", "as-sql-data"} {
		t.Run(collection, func(t *testing.T) {
			c := qt.New(t)
			f := newDocfixCLI(c)
			dir := filepath.Join(f.dir, "migrations")
			unit := `{"name":"` + collection + `","operation":{"op":"create","capacity":7}}`
			f.write(c, "migrations/0000000001_add.up.docfix.json", `{"format":"docfix.json/1","direction":"up","units":[`+
				`{"name":"before","operation":{"op":"create","capacity":1}},`+unit+`]}`+"\n")
			f.write(c, "migrations/0000000001_add.down.docfix.json", `{"format":"docfix.json/1","direction":"down","units":[]}`+"\n")
			want := `migration 1 cannot run up on docfix: the provider splits this file of migration format "docfix.json" into SQL ` +
				`at unit 2, "` + strings.ReplaceAll(unit, `"`, `\"`) + `", and Ptah runs only native units from a file of a native format`

			_, stderr, code := f.run(c, "migrations", "up", "--db-url", f.address(""), "--migrations-dir", dir, "--allow-destructive")

			c.Assert(code, qt.Not(qt.Equals), 0)
			c.Assert(stderr, qt.Contains, want)
			c.Assert(f.collections(c), qt.HasLen, 0)
			c.Assert(f.revisions(c), qt.HasLen, 0)
		})
	}
}
