//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

// slotsSchema is a table whose UNIQUE over pos is declared with clause, which
// may be empty.
func slotsSchema(clause string) string {
	return "CREATE TABLE slots (id int PRIMARY KEY, pos int NOT NULL, CONSTRAINT slots_pos_key UNIQUE (pos)" + clause + ");\n"
}

// appliedSlots applies [slotsSchema] with clause to an empty database through
// `ptah schema apply`, fills it with two rows, and swaps their positions in
// one statement. It returns the error the swap met.
func appliedSlots(c *qt.C, clause string) error {
	c.Helper()
	target, _ := scratchReplayDatabase(c)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(slotsSchema(clause)), 0o600), qt.IsNil)
	runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
	c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run"),
		qt.Contains, "Schema is synced")
	conn, err := dbschema.ConnectToDatabase(c.Context(), target)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(c.Context(), "INSERT INTO slots VALUES (1, 1), (2, 2)")
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(c.Context(), "UPDATE slots SET pos = 3 - pos")
	return err
}

// TestADeferrableKeyChecksAtTheEndOfTheStatementE2E applies a schema file whose
// UNIQUE is DEFERRABLE, and swaps two values of the key in one UPDATE. The
// statement passes through a state where both rows hold the same value;
// PostgreSQL 18.6 checks a deferrable key at the end of the statement, so the
// swap succeeds. Written plain, the key checks each row and the swap fails
// (stokaro/ptah#3824).
func TestADeferrableKeyChecksAtTheEndOfTheStatementE2E(t *testing.T) {
	for _, clause := range []string{" DEFERRABLE", " DEFERRABLE INITIALLY DEFERRED"} {
		t.Run(clause, func(t *testing.T) {
			c := qt.New(t)

			err := appliedSlots(c, clause)

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestAKeyThatDoesNotDeferChecksEachRowE2E is the control: the same swap
// against the key declared without the clause is refused.
func TestAKeyThatDoesNotDeferChecksEachRowE2E(t *testing.T) {
	c := qt.New(t)

	err := appliedSlots(c, "")

	c.Assert(err, qt.ErrorMatches, `(?s).*duplicate key value violates unique constraint "slots_pos_key".*`)
}

// TestAColumnUniqueReplacesAKeyThatStatesMoreE2E applies a schema file whose
// column is plain UNIQUE to a database whose key of the same name defers, or
// carries an INCLUDE payload. PostgreSQL accepts the declared key as the
// arbiter of ON CONFLICT and refuses a deferrable one, so the upsert, and a
// foreign key the same file adds, work only against the replaced key.
func TestAColumnUniqueReplacesAKeyThatStatesMoreE2E(t *testing.T) {
	const definition = "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'slots_pos_key'"
	for _, test := range []struct{ name, live string }{
		{name: "deferrable", live: "UNIQUE (pos) DEFERRABLE INITIALLY DEFERRED"},
		{name: "with a payload", live: "UNIQUE (pos) INCLUDE (id)"},
		{name: "NULLs equal", live: "UNIQUE NULLS NOT DISTINCT (pos)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target, _ := scratchReplayDatabase(c)
			execPostgresFamilySQL(c, c.Context(), target,
				"CREATE TABLE slots (id int PRIMARY KEY, pos int, CONSTRAINT slots_pos_key "+test.live+");\n")
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte("CREATE TABLE slots (id int PRIMARY KEY, pos int UNIQUE);\n"+
				"CREATE TABLE taken (pos int REFERENCES slots (pos));\n"), 0o600), qt.IsNil)

			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")

			c.Assert(includeChildFixture{database: target}.read(c, definition), qt.Equals, "UNIQUE (pos)")
			execPostgresFamilySQL(c, c.Context(), target, "INSERT INTO slots VALUES (1, 1);\n"+
				"INSERT INTO slots VALUES (2, 1) ON CONFLICT (pos) DO NOTHING;\n")
			c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run"),
				qt.Contains, "Schema is synced")
		})
	}
}
