package migrator_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/migrationsplit"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// toyFormat is the native migration format of the units owner's engine.
const toyFormat = "toy.json"

// toyNativeSplit makes each line of body a unit whose payload is the line:
// a line that starts with "insert" changes data only, and every other line
// runs outside a transaction.
func toyNativeSplit(body string, assertions []string) migrationsplit.Split {
	var split migrationsplit.Split
	for line := range strings.Lines(body) {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		placement := migrationsplit.Outside
		if strings.HasPrefix(line, "insert") {
			placement = migrationsplit.WithCheckpoint
		}
		split.Units = append(split.Units, migrationsplit.Unit{Native: migrationsplit.NewNative(line), Source: line, Placement: placement})
	}
	split.Verdicts = make([]migrationsplit.Verdict, len(assertions))
	return split
}

// MigrationFormats are the formats the owner's engine declares.
func (u *unitsOwner) MigrationFormats() []string { return u.formats }

// ExecuteNative runs one line outside a transaction.
func (u *unitsOwner) ExecuteNative(_ context.Context, unit migrationsplit.Native) error {
	if u.IsDryRun() {
		return nil
	}
	line := unit.Value().(string)
	u.calls = append(u.calls, "native "+line)
	return u.apply(line)
}

// ExecuteNative runs one line in the transaction.
func (t *unitsTransaction) ExecuteNative(_ context.Context, unit migrationsplit.Native) error {
	line := unit.Value().(string)
	t.owner.calls = append(t.owner.calls, "native inside "+line)
	t.statements = append(t.statements, line)
	return nil
}

const (
	nativeUp   = "create users\ninsert users {\"id\": 1}\nindex users name\n"
	nativeDown = "drop users\n"
)

// nativeRunner is a migrator over owner that reads one migration written in
// the toy format.
func nativeRunner(c *qt.C, owner *unitsOwner, up, down string) *migrator.Migrator {
	c.Helper()
	ctx, err := dbschema.WithNativeConnections(c.Context(), map[string]dbschema.NativeRegistration{"units": {Target: owner.dialect, Connector: owner}})
	c.Assert(err, qt.IsNil)
	conn, err := dbschema.ConnectToDatabase(ctx, "units://database")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	runner, err := migrator.NewFSMigrator(conn, fstest.MapFS{
		"0000000001_users.up.toy.json":   &fstest.MapFile{Data: []byte(up)},
		"0000000001_users.down.toy.json": &fstest.MapFile{Data: []byte(down)},
		"README.md":                      &fstest.MapFile{Data: []byte("notes")},
	})
	c.Assert(err, qt.IsNil)
	return runner.WithMigrationsTable("main", "_revisions").WithoutMigrationLock()
}

func newNativeOwner() *unitsOwner {
	owner := newUnitsOwner()
	owner.formats = []string{toyFormat}
	return owner
}

// A migration of a native format runs as the units the provider splits it
// into, each through the provider: a unit that changes data only commits
// with its checkpoint, every other unit is marked, run and checkpointed. The
// revision's checksum is over the file's bytes, and the migration carries no
// SQL.
func TestNativeMigrations_HappyPath_RunTheProvidersUnits(t *testing.T) {
	c := qt.New(t)
	owner := newNativeOwner()
	runner := nativeRunner(c, owner, nativeUp, nativeDown)

	c.Assert(runner.MigrateUp(c.Context()), qt.IsNil)

	c.Assert(owner.calls, qt.DeepEquals, []string{
		"split " + nativeUp, "mark 0", "mark 0", "native create users",
		"begin unit", `native inside insert users {"id": 1}`, "checkpoint 2", "commit",
		"mark 2", "native index users name",
	})
	c.Assert(owner.applied, qt.DeepEquals, []string{"create users", `insert users {"id": 1}`, "index users name"})
	c.Assert(unitsRow(owner), qt.DeepEquals, []any{"applied", 3, 3})
	sum := sha256.Sum256([]byte(nativeUp))
	c.Assert(owner.history[0].Checksum, qt.Equals, hex.EncodeToString(sum[:]))
	migration := runner.MigrationProvider().Migrations()[0]
	c.Assert(migration.MigrationFormat(), qt.Equals, toyFormat)
	c.Assert(migration.UpSQL, qt.Equals, "")
	c.Assert(migration.DownSQL, qt.Equals, "")
}

// A rollback runs the down file's units through the provider.
func TestNativeMigrations_HappyPath_RollBack(t *testing.T) {
	c := qt.New(t)
	owner := newNativeOwner()
	runner := nativeRunner(c, owner, nativeUp, nativeDown)
	c.Assert(runner.MigrateUp(c.Context()), qt.IsNil)
	owner.calls = nil

	c.Assert(runner.MigrateDown(c.Context()), qt.IsNil)

	c.Assert(owner.calls, qt.Contains, "native drop users")
	c.Assert(owner.applied[len(owner.applied)-1], qt.Equals, "drop users")
}

// A unit the engine refuses stops the run, names the unit by its source and
// records it as the failing statement, with the units before it applied.
func TestNativeMigrations_FailurePath_AUnitFails(t *testing.T) {
	c := qt.New(t)
	owner := newNativeOwner()
	owner.failing = "index users name"
	runner := nativeRunner(c, owner, nativeUp, nativeDown)

	err := runner.MigrateUp(c.Context())

	c.Assert(err, qt.ErrorMatches, `(?s).*failed to execute migration unit: the engine refused the statement\nUnit: index users name.*`)
	var failure *migrator.MigrationExecutionError
	c.Assert(errors.As(err, &failure), qt.IsTrue)
	c.Assert(failure.Statement, qt.Equals, "index users name")
	c.Assert(failure.StatementIndex, qt.Equals, 3)
	c.Assert(owner.history[0].Applied, qt.Equals, 2)
	c.Assert(owner.history[0].ErrorStatement, qt.Equals, "index users name")
	c.Assert(owner.history[0].Checksum, qt.Matches, `partial:h1:.+`)
}

// A down file with no unit cannot state that the migration has no rollback,
// so the rollback is refused before anything runs.
func TestNativeMigrations_FailurePath_AnEmptyDownFile(t *testing.T) {
	c := qt.New(t)
	owner := newNativeOwner()
	runner := nativeRunner(c, owner, nativeUp, "\n")
	c.Assert(runner.MigrateUp(c.Context()), qt.IsNil)

	err := runner.MigrateDown(c.Context())

	c.Assert(err, qt.ErrorMatches, `(?s).*migration 1 has a down file with no units \(0000000001_users\.down\.toy\.json\), so a rollback would change nothing and still move the version; `+
		`write the rollback: a file of migration format "toy\.json" cannot state that a migration has none.*`)
	var empty *migrator.EmptyRollbackError
	c.Assert(errors.As(err, &empty), qt.IsTrue)
	c.Assert(owner.applied, qt.HasLen, 3)
}

// A file of a format the connection's engine does not declare is refused by
// name when the directory is read, not skipped.
func TestNativeMigrations_FailurePath_AFormatTheEngineDoesNotDeclare(t *testing.T) {
	c := qt.New(t)
	ctx, err := dbschema.WithNativeConnections(c.Context(), map[string]dbschema.NativeRegistration{"units": {Target: "sqlite", Connector: newUnitsOwner()}})
	c.Assert(err, qt.IsNil)
	conn, err := dbschema.ConnectToDatabase(ctx, "units://database")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })

	runner, err := migrator.NewFSMigrator(conn, fstest.MapFS{
		"0000000001_users.up.toy.json":   &fstest.MapFile{Data: []byte(nativeUp)},
		"0000000001_users.down.toy.json": &fstest.MapFile{Data: []byte(nativeDown)},
	})

	var unread *migrationfile.UnreadFilesError
	c.Assert(errors.As(err, &unread), qt.IsTrue)
	c.Assert(err, qt.ErrorMatches, `migration files of a format that is neither SQL nor declared by the selected engine: `+
		`0000000001_users\.down\.toy\.json \(format "toy\.json"\), 0000000001_users\.up\.toy\.json \(format "toy\.json"\)\. `+
		`No selected engine declares a migration format\. .*`)
	c.Assert(runner, qt.IsNil)
}
