//go:build integration

package migrateup_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// These tests replay, with `ptah migrations drift` and without trust, a
// MySQL or MariaDB history that holds a trigger or a stored body. The replay
// guard reads the statements of a trigger or a stored function and replays
// one whose statements all pass the rules of the dev database realm; it
// refuses one whose body or definition reaches past the shadow database, a
// procedure, and a body another account defines. The control replays the
// refused trigger that writes another database under trust, and reads the
// write back from the shadow's server, so the refusal stands in front of a
// write that happens without it.

// storedBodyHistory is a history applied to a new target, with an empty
// shadow database on the engine's second server and a database of the test's
// own on each server, named other in the history, holding a table t. The
// other database holds no routine: the shadow's cleanup refuses a server
// where another database holds one, since it may reference the shadow.
type storedBodyHistory struct {
	dir, target, shadow, other string
}

// newStoredBodyHistory writes history, with {other} standing for the other
// database and {definer} for an account of the test's own on each server,
// into migration 1 of a new directory and applies it to a new target.
func newStoredBodyHistory(c *qt.C, engine mysqlViewDriftEngine, history string) storedBodyHistory {
	c.Helper()
	suffix := time.Now().UnixNano()
	fixture := storedBodyHistory{
		target: mysqlViewDriftDatabase(c, engine.admin, fmt.Sprintf("ptah_bodies_%d", suffix)),
		shadow: mysqlViewDriftDatabase(c, engine.shadowServer, fmt.Sprintf("ptah_bodies_%d_shadow", suffix)),
		other:  fmt.Sprintf("ptah_bodies_%d_other", suffix),
		dir:    c.TempDir(),
	}
	// MySQL takes a user name of at most 32 characters.
	definer := fmt.Sprintf("ptah_definer_%d", suffix%1_000_000_000)
	for _, server := range []dbtarget.Engine{engine.admin, engine.shadowServer} {
		storedBodyOtherDatabase(c, server, fixture.other, definer)
	}
	body := strings.NewReplacer("{other}", fixture.other, "{definer}", definer).Replace(history)
	c.Assert(os.WriteFile(filepath.Join(fixture.dir, "0000000001_bodies.up.sql"), []byte("-- atlas:txmode none\n"+body), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(fixture.dir, "0000000001_bodies.down.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		"migrations", "up", "--db-url", fixture.target, "--migrations-dir", fixture.dir)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s\nstdout:\n%s", applied.Stderr, applied.Stdout))
	return fixture
}

// storedBodyOtherDatabase creates the database name on server, with the table
// t, and the account definer, and drops both when the test ends.
func storedBodyOtherDatabase(c *qt.C, server dbtarget.Engine, name, definer string) {
	c.Helper()
	conn, err := sql.Open("mysql", dbtarget.DriverDSN(c, server))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, dropErr := conn.ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+name)
		c.Check(dropErr, qt.IsNil)
		_, dropErr = conn.ExecContext(context.Background(), "DROP USER IF EXISTS '"+definer+"'@'%'")
		c.Check(dropErr, qt.IsNil)
		c.Check(conn.Close(), qt.IsNil)
	})
	for _, statement := range []string{
		"CREATE DATABASE " + name,
		"CREATE TABLE " + name + ".t (id int)",
		"CREATE USER '" + definer + "'@'%'",
	} {
		_, err = conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
}

// otherRows counts the rows of the other database's table t on server.
func (h storedBodyHistory) otherRows(c *qt.C, server dbtarget.Engine) int {
	c.Helper()
	conn, err := sql.Open("mysql", dbtarget.DriverDSN(c, server))
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	var rows int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM "+h.other+".t").Scan(&rows), qt.IsNil)
	return rows
}

// drift runs `migrations drift` over the history with args.
func (h storedBodyHistory) drift(c *qt.C, args ...string) clirun.Result {
	c.Helper()
	return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, append([]string{"migrations", "drift",
		"--db-url", h.target, "--migrations-dir", h.dir, "--shadow-db", h.shadow}, args...)...)
}

// An ordinary trigger and stored function replay without trust, and the
// history checks inside the replay that they ran: the triggers upper-case the
// code and copy the id into audit, and the function counts audit's rows, so
// a body the replay skipped fails a CHECK of proof. The report finds no
// drift.
func TestMigrationsDriftReplaysTriggersAndFunctionsWithoutTrustE2E(t *testing.T) {
	const history = "CREATE TABLE items (id int PRIMARY KEY, code varchar(10));\n" +
		"CREATE TABLE audit (id int);\n" +
		"CREATE TABLE proof (n int CHECK (n = 1), code varchar(10) CHECK (code = 'AB'));\n" +
		"CREATE TRIGGER items_bi BEFORE INSERT ON items FOR EACH ROW SET NEW.code = UPPER(NEW.code);\n" +
		"CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW INSERT INTO audit VALUES (NEW.id);\n" +
		"CREATE FUNCTION audit_count() RETURNS int READS SQL DATA RETURN (SELECT COUNT(*) FROM audit);\n" +
		"INSERT INTO items VALUES (7, 'ab');\n" +
		"INSERT INTO proof VALUES (audit_count(), (SELECT code FROM items WHERE id = 7));\n"
	for _, engine := range mysqlViewDriftEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := newStoredBodyHistory(c, engine, history)

			result := fixture.drift(c)

			c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s\nstdout:\n%s", result.Stderr, result.Stdout))
		})
	}
}

// triggerWritesOtherDatabase is a history whose trigger writes a row into
// the other database's table t, which the history's insert into items fires.
const triggerWritesOtherDatabase = "CREATE TABLE items (id int PRIMARY KEY);\n" +
	"CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW INSERT INTO {other}.t VALUES (NEW.id);\n" +
	"INSERT INTO items VALUES (7);\n"

// storedBodyRefusals are histories whose stored body the replay refuses
// without trust, each with the operation the refusal names.
var storedBodyRefusals = []struct {
	name, history, refused string
}{
	{
		name:    "a trigger that writes another database",
		history: triggerWritesOtherDatabase,
		refused: `CREATE executable stored body with cross-database target "{other}.t"`,
	},
	{
		name: "a trigger that calls a procedure",
		history: "CREATE TABLE items (id int PRIMARY KEY);\n" +
			"CREATE TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW CALL copy_item(NEW.id);\n",
		refused: `CREATE executable stored body with CALL sublanguage`,
	},
	{
		name: "a procedure",
		history: "CREATE TABLE items (id int PRIMARY KEY);\n" +
			"CREATE PROCEDURE copy_items() INSERT INTO items VALUES (7);\n",
		refused: `CREATE executable stored body`,
	},
	{
		name: "a trigger another account defines",
		history: "CREATE TABLE items (id int PRIMARY KEY);\n" +
			"CREATE DEFINER = '{definer}'@'%' TRIGGER items_ai AFTER INSERT ON items FOR EACH ROW SET @last = NEW.id;\n",
		refused: `CREATE executable stored body`,
	},
	{
		name: "a trigger on a table of another database",
		history: "CREATE TABLE items (id int PRIMARY KEY);\n" +
			"CREATE TRIGGER {other}.t_ai AFTER INSERT ON {other}.t FOR EACH ROW SET @last = NEW.id;\n",
		refused: `CREATE executable stored body with cross-database target "{other}.t_ai"`,
	},
}

// Each refused history fails the drift report before its body reaches the
// shadow's server, and the other database there keeps no row.
func TestMigrationsDriftRefusesAStoredBodyItCannotConfineE2E(t *testing.T) {
	for _, engine := range mysqlViewDriftEngines {
		for _, test := range storedBodyRefusals {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				fixture := newStoredBodyHistory(c, engine, test.history)

				result := fixture.drift(c)

				c.Assert(result.ExitCode, qt.Equals, 2, qt.Commentf("stderr:\n%s\nstdout:\n%s", result.Stderr, result.Stdout))
				refused := strings.ReplaceAll(test.refused, "{other}", fixture.other)
				c.Assert(result.Stdout, qt.Matches, `(?s).* migration replay rejects `+regexp.QuoteMeta(refused)+
					` because its effects cannot be confined to the disposable database realm.*`)
				c.Assert(fixture.otherRows(c, engine.shadowServer), qt.Equals, 0)
			})
		}
	}
}

// The control for the test above: under trust the trigger that writes another
// database replays, and its write reaches the other database on the shadow's
// server.
func TestMigrationsDriftReplaysARefusedStoredBodyUnderTrustE2E(t *testing.T) {
	for _, engine := range mysqlViewDriftEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := newStoredBodyHistory(c, engine, triggerWritesOtherDatabase)

			result := fixture.drift(c, "--trust-replay-sql")

			c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s\nstdout:\n%s", result.Stderr, result.Stdout))
			c.Assert(fixture.otherRows(c, engine.shadowServer), qt.Equals, 1)
		})
	}
}
