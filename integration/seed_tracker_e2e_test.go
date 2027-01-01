//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/revisiontable"
)

const (
	// sqlServerDropTableIfExists removes a table when it exists.
	sqlServerDropTableIfExists = "DROP TABLE IF EXISTS %s"
	// oracleDropTableIfExists is the same statement for Oracle. Oracle 19c
	// and 21 have no DROP TABLE IF EXISTS, so it is a block that ignores
	// ORA-00942, table or view does not exist.
	oracleDropTableIfExists = `BEGIN
    EXECUTE IMMEDIATE 'DROP TABLE %s';
EXCEPTION
    WHEN OTHERS THEN
        IF SQLCODE != -942 THEN
            RAISE;
        END IF;
END;`
)

// TestSeedCreatesItsTrackerOnSQLServerE2E is stokaro/ptah#3287 on SQL Server.
// The tracker statement was CREATE TABLE IF NOT EXISTS, which T-SQL refuses at
// parse time with Msg 156, so `ptah seed` failed before it read a seed file.
// Behind that, applied_at was TIMESTAMP, which T-SQL reads as rowversion, and
// recording the first seed failed with Msg 273.
func TestSeedCreatesItsTrackerOnSQLServerE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.SQLServer)
	c := qt.New(t)

	assertSeedCreatesItsTracker(c, dbURL, sqlServerDropTableIfExists)
}

// TestSeedCreatesItsTrackerOnOracleE2E runs the Oracle tracker statement, a
// PL/SQL block, through the shipped binary.
//
// Oracle 23 also accepts CREATE TABLE IF NOT EXISTS, so on 23 this test cannot
// tell the block from the portable statement; the unit test in
// migration/seeder pins which one is sent. What this test proves is that the
// block a 21 server is sent creates the tracker, and that the second run over
// an existing tracker still succeeds.
func TestSeedCreatesItsTrackerOnOracleE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.Oracle)
	c := qt.New(t)

	assertSeedCreatesItsTracker(c, dbURL, oracleDropTableIfExists)
}

// TestSeedCreatesItsTrackerE2E runs the tracker statement of the engines that
// take the portable one, each on its own server, and ClickHouse's, which names
// an engine and types of its own. A server decides whether it takes the
// statement, and whether the record it then stores reads back.
func TestSeedCreatesItsTrackerE2E(t *testing.T) {
	for _, engine := range []dbtarget.Engine{
		dbtarget.ClickHouse, dbtarget.ClickHouse2410, dbtarget.MySQL, dbtarget.MariaDB, dbtarget.CockroachDB, dbtarget.YugabyteDB,
	} {
		t.Run(engine.String(), func(t *testing.T) {
			c := qt.New(t)

			assertSeedCreatesItsTracker(c, dbtarget.Scratch(c, engine), "DROP TABLE IF EXISTS %s")
		})
	}
}

// assertSeedCreatesItsTracker runs `ptah seed` twice against a database with no
// tracker table. The first run creates the tracker and records the seed. The
// second run finds both and skips the seed, so the tracker statement runs once
// with the table absent and once with it present.
func assertSeedCreatesItsTracker(c *qt.C, dbURL, dropTableIfExists string) {
	c.Helper()

	ctx, cancel := context.WithTimeout(c.Context(), 5*time.Minute)
	defer cancel()

	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	table := fmt.Sprintf("seed_tracker_e2e_%d", time.Now().UnixNano()%1_000_000_000)
	dropTables := func() {
		for _, name := range []string{table, revisiontable.SQLName(conn.Info().Dialect, "", revisiontable.Seeds)} {
			_, dropErr := conn.ExecContext(context.WithoutCancel(ctx), fmt.Sprintf(dropTableIfExists, name))
			c.Check(dropErr, qt.IsNil)
		}
	}
	// The first run has to create the tracker, so a table left by an earlier
	// run is removed before it.
	dropTables()
	defer dropTables()

	_, err = conn.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)", table))
	c.Assert(err, qt.IsNil)

	seedsDir := filepath.Join(c.TempDir(), "seeds")
	c.Assert(os.MkdirAll(seedsDir, 0o755), qt.IsNil)
	seed := fmt.Sprintf("INSERT INTO %s (id, name) VALUES (1, 'first');\n", table)
	c.Assert(os.WriteFile(filepath.Join(seedsDir, "010_widgets.test.sql"), []byte(seed), 0o600), qt.IsNil)

	args := []string{"seed", "--db-url", dbURL, "--seeds-dir", seedsDir, "--env", "test"}

	first := runPtahIn(c, args...)
	assertRunExited(c, first, 0)
	c.Assert(first.Stdout, qt.Contains, "Applied seeds: 1\n")

	second := runPtahIn(c, args...)
	assertRunExited(c, second, 0)
	c.Assert(second.Stdout, qt.Contains, "Skipped seeds: 1\n")

	var rows int
	c.Assert(conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&rows), qt.IsNil)
	c.Assert(rows, qt.Equals, 1)

	var env string
	recorded := sqlutil.Rebind(conn.Info().Dialect,
		"SELECT env FROM "+revisiontable.SQLName(conn.Info().Dialect, "", revisiontable.Seeds)+" WHERE seed_path = ?")
	c.Assert(conn.QueryRowContext(ctx, recorded, "010_widgets.test.sql").Scan(&env), qt.IsNil)
	c.Assert(env, qt.Equals, "test")
}
