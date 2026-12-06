//go:build integration

package integration_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// binaryLogFunctions declares functions whose characteristics state a data
// access a server with binary logging refuses beside NOT DETERMINISTIC, and
// one that states none, which the server stores as CONTAINS SQL.
const binaryLogFunctions = "CREATE TABLE t (id int PRIMARY KEY);\n" +
	"CREATE FUNCTION f_bare() RETURNS int NOT DETERMINISTIC RETURN 1;\n" +
	"CREATE FUNCTION f_contains() RETURNS int CONTAINS SQL RETURN 2;\n" +
	"CREATE FUNCTION f_modifies() RETURNS int NOT DETERMINISTIC MODIFIES SQL DATA RETURN 3;\n"

// volatilityEncodedFunctions holds the functions of [binaryLogFunctions] as
// a server that refuses their data access holds them: READS SQL DATA, the
// encoding of their volatility.
var volatilityEncodedFunctions = []string{
	"CREATE TABLE t (id int PRIMARY KEY)",
	"CREATE FUNCTION f_bare() RETURNS int READS SQL DATA RETURN 1",
	"CREATE FUNCTION f_contains() RETURNS int READS SQL DATA RETURN 2",
	"CREATE FUNCTION f_modifies() RETURNS int READS SQL DATA RETURN 3",
}

// statedDataAccess is the data access [binaryLogFunctions] states, in name
// order, and volatilityDataAccess the one a server that refuses it holds.
var (
	statedDataAccess     = []string{"CONTAINS SQL", "CONTAINS SQL", "MODIFIES SQL DATA"}
	volatilityDataAccess = []string{"READS SQL DATA", "READS SQL DATA", "READS SQL DATA"}
)

// lostDataAccessWarning begins the comment a plan writes above a function it
// creates READS SQL DATA rather than with the data access it states.
const lostDataAccessWarning = "-- WARNING: function `f_contains` is created READS SQL DATA, not NOT DETERMINISTIC CONTAINS SQL"

// alteredDataAccess is the statement a server that accepts the data access
// [binaryLogFunctions] states gets for a function holding the encoding of its
// volatility: only the data access differs, so the function is altered in
// place rather than dropped and created again.
const alteredDataAccess = "ALTER FUNCTION `f_contains` CONTAINS SQL COMMENT '';"

// TestSchemaApplyKeepsTheDataAccessTheServerAcceptsE2E applies functions whose
// stated data access sits in a cell MySQL 26.10 and MariaDB 12.3 refuse with
// Error 1418 when binary logging is on and log_bin_trust_function_creators is
// off. Such a server gets READS SQL DATA, with a warning in the plan, so a
// plan never drops a function it cannot create again, and a target holding
// that encoding plans nothing. A server with binary logging off, as CI runs
// MariaDB, or with the variable on, gets the stated data access, and a target
// holding the encoding has its functions altered to it. Each row
// first asserts the binary-log setting it measures, so a server configured
// otherwise fails the row rather than passing it for the wrong reason.
func TestSchemaApplyKeepsTheDataAccessTheServerAcceptsE2E(t *testing.T) {
	tests := []struct {
		name        string
		engine      dbtarget.Engine
		logBin      int
		trusted     int
		target      []string
		wantApplied string
		want        []string
	}{
		{name: "mysql, creators not trusted, into an empty database", engine: dbtarget.MySQLAdmin, logBin: 1,
			target: volatilityEncodedFunctions[:1], wantApplied: lostDataAccessWarning, want: volatilityDataAccess},
		{name: "mysql, creators not trusted, over the encoding", engine: dbtarget.MySQLAdmin, logBin: 1,
			target: volatilityEncodedFunctions, wantApplied: "Schema is synced, no changes to be made.", want: volatilityDataAccess},
		{name: "mysql, creators trusted, into an empty database", engine: dbtarget.MySQLAdmin, logBin: 1, trusted: 1,
			target: volatilityEncodedFunctions[:1], wantApplied: "NOT DETERMINISTIC MODIFIES SQL DATA", want: statedDataAccess},
		{name: "mysql, creators trusted, over the encoding", engine: dbtarget.MySQLAdmin, logBin: 1, trusted: 1,
			target: volatilityEncodedFunctions, wantApplied: alteredDataAccess, want: statedDataAccess},
		{name: "mariadb, no binary log, into an empty database", engine: dbtarget.MariaDBAdmin,
			target: volatilityEncodedFunctions[:1], wantApplied: "NOT DETERMINISTIC MODIFIES SQL DATA", want: statedDataAccess},
		{name: "mariadb, no binary log, over the encoding", engine: dbtarget.MariaDBAdmin,
			target: volatilityEncodedFunctions, wantApplied: alteredDataAccess, want: statedDataAccess},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, test.engine)
			c.Assert(scratch.binaryLog(c), qt.Equals, test.logBin)
			scratch.trustFunctionCreators(c, test.trusted)
			database, target := scratch.builtOneByOne(c, "binlog", test.target...)
			schema := quotedTextSchemaFile(c, binaryLogFunctions)

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, test.wantApplied, historyComment(applied))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
			c.Assert(scratch.functionDataAccess(c, database), qt.DeepEquals, test.want)
		})
	}
}

// TestMigrationsGenerateWritesADataAccessEveryServerAcceptsE2E generates a
// migration on a MySQL server that trusts function creators, which accepts
// the data access [binaryLogFunctions] states. The file runs later, on a
// server whose binary-log settings nobody knows, so it creates the functions
// READS SQL DATA with a warning, and once it is applied the next generation
// finds nothing to write: the comparison reads the file's server as unknown
// too.
func TestMigrationsGenerateWritesADataAccessEveryServerAcceptsE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	c.Assert(scratch.binaryLog(c), qt.Equals, 1)
	scratch.trustFunctionCreators(c, 1)
	database, url := scratch.database(c, "binlog_file")
	schema := quotedTextSchemaFile(c, binaryLogFunctions)
	dir := c.TempDir()

	generated := runPtahIn(c, "migrations", "generate", "--db-url", url, "--schema-file", schema, "--migrations-dir", dir, "--name", "functions")
	up := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)
	again := runPtahIn(c, "migrations", "generate", "--db-url", url, "--schema-file", schema, "--migrations-dir", dir, "--name", "again")

	c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
	c.Assert(generated.Stderr, qt.Contains, "log_bin_trust_function_creators on", historyComment(generated))
	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "no migration files generated", historyComment(again))
	c.Assert(scratch.functionDataAccess(c, database), qt.DeepEquals, volatilityDataAccess)
}

// TestComparisonsReadTheDataAccessTheServerAcceptsE2E compares functions that
// a target holds as READS SQL DATA with [binaryLogFunctions], which states
// CONTAINS SQL and MODIFIES SQL DATA, through `schema apply --dry-run`,
// `schema compare` and `schema drift`. The three answer for the connected
// server, so they agree: where the server accepts the stated data access, each
// finds the functions changed, and where it refuses it, each finds them in
// sync. Compared as for a server nobody knows, compare and drift reported a
// server that accepts it as in sync while apply altered the functions. Each
// row first asserts the binary-log setting it measures.
func TestComparisonsReadTheDataAccessTheServerAcceptsE2E(t *testing.T) {
	tests := []struct {
		name        string
		engine      dbtarget.Engine
		logBin      int
		trusted     int
		wantApply   string
		wantCompare string
		wantDrift   string
	}{
		{name: "mysql, creators not trusted", engine: dbtarget.MySQLAdmin, logBin: 1,
			wantApply: "Schema is synced, no changes to be made.", wantCompare: "No schema differences detected.",
			wantDrift: "No schema drift detected."},
		{name: "mysql, creators trusted", engine: dbtarget.MySQLAdmin, logBin: 1, trusted: 1,
			wantApply: alteredDataAccess, wantCompare: "functions_modified (3): f_bare, f_contains, f_modifies",
			wantDrift: "- functions_modified: 3 "},
		{name: "mariadb, no binary log", engine: dbtarget.MariaDBAdmin,
			wantApply: alteredDataAccess, wantCompare: "functions_modified (3): f_bare, f_contains, f_modifies",
			wantDrift: "- functions_modified: 3 "},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, test.engine)
			c.Assert(scratch.binaryLog(c), qt.Equals, test.logBin)
			scratch.trustFunctionCreators(c, test.trusted)
			_, target := scratch.builtOneByOne(c, "binlog_compare", volatilityEncodedFunctions...)
			schema := quotedTextSchemaFile(c, binaryLogFunctions)

			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")
			compared := runPtahIn(c, "schema", "compare", "--db-url", target, "--schema-file", schema)
			drift := runPtahIn(c, "schema", "drift", "--db-url", target, "--schema-file", schema)

			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, test.wantApply, historyComment(planned))
			c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
			c.Assert(compared.Stdout, qt.Contains, test.wantCompare, historyComment(compared))
			c.Assert(drift.Stdout, qt.Contains, test.wantDrift, historyComment(drift))
		})
	}
}

// binaryLog answers @@GLOBAL.log_bin.
func (s mysqlScratch) binaryLog(c *qt.C) int {
	c.Helper()
	var logBin int
	c.Assert(s.admin.QueryRowContext(c.Context(), "SELECT @@GLOBAL.log_bin").Scan(&logBin), qt.IsNil)
	return logBin
}

// trustFunctionCreators sets @@GLOBAL.log_bin_trust_function_creators for
// the rest of the test and sets the value it found back when the test ends.
// The variable is global, so every session the server opens meanwhile reads
// it; the tests of this package run one at a time.
func (s mysqlScratch) trustFunctionCreators(c *qt.C, trusted int) {
	c.Helper()
	var found int
	c.Assert(s.admin.QueryRowContext(c.Context(), "SELECT @@GLOBAL.log_bin_trust_function_creators").Scan(&found), qt.IsNil)
	c.Cleanup(func() {
		_, err := s.admin.ExecContext(context.Background(), "SET GLOBAL log_bin_trust_function_creators = ?", found)
		c.Check(err, qt.IsNil)
	})
	_, err := s.admin.ExecContext(c.Context(), "SET GLOBAL log_bin_trust_function_creators = ?", trusted)
	c.Assert(err, qt.IsNil)
}

// functionDataAccess answers the data access of f_bare, f_contains and
// f_modifies in database, in that order.
func (s mysqlScratch) functionDataAccess(c *qt.C, database string) []string {
	c.Helper()
	return []string{
		s.routineDataAccess(c, database, "f_bare"),
		s.routineDataAccess(c, database, "f_contains"),
		s.routineDataAccess(c, database, "f_modifies"),
	}
}
