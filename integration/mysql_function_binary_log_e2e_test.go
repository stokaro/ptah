//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// binaryLogFunctions declares functions whose characteristics state a data
// access a server with binary logging refuses beside NOT DETERMINISTIC, and
// one that states none, which the server stores as CONTAINS SQL.
const binaryLogFunctions = "CREATE TABLE t (id int PRIMARY KEY);\n" +
	"CREATE FUNCTION f_bare() RETURNS int NOT DETERMINISTIC RETURN 1;\n" +
	"CREATE FUNCTION f_contains() RETURNS int CONTAINS SQL RETURN 2;\n" +
	"CREATE FUNCTION f_modifies() RETURNS int NOT DETERMINISTIC MODIFIES SQL DATA RETURN 3;\n"

// TestSchemaApplyCreatesAFunctionTheBinaryLogAcceptsE2E applies functions
// whose stated data access sits in a cell MySQL 26.10 refuses with Error 1418
// under its defaults, log_bin on and log_bin_trust_function_creators off.
// Written back with that data access, the apply fails, and a plan that drops
// such a function to create it again loses it. The functions are written as
// their volatility, READS SQL DATA, on both engines, and a target that
// already holds that encoding plans nothing.
func TestSchemaApplyCreatesAFunctionTheBinaryLogAcceptsE2E(t *testing.T) {
	tests := []struct {
		name        string
		target      []string
		wantApplied string
	}{
		{name: "into an empty database", target: []string{"CREATE TABLE t (id int PRIMARY KEY)"}, wantApplied: "CREATE FUNCTION"},
		{name: "over the volatility's encoding", target: []string{
			"CREATE TABLE t (id int PRIMARY KEY)",
			"CREATE FUNCTION f_bare() RETURNS int READS SQL DATA RETURN 1",
			"CREATE FUNCTION f_contains() RETURNS int READS SQL DATA RETURN 2",
			"CREATE FUNCTION f_modifies() RETURNS int READS SQL DATA RETURN 3",
		}, wantApplied: "Schema is synced, no changes to be made."},
	}
	for _, engine := range storedValueEngines {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.engine)
				database, target := scratch.builtOneByOne(c, "binlog", test.target...)
				schema := quotedTextSchemaFile(c, binaryLogFunctions)

				applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
				planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, test.wantApplied, historyComment(applied))
				c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
				c.Assert([]string{
					scratch.routineDataAccess(c, database, "f_bare"),
					scratch.routineDataAccess(c, database, "f_contains"),
					scratch.routineDataAccess(c, database, "f_modifies"),
				}, qt.DeepEquals, []string{"READS SQL DATA", "READS SQL DATA", "READS SQL DATA"})
			})
		}
	}
}
