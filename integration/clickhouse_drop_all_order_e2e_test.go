//go:build integration

package integration_test

import (
	"net/url"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// droppedObject is the end of a planned ClickHouse drop: the object's own
// name, after the database where the drop names one, and SYNC.
var droppedObject = regexp.MustCompile("`[^`]+` SYNC$")

// TestDBDropAllDryRunListsClickHouseDropsInLoadingOrderE2E plans `ptah db
// drop-all --dry-run` over a ClickHouse database whose objects need one
// another to load: a dictionary reads the table source, a Dictionary-engine
// table and a DEFAULT with dictGet read the dictionary. Both lines refuse a
// drop of an object another one still needs (code 630), so the reset drops
// the readers first, and the dry run lists the drops in that order, though a
// dictionary's kind sorts before a table's. The run then drops every object.
// The Dictionary engine names its dictionary with the database, since 24.10
// does not resolve a bare name against the connection's database (code 36).
func TestDBDropAllDryRunListsClickHouseDropsInLoadingOrderE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			database := databaseNameOf(c, target)
			address, err := url.Parse(target)
			c.Assert(err, qt.IsNil)
			password, _ := address.User.Password()
			conn := connectDevDialect(c, target)
			for _, statement := range []string{
				"CREATE TABLE source (id UInt64, v String) ENGINE = MergeTree ORDER BY id",
				"CREATE DICTIONARY lookup (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB '" + database +
					"' TABLE 'source' USER '" + address.User.Username() + "' PASSWORD '" + password + "')) LIFETIME(0) LAYOUT(FLAT())",
				"CREATE TABLE lookup_table (id UInt64, v String) ENGINE = Dictionary(" + database + ".lookup)",
				"CREATE TABLE enriched (id UInt64, v String DEFAULT dictGet('" + database + ".lookup', 'v', id)) ENGINE = MergeTree ORDER BY id",
			} {
				_, err := conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			plan := runPtahIn(c, "db", "drop-all", "--db-url", target, "--dry-run")
			dropped := runPtahIn(c, "db", "drop-all", "--db-url", target, "--auto-approve")

			c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
			var order []string
			for _, change := range plannedCleanupChanges(plan.Stdout) {
				order = append(order, droppedObject.FindString(change))
			}
			c.Assert(order, qt.DeepEquals, []string{"`lookup_table` SYNC", "`enriched` SYNC", "`lookup` SYNC", "`source` SYNC"},
				qt.Commentf("%s", plan.Stdout))
			c.Assert(dropped.ExitCode, qt.Equals, 0, historyComment(dropped))
			c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}
