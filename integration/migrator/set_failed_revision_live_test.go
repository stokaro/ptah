//go:build integration

package migrator_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
)

// setFailedMigrations has a second migration that inserts one row and stops,
// outside a transaction, and a third that inserts another.
var setFailedMigrations = fstest.MapFS{
	"0000000001_first.up.sql":   {Data: []byte("INSERT INTO ledger VALUES (1);\n")},
	"0000000001_first.down.sql": {Data: []byte("DELETE FROM ledger WHERE amount = 1;\n")},
	"0000000002_second.up.sql": {Data: []byte("-- +ptah no_transaction\nINSERT INTO ledger VALUES (10);\n" +
		"INSERT INTO gate VALUES (1);\n")},
	"0000000002_second.down.sql": {Data: []byte("DELETE FROM ledger WHERE amount = 10;\n")},
	"0000000003_third.up.sql":    {Data: []byte("INSERT INTO ledger VALUES (100);\n")},
	"0000000003_third.down.sql":  {Data: []byte("DELETE FROM ledger WHERE amount = 100;\n")},
}

// A set over a failed migration declares it applied, and the server that
// evaluates which rows are dirty has to read the row that way too. ClickHouse
// refuses a set.
func TestSetRevisionOverAFailedMigrationLive(t *testing.T) {
	engines := []repeatableEngine{
		repeatablePostgres, repeatableCockroachDB, repeatableMySQL, repeatableMariaDB, repeatableSQLServer, repeatableOracle,
	}
	for _, engine := range engines {
		for format := range repairRecordTables {
			t.Run(engine.name+"/"+string(format), func(t *testing.T) {
				c := qt.New(t)
				r := newRepeatableEngineTarget(c, t, engine)
				r.exec(c, "CREATE TABLE ledger (amount INTEGER PRIMARY KEY)")
				mig := r.migrator(c, setFailedMigrations).WithRevisionTableFormat(format)
				c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
				c.Assert(mig.RefuseDirtyRevision(c.Context()), qt.ErrorMatches, `(?s)migration 2 is dirty: .*`)

				_, err := mig.SetRevision(c.Context(), 2)

				c.Assert(err, qt.IsNil)
				c.Assert(mig.RefuseDirtyRevision(c.Context()), qt.IsNil)
				applied, err := mig.GetAppliedMigrations(c.Context())
				c.Assert(err, qt.IsNil)
				c.Assert(applied, qt.DeepEquals, []int64{1, 2})
				c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
				c.Assert(r.ledgerTotal(c), qt.Equals, int64(111))
			})
		}
	}
}
