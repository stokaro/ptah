//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestMigrationsDownLeavesASharedSequenceE2E removes the default of one table
// that draws its id from a sequence another table uses too, and rolls back.
// The sequence keeps its value, so the other table's next insert gets an id
// nobody holds. Where the migration removes the sequence as well, the rollback
// creates it past the ids of both tables.
func TestMigrationsDownLeavesASharedSequenceE2E(t *testing.T) {
	const (
		tables = "CREATE TABLE a (id bigint PRIMARY KEY DEFAULT nextval('ids'));\nCREATE TABLE b (id bigint PRIMARY KEY DEFAULT nextval('ids'));\n"
		rows   = "INSERT INTO b SELECT nextval('ids') FROM generate_series(1, 100);\nINSERT INTO a DEFAULT VALUES;\nINSERT INTO a DEFAULT VALUES;\n"
	)
	for _, test := range []struct{ name, fixture, schema, highest string }{
		{name: "the default alone", highest: "103", fixture: "INSERT INTO a DEFAULT VALUES;\nINSERT INTO b SELECT nextval('ids') FROM generate_series(1, 100);\n",
			schema: "CREATE SEQUENCE ids;\nCREATE TABLE a (id bigint PRIMARY KEY);\nCREATE TABLE b (id bigint PRIMARY KEY DEFAULT nextval('ids'));\n"},
		{name: "the sequence too", highest: "104", fixture: rows,
			schema: "CREATE TABLE a (id bigint PRIMARY KEY);\nCREATE TABLE b (id bigint PRIMARY KEY);\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := newHeldStateTarget(c, "CREATE SEQUENCE ids;\n"+tables+test.fixture)

			down := target.upAndDown(c, test.schema)

			_, err := target.db.ExecContext(c.Context(), "INSERT INTO a DEFAULT VALUES; INSERT INTO b DEFAULT VALUES;")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", down))
			c.Assert(queryStrings(c, target.db, "SELECT max(id)::text FROM (SELECT id FROM a UNION ALL SELECT id FROM b) held"), qt.DeepEquals, []string{test.highest})
		})
	}
}
