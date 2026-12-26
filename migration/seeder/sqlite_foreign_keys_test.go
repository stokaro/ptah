package seeder_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/seeder"
)

// TestApplySQLiteForeignKeysOff_HappyPath keeps the rows that reference a table
// the seed rebuilds. SQLite ignores the pragma inside the transaction of a
// seed, so with foreign keys left on the DROP TABLE deletes them.
func TestApplySQLiteForeignKeysOff_HappyPath(t *testing.T) {
	const rebuild = `CREATE TABLE new_countries (code TEXT PRIMARY KEY, name TEXT);
INSERT INTO new_countries (code) SELECT code FROM countries;
DROP TABLE countries;
ALTER TABLE new_countries RENAME TO countries;`
	tests := []struct {
		name string
		seed string
	}{
		{name: "leading", seed: "PRAGMA foreign_keys = off;\n" + rebuild + "\nPRAGMA foreign_keys = on;"},
		{name: "after another statement", seed: "UPDATE cities SET name = 'Praha';\nPRAGMA foreign_keys = 0;\n" + rebuild},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := openSeedTarget(c)
			for _, statement := range []string{
				"DROP TABLE countries",
				"CREATE TABLE countries (code TEXT PRIMARY KEY)",
				"CREATE TABLE cities (name TEXT, country TEXT REFERENCES countries(code) ON DELETE CASCADE)",
				"INSERT INTO countries VALUES ('cz')",
				"INSERT INTO cities VALUES ('Prague', 'cz')",
			} {
				_, err := conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil)
			}

			_, err := seeder.Apply(c.Context(), conn, seedsWith(test.seed), devOptions())

			c.Assert(err, qt.IsNil)
			var cities, enforced int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT count(*) FROM cities").Scan(&cities), qt.IsNil)
			c.Assert(cities, qt.Equals, 1)
			c.Assert(conn.QueryRowContext(c.Context(), "PRAGMA foreign_keys").Scan(&enforced), qt.IsNil)
			c.Assert(enforced, qt.Equals, 1)
		})
	}
}
