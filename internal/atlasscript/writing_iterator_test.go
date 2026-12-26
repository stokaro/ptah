package atlasscript_test

import (
	"context"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasscript"
	"ptah.run/internal/connector/pgconnect"
	"ptah.run/internal/connector/sqliteconnect"
)

// claimScript takes two rows at a time out of q with a query that writes, and
// records them in done.
const claimScript = `
script "loop" "claim" {
  iterator "keyset" {
    cursor {
      id = int
      at = string
    }
    init { sql = "DELETE FROM q WHERE id IN (SELECT id FROM q ORDER BY id LIMIT 2) RETURNING id, at" }
    next {
      sql  = "DELETE FROM q WHERE id IN (SELECT id FROM q WHERE id > ? ORDER BY id LIMIT 2) RETURNING id, at"
      args = [cursor.id]
    }
  }
  do {
    exec "record" {
      sql  = "INSERT INTO done (id, at) SELECT value, ? FROM json_each(?)"
      args = [%s, jsonencode(iterator.keyset.batch[*].id)]
    }
  }
}
`

func openQueue(c *qt.C) []string {
	c.Helper()
	return []string{
		"CREATE TABLE q (id INTEGER PRIMARY KEY, at DATETIME)",
		`INSERT INTO q VALUES (1, '2024-01-01 01:00:00'), (2, '2024-01-01 02:00:00'),
		 (3, '2024-01-01 03:00:00'), (4, '2024-01-01 04:00:00'), (5, '2024-01-01 05:00:00')`,
		"CREATE TABLE done (id INTEGER, at TEXT)",
	}
}

// An iterator query that writes runs once for each page: it cannot be read a
// second time for the stored text of its date column, and it needs none while
// nothing binds that column.
func TestRunLoop_AWritingIteratorRunsEachPageOnce(t *testing.T) {
	c := qt.New(t)
	db := openWith(c, openQueue(c)...)
	scripts := parse(c, fmt.Sprintf(claimScript, `"claimed"`))

	outcome, err := atlasscript.RunLoop(context.Background(), db, scripts[0], sqliteOptions())

	c.Assert(err, qt.IsNil)
	c.Assert(outcome.Rows, qt.Equals, 5)
	c.Assert(column(c, db, "SELECT id FROM done ORDER BY id"), qt.DeepEquals, []int64{1, 2, 3, 4, 5})
	c.Assert(column(c, db, "SELECT count(*) FROM q"), qt.DeepEquals, []int64{0})
}

// A page that stops the loop keeps the rows its query would have removed.
func TestRunLoop_AWritingIteratorKeepsAPageItCannotCarry(t *testing.T) {
	c := qt.New(t)
	db := openWith(c, openQueue(c)...)
	scripts := parse(c, fmt.Sprintf(claimScript, "iterator.keyset.cursor.at"))

	_, err := atlasscript.RunLoop(context.Background(), db, scripts[0], sqliteOptions())

	c.Assert(err, qt.ErrorMatches, `loop "claim" batch 1: exec "record" .*column "at" cannot be bound exactly: .*CAST\(\.\.\. AS TEXT\)`)
	c.Assert(column(c, db, "SELECT count(*) FROM q"), qt.DeepEquals, []int64{5})
	c.Assert(column(c, db, "SELECT count(*) FROM done"), qt.DeepEquals, []int64{0})
}

// A column declared string binds what the driver says a text column takes: its
// text where the engine compares the two alike, and the number itself on SQLite.
func TestRunLoop_ADeclaredStringBindsAsTheDriverTakesText(t *testing.T) {
	tests := []struct {
		name   string
		driver atlasscript.Driver
		want   string
	}{
		{name: "PostgreSQL", driver: pgconnect.Service{}, want: "text"},
		{name: "SQLite", driver: sqliteconnect.Service{}, want: "integer"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openWith(c,
				"CREATE TABLE t (k INTEGER PRIMARY KEY)",
				"INSERT INTO t VALUES (1)",
				// A column without a type keeps what is bound to it.
				"CREATE TABLE log (ref)",
			)
			scripts := parse(c, `
script "loop" "log" {
  iterator "keyset" {
    cursor { k = string }
    init { sql = "SELECT k FROM t ORDER BY k LIMIT 1" }
    next {
      sql  = "SELECT k FROM t WHERE k > ? ORDER BY k LIMIT 1"
      args = [cursor.k]
    }
  }
  do {
    exec "log" {
      sql  = "INSERT INTO log (ref) VALUES (?)"
      args = [iterator.keyset.cursor.k]
    }
  }
}
`)

			_, err := atlasscript.RunLoop(context.Background(), db, scripts[0],
				atlasscript.RunOptions{Now: fixedClock(), Driver: test.driver, MaxBatches: 5})

			c.Assert(err, qt.IsNil)
			var kind string
			c.Assert(db.QueryRow("SELECT typeof(ref) FROM log").Scan(&kind), qt.IsNil)
			c.Assert(kind, qt.Equals, test.want)
		})
	}
}
