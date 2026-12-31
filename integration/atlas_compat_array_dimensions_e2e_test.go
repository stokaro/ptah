//go:build integration

package integration_test

import (
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestCompatSchemaApplyOfATimeArrayWithTwoDimensions_HappyPathE2E applies date
// and time columns with two array dimensions, on a new table and on a table that
// exists. The time zone words are part of the element's name: written behind the
// first pair of brackets, PostgreSQL refuses the type with a syntax error.
func TestCompatSchemaApplyOfATimeArrayWithTwoDimensions_HappyPathE2E(t *testing.T) {
	const columns = `, a timestamp[][], b timestamptz[][], c time[][], d timetz[][], e timestamptz(3)[][], f varchar(10)[][]`
	tests := []struct{ name, held string }{
		{name: "a new table", held: "SELECT 1"},
		{name: "a table that exists", held: "CREATE TABLE ta (id int PRIMARY KEY)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target, dev := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			db, err := sql.Open("pgx", postgresFamilyDriverURL(c, target))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(db.Close(), qt.IsNil) }()
			_, err = db.ExecContext(c.Context(), test.held)
			c.Assert(err, qt.IsNil)
			file := "file://" + writeDeclaredSchemaFile(c, "ta.sql", "CREATE TABLE ta (id int PRIMARY KEY"+columns+");\n")

			applied, err := runCompatVerb("schema", "apply", "--auto-approve", "--to", file, "--dev-url", dev, "--url", target)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", applied))
			settled, err := runCompatVerb("schema", "apply", "--auto-approve", "--to", file, "--dev-url", dev, "--url", target)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", settled))
			c.Assert(settled, qt.Contains, "Schema is synced")
			var types string
			c.Assert(db.QueryRowContext(c.Context(), `SELECT string_agg(format_type(atttypid, atttypmod), ', ' ORDER BY attnum)
				FROM pg_attribute WHERE attrelid = 'ta'::regclass AND attnum > 1`).Scan(&types), qt.IsNil)
			c.Assert(types, qt.Equals, "timestamp without time zone[], timestamp with time zone[], time without time zone[], "+
				"time with time zone[], timestamp(3) with time zone[], character varying(10)[]")
		})
	}
}
