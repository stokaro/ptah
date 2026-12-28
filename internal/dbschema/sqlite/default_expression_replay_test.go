package sqlite_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/dbschema/sqlite"
)

func TestReadQuotedExpressionDefaultsReplaysValues(t *testing.T) {
	c := qt.New(t)
	source, target := openMemoryDB(t), openMemoryDB(t)
	_, err := source.ExecContext(t.Context(), `CREATE TABLE t(d text DEFAULT ('a'||'b'), e text DEFAULT ('a' || upper('b') || 'c'), literal text DEFAULT 'it''s')`)
	c.Assert(err, qt.IsNil)
	schema, err := sqlite.NewSQLiteReader(source, "main").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	desired, err := dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), schema, "sqlite", must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	statements, err := builtin.GetOrderedCreateStatements(desired, "sqlite")
	c.Assert(err, qt.IsNil)
	for _, statement := range statements {
		_, err = target.ExecContext(t.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	_, err = target.ExecContext(t.Context(), "INSERT INTO t DEFAULT VALUES")
	c.Assert(err, qt.IsNil)
	var d, e, literal string
	c.Assert(target.QueryRowContext(t.Context(), "SELECT d,e,literal FROM t").Scan(&d, &e, &literal), qt.IsNil)
	c.Assert(d, qt.Equals, "ab")
	c.Assert(e, qt.Equals, "aBc")
	c.Assert(literal, qt.Equals, "it's")
}
