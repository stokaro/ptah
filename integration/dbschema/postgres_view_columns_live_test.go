//go:build integration

package dbschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/parser"
)

// viewColumnsDocument declares a view whose output columns are named by
// `column` blocks rather than by aliases in the body.
//
// The body names its table with the schema. A view body is the author's SQL and
// Ptah renders it verbatim, so an unqualified name is resolved by the server
// through search_path, which does not hold a schema this test just created.
// That holds for a view with no column blocks too, and is not what this test is
// about.
var viewColumnsDocument = map[string]string{"schema.hcl": `
schema "%[1]s" {}

table "t" {
  schema = schema.%[1]s
  column "id" {
    type = int
    null = true
  }
  column "label" {
    type = text
    null = true
  }
}

view "v" {
  schema = schema.%[1]s
  as     = "SELECT id AS old_id, label AS old_label FROM %[1]s.t"
  column "ident" {
  }
  column "name" {
  }
}
`}

// TestPostgresLiveViewColumnsConverge is the test this rewrite could not have
// been added without.
//
// PostgreSQL gives the column list priority over aliases already in SELECT.
// The rendered body must replace those aliases so the server accepts it and
// the catalog read converges on the declared names (stokaro/ptah#4933).
//
// Three steps: the server accepts the rewritten statement, the columns it holds
// are the ones the declaration named, and comparing the document against what
// the server now holds finds nothing to do.
func TestPostgresLiveViewColumnsConverge(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)

	live := settleDocument(c, conn, schemaName, viewColumnsDocument)
	c.Assert(live.Views, qt.HasLen, 1)

	// The columns the view holds are the declared ones, which is the property
	// the blocks exist for.
	rows, err := conn.QueryContext(c.Context(),
		`SELECT column_name FROM information_schema.columns
		 WHERE table_schema = $1 AND table_name = 'v' ORDER BY ordinal_position`, schemaName)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var columns []string
	for rows.Next() {
		var column string
		c.Assert(rows.Scan(&column), qt.IsNil)
		columns = append(columns, column)
	}
	c.Assert(rows.Err(), qt.IsNil)
	c.Assert(columns, qt.DeepEquals, []string{"ident", "name"})
}

// TestPostgresLiveSQLViewColumnListOverridesSelectAliases proves that the SQL
// reader's rewritten view executes and returns values under the names declared
// by the column list, even when the SELECT already names both items.
func TestPostgresLiveSQLViewColumnListOverridesSelectAliases(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)
	_, err := conn.ExecContext(c.Context(), `CREATE TABLE "`+schemaName+`".t (id integer PRIMARY KEY, name text)`)
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(c.Context(), `INSERT INTO "`+schemaName+`".t (id, name) VALUES (7, 'Ada')`)
	c.Assert(err, qt.IsNil)

	statements, err := parser.NewParser(`CREATE VIEW v (label, key) AS SELECT name AS shown, id AS old_id FROM "` + schemaName + `".t;`).Parse()
	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 1)
	view, ok := statements.Statements[0].(*ast.CreateViewNode)
	c.Assert(ok, qt.IsTrue)
	_, err = conn.ExecContext(c.Context(), `CREATE VIEW "`+schemaName+`".v AS `+view.Body)
	c.Assert(err, qt.IsNil)

	var label string
	var key int
	err = conn.QueryRowContext(c.Context(), `SELECT label, key FROM "`+schemaName+`".v`).Scan(&label, &key)
	c.Assert(err, qt.IsNil)
	c.Assert(label, qt.Equals, "Ada")
	c.Assert(key, qt.Equals, 7)
}
