//go:build integration

package integration_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/readscope"
)

func TestViewColumnNamesSurviveCatalogReadAndReplayE2E(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "mariadb", "sqlserver", "oracle"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			ctx := c.Context()
			conn, err := dbschema.ConnectToDatabase(ctx, viewFixtureDatabase(c, dialect))
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(conn)
			_, err = conn.ExecContext(ctx, "CREATE TABLE vc_source (id INTEGER PRIMARY KEY, qty INTEGER)")
			c.Assert(err, qt.IsNil)
			_, err = conn.ExecContext(ctx, "CREATE VIEW vc_original (item_id, quantity) AS SELECT id, qty + 1 FROM vc_source")
			c.Assert(err, qt.IsNil)

			read, err := conn.Reader().ReadSchemaContext(readscope.Authored(ctx))
			c.Assert(err, qt.IsNil)
			pos := slices.IndexFunc(read.Views, func(view catalog.View) bool {
				return strings.EqualFold(view.Name, "vc_original")
			})
			c.Assert(pos, qt.Not(qt.Equals), -1)

			ddl, err := builtin.RenderSQL(dialect, &ast.CreateViewNode{Name: "VC_REPLAY", Body: read.Views[pos].Body})
			c.Assert(err, qt.IsNil)
			statements := sqlutil.SplitStatementsWithCommentsForDialect(ddl, dialect)
			c.Assert(statements, qt.HasLen, 1)
			_, err = conn.ExecContext(ctx, statements[0])
			c.Assert(err, qt.IsNil)

			rows, err := conn.QueryContext(ctx, "SELECT item_id, quantity FROM VC_REPLAY")
			c.Assert(err, qt.IsNil)
			defer rows.Close()
			names, err := rows.Columns()
			c.Assert(err, qt.IsNil)
			for i, name := range names {
				names[i] = strings.ToLower(name)
			}
			c.Assert(names, qt.DeepEquals, []string{"item_id", "quantity"})
			c.Assert(rows.Next(), qt.IsFalse)
			c.Assert(rows.Err(), qt.IsNil)
		})
	}
}

func TestTerminatedViewBodyPreservesItsCheckOptionE2E(t *testing.T) {
	for _, dialect := range []string{"sqlserver", "oracle"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			ctx := c.Context()
			conn, err := dbschema.ConnectToDatabase(ctx, viewFixtureDatabase(c, dialect))
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(conn)
			_, err = conn.ExecContext(ctx, "CREATE TABLE vc_base (id INTEGER PRIMARY KEY)")
			c.Assert(err, qt.IsNil)
			ddl, err := builtin.RenderSQL(dialect, &ast.CreateViewNode{
				Name: "VC_CHECKED", Body: "SELECT id FROM vc_base WHERE id > 0;", WithCheck: true,
			})
			c.Assert(err, qt.IsNil)
			statements := sqlutil.SplitStatementsWithCommentsForDialect(ddl, dialect)
			c.Assert(statements, qt.HasLen, 1)
			_, err = conn.ExecContext(ctx, statements[0])
			c.Assert(err, qt.IsNil)

			_, validErr := conn.ExecContext(ctx, "INSERT INTO VC_CHECKED (id) VALUES (1)")
			_, invalidErr := conn.ExecContext(ctx, "INSERT INTO VC_CHECKED (id) VALUES (-1)")
			c.Assert(validErr, qt.IsNil)
			c.Assert(invalidErr, qt.IsNotNil)
		})
	}
}

func viewFixtureDatabase(c *qt.C, dialect string) string {
	c.Helper()
	switch dialect {
	case "sqlite":
		return sqliteScratchURL(c)
	case "mysql":
		return mysqlFamilyEmptyDatabase(c, dbtarget.MySQLAdmin)
	case "mariadb":
		return mysqlFamilyEmptyDatabase(c, dbtarget.MariaDBAdmin)
	case "sqlserver":
		url := dbtarget.URL(c, dbtarget.SQLServer)
		return newSQLServerLineageDatabase(c, c.Context(), url)
	case "oracle":
		_, url, _ := oracleCaseSensitiveAccount(c, c.Context())
		return url
	default:
		c.Fatalf("unknown view fixture dialect %q", dialect)
		return ""
	}
}
