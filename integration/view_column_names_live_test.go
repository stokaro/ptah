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
	tests := []struct {
		dialect string
		target  func(*qt.C) string
	}{
		{"sqlite", sqliteScratchURL},
		{"mysql", func(c *qt.C) string { return mysqlFamilyEmptyDatabase(c, dbtarget.MySQLAdmin) }},
		{"mariadb", func(c *qt.C) string { return mysqlFamilyEmptyDatabase(c, dbtarget.MariaDBAdmin) }},
		{"sqlserver", func(c *qt.C) string {
			url := dbtarget.URL(c, dbtarget.SQLServer)
			return newSQLServerLineageDatabase(c, c.Context(), url)
		}},
		{"oracle", func(c *qt.C) string {
			_, url, _ := oracleCaseSensitiveAccount(c, c.Context())
			return url
		}},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			ctx := c.Context()
			conn, err := dbschema.ConnectToDatabase(ctx, test.target(c))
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

			ddl, err := builtin.RenderSQL(test.dialect, &ast.CreateViewNode{Name: "VC_REPLAY", Body: read.Views[pos].Body})
			c.Assert(err, qt.IsNil)
			statements := sqlutil.SplitSQLStatementsForDialect(ddl, test.dialect)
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
		})
	}
}

func TestTerminatedViewBodyPreservesItsCheckOptionE2E(t *testing.T) {
	tests := []struct {
		dialect string
		target  func(*qt.C) string
	}{
		{"sqlserver", func(c *qt.C) string {
			url := dbtarget.URL(c, dbtarget.SQLServer)
			return newSQLServerLineageDatabase(c, c.Context(), url)
		}},
		{"oracle", func(c *qt.C) string {
			_, url, _ := oracleCaseSensitiveAccount(c, c.Context())
			return url
		}},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			ctx := c.Context()
			conn, err := dbschema.ConnectToDatabase(ctx, test.target(c))
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(conn)
			_, err = conn.ExecContext(ctx, "CREATE TABLE vc_base (id INTEGER PRIMARY KEY)")
			c.Assert(err, qt.IsNil)
			ddl, err := builtin.RenderSQL(test.dialect, &ast.CreateViewNode{
				Name: "VC_CHECKED", Body: "SELECT id FROM vc_base WHERE id > 0;", WithCheck: true,
			})
			c.Assert(err, qt.IsNil)
			statements := sqlutil.SplitSQLStatementsForDialect(ddl, test.dialect)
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
