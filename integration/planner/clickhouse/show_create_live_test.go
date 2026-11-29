//go:build integration

package clickhouse_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/schemafile"
)

// loadSQLFile reads body as a ClickHouse SQL schema file, the way planFromFile
// does, and returns the error the read answers.
func loadSQLFile(c *qt.C, ctx context.Context, body string) error {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
	_, err := schemafile.LoadPath(ctx, path, schemafile.Options{SQL: builtintest.Runtime().SQL(), Dialect: platform.ClickHouse})
	return err
}

// A SQL schema file copied from SHOW CREATE TABLE reads back and plans nothing
// on each release line CI starts. Both print a table CHECK's condition without
// parentheses, `CONSTRAINT c CHECK v > 0`, and 24.10 prints `CHECK (v + w) > 1`
// for a condition that opens with a parenthesis, so a parser that takes a
// CHECK condition only inside parentheses refuses the file.
func TestShowCreateTableWithChecksPlansNothing_HappyPath(t *testing.T) {
	for _, server := range []dbtarget.Engine{dbtarget.ClickHouse, dbtarget.ClickHouse2410} {
		t.Run(server.String(), func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()
			conn := scratchDatabaseOn(c, ctx, server)
			createTable(c, ctx, conn, "CREATE TABLE chk (id Int32, v Int32, w Int32, "+
				"CONSTRAINT c CHECK v > 0, CONSTRAINT d CHECK (v + w) > 1, CONSTRAINT e CHECK (w < 100)) "+
				"ENGINE = MergeTree ORDER BY id")
			var shown string
			c.Assert(conn.QueryRowContext(ctx, "SHOW CREATE TABLE chk").Scan(&shown), qt.IsNil)

			plan, err := planFromFile(c, ctx, conn, "schema.sql", shown+";\n")

			c.Assert(err, qt.IsNil)
			c.Assert(must.Must(plan.Statements()), qt.HasLen, 0, qt.Commentf("SHOW CREATE TABLE:\n%s", shown))
		})
	}
}

// A SQL schema file copied from SHOW CREATE TABLE of a table whose engine takes
// arguments reads back with them and plans nothing. Read as the engine's name
// alone, the file left `(ver)` unread and did not parse.
func TestShowCreateTableWithEngineArgumentsPlansNothing_HappyPath(t *testing.T) {
	for _, server := range []dbtarget.Engine{dbtarget.ClickHouse, dbtarget.ClickHouse2410} {
		t.Run(server.String(), func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()
			conn := scratchDatabaseOn(c, ctx, server)
			createTable(c, ctx, conn, "CREATE TABLE rmt (id Int32, v Int32, ver UInt32) ENGINE = ReplacingMergeTree(ver) ORDER BY id")
			var shown string
			c.Assert(conn.QueryRowContext(ctx, "SHOW CREATE TABLE rmt").Scan(&shown), qt.IsNil)

			plan, err := planFromFile(c, ctx, conn, "schema.sql", shown+";\n")

			c.Assert(err, qt.IsNil)
			c.Assert(must.Must(plan.Statements()), qt.HasLen, 0, qt.Commentf("SHOW CREATE TABLE:\n%s", shown))
		})
	}
}

// A SQL schema file copied from SHOW CREATE TABLE of a table with a projection
// is refused by name, since Ptah models no declared projection, and the same
// file without the projection plans nothing: the plan keeps the projection the
// table holds. Read as a column, the projection planned an ADD COLUMN named
// PROJECTION.
func TestShowCreateTableWithAProjectionIsRefusedByName_FailurePath(t *testing.T) {
	for _, server := range []dbtarget.Engine{dbtarget.ClickHouse, dbtarget.ClickHouse2410} {
		t.Run(server.String(), func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()
			conn := scratchDatabaseOn(c, ctx, server)
			createTable(c, ctx, conn, "CREATE TABLE pt (id Int32, v Int32, PROJECTION byv (SELECT v ORDER BY v)) ENGINE = MergeTree ORDER BY id")
			var shown string
			c.Assert(conn.QueryRowContext(ctx, "SHOW CREATE TABLE pt").Scan(&shown), qt.IsNil)

			err := loadSQLFile(c, ctx, shown+";\n")

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*declares PROJECTION byv; Ptah models no declared ClickHouse projection.*`)
			plan, err := planFromFile(c, ctx, conn, "schema.sql", "CREATE TABLE pt (id Int32, v Int32) ENGINE = MergeTree ORDER BY id;\n")
			c.Assert(err, qt.IsNil)
			c.Assert(must.Must(plan.Statements()), qt.HasLen, 0)
		})
	}
}
