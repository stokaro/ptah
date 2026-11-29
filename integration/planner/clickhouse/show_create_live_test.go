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
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/engine/builtin"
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
// CHECK condition only inside parentheses refuses the file. Both print
// `CHECK arr != [1, 2]`, where the comma inside the array is the condition's,
// in the file and in the table the server reports.
func TestShowCreateTableWithChecksPlansNothing_HappyPath(t *testing.T) {
	for _, server := range []dbtarget.Engine{dbtarget.ClickHouse, dbtarget.ClickHouse2410} {
		t.Run(server.String(), func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()
			conn := scratchDatabaseOn(c, ctx, server)
			createTable(c, ctx, conn, "CREATE TABLE chk (id Int32, v Int32, w Int32, arr Array(Int32), m Map(String, Int32), "+
				"CONSTRAINT c CHECK v > 0, CONSTRAINT d CHECK (v + w) > 1, CONSTRAINT e CHECK (w < 100), "+
				"CONSTRAINT f CHECK arr != [1, 2], CONSTRAINT g CHECK m != map('a', 1, 'b', 2)) "+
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

// commentedTable is a table written by hand, with a line comment after a bare
// CHECK condition, inside a parenthesized one, inside the engine's argument
// list and after the sort key.
const commentedTable = `CREATE TABLE cm (
  id Int32,
  v Int32,
  w Int32,
  ver UInt32,
  CONSTRAINT c CHECK v > 0 -- v must be positive
  , CONSTRAINT d CHECK (w > 0 -- w too
  )
) ENGINE = ReplacingMergeTree(ver -- version column
) ORDER BY id -- sort key
;
`

// renderedFile renders body, a ClickHouse SQL schema file, offline, as
// `ptah schema render` does: the render reads the declared text as written,
// where a plan asks the server to normalize it first.
func renderedFile(c *qt.C, ctx context.Context, body string) []string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
	desired, err := schemafile.LoadPath(ctx, path, schemafile.Options{SQL: builtintest.Runtime().SQL(), Dialect: platform.ClickHouse})
	c.Assert(err, qt.IsNil)
	rendered, err := renderer.RenderSchema(ctx, must.Must(builtin.New()), renderer.SchemaRequest{
		Target: platform.ClickHouse, Schema: desired,
		Capabilities: capability.ForDialect(platform.ClickHouse), Identifiers: identifier.ForDialect(platform.ClickHouse),
	})
	c.Assert(err, qt.IsNil)
	return rendered.Statements
}

// A SQL schema file written by hand with line comments renders to DDL the
// server accepts, and a plan from the same file against the table it created
// is empty. Kept in the captured text, a comment was rendered as
// `CHECK (v > 0 -- v must be positive),` and
// `ReplacingMergeTree(ver -- version column) ORDER BY (id);`, and the server
// refused the CREATE TABLE with code 62.
func TestCommentedSchemaFileRendersAppliesAndPlansNothing_HappyPath(t *testing.T) {
	for _, server := range []dbtarget.Engine{dbtarget.ClickHouse, dbtarget.ClickHouse2410} {
		t.Run(server.String(), func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()
			conn := scratchDatabaseOn(c, ctx, server)

			applyPlan(c, ctx, conn, renderedFile(c, ctx, commentedTable))
			plan, err := planFromFile(c, ctx, conn, "schema.sql", commentedTable)

			c.Assert(err, qt.IsNil)
			c.Assert(must.Must(plan.Statements()), qt.HasLen, 0)
			var shown string
			c.Assert(conn.QueryRowContext(ctx, "SHOW CREATE TABLE cm").Scan(&shown), qt.IsNil)
			c.Assert(shown, qt.Matches, `(?s).*CONSTRAINT c CHECK \(?v > 0\)?,\s+CONSTRAINT d CHECK \(?w > 0\)?\s+\)\s+ENGINE = ReplacingMergeTree\(ver\)\s.*`)
		})
	}
}
