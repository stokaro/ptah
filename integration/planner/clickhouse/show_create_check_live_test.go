//go:build integration

package clickhouse_test

import (
	"context"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/internal/dbtarget"
)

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
