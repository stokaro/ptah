//go:build integration

package dbschema_test

import (
	"context"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// TestOracleLiveGlobalTemporaryTable reads a global temporary table from the
// server. ALL_TABLES lists it beside an ordinary table, with TEMPORARY 'Y', so
// the read records it as a table it found and does not describe, and leaves
// its index out with it. A plan for a declaration of the ordinary table alone
// names nothing of it, and a declaration of a permanent table at its name is
// refused with the reason the read gave. Read as a table, the plan drops it
// and the declaration compares equal to it.
func TestOracleLiveGlobalTemporaryTable(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.Oracle)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	c.Assert(conn.SchemaWriter().DropAllTables(ctx), qt.IsNil)
	defer func() {
		c.Check(conn.SchemaWriter().DropAllTables(context.WithoutCancel(ctx)), qt.IsNil)
	}()
	for _, statement := range []string{
		"CREATE GLOBAL TEMPORARY TABLE ora_gtt (id NUMBER PRIMARY KEY, a NUMBER) ON COMMIT PRESERVE ROWS",
		"CREATE INDEX ora_gtt_a ON ora_gtt (a)",
		"CREATE TABLE ora_reg (id NUMBER PRIMARY KEY)",
	} {
		c.Assert(conn.SchemaWriter().ExecuteSQL(ctx, statement), qt.IsNil, qt.Commentf("%s", statement))
	}

	live, err := conn.Reader().ReadSchemaContext(ctx)
	c.Assert(err, qt.IsNil)
	var tables, indexes, unread []string
	for _, table := range live.Tables {
		tables = append(tables, table.Name)
	}
	for _, index := range live.Indexes {
		indexes = append(indexes, index.Name)
	}
	for _, table := range live.UnreadTables {
		unread = append(unread, table.Identity.Name.Source)
	}
	c.Assert(tables, qt.DeepEquals, []string{"ORA_REG"})
	c.Assert(indexes, qt.Not(qt.Contains), "ORA_GTT_A")
	c.Assert(unread, qt.DeepEquals, []string{"ORA_GTT"})

	declared := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Reg", Name: "ora_reg"}},
		Fields: []schemamodel.Field{{StructName: "Reg", Name: "id", Type: "NUMBER", Primary: true}},
	}
	diff, err := schemadiff.CompareWithDatabase(ctx, conn, declared, live, nil, builtintest.Runtime())
	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatements(ctx, builtintest.Runtime(), diff, conn.Info().Dialect)
	c.Assert(err, qt.IsNil)
	c.Assert(strings.ToLower(strings.Join(statements, "\n")), qt.Not(qt.Contains), "ora_gtt")

	atTemporary := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Gtt", Name: "ora_gtt"}},
		Fields: []schemamodel.Field{{StructName: "Gtt", Name: "id", Type: "NUMBER", Primary: true}},
	}
	refused, err := schemadiff.CompareWithDatabase(ctx, conn, atTemporary, live, nil, builtintest.Runtime())
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*\.ORA_GTT: a global temporary table, .*`)
	c.Assert(refused, qt.IsNil)
}
