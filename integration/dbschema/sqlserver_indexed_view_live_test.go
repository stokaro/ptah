//go:build integration

package dbschema_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/schemafile"
)

// indexedViewDocument is a SQL file that creates the table t, the view v WITH
// SCHEMABINDING over body, and two indexes on the view in schema. The
// nonclustered index comes first and by the name that sorts first: SQL Server
// takes it only once the view has a unique clustered index.
func indexedViewDocument(schema, body string) string {
	return fmt.Sprintf(`CREATE TABLE [%[1]s].[t] (a int NOT NULL, b int NOT NULL);
GO
CREATE VIEW [%[1]s].[v] WITH SCHEMABINDING AS %[2]s;
GO
CREATE NONCLUSTERED INDEX [a_nonclustered] ON [%[1]s].[v] (b);
CREATE UNIQUE CLUSTERED INDEX [z_clustered] ON [%[1]s].[v] (a);
`, schema, body)
}

// loadIndexedViewDocument writes document to a file and loads it the way every
// CLI verb loads a schema file.
func loadIndexedViewDocument(c *qt.C, document string) (*schemamodel.Database, error) {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(document), 0o600), qt.IsNil)
	return schemafile.LoadSources(c.Context(), []schemafile.Source{{URL: path}},
		schemafile.Options{YAML: builtintest.Runtime().YAML(), SQL: builtintest.Runtime().SQL(), HCL: builtintest.Runtime().HCL(), Dialect: platform.SQLServer},
	)
}

// viewIndexes names the indexes the read holds on the view v, each with its
// method, sorted, so an assertion says which indexes and of which kind.
func viewIndexes(live *catalog.Database) []string {
	var indexes []string
	for _, index := range live.Indexes {
		if index.TableName == "v" {
			indexes = append(indexes, index.Name+" "+index.Method)
		}
	}
	slices.Sort(indexes)
	return indexes
}

// TestSQLServerLiveIndexedView applies a view WITH SCHEMABINDING and its
// indexes from a SQL file, reads them back, and plans nothing on a second
// run. Then the view's query changes: CREATE OR ALTER VIEW drops every index
// of the view, measured on SQL Server 2025 (17.0.5065.9), so the plan writes no
// DROP INDEX and creates both indexes again after the change, and the run
// after it is empty too.
func TestSQLServerLiveIndexedView(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.SQLServer)
	c := qt.New(t)
	ctx := t.Context()

	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	schemaName := fmt.Sprintf("ptah_iv_%d", time.Now().UnixNano())
	quoted := quoteSQLServerIdentifier(schemaName)
	_, err = conn.ExecContext(ctx, "EXEC('CREATE SCHEMA "+quoted+"')")
	c.Assert(err, qt.IsNil)
	defer func() {
		_, _ = conn.ExecContext(ctx, "DROP VIEW IF EXISTS "+quoted+".[v]")
		_, _ = conn.ExecContext(ctx, "DROP TABLE IF EXISTS "+quoted+".[t]")
		_, _ = conn.ExecContext(ctx, "DROP SCHEMA IF EXISTS "+quoted)
	}()

	declared, err := loadIndexedViewDocument(c, indexedViewDocument(schemaName, "SELECT a, b FROM "+quoted+".[t]"))
	c.Assert(err, qt.IsNil)
	statements := planDocumentAgainstLive(c, conn, declared, schemaName)
	// The schema guard, the table, the view, and the clustered index ahead of
	// the nonclustered one.
	c.Assert(statements, qt.HasLen, 5)
	c.Assert(statements[3], qt.Matches, `CREATE UNIQUE CLUSTERED INDEX \[z_clustered\] .*`)
	applyStatements(c, conn, statements)

	live, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, []string{schemaName})
	c.Assert(err, qt.IsNil)
	c.Assert(viewIndexes(live), qt.DeepEquals, []string{"a_nonclustered ", "z_clustered CLUSTERED"})
	c.Assert(live.Views, qt.HasLen, 1)
	c.Assert(live.Views[0].Attributes, qt.DeepEquals, []string{"SCHEMABINDING"})
	c.Assert(planDocumentAgainstLive(c, conn, declared, schemaName), qt.HasLen, 0)

	changed, err := loadIndexedViewDocument(c, indexedViewDocument(schemaName, "SELECT a, b, a + b AS c FROM "+quoted+".[t]"))
	c.Assert(err, qt.IsNil)
	statements = planDocumentAgainstLive(c, conn, changed, schemaName)
	c.Assert(strings.Join(statements, "\n"), qt.Not(qt.Contains), "DROP INDEX")
	c.Assert(statements, qt.HasLen, 3)
	applyStatements(c, conn, statements)

	live, err = dbschema.ReadSchemaWithSchemasContext(ctx, conn, []string{schemaName})
	c.Assert(err, qt.IsNil)
	c.Assert(viewIndexes(live), qt.DeepEquals, []string{"a_nonclustered ", "z_clustered CLUSTERED"})
	c.Assert(planDocumentAgainstLive(c, conn, changed, schemaName), qt.HasLen, 0)
}

// TestSQLServerLiveIndexOnUnboundView refuses an index on a view created
// without SCHEMABINDING before connecting, and the server refuses the same
// file: measured on SQL Server 2025 (17.0.5065.9), Msg 1939 "Cannot create
// index on view because the view is not schema bound". The server's answer is
// what makes the refusal right rather than strict.
func TestSQLServerLiveIndexOnUnboundView(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.SQLServer)
	c := qt.New(t)
	ctx := t.Context()

	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	schemaName := fmt.Sprintf("ptah_uv_%d", time.Now().UnixNano())
	quoted := quoteSQLServerIdentifier(schemaName)
	_, err = conn.ExecContext(ctx, "EXEC('CREATE SCHEMA "+quoted+"')")
	c.Assert(err, qt.IsNil)
	defer func() {
		_, _ = conn.ExecContext(ctx, "DROP VIEW IF EXISTS "+quoted+".[v]")
		_, _ = conn.ExecContext(ctx, "DROP TABLE IF EXISTS "+quoted+".[t]")
		_, _ = conn.ExecContext(ctx, "DROP SCHEMA IF EXISTS "+quoted)
	}()
	document := strings.Replace(indexedViewDocument(schemaName, "SELECT a, b FROM "+quoted+".[t]"), " WITH SCHEMABINDING", "", 1)

	declared, err := loadIndexedViewDocument(c, document)

	c.Assert(err, qt.ErrorMatches, `(?s).*is a view without SCHEMABINDING, and the server indexes only a view with it.*`)
	c.Assert(declared, qt.IsNil)
	_, err = conn.ExecContext(ctx, "CREATE TABLE "+quoted+".[t] (a int NOT NULL, b int NOT NULL)")
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(ctx, "CREATE VIEW "+quoted+".[v] AS SELECT a, b FROM "+quoted+".[t]")
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(ctx, "CREATE UNIQUE CLUSTERED INDEX [z_clustered] ON "+quoted+".[v] (a)")
	c.Assert(err, qt.ErrorMatches, `(?s).*\(1939\).*`)
}
