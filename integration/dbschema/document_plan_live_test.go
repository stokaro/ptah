//go:build integration

package dbschema_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/schemafile"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// These helpers take a declared schema through the path `schema apply` takes:
// load the files, read the server, compare through the connection, plan. A test
// that claims a document converges settles it here, so the claim covers the
// whole document and not only the object kind the test is about.

// newDocumentSchema creates a schema of its own on an engine of the PostgreSQL
// family and drops it, with what it holds, when the test ends.
func newDocumentSchema(c *qt.C, engine dbtarget.Engine) (*dbschema.DatabaseConnection, string) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbtarget.URL(c, engine))
	c.Assert(err, qt.IsNil)
	schemaName := fmt.Sprintf("ptah_document_%d", time.Now().UnixNano())
	_, err = conn.ExecContext(c.Context(), `CREATE SCHEMA "`+schemaName+`"`)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, _ = conn.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS "`+schemaName+`" CASCADE`)
		dbschema.CloseAndWarn(conn)
	})
	return conn, schemaName
}

// writeDocument writes the files of a schema document, each body with the
// schema name substituted for %[1]s, and returns the path to load: the file
// itself when there is one, the directory when there are several.
func writeDocument(c *qt.C, schemaName string, files map[string]string) string {
	c.Helper()
	dir := c.TempDir()
	path := dir
	for name, body := range files {
		path = filepath.Join(dir, name)
		c.Assert(os.WriteFile(path, []byte(fmt.Sprintf(body, schemaName)), 0o600), qt.IsNil)
	}
	if len(files) > 1 {
		return dir
	}
	return path
}

// loadDocument reads the files of a schema document in the dialect of the
// connection, the way every CLI verb loads one.
func loadDocument(
	c *qt.C, conn *dbschema.DatabaseConnection, schemaName string, files map[string]string,
) *schemamodel.Database {
	c.Helper()
	runtime := builtintest.Runtime()
	declared, err := schemafile.LoadSources(c.Context(),
		[]schemafile.Source{{URL: writeDocument(c, schemaName, files)}},
		schemafile.Options{YAML: runtime.YAML(), SQL: runtime.SQL(), HCL: runtime.HCL(), Dialect: conn.Info().Dialect},
	)
	c.Assert(err, qt.IsNil)
	return declared
}

// planDocument loads the document and plans it against the live schema.
func planDocument(
	c *qt.C, conn *dbschema.DatabaseConnection, schemaName string, files map[string]string,
) []string {
	c.Helper()
	return planDeclared(c, conn, loadDocument(c, conn, schemaName, files), schemaName)
}

// settleDocument applies what the document plans, checks that planning it
// again finds nothing to do, and returns the schema the server now reports.
// The document is loaded for each plan, as two runs of a command load it.
func settleDocument(
	c *qt.C, conn *dbschema.DatabaseConnection, schemaName string, files map[string]string,
) *catalog.Database {
	c.Helper()
	execStatements(c, conn, planDocument(c, conn, schemaName, files))
	return readSettled(c, conn, loadDocument(c, conn, schemaName, files), schemaName)
}

// compareDeclared compares the declared schema with what the named schemas
// hold, or with the whole database when none is named.
//
// The comparison goes through the connection, as the commands do it. The server
// then answers how it spells an expression, and SQL Server and MySQL answer
// which names are equal: without that answer a pair of names shares one
// conservative conflict key, which the planner refuses to act on.
func compareDeclared(
	c *qt.C, conn *dbschema.DatabaseConnection, declared *schemamodel.Database, schemas ...string,
) *difftypes.SchemaDiff {
	c.Helper()
	live, err := dbschema.ReadSchemaWithSchemasContext(c.Context(), conn, schemas)
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDatabase(c.Context(), conn, declared, live, nil, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	return diff
}

// planDeclared plans the declared schema against the live one through the
// shipping reader, comparator and planner.
func planDeclared(
	c *qt.C, conn *dbschema.DatabaseConnection, declared *schemamodel.Database, schemaName string,
) []string {
	c.Helper()
	statements, err := planner.GenerateSchemaDiffSQLStatements(
		c.Context(), must.Must(builtin.New()),
		compareDeclared(c, conn, declared, schemaName), conn.Info().Dialect,
	)
	c.Assert(err, qt.IsNil)
	return statements
}

// settleDeclared is settleDocument for a schema declared as a model.
func settleDeclared(
	c *qt.C, conn *dbschema.DatabaseConnection, declared *schemamodel.Database, schemaName string,
) *catalog.Database {
	c.Helper()
	execStatements(c, conn, planDeclared(c, conn, declared, schemaName))
	return readSettled(c, conn, declared, schemaName)
}

// execStatements runs at least one statement, in order, and names the one the
// server refuses.
func execStatements(c *qt.C, conn *dbschema.DatabaseConnection, statements []string) {
	c.Helper()
	c.Assert(statements, qt.Not(qt.HasLen), 0)
	for _, statement := range statements {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("statement:\n%s", statement))
	}
}

// readSettled checks that the declared schema plans no statement of any kind
// against what the server now holds, and returns that schema.
func readSettled(
	c *qt.C, conn *dbschema.DatabaseConnection, declared *schemamodel.Database, schemaName string,
) *catalog.Database {
	c.Helper()
	c.Assert(planDeclared(c, conn, declared, schemaName), qt.HasLen, 0,
		qt.Commentf("the declared schema plans again after it was applied"))
	live, err := dbschema.ReadSchemaWithSchemasContext(c.Context(), conn, []string{schemaName})
	c.Assert(err, qt.IsNil)
	return live
}
