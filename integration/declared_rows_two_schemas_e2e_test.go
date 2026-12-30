//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// Two tables share the name regions: one in the schema app, one declared
// without a schema and so in the connection's default one. Only the first is
// there when the rows are planned. The rows of the second belong to the table
// the server finds for the bare name, not to the only table of that name.

const twoSchemasEntities = `package entities

//ptah:schema:table name="regions" schema="app"
//ptah:schema:data table="regions" schema="app" key="code" file="app.yaml"
type AppRegion struct {
	//ptah:schema:field name="code" type="VARCHAR(10)" primary="true"
	Code string
}

//ptah:schema:table name="regions"
//ptah:schema:data table="regions" key="code" file="bare.yaml"
type Region struct {
	//ptah:schema:field name="code" type="VARCHAR(10)" primary="true"
	Code string
}
`

// twoSchemasRoot writes the entities and their two row files.
func twoSchemasRoot(c *qt.C) string {
	c.Helper()
	root := filepath.Join(c.TempDir(), "entities")
	c.Assert(os.MkdirAll(root, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "schema.go"), []byte(twoSchemasEntities), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "app.yaml"), []byte("- code: app\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "bare.yaml"), []byte("- code: bare\n"), 0o600), qt.IsNil)
	return root
}

// seedAppRegions creates the table of the schema app with one row.
func seedAppRegions(c *qt.C, db *sql.DB) {
	c.Helper()
	for _, statement := range []string{
		"CREATE SCHEMA app", "CREATE TABLE app.regions (code VARCHAR(10) NOT NULL PRIMARY KEY)", "INSERT INTO app.regions VALUES ('app')",
	} {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
}

func regionCodes(c *qt.C, db *sql.DB, table string) []string {
	c.Helper()
	rows, err := db.QueryContext(c.Context(), "SELECT code FROM "+table+" ORDER BY code") // #nosec G202 -- a constant of this file
	c.Assert(err, qt.IsNil)
	defer func() { _ = rows.Close() }()
	codes := make([]string, 0)
	for rows.Next() {
		var code string
		c.Assert(rows.Scan(&code), qt.IsNil)
		codes = append(codes, code)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return codes
}

func TestRowsOfABareNameStayOutOfAnotherSchema_SQLServerE2E(t *testing.T) {
	c := qt.New(t)
	url, db := declaredSQLServerDatabase(c)
	seedAppRegions(c, db)
	root := twoSchemasRoot(c)

	for _, run := range []string{"creates dbo.regions", "finds both tables"} {
		applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: root, Env: clirun.WithoutPtahVariables(os.Environ())},
			"schema", "apply", "--root-dir", ".", "--db-url", url, "--auto-approve")

		c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s\nstdout:\n%s\nstderr:\n%s", run, applied.Stdout, applied.Stderr))
		c.Assert(regionCodes(c, db, "app.regions"), qt.DeepEquals, []string{"app"}, qt.Commentf("%s", run))
		c.Assert(regionCodes(c, db, "dbo.regions"), qt.DeepEquals, []string{"bare"}, qt.Commentf("%s", run))
	}
}

func TestRowsOfABareNameStayOutOfAnotherSchema_PostgresE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	admin, err := sql.Open("pgx", dbURL)
	c.Assert(err, qt.IsNil)
	defer admin.Close()
	name := fmt.Sprintf("ptah_two_schemas_%d", time.Now().UnixNano())
	createE2EDatabase(c, ctx, admin, name)
	defer dropE2EDatabase(c, context.Background(), admin, name)
	scoped := replaceDatabaseName(c, dbURL, name)
	db, err := sql.Open("pgx", scoped)
	c.Assert(err, qt.IsNil)
	defer db.Close()
	seedAppRegions(c, db)
	root := twoSchemasRoot(c)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: root, Env: clirun.WithoutPtahVariables(os.Environ())},
		"migrations", "data", "--root-dir", ".", "--db-url", scoped, "--migrations-dir", "migrations", "--allow-destructive", "--dry-run")

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(run.Stdout, qt.Not(qt.Contains), "INSERT")
	c.Assert(run.Stderr, qt.Contains, `read declared rows of regions`)
}
