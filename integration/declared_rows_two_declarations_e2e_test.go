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
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// Two declarations of one table hold parts of one row set. Compared one at a
// time, each plans a DELETE for the rows of the other, so the second apply of
// an unchanged schema empties the table.

const twoDeclarationsEntities = `package entities

//ptah:schema:table name="regions"
//ptah:schema:data table="regions" key="code" file="a.yaml"
//ptah:schema:data table="regions" key="code" file="b.yaml"
type Region struct {
	//ptah:schema:field name="code" type="VARCHAR(10)" primary="true"
	Code string
}
`

// twoDeclarationsRoot writes the entities and their two row files.
func twoDeclarationsRoot(c *qt.C, a, b string) string {
	c.Helper()
	root := filepath.Join(c.TempDir(), "entities")
	c.Assert(os.MkdirAll(root, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "schema.go"), []byte(twoDeclarationsEntities), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "a.yaml"), []byte(a), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "b.yaml"), []byte(b), 0o600), qt.IsNil)
	return root
}

func runTwoDeclarations(c *qt.C, root string, args ...string) clirun.Result {
	c.Helper()
	return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: root, Env: environmentWithoutPtahVariables()}, args...)
}

// assertTwoDeclarationsConverge applies the schema twice, removes a row of one
// file, and reads the table back through db after each run.
func assertTwoDeclarationsConverge(c *qt.C, db *sql.DB, url string) {
	c.Helper()
	root := twoDeclarationsRoot(c, "- code: a\n- code: b\n", "- code: c\n")
	apply := []string{"schema", "apply", "--root-dir", ".", "--db-url", url, "--auto-approve"}

	first := runTwoDeclarations(c, root, apply...)
	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("%s", first.Stderr))
	c.Assert(twoDeclarationsCodes(c, db), qt.DeepEquals, []string{"a", "b", "c"})

	second := runTwoDeclarations(c, root, apply...)
	c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("%s", second.Stderr))
	c.Assert(second.Stdout, qt.Not(qt.Contains), "DELETE")
	c.Assert(twoDeclarationsCodes(c, db), qt.DeepEquals, []string{"a", "b", "c"})

	drift := runTwoDeclarations(c, root, "schema", "drift", "--root-dir", ".", "--db-url", url)
	c.Assert(drift.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", drift.Stdout, drift.Stderr))

	c.Assert(os.WriteFile(filepath.Join(root, "a.yaml"), []byte("- code: a\n"), 0o600), qt.IsNil)
	data := runTwoDeclarations(c, root, "migrations", "data", "--root-dir", ".", "--db-url", url,
		"--migrations-dir", "migrations", "--allow-destructive", "--dry-run")
	c.Assert(data.ExitCode, qt.Equals, 0, qt.Commentf("%s", data.Stderr))
	c.Assert(data.Stdout, qt.Contains, "'b'")
	c.Assert(data.Stdout, qt.Not(qt.Contains), "'a'")
	c.Assert(data.Stdout, qt.Not(qt.Contains), "'c'")
	third := runTwoDeclarations(c, root, apply...)
	c.Assert(third.ExitCode, qt.Equals, 0, qt.Commentf("%s", third.Stderr))
	c.Assert(twoDeclarationsCodes(c, db), qt.DeepEquals, []string{"a", "c"})
}

func twoDeclarationsCodes(c *qt.C, db *sql.DB) []string {
	c.Helper()
	rows, err := db.QueryContext(c.Context(), "SELECT code FROM regions ORDER BY code")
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

func TestTwoRowDeclarationsOfOneTable_SQLiteE2E(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(c.TempDir(), "app.db")
	db := openSQLitePragmaDatabase(c, path)

	assertTwoDeclarationsConverge(c, db, atlasurl.SQLiteURLFromPath(path))
}

func TestTwoRowDeclarationsOfOneTable_PostgresE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	admin, err := sql.Open("pgx", dbURL)
	c.Assert(err, qt.IsNil)
	defer admin.Close()
	name := fmt.Sprintf("ptah_two_declarations_%d", time.Now().UnixNano())
	createE2EDatabase(c, ctx, admin, name)
	defer dropE2EDatabase(c, context.Background(), admin, name)
	scoped := replaceDatabaseName(c, dbURL, name)
	db, err := sql.Open("pgx", scoped)
	c.Assert(err, qt.IsNil)
	defer db.Close()

	assertTwoDeclarationsConverge(c, db, scoped)
}

// TestTwoRowDeclarationsOfOneTable_FailurePathE2E refuses a row both files
// declare and names the files, before anything reaches the database.
func TestTwoRowDeclarationsOfOneTable_FailurePathE2E(t *testing.T) {
	c := qt.New(t)
	root := twoDeclarationsRoot(c, "- code: a\n- code: b\n", "- code: b\n")
	url := atlasurl.SQLiteURLFromPath(filepath.Join(root, "app.db"))

	run := runTwoDeclarations(c, root, "schema", "apply", "--root-dir", ".", "--db-url", url, "--auto-approve")

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(run.Stderr, qt.Contains, "compare declared rows of regions from a.yaml, b.yaml: datadiff: desired rows 1 and 2 both declare the key code=b")
	inspect := runTwoDeclarations(c, root, "schema", "inspect", "--db-url", url, "--format", "sql")
	c.Assert(inspect.Stdout, qt.Not(qt.Contains), "regions")
}
