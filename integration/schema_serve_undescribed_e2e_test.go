//go:build integration

package integration_test

import (
	"database/sql"
	"html"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// The database holds a schema the desired schema does not mention, and the URL
// pins no search_path, so the tables of that schema count as removed. The page
// says so in the words of `schema drift`. With --schemas the run names its
// scope, and the page has nothing to say.
func TestSchemaServeNamesAnUndescribedSchema_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	const sentence = `the desired schema declares nothing in schema "audit", so its 1 table is planned for removal; ` +
		`to keep it, pin search_path in the URL or pass --schemas.`
	targetURL := postgresScratchDevURL(c, "ptah_serve_undescribed")
	target, err := sql.Open("pgx", targetURL)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(target.Close(), qt.IsNil) }()
	_, err = target.ExecContext(c.Context(), "CREATE TABLE public.users (id bigint PRIMARY KEY);"+
		"CREATE SCHEMA audit; CREATE TABLE audit.users (id bigint PRIMARY KEY);")
	c.Assert(err, qt.IsNil)
	fixture := yamlExcludeFixture{dir: c.TempDir()}
	c.Assert(os.WriteFile(filepath.Join(fixture.dir, "schema.sql"),
		[]byte("CREATE TABLE public.users (id bigint PRIMARY KEY);\n"), 0o600), qt.IsNil)
	args := []string{
		"schema", "serve", "--db-url", targetURL, "--schema-file", "schema.sql",
		"--addr", "127.0.0.1:0", "--refresh", "0",
	}

	whole := html.UnescapeString(servedPage(c, fixture, args...))
	scoped := html.UnescapeString(servedPage(c, fixture, append(args, "--schemas", "public")...))

	c.Assert(whole, qt.Contains, "tables_removed")
	c.Assert(whole, qt.Contains, sentence)
	c.Assert(scoped, qt.Not(qt.Contains), "tables_removed")
	c.Assert(scoped, qt.Not(qt.Contains), "audit")
}
