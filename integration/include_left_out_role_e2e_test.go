//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestSchemaApplyAltersARoleAnIncludeSelectionLeavesOutE2E applies, with
// --include docs, a schema that declares the role {reporting} and grants it
// SELECT on docs. The server holds {reporting} with CREATEDB, and the target
// grants it SELECT on notes alone, so the read describes the role and the
// include selection, which leaves notes and its grant out, leaves the role out
// too. The role is still on the server, so the plan alters it to the declared
// attributes rather than creating it, which the server would refuse with
// SQLSTATE 42710, and the apply leaves it without CREATEDB and with the grant.
func TestSchemaApplyAltersARoleAnIncludeSelectionLeavesOutE2E(t *testing.T) {
	c := qt.New(t)
	admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, dbtarget.URL(c, dbtarget.PostgreSQL)))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	reporting := fmt.Sprintf("ptah_include_reporting_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(c.Context(), "CREATE ROLE "+quoteE2EIdent(reporting)+" NOLOGIN CREATEDB")
	c.Assert(err, qt.IsNil)
	// Registered before the database, so it runs after the database that
	// holds the role's grant is gone.
	c.Cleanup(func() {
		_, err := admin.ExecContext(context.Background(), "DROP ROLE "+quoteE2EIdent(reporting))
		c.Check(err, qt.IsNil)
	})
	url := postgresScratchDevURL(c, "ptah_include_role")
	execPostgresFamilySQL(c, c.Context(), url, "CREATE TABLE docs (id integer PRIMARY KEY);\nCREATE TABLE notes (id integer PRIMARY KEY);\n"+
		"GRANT SELECT ON notes TO "+quoteE2EIdent(reporting)+";\n")
	target, err := sql.Open("pgx", postgresFamilyDriverURL(c, url))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(target.Close(), qt.IsNil) })
	schema := filepath.Join(c.TempDir(), "schema.sql")
	declared := strings.ReplaceAll("CREATE ROLE {reporting} NOLOGIN;\n"+
		"CREATE TABLE docs (id integer PRIMARY KEY);\n"+
		"GRANT SELECT ON docs TO {reporting};\n", "{reporting}", quoteE2EIdent(reporting))
	c.Assert(os.WriteFile(schema, []byte(declared), 0o600), qt.IsNil)
	attributes := func() []string {
		return queryStrings(c, target, "SELECT rolname || ' createdb=' || rolcreatedb || ' select=' || "+
			"has_table_privilege(rolname, 'public.docs', 'SELECT') FROM pg_roles WHERE rolname = '"+reporting+"'")
	}
	held := attributes()

	planned := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", schema, "--include", "docs", "--dry-run")
	applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", schema, "--include", "docs", "--auto-approve")

	assertRunExited(c, planned, 0)
	assertRunExited(c, applied, 0)
	c.Assert(held, qt.DeepEquals, []string{reporting + " createdb=true select=false"})
	c.Assert(planned.Stdout, qt.Contains, "ALTER ROLE "+quoteE2EIdent(reporting))
	c.Assert(planned.Stdout, qt.Not(qt.Contains), "CREATE ROLE")
	c.Assert(attributes(), qt.DeepEquals, []string{reporting + " createdb=false select=true"}, qt.Commentf("%s", applied.Stdout))
}
