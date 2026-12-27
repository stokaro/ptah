//go:build integration

package atlas_test

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

func TestPostgresDefaultPrivilegesForPublicConverge(t *testing.T) {
	c := qt.New(t)
	url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), []string{"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT ON TABLES TO PUBLIC"})
	path := filepath.Join(c.TempDir(), "schema.yaml")
	conn, err := dbschema.ConnectToDatabase(c.Context(), url)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var owner string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT current_user").Scan(&owner), qt.IsNil)
	yaml := "default_privileges:\n  reader:\n    for_role: " + strconv.Quote(owner) + "\n    schema: public\n    object_type: TABLES\n    privileges: [SELECT]\n    grantee: public\n"
	c.Assert(os.WriteFile(path, []byte(yaml), 0o600), qt.IsNil)
	args := []string{"schema", "apply", "--db-url", url, "--schema-file", path}
	first := runNativeExportCommand(c, append(args, "--auto-approve")...)
	c.Assert(first, qt.Contains, "REVOKE INSERT ON TABLES FROM PUBLIC")
	c.Assert(runNativeExportCommand(c, append(args, "--dry-run")...), qt.Contains, "Schema is synced")
}
