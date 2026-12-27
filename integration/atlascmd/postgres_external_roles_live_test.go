//go:build integration

package atlas_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

func TestCompatExternalRolesStayUnmanaged(t *testing.T) {
	c := qt.New(t)
	admin := dbtarget.URL(c, dbtarget.PostgreSQL)
	url := newCleanGateDatabase(c, admin, nil)
	dev := newCleanGateDatabase(c, admin, nil)
	held := fmt.Sprintf("ptah_ext_%d", time.Now().UnixNano())
	conn, err := dbschema.ConnectToDatabase(c.Context(), admin)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, err := conn.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+held)
		c.Check(err, qt.IsNil)
		dbschema.CloseAndWarn(conn)
	})
	namedSchemaExec(c, url, "CREATE ROLE "+held+" LOGIN CREATEROLE")
	dir := c.TempDir()
	path := filepath.Join(dir, "roles.hcl")
	config := filepath.Join(dir, "atlas.hcl")
	fileURL := "file://" + filepath.ToSlash(path)
	c.Setenv("ROLE_TARGET_URL", url)
	c.Setenv("ROLE_DEV_URL", dev)
	project := "env \"roles\" {\n url = getenv(\"ROLE_TARGET_URL\")\n dev = getenv(\"ROLE_DEV_URL\")\n schema {\n src = " + fmt.Sprintf("%q", fileURL) + "\n mode { roles = true }\n }\n}\n"
	c.Assert(os.WriteFile(config, []byte(project), 0o600), qt.IsNil)
	schema := fmt.Sprintf("schema \"public\" {}\nrole %q { external = true }\nrole %q { external = true }\n", held, held+"_absent")
	c.Assert(os.WriteFile(path, []byte(schema), 0o600), qt.IsNil)
	for _, args := range [][]string{
		{"schema", "diff", "--from", "env://url", "--to", "env://schema.src"},
		{"schema", "apply", "--dry-run"},
	} {
		out, err := runCompat(c, append(args, "--config", "file://"+filepath.ToSlash(config), "--env", "roles")...)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "no changes to be made")
		c.Assert(out, qt.Not(qt.Contains), " ROLE ")
	}
}
