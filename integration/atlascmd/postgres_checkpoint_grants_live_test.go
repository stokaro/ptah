//go:build integration

package atlas_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

func TestPostgresCheckpointSchemaPrivilegesRelativeToShadow(t *testing.T) {
	for _, tc := range []struct {
		name, setup, statement string
		upGrant, upRevoke      int
	}{
		{"untouched", "GRANT USAGE ON SCHEMA public TO PUBLIC", "", 0, 0},
		{"revoked", "GRANT USAGE ON SCHEMA public TO PUBLIC", "REVOKE USAGE ON SCHEMA public FROM PUBLIC;", 0, 1},
		{"granted", "REVOKE USAGE ON SCHEMA public FROM PUBLIC", "GRANT USAGE ON SCHEMA public TO PUBLIC;", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), []string{tc.setup})
			dir := c.TempDir()
			body := "CREATE TABLE t(id int PRIMARY KEY);\n" + tc.statement + "\n"
			c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.up.sql"), []byte(body), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.down.sql"), []byte("DROP TABLE t;\n"), 0o600), qt.IsNil)
			out := runNativeExportCommand(c, "migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", url, "--trust-replay-sql", "--dry-run")
			c.Assert(out, qt.Contains, "CREATE TABLE")
			up, down, ok := strings.Cut(out, "-- Direction: DOWN")
			c.Assert(ok, qt.IsTrue, qt.Commentf("%s", out))
			const grant = "GRANT USAGE ON SCHEMA \"public\" TO PUBLIC"
			const revoke = "REVOKE USAGE ON SCHEMA \"public\" FROM PUBLIC"
			c.Assert(strings.Count(up, grant), qt.Equals, tc.upGrant, qt.Commentf("%s", out))
			c.Assert(strings.Count(up, revoke), qt.Equals, tc.upRevoke, qt.Commentf("%s", out))
			c.Assert(strings.Count(down, grant), qt.Equals, tc.upRevoke, qt.Commentf("%s", out))
			c.Assert(strings.Count(down, revoke), qt.Equals, tc.upGrant, qt.Commentf("%s", out))
		})
	}
}
