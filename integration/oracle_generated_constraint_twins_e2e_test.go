//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestMigrationsGenerateKeepsTheOracleCheckTwinInItsStateE2E holds a table
// with two CHECKs the server named for one condition, one of them disabled,
// and a schema file that declares that CHECK once, unnamed. The generated
// migration keeps the enforced CHECK and drops the disabled twin, each found
// by its condition and its state, and it applies: afterwards the table holds
// one CHECK, enabled and validated. Found by the condition alone, each lookup
// matched both CHECKs and the migration failed with ORA-20001.
func TestMigrationsGenerateKeepsTheOracleCheckTwinInItsStateE2E(t *testing.T) {
	adminURL := dbtarget.URL(t, dbtarget.OracleAdmin)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	admin, err := dbschema.ConnectToDatabase(ctx, adminURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(admin) })
	account, accountURL := oracleScratchAccount(c, ctx, admin, "gct")
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.up.sql"),
		[]byte("CREATE TABLE t1 (id NUMBER, v NUMBER, CHECK (v > 0), CHECK (v > 0));\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.down.sql"), []byte("DROP TABLE t1 PURGE;\n"), 0o600), qt.IsNil)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", accountURL, "--migrations-dir", dir)
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	twins := accountNames(c, ctx, admin, "SELECT constraint_name FROM all_constraints WHERE owner = '"+account+
		"' AND table_name = 'T1' AND constraint_type = 'C' ORDER BY constraint_name")
	c.Assert(twins, qt.HasLen, 2)
	execOracle(ctx, c, admin, "ALTER TABLE "+account+".t1 DISABLE CONSTRAINT \""+twins[0]+"\"")
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte("CREATE TABLE t1 (id NUMBER, v NUMBER, CHECK (v > 0));\n"), 0o600), qt.IsNil)

	generated := clirun.Run(c, clirun.Ptah, options, "migrations", "generate", "--db-url", accountURL,
		"--migrations-dir", dir, "--schema-file", schema, "--name", "one_check")
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	files := generatedFiles(c, dir, "one_check")
	up = clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", accountURL, "--migrations-dir", dir,
		"--allow-destructive")

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s\nfiles:\n%s", up.Stdout, up.Stderr, files))
	c.Assert(accountNames(c, ctx, admin, "SELECT constraint_name || ' ' || TRIM(search_condition_vc) || ' ' || status || ' ' || validated "+
		"FROM all_constraints WHERE owner = '"+account+"' AND table_name = 'T1' ORDER BY 1"),
		qt.DeepEquals, []string{twins[1] + " v > 0 ENABLED VALIDATED"})
}
