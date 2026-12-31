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

// disabledConstraintMigration creates T1 with a CHECK and a foreign key, both
// unnamed, and disables them. Oracle names each SYS_C followed by a number it
// takes from the whole database, so each account that runs the file holds
// them under other names.
const disabledConstraintMigration = `CREATE TABLE t2 (id NUMBER PRIMARY KEY);
CREATE TABLE t1 (id NUMBER PRIMARY KEY, v NUMBER, x NUMBER, CHECK (v > 0), FOREIGN KEY (x) REFERENCES t2 (id));
BEGIN
  FOR c IN (SELECT constraint_name FROM user_constraints WHERE table_name = 'T1' AND constraint_type IN ('C', 'R')) LOOP
    EXECUTE IMMEDIATE 'ALTER TABLE t1 DISABLE CONSTRAINT "' || c.constraint_name || '"';
  END LOOP;
END;
`

// accountCheckAndForeignKeyStatesOfT1 answers the state of each CHECK and
// foreign key account holds on T1, as its type, status and validation.
func accountCheckAndForeignKeyStatesOfT1(c *qt.C, ctx context.Context, admin *dbschema.DatabaseConnection, account string) []string {
	c.Helper()
	return accountNames(c, ctx, admin,
		"SELECT constraint_type || ' ' || status || ' ' || validated FROM all_constraints "+
			"WHERE owner = '"+account+"' AND table_name = 'T1' AND constraint_type IN ('C', 'R') ORDER BY 1")
}

// TestMigrationsGenerateValidatesOracleGeneratedConstraintsByDefinitionE2E
// generates, from a read of one account, the migration that enables the
// disabled CHECK and foreign key of T1, and applies it as a second account
// holding the same table. The file names no constraint the server named: an
// ENABLE VALIDATE CONSTRAINT SYS_C... read from the first account answers
// ORA-02430 in the second. Found by the CHECK's condition and the key's
// columns, both are enabled and validated there, and the account that was
// read keeps them disabled.
func TestMigrationsGenerateValidatesOracleGeneratedConstraintsByDefinitionE2E(t *testing.T) {
	adminURL := dbtarget.URL(t, dbtarget.OracleAdmin)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	admin, err := dbschema.ConnectToDatabase(ctx, adminURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(admin) })
	read, readURL := oracleScratchAccount(c, ctx, admin, "gcv_read")
	applied, appliedURL := oracleScratchAccount(c, ctx, admin, "gcv_apply")
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.up.sql"), []byte(disabledConstraintMigration), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.down.sql"), []byte("DROP TABLE t1 PURGE;\nDROP TABLE t2 PURGE;\n"), 0o600), qt.IsNil)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte("CREATE TABLE t2 (id NUMBER PRIMARY KEY);\n"+
		"CREATE TABLE t1 (id NUMBER PRIMARY KEY, v NUMBER, x NUMBER, CHECK (v > 0), FOREIGN KEY (x) REFERENCES t2 (id));\n"), 0o600), qt.IsNil)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	for _, account := range []string{readURL, appliedURL} {
		up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account, "--migrations-dir", dir)
		c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	}
	disabled := []string{"C DISABLED NOT VALIDATED", "R DISABLED NOT VALIDATED"}
	c.Assert(accountCheckAndForeignKeyStatesOfT1(c, ctx, admin, applied), qt.DeepEquals, disabled)

	generated := clirun.Run(c, clirun.Ptah, options, "migrations", "generate", "--db-url", readURL,
		"--migrations-dir", dir, "--schema-file", schema, "--name", "enable_constraints")

	c.Assert(generated.ExitCode, qt.Equals, 0,
		qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	files := generatedFiles(c, dir, "enable_constraints")
	c.Assert(files, qt.Contains, "ENABLE VALIDATE CONSTRAINT")
	c.Assert(files, qt.Not(qt.Matches), `(?s).*SYS_C[0-9].*`)

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", appliedURL, "--migrations-dir", dir)
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s\nfiles:\n%s", up.Stdout, up.Stderr, files))
	c.Assert(accountCheckAndForeignKeyStatesOfT1(c, ctx, admin, applied), qt.DeepEquals,
		[]string{"C ENABLED VALIDATED", "R ENABLED VALIDATED"})
	c.Assert(accountCheckAndForeignKeyStatesOfT1(c, ctx, admin, read), qt.DeepEquals, disabled)
}
