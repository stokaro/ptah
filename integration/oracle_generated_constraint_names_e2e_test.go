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

// generatedConstraintMigration creates table T1 with a primary key, a CHECK
// written with spaces around its condition, a unique column, a NOT NULL
// column, a unique key over two columns, a CHECK over two columns and a
// foreign key, none of them named. Oracle names each SYS_C followed by a number
// it takes from the whole database, so each account that runs the file holds
// them under other names.
const generatedConstraintMigration = `CREATE TABLE t2 (id NUMBER PRIMARY KEY);
CREATE TABLE t1 (id NUMBER PRIMARY KEY, v NUMBER CHECK (  v > 0 ), w NUMBER UNIQUE, n NUMBER NOT NULL,
  a NUMBER, b NUMBER, x NUMBER REFERENCES t2 (id), UNIQUE (a, b), CHECK (a < b));
`

// accountConstraintsOfT1 answers the constraints account holds on T1, each as
// its type and its condition without the spaces around it, or its columns
// where it has no condition.
func accountConstraintsOfT1(c *qt.C, ctx context.Context, admin *dbschema.DatabaseConnection, account string) []string {
	c.Helper()
	return accountNames(c, ctx, admin,
		"SELECT c.constraint_type || ' ' || NVL(TRIM(c.search_condition_vc), "+
			"(SELECT LISTAGG(cc.column_name, ',') WITHIN GROUP (ORDER BY cc.position) FROM all_cons_columns cc "+
			"WHERE cc.owner = c.owner AND cc.constraint_name = c.constraint_name)) "+
			"FROM all_constraints c WHERE c.owner = '"+account+"' AND c.table_name = 'T1' ORDER BY 1")
}

// TestMigrationsGenerateFindsOracleGeneratedConstraintNamesE2E generates,
// from a read of one account, the migration that removes every constraint of
// T1, and applies it, and then its rollback, as a second account holding the
// same table. The files name no constraint the server named: the second
// account holds them under other names, and a DROP CONSTRAINT SYS_C... read
// from the first answers ORA-02443 there after the statements before it have
// committed (stokaro/ptah#6764). The keys are dropped by their columns, the
// NOT NULL by its column, and the CHECKs and the foreign key by a block that
// finds each by its condition or its columns. The rollback adds each back
// without a name, and the account that was read keeps its constraints.
func TestMigrationsGenerateFindsOracleGeneratedConstraintNamesE2E(t *testing.T) {
	adminURL := dbtarget.URL(t, dbtarget.OracleAdmin)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	admin, err := dbschema.ConnectToDatabase(ctx, adminURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(admin) })
	read, readURL := oracleScratchAccount(c, ctx, admin, "gcn_read")
	applied, appliedURL := oracleScratchAccount(c, ctx, admin, "gcn_apply")
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.up.sql"), []byte(generatedConstraintMigration), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.down.sql"), []byte("DROP TABLE t1 PURGE;\nDROP TABLE t2 PURGE;\n"), 0o600), qt.IsNil)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte("CREATE TABLE t2 (id NUMBER PRIMARY KEY);\n"+
		"CREATE TABLE t1 (id NUMBER, v NUMBER, w NUMBER, n NUMBER, a NUMBER, b NUMBER, x NUMBER);\n"), 0o600), qt.IsNil)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	for _, account := range []string{readURL, appliedURL} {
		up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account, "--migrations-dir", dir)
		c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	}
	held := []string{"C \"N\" IS NOT NULL", "C a < b", "C v > 0", "P ID", "R X", "U A,B", "U W"}
	c.Assert(accountConstraintsOfT1(c, ctx, admin, applied), qt.DeepEquals, held)

	generated := clirun.Run(c, clirun.Ptah, options, "migrations", "generate", "--db-url", readURL,
		"--migrations-dir", dir, "--schema-file", schema, "--name", "drop_constraints")

	c.Assert(generated.ExitCode, qt.Equals, 0,
		qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	files := generatedFiles(c, dir, "drop_constraints")
	c.Assert(files, qt.Not(qt.Matches), `(?s).*SYS_C[0-9].*`)

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", appliedURL, "--migrations-dir", dir,
		"--allow-destructive")
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s\nfiles:\n%s", up.Stdout, up.Stderr, files))
	c.Assert(accountConstraintsOfT1(c, ctx, admin, applied), qt.HasLen, 0)
	c.Assert(accountConstraintsOfT1(c, ctx, admin, read), qt.DeepEquals, held)

	down := clirun.Run(c, clirun.Ptah, options, "migrations", "down", "--db-url", appliedURL, "--migrations-dir", dir,
		"--target", "1", "--confirm")
	c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
	// ID was NOT NULL through its key alone, so the rollback adds the key back
	// and writes no NOT NULL of its own for ID: a MODIFY (ID NOT NULL) ahead of
	// the key leaves a server-named "ID" IS NOT NULL check the table did not
	// hold before up ran (stokaro/ptah#6920).
	c.Assert(accountConstraintsOfT1(c, ctx, admin, applied), qt.DeepEquals, held)
	c.Assert(accountConstraintsOfT1(c, ctx, admin, read), qt.DeepEquals, held)
	c.Assert(files, qt.Not(qt.Contains), "MODIFY (ID")
}
