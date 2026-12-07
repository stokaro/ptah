//go:build integration

package integration_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

// TestOracleAddListE2E_AppliesEveryElement applies a declaration whose ALTER
// TABLE adds a parenthesized list of columns and a constraint, as Oracle writes
// it (stokaro/ptah#7124), and reads back from user_tab_columns and
// user_constraints that the apply created each element. A second plan finds
// the account in sync, so the list reads the way the account is read back.
func TestOracleAddListE2E_AppliesEveryElement(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	runAsAccount(c, ctx, conn, []string{`CREATE TABLE keep_me (id NUMBER(10) PRIMARY KEY)`})
	schemaPath := writeDeclaredSchema(c, "CREATE TABLE keep_me (id NUMBER(10) PRIMARY KEY);\n"+
		"ALTER TABLE keep_me ADD (c NUMBER(10), d VARCHAR2(10) NOT NULL, CONSTRAINT keep_me_c_ck CHECK (c > 0));\n")

	stdout, stderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath, "--auto-approve")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(accountColumns(c, ctx, conn), qt.DeepEquals, []string{"KEEP_ME.C", "KEEP_ME.D", "KEEP_ME.ID"})
	c.Assert(accountNames(c, ctx, conn,
		"SELECT column_name || ' ' || nullable FROM user_tab_columns WHERE table_name = 'KEEP_ME' ORDER BY column_name"),
		qt.DeepEquals, []string{"C Y", "D N", "ID N"})
	c.Assert(accountNames(c, ctx, conn,
		"SELECT constraint_name FROM user_constraints WHERE table_name = 'KEEP_ME' AND constraint_name = 'KEEP_ME_C_CK'"),
		qt.DeepEquals, []string{"KEEP_ME_C_CK"})

	again, againStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath, "--dry-run")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", again, againStderr))
	c.Assert(again, qt.Contains, "Schema is synced")
}
