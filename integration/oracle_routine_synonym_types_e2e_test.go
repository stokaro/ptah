//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestSchemaApplyOracleRoutineTypesNamedThroughSynonymsE2E applies functions
// whose result and parameters are types named through a public synonym, a
// private synonym the schema declares, and the type's owner, and plans again.
// ALL_ARGUMENTS reports a type reached through a synonym as the synonym, with
// TYPE_OWNER PUBLIC or the account, and the read names it as the declaration
// does, so the second plan is empty (stokaro/ptah#6892).
//
// Each function is VALID because the plan creates the synonym before them.
// Created after them, the synonym leaves each function INVALID: Oracle reports
// no error for a routine it cannot compile, ALL_ARGUMENTS lists none of its
// arguments, and every later plan replaces it.
func TestSchemaApplyOracleRoutineTypesNamedThroughSynonymsE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(c.Context(), 4*time.Minute)
	defer cancel()
	admin, err := dbschema.ConnectToDatabase(ctx, dbtarget.URL(c, dbtarget.OracleAdmin))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(admin) })
	public := fmt.Sprintf("PTAH_NUMS_%d", time.Now().UnixNano()%1_000_000_000)
	c.Cleanup(func() {
		_, err := admin.ExecContext(context.Background(), "DROP PUBLIC SYNONYM "+public)
		c.Check(err, qt.IsNil)
	})
	execOracle(ctx, c, admin, "CREATE PUBLIC SYNONYM "+public+" FOR sys.odcinumberlist")
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE, CREATE SYNONYM")
	synonym := strings.ToLower(public)
	entities := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(entities, "routines.go"), []byte(`package entities

//ptah:schema:synonym name="nums" target="sys.odcinumberlist"
//ptah:schema:function name="syn_f" params="p IN `+synonym+`, q IN nums" returns="`+synonym+`" language="plsql" body="BEGIN RETURN p; END;"
//ptah:schema:function name="syn_g" params="p IN sys.odcinumberlist" returns="nums" language="plsql" body="BEGIN RETURN p; END;"
//ptah:schema:function name="syn_h" params="p IN nums" returns="sys.odcinumberlist" language="plsql" body="BEGIN RETURN p; END;"
type Routines struct{}
`), 0o600), qt.IsNil)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--root-dir", entities, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT object_name || ' ' || object_type || ' ' || status FROM user_objects "+
		"WHERE object_name LIKE 'SYN!_%' ESCAPE '!' OR object_name = 'NUMS' ORDER BY 1"), qt.DeepEquals, []string{
		"NUMS SYNONYM VALID", "SYN_F FUNCTION VALID", "SYN_G FUNCTION VALID", "SYN_H FUNCTION VALID",
	})
	c.Assert(oracleTexts(c, account.owner, "SELECT object_name || ' ' || position || ' ' || type_owner || '.' || type_name "+
		"FROM user_arguments WHERE object_name = 'SYN_F' ORDER BY position"), qt.DeepEquals, []string{
		"SYN_F 0 PUBLIC." + public, "SYN_F 1 PUBLIC." + public, "SYN_F 2 " + account.name + ".NUMS",
	})
	second := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--root-dir", entities, "--dry-run")
	c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
	c.Assert(second.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}
