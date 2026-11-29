//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

// TestSchemaApplyOracleRefusesFoldedRoleNamesakesE2E declares the roles
// ptah_rn_<stamp> and PTAH_RN_<stamp>, which Oracle stores as one role, and
// then a quoted "Ptah_Rn_<stamp>" beside PTAH_RN_<stamp>, which it stores as
// two. Planned as two roles, the first pair fails with ORA-01921 after the
// first CREATE ROLE has run. Refused before the plan, it leaves DBA_ROLES
// without the role, and the quoted pair creates both.
func TestSchemaApplyOracleRefusesFoldedRoleNamesakesE2E(t *testing.T) {
	c := qt.New(t)
	stamp := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
	folded, quoted := "PTAH_RN_"+stamp, "Ptah_Rn_"+stamp
	account := newOracleRoleFoldAccount(c, stamp, folded)
	c.Cleanup(func() { dropOracleRole(context.Background(), c, account.admin, `"`+quoted+`"`) })
	const table = "CREATE TABLE t1 (id NUMBER(10) PRIMARY KEY);\n"

	refused := account.apply(c, table+"CREATE ROLE ptah_rn_"+stamp+";\nCREATE ROLE "+folded+";\n", "--auto-approve")

	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", refused.Stdout, refused.Stderr))
	c.Assert(refused.Stderr, qt.Contains, "target roles ptah_rn_"+stamp+" and "+folded+" may have the same catalog identity")
	c.Assert(account.roles(c, folded, quoted), qt.IsNil)

	created := account.apply(c, table+`CREATE ROLE "`+quoted+`";`+"\nCREATE ROLE "+folded+";\n", "--auto-approve")

	c.Assert(created.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", created.Stdout, created.Stderr))
	c.Assert(account.roles(c, folded, quoted), qt.DeepEquals, []string{folded, quoted})
}
