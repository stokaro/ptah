//go:build integration

package integration_test

import (
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

func TestOracleColumnGrantRemovalE2E(t *testing.T) {
	c := qt.New(t)
	stamp := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
	role := "PTAH_CG_" + stamp
	account := newOracleRoleFoldAccount(c, stamp, role)
	base := "CREATE ROLE " + role + ";\nCREATE TABLE employees (salary NUMBER(10), bonus NUMBER(10));\n"
	applied := account.apply(c, base+"GRANT UPDATE (salary, bonus) ON employees TO "+role+";\n", "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	desired := base + "GRANT UPDATE (bonus) ON employees TO " + role + ";\n"
	changed := account.apply(c, desired, "--auto-approve")
	c.Assert(changed.ExitCode, qt.Equals, 0, historyComment(changed))
	c.Assert(changed.Stdout, qt.Contains, "REVOKE UPDATE ON")
	var held string
	err := account.owner.QueryRowContext(t.Context(), `SELECT LISTAGG(column_name, ',') WITHIN GROUP (ORDER BY column_name)
 FROM all_col_privs WHERE grantee=:1 AND table_schema=:2 AND table_name='EMPLOYEES' AND privilege='UPDATE'`, role, account.name).Scan(&held)
	c.Assert(err, qt.IsNil)
	c.Assert(held, qt.Equals, "BONUS")
	planned := account.apply(c, desired, "--dry-run")
	c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
	c.Assert(planned.Stdout, qt.Not(qt.Contains), "GRANT UPDATE", historyComment(planned))
	c.Assert(planned.Stdout, qt.Not(qt.Contains), "REVOKE UPDATE", historyComment(planned))
}
