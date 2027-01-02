//go:build integration

package providercli_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// The lock-storage fixture's lock keeps a table of its own, service_lock, in
// the database it locks, as the YDB provider's lock keeps a coordination node,
// and a read reserves that table for the lock. A plan takes no lock, so the
// apply that runs a saved plan is the first to create the table, and it does
// so before it verifies the plan. The tables are read back from the database
// file with a driver of the test's own.

// The first apply on a database that never held the lock runs its plan.
func TestProviderLockStorage_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := newProviderCLI(c, fixtureSpec(c, "lock-storage"))
	f.plan(c)
	c.Assert(tables(c, f.databasePath), qt.HasLen, 0)

	out, diagnostics, code := f.run(c, c.Context(), "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve", "--format=json")

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s\n%s", out, diagnostics))
	c.Assert(out, qt.Contains, `"outcome": "applied"`)
	c.Assert(tables(c, f.databasePath), qt.DeepEquals, []string{"items", "second", "service_lock"})
	c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)
}

// The control: a table of the user's created between the plan and the apply
// is a change the plan was not computed against. The apply took the lock, so
// its table is there too, and the refusal is about the user's table alone.
func TestProviderLockStorage_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := newProviderCLI(c, fixtureSpec(c, "lock-storage"))
	f.plan(c)
	createTable(c, f.databasePath, "accounts")

	out, diagnostics, code := f.run(c, c.Context(), "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve", "--format=json")

	c.Assert(code, qt.Equals, 2, qt.Commentf("%s\n%s", out, diagnostics))
	c.Assert(out, qt.Contains, `"code": "stale-plan"`)
	c.Assert(tables(c, f.databasePath), qt.DeepEquals, []string{"accounts", "service_lock"})
}
