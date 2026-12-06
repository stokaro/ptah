//go:build integration

package dbschema_test

import (
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/dbtarget"
)

// The live half of stokaro/ptah#7063: a plan grants a member its new
// memberships before it revokes the old ones, so a grant the server refuses
// leaves the member with what it held. MySQL and ClickHouse commit each
// statement as it runs, and the test runs the statements one by one the same
// way on every engine, stopping at the first one the server refuses, so what it
// reads back is what a failed apply leaves.

// orderRun is one connection and three role names a test owns. Roles are
// server-wide on every engine here, so the names carry the run.
type orderRun struct {
	*membershipRun
	ghost string
}

func openOrderRun(c *qt.C, engine dbtarget.Engine, quote func(string) string) *orderRun {
	c.Helper()
	run := &orderRun{membershipRun: openMembershipRun(c, engine, quote)}
	run.ghost = fmt.Sprintf("ptah_none_%d", time.Now().UnixNano()%1_000_000_000)
	return run
}

// declareIn states the two roles and that the member belongs to groups and
// nothing else.
func (r *orderRun) declareIn(groups ...string) *schemamodel.Database {
	return &schemamodel.Database{Roles: []schemamodel.Role{
		{StructName: "R", Name: r.group, Inherit: true},
		{StructName: "R", Name: r.member, Inherit: true, MemberOf: groups, MemberOfStated: true},
	}}
}

// declareReversed states the group as a member of the member, and that the
// member belongs to nothing: the membership the database holds turned around.
func (r *orderRun) declareReversed() *schemamodel.Database {
	return &schemamodel.Database{Roles: []schemamodel.Role{
		{StructName: "R", Name: r.group, Inherit: true, MemberOf: []string{r.member}},
		{StructName: "R", Name: r.member, Inherit: true, MemberOfStated: true},
	}}
}

// applyUntilRefused runs the statements of the plan in order and stops at the
// first one the server refuses, which it returns with its error.
func (r *orderRun) applyUntilRefused(declared *schemamodel.Database) (string, error) {
	r.c.Helper()
	for _, statement := range r.plan(declared) {
		if err := r.conn.Writer().ExecuteSQL(r.c.Context(), statement); err != nil {
			return statement, err
		}
	}
	return "", nil
}

// holds reports whether the server holds the membership of member in role.
func (r *orderRun) holds(role, member string) bool {
	r.c.Helper()
	live, err := r.conn.Reader().ReadSchemaContext(r.c.Context())
	r.c.Assert(err, qt.IsNil)
	for _, membership := range live.RoleMemberships {
		if membership.Role == role && membership.Member == member {
			return true
		}
	}
	return false
}

var membershipOrderEngines = []struct {
	name   string
	engine dbtarget.Engine
	quote  func(string) string
}{
	{name: "postgresql", engine: dbtarget.PostgreSQL, quote: postgresQuote},
	{name: "mysql", engine: dbtarget.MySQL, quote: backtickQuote},
	{name: "clickhouse", engine: dbtarget.ClickHouse, quote: backtickQuote},
}

// TestRoleMembershipOrderLive_ARefusedGrantKeepsTheOldMembership replaces the
// member's membership in its group with one in a role the server does not
// hold. The grant fails, and the member keeps the membership in its group,
// because the revoke had not run.
func TestRoleMembershipOrderLive_ARefusedGrantKeepsTheOldMembership(t *testing.T) {
	for _, engine := range membershipOrderEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			run := openOrderRun(c, engine.engine, engine.quote)
			run.apply(run.declareIn(run.group))
			c.Assert(run.holds(run.group, run.member), qt.IsTrue)

			refused, err := run.applyUntilRefused(run.declareIn(run.ghost))

			c.Assert(err, qt.IsNotNil)
			c.Assert(refused, qt.Contains, "GRANT")
			c.Assert(refused, qt.Contains, run.ghost)
			c.Assert(run.holds(run.group, run.member), qt.IsTrue)
		})
	}
}

// TestRoleMembershipOrderLive_AReversedMembershipIsGrantedAfterTheRevoke turns
// a membership around. Granted first, the new membership would close a loop,
// which PostgreSQL and MySQL refuse, so the plan grants it after the revoke and
// the apply succeeds. ClickHouse accepts a loop, so it is not a row here.
func TestRoleMembershipOrderLive_AReversedMembershipIsGrantedAfterTheRevoke(t *testing.T) {
	for _, engine := range membershipOrderEngines[:2] {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			run := openOrderRun(c, engine.engine, engine.quote)
			run.apply(run.declareIn(run.group))

			refused, err := run.applyUntilRefused(run.declareReversed())

			c.Assert(err, qt.IsNil, qt.Commentf("refused statement:\n%s", refused))
			c.Assert(run.holds(run.member, run.group), qt.IsTrue)
			c.Assert(run.holds(run.group, run.member), qt.IsFalse)
			c.Assert(run.plan(run.declareReversed()), qt.HasLen, 0)
		})
	}
}
