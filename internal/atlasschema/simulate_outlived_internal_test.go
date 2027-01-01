package atlasschema

// White-box testing required: refuseDropsOfOutlivedPolicies is reached through
// SimulateOnDev only with a ClickHouse target and a ClickHouse dev database,
// which the live test under integration/ drives. Which plan statements it
// matches to a policy is decided offline, from the target's read and the
// statement text, and a whitespace, comment or semicolon difference has to be
// pinned without a server.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// outlivedPolicyRead is a ClickHouse read holding the table keep, the policy q
// on it, and the policy p on the table gone, which the read does not hold.
func outlivedPolicyRead() *catalog.Database {
	policy := func(table, name string) schemaext.Object {
		return must.Must(chschema.ObservedRowPolicyObject(chschema.RowPolicyRef("", table, name), chschema.ObservedRowPolicy{
			Filter: new("1"), Composition: chschema.Permissive, Roles: chschema.RoleSelection{All: true},
		}))
	}
	return &catalog.Database{
		Tables:         []catalog.Table{{Name: "keep"}},
		FeatureObjects: must.Must(schemaext.NewObjects(policy("keep", "q"), policy("gone", "p"))),
	}
}

// TestRefuseDropsOfOutlivedPolicies_FailurePath refuses a plan that drops the
// policy p, whose table is gone, however the statement is spaced, commented or
// ended. Without the refusal the guard suggests PTAH_TRUST_REPLAY_SQL=1, and
// with it the statement fails on the dev database with code 523, since no
// baseline holds p.
func TestRefuseDropsOfOutlivedPolicies_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "as the plan renders it", statement: "DROP ROW POLICY `p` ON `gone`;"},
		{name: "without the semicolon", statement: "DROP ROW POLICY `p` ON `gone`"},
		{name: "spaced and commented", statement: "-- drop p\nDROP  ROW POLICY\n  `p` ON `gone` ;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := refuseDropsOfOutlivedPolicies([]string{"SELECT 1", test.statement}, outlivedPolicyRead(), platform.ClickHouse)

			c.Assert(err, qt.ErrorMatches, "statement 2 cannot be rehearsed on the dev database: it drops ClickHouse row policy \"p\" on "+
				"table \"gone\", which the target holds for a table it does not hold; no dev database holds such a policy, so the "+
				"statement fails there whether or not the SQL is trusted; drop the policy on the target outside the plan, with "+
				"DROP ROW POLICY `p` ON `gone`, and plan again")
		})
	}
}

// TestRefuseDropsOfOutlivedPolicies_HappyPath is the control: a plan that
// drops a policy on a table the target holds, or no policy at all, is left to
// the replay guard, and so is any plan for a read with no outlived policy.
func TestRefuseDropsOfOutlivedPolicies_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		current   *catalog.Database
	}{
		{name: "a policy on a held table", statement: "DROP ROW POLICY `q` ON `keep`;", current: outlivedPolicyRead()},
		{name: "a policy of the same name on another table", statement: "DROP ROW POLICY `p` ON `keep`;", current: outlivedPolicyRead()},
		{name: "a table of the policy's table name", statement: "DROP TABLE `gone`;", current: outlivedPolicyRead()},
		{name: "no read", statement: "DROP ROW POLICY `p` ON `gone`;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := refuseDropsOfOutlivedPolicies([]string{test.statement}, test.current, platform.ClickHouse)

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestRefuseDropsOfOutlivedPolicies_MatchesThePlansDrop plans a schema that
// leaves out the policy leak, which the target keeps for the table orders it
// no longer holds, and refuses the plan's own DROP ROW POLICY. The match is by
// text, so it holds only while the plan and [chpolicyexport] render the drop
// alike; were the plan to render it otherwise, the refusal would not fire and
// the rehearsal would fail on the dev database with code 523 instead.
func TestRefuseDropsOfOutlivedPolicies_MatchesThePlansDrop(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "orders", StructName: "Order"}},
		Fields: []schemamodel.Field{{Name: "id", StructName: "Order", Type: "UInt64", Primary: true}},
		FeatureCoverage: must.Must(chschema.RowPolicyCoverage(schemaext.Desired,
			schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}
	leak := must.Must(chschema.ObservedRowPolicyObject(chschema.RowPolicyRef("", "orders", "leak"), chschema.ObservedRowPolicy{
		Filter: new("1"), Composition: chschema.Permissive,
		Roles: chschema.RoleSelection{All: true, Names: make([]string, 0), Except: make([]string, 0)},
	}))
	current := &catalog.Database{
		FeatureObjects: must.Must(schemaext.NewObjects(leak)),
		FeatureCoverage: must.Must(chschema.RowPolicyCoverage(schemaext.Observed,
			schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}
	diff := must.Must(schemadiff.CompareWithDialect(t.Context(), desired, current, platform.ClickHouse, runtime))
	statements := must.Must(planner.GenerateSchemaDiffSQLStatementsWithOptions(t.Context(), runtime, diff, platform.ClickHouse, planext.Options{}))

	err := refuseDropsOfOutlivedPolicies(statements, current, platform.ClickHouse)

	c.Assert(err, qt.ErrorMatches, "statement 1 cannot be rehearsed on the dev database: it drops ClickHouse row policy \"leak\" on "+
		"table \"orders\", which the target holds .*, with DROP ROW POLICY `leak` ON `orders`, and plan again")
}
