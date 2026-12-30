package mssqlcompare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mssql/mssqlcompare"
	"ptah.run/dialect/mssql/mssqldiff"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/internal/mssqlpolicysource"
)

// comparedPolicy compares a declaration with the policy app.p, a filter
// rls.fn(n) on app.t, as a connection whose default schema is app.
func comparedPolicy(c *qt.C, declaration mssqlpolicysource.Attributes, heldSchema string) []schemaext.ChangeRecord {
	c.Helper()
	ref, declared, err := declaration.Policy()
	c.Assert(err, qt.IsNil)
	held := mssqlschema.ObservedSecurityPolicy{Enabled: true, SchemaBinding: true, Predicates: []mssqlschema.Predicate{{
		Type: mssqlschema.Filter, Function: mssqlschema.ObjectName{Schema: "rls", Name: "fn"}, Arguments: []string{"[n]"},
		Table: mssqlschema.ObjectName{Schema: "app", Name: "t"},
	}}}
	semantics := identifier.ForDialect(platform.SQLServer)
	semantics.DefaultSchema = "app"
	complete := schemaext.Knowledge{State: schemaext.Complete}
	result, err := mssqlcompare.Service{}.CompareObjects(c.Context(), schemaext.ObjectComparisonRequest{
		Target: platform.SQLServer, Identifiers: semantics, Kinds: []schemaext.Kind{mssqlschema.SecurityPolicyKind},
		Desired: schemaext.ObjectState{
			Objects:  must.Must(schemaext.NewObjects(must.Must(mssqlschema.DesiredSecurityPolicyObject(ref, declared)))),
			Coverage: must.Must(mssqlschema.Coverage(schemaext.Desired, complete, nil)),
		},
		Current: schemaext.ObjectState{
			Objects:  must.Must(schemaext.NewObjects(must.Must(mssqlschema.ObservedSecurityPolicyObject(mssqlschema.SecurityPolicyRef(heldSchema, "p"), held)))),
			Coverage: must.Must(mssqlschema.Coverage(schemaext.Observed, complete, nil)),
		},
	})
	c.Assert(err, qt.IsNil)
	return result.Changes
}

// TestCompareObjects_ABarePolicyIsTheOneInTheLoginsDefaultSchema compares a
// policy whose declaration wrote no schema for its table, and one that wrote the
// policy's alone. The server creates both on app.t for this login, so neither
// is a change.
func TestCompareObjects_ABarePolicyIsTheOneInTheLoginsDefaultSchema(t *testing.T) {
	tests := []struct{ name, policy, heldSchema string }{
		{name: "neither schema written", policy: "p", heldSchema: "app"},
		{name: "the schema of the policy written", policy: "rls.p", heldSchema: "rls"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			changes := comparedPolicy(c, mssqlpolicysource.Attributes{Name: test.policy, Table: "t", Using: "rls.fn(n)"}, test.heldSchema)
			c.Assert(changes, qt.HasLen, 0)
		})
	}
}

// TestCompareObjects_AChangedBarePolicyIsAlteredInItsSchema changes the
// function such a policy calls. The held predicate is altered in place, which
// needs the declared table in the schema the held one is in; one left in dbo is
// dropped and added, and SQL Server refuses both of one slot with Msg 33262.
func TestCompareObjects_AChangedBarePolicyIsAlteredInItsSchema(t *testing.T) {
	c := qt.New(t)

	changes := comparedPolicy(c, mssqlpolicysource.Attributes{Name: "p", Table: "t", Using: "rls.other(n)"}, "app")

	c.Assert(changes, qt.HasLen, 1)
	edit := changes[0].Value.(*mssqldiff.SecurityPolicy).Edit()
	c.Assert(edit.Alters, qt.HasLen, 1)
	c.Assert(edit.Alters[0].Table, qt.Equals, mssqlschema.ObjectName{Schema: "app", Name: "t"})
	c.Assert(edit.Drops, qt.HasLen, 0)
	c.Assert(edit.Adds, qt.HasLen, 0)
}

// TestCompareObjects_ABarePolicyTheReadCouldNotSee compares a bare policy with a
// read that says it could not describe app.p. The claim is about the policy the
// declaration means, so the policy is undecided rather than created again.
func TestCompareObjects_ABarePolicyTheReadCouldNotSee(t *testing.T) {
	c := qt.New(t)
	ref, declared, err := mssqlpolicysource.Attributes{Name: "p", Table: "t", Using: "rls.fn(n)"}.Policy()
	c.Assert(err, qt.IsNil)
	semantics := identifier.ForDialect(platform.SQLServer)
	semantics.DefaultSchema = "app"
	complete := schemaext.Knowledge{State: schemaext.Complete}
	unseen := []schemaext.SubjectCoverage{{
		Kind: mssqlschema.SecurityPolicyKind, Subject: mssqlschema.SecurityPolicyRefWith(semantics, "app", "p"),
		Knowledge: schemaext.Knowledge{State: schemaext.Uninspected, Reason: "its predicates are hidden"},
	}}

	result, err := mssqlcompare.Service{}.CompareObjects(t.Context(), schemaext.ObjectComparisonRequest{
		Target: platform.SQLServer, Identifiers: semantics, Kinds: []schemaext.Kind{mssqlschema.SecurityPolicyKind},
		Desired: schemaext.ObjectState{
			Objects:  must.Must(schemaext.NewObjects(must.Must(mssqlschema.DesiredSecurityPolicyObject(ref, declared)))),
			Coverage: must.Must(mssqlschema.Coverage(schemaext.Desired, complete, nil)),
		},
		Current: schemaext.ObjectState{Coverage: must.Must(mssqlschema.Coverage(schemaext.Observed, complete, unseen))},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Undecided, qt.HasLen, 1)
	c.Assert(result.Undecided[0].Reason, qt.Contains, "its predicates are hidden")
}

func TestCompareObjects_UnreadPolicyInTheDefaultSchema(t *testing.T) {
	for _, name := range []string{"p", "app.P"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			ref, declared, err := (mssqlpolicysource.Attributes{Name: name, Table: "t", Using: "rls.fn(n)"}).Policy()
			c.Assert(err, qt.IsNil)
			semantics := identifier.ForDialect(platform.SQLServer)
			semantics.TableNames = identifier.ComparisonASCIIInsensitive
			semantics.DefaultSchema = "app"
			complete := schemaext.Knowledge{State: schemaext.Complete}
			limited := schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "unread predicate"}
			result, err := mssqlcompare.Service{}.CompareObjects(c.Context(), schemaext.ObjectComparisonRequest{
				Target: platform.SQLServer, Identifiers: semantics, Kinds: []schemaext.Kind{mssqlschema.SecurityPolicyKind},
				Desired: schemaext.ObjectState{
					Objects:  must.Must(schemaext.NewObjects(must.Must(mssqlschema.DesiredSecurityPolicyObject(ref, declared)))),
					Coverage: must.Must(mssqlschema.Coverage(schemaext.Desired, complete, nil)),
				},
				Current: schemaext.ObjectState{Coverage: must.Must(mssqlschema.Coverage(schemaext.Observed, complete, []schemaext.SubjectCoverage{
					{Kind: mssqlschema.SecurityPolicyKind, Subject: mssqlschema.SecurityPolicyRef("app", "p"), Knowledge: limited},
				}))},
			})
			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.HasLen, 1)
			c.Assert(result.Undecided[0].Reason, qt.Contains, limited.Reason)
		})
	}
}
