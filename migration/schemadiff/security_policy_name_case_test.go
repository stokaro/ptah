package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// TestCompareWithDatabase_SQLServerPairsAPolicyNamedInAnotherCase declares a
// security policy, the table it binds or the function it calls in another
// letter case than the database holds it in. A case-insensitive database holds
// one policy under both names, and a case-sensitive one is the control: there
// the spellings are two names, and the comparison finds a change.
func TestCompareWithDatabase_SQLServerPairsAPolicyNamedInAnotherCase(t *testing.T) {
	tests := []struct {
		name, policy, table, function string
		exactly                       int
	}{
		{name: "the policy", policy: "Tenancy", table: "orders", function: "fn", exactly: 2},
		{name: "the table", policy: "tenancy", table: "Orders", function: "fn", exactly: 1},
		{name: "the function", policy: "tenancy", table: "orders", function: "FN", exactly: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held := []mssqlschema.Predicate{boundFilter("orders")}
			held[0].Function.Name = "fn"
			declared := []mssqlschema.Predicate{boundFilter(test.table)}
			declared[0].Function.Name = test.function
			desired := &schemamodel.Database{
				FeatureObjects: must.Must(schemaext.NewObjects(must.Must(mssqlschema.DesiredSecurityPolicyObject(
					mssqlschema.SecurityPolicyRef("rls", test.policy), mssqlschema.DesiredSecurityPolicy{Predicates: declared})))),
				FeatureCoverage: must.Must(mssqlschema.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)),
			}
			database := &catalog.Database{
				FeatureObjects: must.Must(schemaext.NewObjects(must.Must(mssqlschema.ObservedSecurityPolicyObject(
					mssqlschema.SecurityPolicyRef("rls", "tenancy"), mssqlschema.ObservedSecurityPolicy{Predicates: held, Enabled: true, SchemaBinding: true})))),
				FeatureCoverage: must.Must(mssqlschema.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)),
			}

			insensitive, err := schemadiff.CompareWithDatabase(t.Context(), caseInsensitiveDatabase, desired, database, nil, must.Must(builtin.New()))
			c.Assert(err, qt.IsNil)
			sensitive, err := schemadiff.CompareWithDatabase(t.Context(), caseSensitiveDatabase, desired, database, nil, must.Must(builtin.New()))
			c.Assert(err, qt.IsNil)

			c.Assert(insensitive.FeatureChanges, qt.HasLen, 0)
			c.Assert(sensitive.FeatureChanges, qt.HasLen, test.exactly)
		})
	}
}
