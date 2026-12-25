package identifiervalidation_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/feature/synonym"
	"ptah.run/migration/internal/identifiervalidation"
)

// TestObjectNames_FeatureObjectsThatHoldAName lists the names of the
// declared feature objects that hold a name in the object namespace of their
// schema, which the shared namespace check compares with the tables and
// constraints. The comparison asks the server about this list, and a name it
// never asked about has no class under the collation: left out, a security
// policy t_n_check declared in Go beside the table t reads as a possible
// namesake of t, and a plan that keeps the policy is refused on SQL Server
// 2025 with "may have the same catalog identity".
func TestObjectNames_FeatureObjectsThatHoldAName(t *testing.T) {
	tests := []struct {
		name   string
		object schemaext.Object
		want   []string
	}{
		{
			name: "a security policy",
			object: must.Must(mssqlschema.DesiredSecurityPolicyObject(mssqlschema.SecurityPolicyRef("dbo", "t_n_check"),
				mssqlschema.DesiredSecurityPolicy{Predicates: []mssqlschema.Predicate{{
					Type: mssqlschema.Filter, Function: mssqlschema.ObjectName{Schema: "dbo", Name: "fn_rls"},
					Arguments: []string{"owner"}, Table: mssqlschema.ObjectName{Schema: "dbo", Name: "t"},
				}}})),
			want: []string{"dbo", "t_n_check"},
		},
		{
			name:   "a synonym of no schema",
			object: synonym.DeclaredObject(synonym.DesiredSynonym{Synonym: synonym.Synonym{Name: "s", Target: "dbo.u"}}),
			want:   []string{"s"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(test.object))}

			c.Assert(identifiervalidation.ObjectNames(desired, "sqlserver"), qt.DeepEquals, test.want)
		})
	}
}

// A trigger name is asked about as written, so a quote it holds stays part of
// it, and a schema it carries is asked about on its own. Read as a quoted
// spelling, "audit" was asked about as audit, and the plan refused the trigger
// and its namesake as one catalog identity (stokaro/ptah#7752).
func TestObjectNames_TriggerNamesKeepTheirQuotes(t *testing.T) {
	tests := []struct {
		name    string
		trigger string
		want    []string
	}{
		{name: "a name holding quotes", trigger: `"audit"`, want: []string{"t", `"audit"`}},
		{name: "a name holding brackets", trigger: "[audit]", want: []string{"t", "[audit]"}},
		{name: "a name with a schema", trigger: "dbo.audit", want: []string{"t", "dbo", "audit"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{Triggers: []schemamodel.Trigger{{Name: test.trigger, Table: "t"}}}

			c.Assert(identifiervalidation.ObjectNames(desired, "sqlserver"), qt.DeepEquals, test.want)
		})
	}
}

// A sequence's stored name is asked about as it stands. Read without its
// brackets, [s] was never asked about, and SQL Server plans beside a sequence s
// refused both as one object.
func TestObjectNames_SequenceNamesKeepTheirQuotes(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{Sequences: []schemamodel.Sequence{{Schema: "dbo", Name: "[s]"}, {Name: "app.s"}}}

	c.Assert(identifiervalidation.ObjectNames(desired, "sqlserver"), qt.DeepEquals, []string{"dbo", "[s]", "app", "s"})
}
