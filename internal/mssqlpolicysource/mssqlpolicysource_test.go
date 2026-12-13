package mssqlpolicysource_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/internal/mssqlpolicysource"
)

// TestAttributesPolicy_ResolvesTheSchemasADeclarationLeavesOut_HappyPath
// maps declarations that write the schema of their table and their policy,
// or leave either out. A table written without one is compared in dbo, and
// the policy says the statements resolve its schema when they run, as SQL
// Server resolves the table's one-part name; a policy written without one
// takes the schema they read for the table. A schema the declaration writes,
// dbo included, is kept as written.
func TestAttributesPolicy_ResolvesTheSchemasADeclarationLeavesOut_HappyPath(t *testing.T) {
	tests := []struct {
		name               string
		policy, schema     string
		wantSchema         string
		wantTable          mssqlschema.ObjectName
		wantTableResolved  bool
		wantSchemaResolved bool
	}{
		{name: "neither written", policy: "p", wantSchema: "dbo", wantTable: mssqlschema.ObjectName{Schema: "dbo", Name: "t"},
			wantTableResolved: true, wantSchemaResolved: true},
		{name: "the policy's written", policy: "sec.p", wantSchema: "sec", wantTable: mssqlschema.ObjectName{Schema: "dbo", Name: "t"},
			wantTableResolved: true},
		{name: "the table's written", policy: "p", schema: "app", wantSchema: "app", wantTable: mssqlschema.ObjectName{Schema: "app", Name: "t"}},
		{name: "dbo written", policy: "p", schema: "dbo", wantSchema: "dbo", wantTable: mssqlschema.ObjectName{Schema: "dbo", Name: "t"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ref, policy, err := mssqlpolicysource.Attributes{Name: test.policy, TableSchema: test.schema, Table: "t",
				Using: "dbo.fn(n)"}.Policy()
			c.Assert(err, qt.IsNil)
			c.Assert(ref.Schema.Source, qt.Equals, test.wantSchema)
			c.Assert(policy.Predicates[0].Table, qt.Equals, test.wantTable)
			c.Assert(policy.ResolveTableSchema, qt.Equals, test.wantTableResolved)
			c.Assert(policy.ResolveSchema, qt.Equals, test.wantSchemaResolved)
		})
	}
}

// TestCollectorAdd_FailurePath refuses two declarations of one policy where
// only one writes its table's schema: one statement creates the policy, and
// it cannot both resolve the schema when it runs and keep the one written.
func TestCollectorAdd_FailurePath(t *testing.T) {
	c := qt.New(t)
	var collector mssqlpolicysource.Collector
	c.Assert(collector.Add("T", mssqlpolicysource.Attributes{Name: "dbo.p", Table: "t", Using: "dbo.fn(n)"}, nil), qt.IsNil)

	err := collector.Add("U", mssqlpolicysource.Attributes{Name: "dbo.p", TableSchema: "dbo", Table: "u", Using: "dbo.fn(n)"}, nil)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
	c.Assert(err, qt.ErrorMatches, `.*: T and U both declare security policy dbo\.p, and only one writes the schema .*`)
}
