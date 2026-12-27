package mssqlrelation_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mssql/mssqlrelation"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/internal/mssqlpolicysource"
)

// TestDescribeRelations_NamesTheTableOfABarePolicy describes a policy to a
// connection whose default schema is app. A table written without a schema is
// app's, and its identity says the schema was not written, so a selection of
// app keeps the policy with its table. One written in dbo stays there.
func TestDescribeRelations_NamesTheTableOfABarePolicy(t *testing.T) {
	tests := []struct {
		name, tableSchema, schema, authored string
	}{
		{name: "no schema written", schema: "app"},
		{name: "a schema written", tableSchema: "dbo", schema: "dbo", authored: "dbo"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ref, policy, err := mssqlpolicysource.Attributes{Name: "p", TableSchema: test.tableSchema, Table: "t", Using: "rls.fn(n)"}.Policy()
			c.Assert(err, qt.IsNil)
			semantics := identifier.ForDialect(platform.SQLServer)
			semantics.DefaultSchema = "app"

			result, err := mssqlrelation.Service{}.DescribeRelations(t.Context(), schemaext.RelationRequest{
				Target: platform.SQLServer, Representation: schemaext.Desired, Identifiers: semantics,
				Values: []schemaext.RelationValue{{Subject: schemaext.RelationSubject{Kind: mssqlschema.SecurityPolicyKind, Placement: schemaext.ObjectPlacement, Subject: ref}, Value: &policy}},
			})

			c.Assert(err, qt.IsNil)
			c.Assert(result.Values, qt.HasLen, 1)
			table, column := result.Values[0].Dependencies[0], result.Values[0].Dependencies[1]
			c.Assert(table.Kind, qt.Equals, objectidentity.KindTable)
			c.Assert(table.Schema.Source, qt.Equals, test.schema)
			c.Assert(table.Schema.Authored(), qt.Equals, test.authored)
			c.Assert(column.Schema.Source, qt.Equals, test.schema)
		})
	}
}

// TestDescribeRelations_NamesTheTableOfAnUnreadArgument describes a bare policy
// whose argument is an expression to a connection whose default schema is app.
// The reason the relations are incomplete names the table in app.
func TestDescribeRelations_NamesTheTableOfAnUnreadArgument(t *testing.T) {
	c := qt.New(t)
	ref, policy, err := mssqlpolicysource.Attributes{Name: "p", Table: "t", Using: "rls.fn(n + 1)"}.Policy()
	c.Assert(err, qt.IsNil)
	semantics := identifier.ForDialect(platform.SQLServer)
	semantics.DefaultSchema = "app"

	result, err := mssqlrelation.Service{}.DescribeRelations(t.Context(), schemaext.RelationRequest{
		Target: platform.SQLServer, Representation: schemaext.Desired, Identifiers: semantics,
		Values: []schemaext.RelationValue{{Subject: schemaext.RelationSubject{Kind: mssqlschema.SecurityPolicyKind, Placement: schemaext.ObjectPlacement, Subject: ref}, Value: &policy}},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Values, qt.HasLen, 1)
	c.Assert(result.Values[0].Complete, qt.IsFalse)
	c.Assert(result.Values[0].Reason, qt.Contains, "of the predicate on [app].[t] is an expression")
}
