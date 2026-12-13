package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/engine/builtin"
)

// sessionReferenceSchema declares app.u and app.t, whose key references u
// without a schema.
func sessionReferenceSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{Name: "u", Schema: "app", StructName: "u"},
			{Name: "t", Schema: "app", StructName: "t"},
		},
		Fields: []schemamodel.Field{
			{StructName: "u", Name: "id", Type: "int", Primary: true},
			{StructName: "t", Name: "id", Type: "int", Primary: true},
			{StructName: "t", Name: "u_id", Type: "int", Nullable: true, Foreign: "u(id)"},
		},
	}
}

// appSession is a SQL Server session of a user whose default schema is app,
// which reads a name without a schema in app and then in dbo.
func appSession() identifier.Semantics {
	semantics := identifier.ForSQLServerCatalog("SQL_Latin1_General_CP1_CI_AS")
	semantics.DefaultSchema, semantics.SearchPath = "app", []string{"app", "dbo"}
	return semantics
}

// TestValidateSchema_ReadsAReferenceAlongTheSession_HappyPath validates the
// key for the session that will run it: the user's default schema app holds
// u, so the server reads REFERENCES u as app.u.
func TestValidateSchema_ReadsAReferenceAlongTheSession_HappyPath(t *testing.T) {
	c := qt.New(t)
	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)

	result, err := runtime.ValidateSchema(c.Context(), schemavalidation.Request{
		Target: platform.SQLServer, Capabilities: capability.ForDialect(platform.SQLServer),
		Schema: sessionReferenceSchema(), Identifiers: appSession(),
	})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
}

// TestValidateSchema_ReadsAReferenceAlongTheSession_FailurePath is the
// control: offline the default schema is dbo, which holds no u, so the key
// is reported, and the report names dbo; for a session whose path holds no u
// either, the report names the path in order.
func TestValidateSchema_ReadsAReferenceAlongTheSession_FailurePath(t *testing.T) {
	declaredInS1 := sessionReferenceSchema()
	declaredInS1.Tables[0].Schema = "s1"
	tests := []struct {
		name        string
		schema      *schemamodel.Database
		identifiers identifier.Semantics
		want        string
	}{
		{
			name: "offline", schema: sessionReferenceSchema(),
			want: `.*field "u_id" references unknown table "u"; the target reads a reference without a schema ` +
				`in the session's default schema dbo, and the schema declares u in app: write app.u to name it`,
		},
		{
			name: "a session whose path holds no u", schema: declaredInS1, identifiers: appSession(),
			want: `.*field "u_id" references unknown table "u"; the target reads a reference without a schema ` +
				`in the schemas of the session's search path, app, dbo, in that order, and the schema declares u in s1: write s1.u to name it`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime, err := builtin.New()
			c.Assert(err, qt.IsNil)

			result, err := runtime.ValidateSchema(c.Context(), schemavalidation.Request{
				Target: platform.SQLServer, Capabilities: capability.ForDialect(platform.SQLServer),
				Schema: test.schema, Identifiers: test.identifiers,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(result.Diagnostics, qt.HasLen, 1)
			c.Assert(result.Diagnostics[0].Message, qt.Matches, test.want)
		})
	}
}
