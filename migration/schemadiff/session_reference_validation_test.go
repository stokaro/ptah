package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// referencingU declares u in schema, or without one where schema is empty,
// and app.t, whose key references reference.
func referencingU(schema, reference string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{Name: "u", Schema: schema, StructName: "u"},
			{Name: "t", Schema: "app", StructName: "t"},
		},
		Fields: []schemamodel.Field{
			{StructName: "u", Name: "id", Type: "int", Primary: true},
			{StructName: "t", Name: "id", Type: "int", Primary: true},
			{StructName: "t", Name: "u_id", Type: "int", Nullable: true, Foreign: reference},
		},
	}
}

// sessionOfApp describes a SQL Server session of a user whose default schema
// is app as the connection reports it, before a comparison has asked the
// server about any name: the catalog rules hold no resolved name yet, and
// the session reads a name without a schema in app and then in dbo.
func sessionOfApp() catalog.ServerInfo {
	semantics := identifier.ForSQLServerCatalog("SQL_Latin1_General_CP1_CI_AS")
	semantics.DefaultSchema, semantics.SearchPath = "app", []string{"app", "dbo"}
	return catalog.ServerInfo{Dialect: platform.SQLServer, Schema: "app", IdentifierSemantics: semantics}
}

// TestValidateDesiredSchema_ReadsAReferenceAlongTheSession_HappyPath
// validates keys that session reads as the server does. The server reads
// REFERENCES u in app, which holds no u, and then in dbo, so a key to the u
// only dbo declares is valid; read in the default schema app alone it is
// not. A table declared without a schema is created in app, so REFERENCES
// app.u names it; read with the offline rules, whose default schema is dbo,
// it names nothing.
func TestValidateDesiredSchema_ReadsAReferenceAlongTheSession_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		schema *schemamodel.Database
	}{
		{name: "a table only dbo declares", schema: referencingU("dbo", "u(id)")},
		{name: "a table declared without a schema, named in app", schema: referencingU("", "app.u(id)")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := schemadiff.ValidateDesiredSchema(c.Context(), must.Must(builtin.New()), test.schema, sessionOfApp())

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestValidateDesiredSchema_ReadsAReferenceAlongTheSession_FailurePath
// validates a key to u, which only s1 declares, for that session, and the
// refusal names the schemas the server tries in order.
func TestValidateDesiredSchema_ReadsAReferenceAlongTheSession_FailurePath(t *testing.T) {
	c := qt.New(t)

	err := schemadiff.ValidateDesiredSchema(c.Context(), must.Must(builtin.New()), referencingU("s1", "u(id)"), sessionOfApp())

	c.Assert(err, qt.ErrorMatches, `(?s).*field "u_id" references unknown table "u"; the target reads a reference without a schema `+
		`in the schemas of the session's search path, app, dbo, in that order, and the schema declares u in s1: write s1.u to name it.*`)
}
