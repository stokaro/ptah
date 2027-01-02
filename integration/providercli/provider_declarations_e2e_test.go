//go:build integration

package providercli_test

import (
	"context"
	"encoding/json"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine"
)

const authoredObjectKind schemaext.Kind = "example.org/fixture/authored-object"

func authoredObject(c *qt.C, runtime *engine.Runtime, name string) schemaext.Object {
	c.Helper()
	identity, found := runtime.Codecs().Identity(authoredObjectKind, schemaext.Desired)
	c.Assert(found, qt.IsTrue)
	wire := map[string]any{"format": 1, "engine": "fixture", "features": []string{"schema.declarations", "schema.validate", "render.text-units", "planning.lifecycle"}, "required_features": make([]string, 0), "payload": []byte(`{"action":"create"}`), "subject": map[string]any{"engine": "fixture", "kind": string(authoredObjectKind), "name": name, "schema": "main"}}
	data, err := json.Marshal(wire)
	c.Assert(err, qt.IsNil)
	values, err := runtime.Codecs().Decode(c.Context(), []schemaext.Envelope{{Format: 1, Owner: identity.Owner, Kind: identity.Kind, Representation: identity.Representation, Version: identity.Version, Definition: identity.Definition, Payload: data}})
	c.Assert(err, qt.IsNil)
	subject := objectidentity.ID{Kind: objectidentity.Kind(authoredObjectKind), Schema: objectidentity.Part{Source: "main", Normalized: "main"}, Name: objectidentity.Part{Source: name, Normalized: name}}
	return schemaext.Object{Ref: subject, Value: values[0].(schemaext.Value), Targets: []string{"fixture"}}
}

func authoredRequest(c *qt.C, runtime *engine.Runtime, name string) renderer.SchemaRequest {
	c.Helper()
	objects, err := schemaext.NewObjects(authoredObject(c, runtime, name))
	c.Assert(err, qt.IsNil)
	return renderer.SchemaRequest{Target: "fixture", Capabilities: unwrappedOperationTarget(), Identifiers: identifier.Semantics{DefaultSchema: "main", TableNames: identifier.ComparisonExact, ColumnNames: identifier.ComparisonExact, IndexNames: identifier.ComparisonExact, IndexNamespace: identifier.IndexNamespaceTable}, Schema: &schemamodel.Database{FeatureObjects: objects, Tables: []schemamodel.Table{{Name: "captured", Schema: "main", StructName: "Captured"}}, Fields: []schemamodel.Field{{StructName: "Captured", Name: "id", Type: "INTEGER", Primary: true, Comment: "retained"}}, Indexes: []schemamodel.Index{{Name: "by_id", TableName: "captured", Fields: []string{"id"}}}, Triggers: []schemamodel.Trigger{{Name: "audit", Table: "captured", Body: "SELECT 1"}}}}
}

func TestProviderRendersCompleteAuthoredSchemaWithoutSession(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderEnvironment(c, "operation-models", []string{"FIXTURE_RENDER_MODE=declarations"})
	request := authoredRequest(c, runtime, "standalone")
	rendered, err := runtime.RenderSchema(c.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(rendered.Statements, qt.DeepEquals, []string{`CREATE TABLE "captured" ("id" INTEGER NOT NULL PRIMARY KEY);`, `CREATE TABLE "standalone" ("id" INTEGER NOT NULL PRIMARY KEY);`})
	again, err := runtime.RenderSchema(c.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(again, qt.DeepEquals, rendered)
	c.Assert(request.Schema.Indexes[0].Name, qt.Equals, "by_id")
}

// A render through the declaration services starts from a database that holds
// the engine's default schema alone. The schema a session resolved is one the
// script has to create, which this engine cannot, so a render for that session
// refuses it rather than leave it out.
func TestProviderAuthoredRenderRefusesTheSessionSchema(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderEnvironment(c, "operation-models", []string{"FIXTURE_RENDER_MODE=declarations"})
	request := authoredRequest(c, runtime, "standalone")
	request.Identifiers.DefaultSchema = "app"
	request.Schema.Schemas = []schemamodel.Schema{{Name: "main"}, {Name: "app"}}

	rendered, err := runtime.RenderSchema(c.Context(), request)

	c.Assert(err, qt.ErrorMatches, `.*schema "app" on the fixture engine, whose provider does not carry namespaces \(schema\.common-namespaces\).*`)
	c.Assert(rendered, qt.DeepEquals, renderer.SchemaResult{})
}

func TestProviderAuthoredRefusalsDiscardTheCompleteSchema(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderEnvironment(c, "operation-models", []string{"FIXTURE_RENDER_MODE=declarations"})
	for _, test := range []struct{ name, wantErr string }{
		{"refused", `example.org/fixture/authored-object "refused": Fixture refuses this authored object`},
		{"omitted", `provider plan declarations failed \(Internal\)`},
		{"cycle", `provider plan declarations failed \(Internal\)`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			rendered, err := runtime.RenderSchema(c.Context(), authoredRequest(c, runtime, test.name))
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(rendered, qt.DeepEquals, renderer.SchemaResult{})
		})
	}
	request := authoredRequest(c, runtime, "standalone")
	request.Schema.Tables[0].Name = "unclaimed"
	request.Schema.Indexes[0].TableName = "unclaimed"
	request.Schema.Triggers[0].Table = "unclaimed"
	rendered, err := runtime.RenderSchema(c.Context(), request)
	c.Assert(err, qt.ErrorMatches, `.*unclaimed provider table creation.*`)
	c.Assert(rendered, qt.DeepEquals, renderer.SchemaResult{})
	ctx, cancel := context.WithCancel(c.Context())
	cancel()
	rendered, err = runtime.RenderSchema(ctx, request)
	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(rendered, qt.DeepEquals, renderer.SchemaResult{})
}

// A provider that owns the lifecycle of its tables and validates a schema
// renders the whole schema through its planning service, as a plan that
// creates every table, though it declares no declaration service: the table
// creation is the owner's, and the host has no common table to render.
// Without it, a read of such an engine could not be written as SQL: the
// target had no schema rendering service.
func TestProviderOwningTablesRendersAnAuthoredSchema(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderEnvironment(c, "operation-models", []string{"FIXTURE_RENDER_MODE=owned-comments", "FIXTURE_SCHEMA_VALIDATION=1"})
	request := renderer.SchemaRequest{Target: "fixture", Capabilities: unwrappedOperationTarget(), Identifiers: identifier.Semantics{DefaultSchema: "main",
		TableNames: identifier.ComparisonExact, ColumnNames: identifier.ComparisonExact, IndexNames: identifier.ComparisonExact, IndexNamespace: identifier.IndexNamespaceTable},
		Schema: &schemamodel.Database{Tables: []schemamodel.Table{{Name: "users", Schema: "main", StructName: "Users", Comment: "People"}},
			Fields: []schemamodel.Field{{StructName: "Users", Name: "id", Type: "INTEGER", Primary: true, Comment: "Key"}}}}
	rendered, err := runtime.RenderSchema(c.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(rendered.Statements, qt.DeepEquals, []string{`CREATE TABLE "users" ("id" INTEGER NOT NULL PRIMARY KEY);`,
		`COMMENT ON TABLE "users" IS 'People';`, `COMMENT ON COLUMN "users"."id" IS 'Key';`})
}
