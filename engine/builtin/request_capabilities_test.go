package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/engine/builtin"
)

// foreignKeyTargets are the built-in targets whose preset has foreign keys.
func foreignKeyTargets() []string {
	return []string{
		platform.Postgres, platform.CockroachDB, platform.YugabyteDB, platform.MySQL, platform.MariaDB,
		platform.SQLite, platform.SQLServer, platform.Oracle,
	}
}

// foreignKeySchema declares two tables, a UNIQUE column and a foreign key.
func foreignKeySchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}, {StructName: "Order", Name: "orders"}},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "User", Name: "code", Type: "INTEGER", Unique: true},
			{StructName: "Order", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Order", Name: "user_id", Type: "INTEGER", Nullable: true, Foreign: "users(id)", ForeignKeyName: "fk_orders_user"},
		},
	}
}

// TestSchemaRequest_WithoutCapabilities_HappyPath leaves the capabilities out of
// a render and a validation request. Each answers as it does for the target's
// default preset, and says nothing false about foreign keys or UNIQUE.
func TestSchemaRequest_WithoutCapabilities_HappyPath(t *testing.T) {
	for _, target := range foreignKeyTargets() {
		t.Run(target, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())

			stated, err := renderer.RenderSchema(c.Context(), runtime, renderer.SchemaRequest{
				Target: target, Schema: foreignKeySchema(), Capabilities: capability.ForDialect(target),
			})
			c.Assert(err, qt.IsNil)
			omitted, err := renderer.RenderSchema(c.Context(), runtime, renderer.SchemaRequest{Target: target, Schema: foreignKeySchema()})
			c.Assert(err, qt.IsNil)
			c.Assert(omitted, qt.DeepEquals, stated)
			c.Assert(omitted.Statements, qt.Not(qt.HasLen), 0)

			validated, err := schemavalidation.Validate(c.Context(), runtime, schemavalidation.Request{Target: target, Schema: foreignKeySchema()})
			c.Assert(err, qt.IsNil)
			c.Assert(validated, qt.DeepEquals, schemavalidation.Result{Complete: true})
		})
	}
}

// TestRequest_WithoutCapabilities_HappyPath leaves the capabilities out of a
// render of nodes.
func TestRequest_WithoutCapabilities_HappyPath(t *testing.T) {
	for _, target := range foreignKeyTargets() {
		t.Run(target, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			nodes := []ast.Node{foreignKeyTableWithLocalColumn()}

			stated, err := runtime.Render(c.Context(), renderer.Request{Target: target, Nodes: nodes, Capabilities: capability.ForDialect(target)})
			c.Assert(err, qt.IsNil)
			omitted, err := runtime.Render(c.Context(), renderer.Request{Target: target, Nodes: nodes})
			c.Assert(err, qt.IsNil)

			c.Assert(omitted, qt.DeepEquals, stated)
			c.Assert(omitted.Diagnostics, qt.HasLen, 0)
			c.Assert(omitted.Fragments, qt.HasLen, 1)
		})
	}
}

// TestSchemaRequest_StatedCapabilities_FailurePath is the control: a set that
// answers a key is a statement about the server, and the request keeps it.
func TestSchemaRequest_StatedCapabilities_FailurePath(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	withoutForeignKeys := capability.Of(map[capability.Capability]bool{capability.ForeignKeys: false})

	rendered, err := renderer.RenderSchema(c.Context(), runtime, renderer.SchemaRequest{
		Target: platform.MySQL, Schema: foreignKeySchema(), Capabilities: withoutForeignKeys,
	})

	c.Assert(err, qt.ErrorMatches, `(?s).*mysql does not support foreign keys.*`)
	c.Assert(rendered.Statements, qt.HasLen, 0)
}
