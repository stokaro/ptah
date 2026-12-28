package graphqlrender_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/graphqlrender"
	"ptah.run/internal/schemaexport"
)

func TestGraphQLReadKeyAndRelations(t *testing.T) {
	c := qt.New(t)
	db := exposureSchema()
	db.Tables = append(db.Tables, schemamodel.Table{Name: "profiles", StructName: "Profile"})
	db.Fields = append(db.Fields,
		schemamodel.Field{StructName: "Profile", Name: "account_id", Type: "INTEGER", Primary: true, Nullable: true, Foreign: "users(id)", APIExpose: "read"},
		schemamodel.Field{StructName: "Profile", Name: "reviewer_id", Type: "INTEGER", Foreign: "users(id)", APIExpose: "write"},
	)
	result, err := graphqlrender.Render(db, graphqlrender.Options{Operations: graphqlrender.Operations{ByID: true}})
	c.Assert(err, qt.IsNil)
	c.Assert(string(result.Data), qt.Contains, "user(id: ID!): User")
	c.Assert(string(result.Data), qt.Contains, "account: User!")
	c.Assert(string(result.Data), qt.Not(qt.Contains), "reviewer:")
}

func TestGraphQLWriteOnlyKey(t *testing.T) {
	c := qt.New(t)
	db := exposureSchema()
	db.Fields[0].APIExpose = "write"
	result, err := graphqlrender.Render(db, graphqlrender.Options{Operations: graphqlrender.Operations{ByID: true, List: true}})
	c.Assert(err, qt.IsNil)
	c.Assert(string(result.Data), qt.Not(qt.Contains), "user(id:")
}

func TestGraphQLReservedEnumNames(t *testing.T) {
	for _, name := range []string{"true", "false", "null", "__low"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Post", Name: "posts"}},
				Fields: []schemamodel.Field{{StructName: "Post", Name: "flag", Type: "TEXT", Enum: []string{"other", name}}},
			}
			result, err := graphqlrender.Render(db, graphqlrender.Options{})
			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Contains, "flag: String")
			c.Assert(result.Diagnostics, qt.HasLen, 1)
			c.Assert(result.Diagnostics[0].Message, qt.Contains, "enum values are not valid GraphQL enum names")
		})
	}
}

func TestGraphQLReservedFieldPrefix(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Post", Name: "posts"}},
		Fields: []schemamodel.Field{{StructName: "Post", Name: "__meta", Type: "TEXT"}},
	}
	result, err := graphqlrender.Render(db, graphqlrender.Options{})
	c.Assert(err, qt.IsNil)
	c.Assert(string(result.Data), qt.Contains, "field__meta: String")
	c.Assert(result.Diagnostics, qt.HasLen, 1)
}

func exposureSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INTEGER", Primary: true, APIExpose: "read"},
			{StructName: "User", Name: "email", Type: "TEXT", APIExpose: "read-write"},
			{StructName: "User", Name: "password_hash", Type: "TEXT", APIExpose: "write"},
			{StructName: "User", Name: "internal_state", Type: "TEXT", APIExpose: "none"},
		},
	}
}

func renderExposureSDL(c *qt.C, policy schemaexport.FieldPolicy) string {
	c.Helper()
	rendered, err := graphqlrender.Render(exposureSchema(), graphqlrender.Options{
		FieldPolicy: policy,
		Operations:  graphqlrender.Operations{CreateInput: true},
	})
	c.Assert(err, qt.IsNil)
	return string(rendered.Data)
}

// TestExposureSplitsObjectAndInput pins the read/write split onto the two
// declarations GraphQL already has for it.
//
// The object type is what a caller reads and the input type is what it sends,
// so a credential declared write reaches the input and never the object, and a
// server-owned key declared read reaches the object and never the input. This
// is the criterion "read and write projections can differ" with no conditional
// test logic: two separate declarations, each asserted directly.
func TestExposureSplitsObjectAndInput(t *testing.T) {
	tests := []struct {
		name       string
		column     string
		inObject   bool
		inputShape bool
	}{
		{name: "a read-only key", column: "id", inObject: true},
		{name: "a read-write column", column: "email", inObject: true, inputShape: true},
		{name: "a write-only credential", column: "password_hash", inputShape: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sdl := renderExposureSDL(c, schemaexport.FieldPolicyAll)

			object := section(sdl, "type User {")
			input := section(sdl, "input UserCreateInput {")

			c.Assert(containsField(object, test.column), qt.Equals, test.inObject,
				qt.Commentf("object:\n%s", object))
			c.Assert(containsField(input, test.column), qt.Equals, test.inputShape,
				qt.Commentf("input:\n%s", input))
		})
	}
}

// TestExposureNoneReachesNeitherDeclaration is the control: a column declared
// none is absent from the whole document, not merely from one shape.
func TestExposureNoneReachesNeitherDeclaration(t *testing.T) {
	c := qt.New(t)

	sdl := renderExposureSDL(c, schemaexport.FieldPolicyAll)

	c.Assert(sdl, qt.Not(qt.Contains), "internal_state")
}

// TestExposureUnchangedWithoutDeclarations is the non-interference control: a
// schema declaring no exposure renders exactly as it did before this existed.
func TestExposureUnchangedWithoutDeclarations(t *testing.T) {
	c := qt.New(t)
	plain := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "User", Name: "email", Type: "TEXT"},
		},
	}

	before, err := graphqlrender.Render(plain, graphqlrender.Options{})
	c.Assert(err, qt.IsNil)
	after, err := graphqlrender.Render(plain, graphqlrender.Options{FieldPolicy: schemaexport.FieldPolicyAll})
	c.Assert(err, qt.IsNil)

	c.Assert(string(after.Data), qt.Equals, string(before.Data))
}

// containsField reports whether an SDL block declares a field with this name,
// matching the "  name:" shape so a substring of another identifier does not
// count.
func containsField(block, name string) bool {
	return strings.Contains(block, "\n  "+name+":")
}
