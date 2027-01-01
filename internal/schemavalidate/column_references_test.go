package schemavalidate_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/schemavalidate"
)

// keyedSchema declares the table t with the columns id and a, the primary key
// primaryKey and constraints.
func keyedSchema(primaryKey []string, constraints ...schemamodel.Constraint) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", PrimaryKey: primaryKey}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "INTEGER"},
			{StructName: "T", Name: "a", Type: "TEXT"},
		},
		Constraints: constraints,
	}
}

func TestRefuseColumnReferences_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		schema *schemamodel.Database
	}{
		{name: "no key", schema: keyedSchema(nil)},
		{name: "a primary key", schema: keyedSchema([]string{"id"})},
		{name: "a name in another case", schema: keyedSchema([]string{"ID"})},
		{name: "a UNIQUE", schema: keyedSchema(nil, schemamodel.Constraint{StructName: "T", Name: "u", Type: "UNIQUE", Columns: []string{"id", "a"}})},
		{name: "a constraint of a table no source declares", schema: keyedSchema(nil, schemamodel.Constraint{Table: "other", Name: "u", Type: "UNIQUE", Columns: []string{"nosuch"}})},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := schemavalidate.RefuseColumnReferences(must.Must(builtin.New()), test.schema, "sqlite")

			c.Assert(err, qt.IsNil)
		})
	}
}

func TestRefuseColumnReferences_FailurePath(t *testing.T) {
	twoCandidates := keyedSchema([]string{"id"})
	twoCandidates.Fields[0].Name, twoCandidates.Fields[1].Name = "Id", "ID"
	tests := []struct {
		name    string
		schema  *schemamodel.Database
		wantErr string
	}{
		{name: "a primary key", schema: keyedSchema([]string{"nosuch"}),
			wantErr: `sqlite: primary key: names column "nosuch", which table "t" does not declare`},
		{name: "a primary key over a name with a space", schema: keyedSchema([]string{"id "}),
			wantErr: `sqlite: primary key: names column "id ", which table "t" does not declare`},
		{name: "a primary key over a name that differs from two columns in case", schema: twoCandidates,
			wantErr: `sqlite: primary key: names column "id", which table "t" does not declare`},
		{name: "a PRIMARY KEY constraint", schema: keyedSchema(nil, schemamodel.Constraint{StructName: "T", Name: "p", Type: "PRIMARY KEY", Columns: []string{"id", "nosuch"}}),
			wantErr: `sqlite: primary key "p": names column "nosuch", which table "t" does not declare`},
		{name: "a UNIQUE", schema: keyedSchema(nil, schemamodel.Constraint{Table: "t", Name: "u", Type: "UNIQUE", Columns: []string{"nosuch"}}),
			wantErr: `sqlite: unique "u": names column "nosuch", which table "t" does not declare`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := schemavalidate.RefuseColumnReferences(must.Must(builtin.New()), test.schema, "sqlite")

			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Equals, test.wantErr)
		})
	}
}
