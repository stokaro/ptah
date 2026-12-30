package goschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
)

func repeatedEmbeddingSource(first, second string) string {
	return `package model

//ptah:schema:table name="users"
type User struct {
 //ptah:embedded ` + first + `
 Home Address
 //ptah:embedded ` + second + `
 Work Address
}

type Address struct {
 //ptah:schema:field name="zip" type="TEXT"
 ZIP string
}
`
}

func TestParseSource_RepeatedEmbeddings_HappyPath(t *testing.T) {
	tests := []struct {
		name, first, second string
		want                []string
	}{
		{"inline", `prefix="home_"`, `prefix="work_"`, []string{"home_zip", "work_zip"}},
		{"json", `mode="json" name="home"`, `mode="json" name="work"`, []string{"home", "work"}},
		{"relation", `mode="relation" field="home_id" ref="addresses(id)"`, `mode="relation" field="work_id" ref="addresses(id)"`, []string{"home_id", "work_id"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := goschema.ParseSource(builtintest.Runtime().Annotations(), "users.go", repeatedEmbeddingSource(test.first, test.second))
			c.Assert(err, qt.IsNil)
			merged, err := schemamodel.Merge(&db)
			c.Assert(err, qt.IsNil)
			var columns []string
			for _, field := range schemamodel.StructFields(merged.EmbeddedFields, merged.Fields, merged.Tables[0].StructName) {
				columns = append(columns, field.Name)
			}
			c.Assert(columns, qt.DeepEquals, test.want)
		})
	}
}

func TestParseSource_RepeatedEmbeddings_FailurePath(t *testing.T) {
	c := qt.New(t)
	db, err := goschema.ParseSource(builtintest.Runtime().Annotations(), "users.go", repeatedEmbeddingSource(`prefix="same_"`, `prefix="same_"`))
	c.Assert(err, qt.IsNil)
	_, err = schemamodel.Merge(&db)
	c.Assert(err, qt.ErrorMatches, `(?s).*Home.*Work.*same_zip.*`)
}

func TestParseSource_RecursiveEmbedding_HappyPath(t *testing.T) {
	c := qt.New(t)
	db, err := goschema.ParseSource(builtintest.Runtime().Annotations(), "nodes.go", `package model

//ptah:schema:table name="nodes"
type Node struct {
 //ptah:embedded
 Base
 //ptah:embedded
 *Node
}
type Base struct {
 //ptah:schema:field name="id" type="INTEGER" primary
 ID int
}
`)
	c.Assert(err, qt.IsNil)
	merged, err := schemamodel.Merge(&db)
	c.Assert(err, qt.IsNil)
	columns := schemamodel.StructFields(merged.EmbeddedFields, merged.Fields, merged.Tables[0].StructName)
	c.Assert(columns, qt.HasLen, 1)
	c.Assert(columns[0].Name, qt.Equals, "id")
}
