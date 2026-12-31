package atlashcl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
)

// PostgreSQL accepts an enum whose values are added later, and an inspected
// document states one as an empty list.
func TestParse_AnEnumWithAnEmptyList(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(c.Context(), []byte("schema \"public\" {}\nenum \"e0\" {\n  schema = schema.public\n  values = []\n}\n"), "schema.hcl")

	c.Assert(err, qt.IsNil)
	c.Assert(db.Enums, qt.DeepEquals, []schemamodel.Enum{{Name: "e0", Schema: "public", Values: make([]string, 0)}})
}

// A block that states no list says nothing about the values.
func TestParse_AnEnumWithoutAList(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(c.Context(), []byte("schema \"public\" {}\nenum \"e0\" {\n  schema = schema.public\n}\n"), "schema.hcl")

	c.Assert(err, qt.ErrorMatches, `.*enum "e0" requires values`)
}
