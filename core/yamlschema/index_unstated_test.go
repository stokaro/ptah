package yamlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlschema"
)

// TestParse_AnIndexSaysWhatTheDocumentCannot marks an index with what the YAML
// document has no key for, so a comparison does not take the silence for a
// request to drop a live storage parameter or a key's collation.
func TestParse_AnIndexSaysWhatTheDocumentCannot(t *testing.T) {
	c := qt.New(t)

	database, err := yamlschema.Parse(t.Context(), noOwners, []byte(`
tables:
  docs:
    columns:
      body:
        type: TEXT
    indexes:
      docs_body:
        fields: [body]
`))

	c.Assert(err, qt.IsNil)
	c.Assert(database.Indexes, qt.HasLen, 1)
	c.Assert(database.Indexes[0].Unstated, qt.Equals, schemamodel.UnstatedIndexClauses())
}
