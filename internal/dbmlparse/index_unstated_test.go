package dbmlparse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/dbmlparse"
)

// TestParse_AnIndexSaysWhatTheDocumentCannot marks an index with what DBML has
// no setting for, so a comparison does not take the silence for a request to
// drop a live storage parameter or a key's collation.
func TestParse_AnIndexSaysWhatTheDocumentCannot(t *testing.T) {
	c := qt.New(t)

	database, err := dbmlparse.Parse("Table docs {\n  body text\n  indexes {\n    body [name: 'docs_body']\n  }\n}\n", dbmlparse.Options{File: "schema.dbml"})

	c.Assert(err, qt.IsNil)
	c.Assert(database.Indexes, qt.HasLen, 1)
	c.Assert(database.Indexes[0].Unstated, qt.Equals, schemamodel.UnstatedIndexClauses())
}
