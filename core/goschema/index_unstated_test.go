package goschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/schemamodel"
)

// TestParseSource_AnIndexSaysWhatTheAnnotationCannot marks an index with what
// //ptah:schema:index has no attribute for, so a comparison does not take the
// silence for a request to drop a live storage parameter or a key's collation.
func TestParseSource_AnIndexSaysWhatTheAnnotationCannot(t *testing.T) {
	c := qt.New(t)

	database, err := goschema.ParseSource(noOwners, "entities.go", `package entities

//ptah:schema:table name="docs"
type Doc struct {
	//ptah:schema:field name="body" type="TEXT"
	//ptah:schema:index name="docs_body" fields="body"
	Body string
}
`)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Indexes, qt.HasLen, 1)
	c.Assert(database.Indexes[0].Unstated, qt.Equals, schemamodel.UnstatedIndexClauses())
}
