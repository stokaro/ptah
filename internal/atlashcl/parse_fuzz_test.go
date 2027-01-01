package atlashcl_test

import (
	"testing"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtindialects"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/fuzzseed"
)

// FuzzParse reads arbitrary text as an HCL schema file for every built-in
// dialect. The seeds are the schema files the tests of this package hold.
func FuzzParse(f *testing.F) {
	dialects := builtindialects.Descriptors()
	seeds, err := fuzzseed.Literals(".", "table ", "{")
	if err != nil {
		f.Fatal(err)
	}
	for index, seed := range seeds {
		f.Add(seed, uint8(index%len(dialects))) // #nosec G115 -- the index of a built-in dialect
	}
	owners := builtintest.Runtime().HCL()

	f.Fuzz(func(t *testing.T, document string, dialect uint8) {
		database, err := atlashcl.ParseWithOptions(t.Context(), []byte(document), "fuzz.hcl", atlashcl.Options{
			Dialect: dialects[int(dialect)%len(dialects)].Name, HCL: owners,
		})
		assertParseAnswersOnce(t, database, err)
	})
}

// assertParseAnswersOnce fails when a parse returns both a schema and an error,
// or neither.
func assertParseAnswersOnce(t *testing.T, database *schemamodel.Database, err error) {
	t.Helper()
	if (database != nil) == (err != nil) {
		t.Fatalf("the parse returned the schema %v and the error %v", database, err)
	}
}
