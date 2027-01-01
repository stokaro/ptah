package sqlschema_test

import (
	"testing"

	"ptah.run/internal/builtindialects"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/fuzzseed"
	"ptah.run/internal/sqlschema"
)

// FuzzReadWith reads arbitrary text as a SQL schema file of every built-in
// dialect. The seeds are the schema files the tests of this package hold. A
// file with one statement changed or its context missing is what finds a read
// that assumes more than the grammar promises.
func FuzzReadWith(f *testing.F) {
	dialects := builtindialects.Descriptors()
	seeds, err := fuzzseed.Literals(".", "create ")
	if err != nil {
		f.Fatal(err)
	}
	for index, seed := range seeds {
		f.Add(seed, uint8(index%len(dialects))) // #nosec G115 -- the index of a built-in dialect
	}
	owners := builtintest.Runtime().SQL()

	f.Fuzz(func(t *testing.T, document string, dialect uint8) {
		_, _, _ = sqlschema.ReadWith(t.Context(), []byte(document),
			dialects[int(dialect)%len(dialects)].Name, nil, sqlschema.Options{Owners: owners})
	})
}
