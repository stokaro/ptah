package pgtypeext_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/pgtypeext"
)

// TestExtensionFor_AnswersForADeclaredColumnType is the lookup itself.
func TestExtensionFor_AnswersForADeclaredColumnType(t *testing.T) {
	tests := []struct {
		name       string
		declared   string
		want       string
		wantSchema string
	}{
		{name: "a vector column", declared: "vector(384)", want: "vector"},
		{name: "spacing around the modifier", declared: "  vector( 384 ) ", want: "vector"},
		{name: "half precision", declared: "halfvec(384)", want: "vector"},
		{name: "sparse", declared: "sparsevec(384)", want: "vector"},
		{name: "a key-value column", declared: "HSTORE", want: "hstore"},
		{name: "a schema", declared: "extensions.citext", want: "citext", wantSchema: "extensions"},
		{name: "a schema and a modifier", declared: "public.vector(384)", want: "vector", wantSchema: "public"},
		{name: "quotes", declared: `"citext"`, want: "citext"},
		{name: "a quoted schema", declared: `"My Ext"."citext"[]`, want: "citext", wantSchema: "My Ext"},
		{name: "an array", declared: "vector(384)[]", want: "vector"},
		{name: "an array with a bound", declared: "citext[3]", want: "citext"},
		{name: "an array of two dimensions", declared: "citext[][]", want: "citext"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			extension, schema, found := pgtypeext.ExtensionFor(test.declared)
			c.Assert(found, qt.IsTrue)
			c.Assert(extension, qt.Equals, test.want)
			c.Assert(schema, qt.Equals, test.wantSchema)
		})
	}
}

// TestExtensionFor_ACoreTypeNamesNoExtension is the other half.
//
// Without it, a lookup answering "vector" for everything would satisfy every
// row above.
func TestExtensionFor_ACoreTypeNamesNoExtension(t *testing.T) {
	tests := []struct {
		name     string
		declared string
	}{
		{name: "text", declared: "TEXT"},
		{name: "a sized string", declared: "VARCHAR(255)"},
		{name: "a number", declared: "BIGINT"},
		{name: "a longer name", declared: "vector_id"},
		{name: "a prefixed name", declared: "myvector"},
		{name: "a quoted name in another letter case", declared: `"Citext"`},
		{name: "text that is no type name", declared: "citext; DROP TABLE t"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			extension, _, found := pgtypeext.ExtensionFor(test.declared)
			c.Assert(found, qt.IsFalse)
			c.Assert(extension, qt.Equals, "")
		})
	}
}

// TestTypes_EveryEntryIsInTheFormTheLookupProduces is the shape control.
//
// An entry spelled in upper case, or carrying a modifier, could never be
// matched by ExtensionFor -- it would sit here looking like coverage while
// answering nothing.
func TestTypes_EveryEntryIsInTheFormTheLookupProduces(t *testing.T) {
	c := qt.New(t)
	claimed := pgtypeext.Types()

	c.Assert(claimed, qt.Not(qt.HasLen), 0)
	for typeName, extension := range claimed {
		answered, _, found := pgtypeext.ExtensionFor(typeName)
		c.Assert(found, qt.IsTrue)
		c.Assert(answered, qt.Equals, extension)
		c.Assert(extension, qt.Not(qt.Equals), "")
	}
}

// TestTypes_IsACopy keeps a caller from editing the claim.
func TestTypes_IsACopy(t *testing.T) {
	c := qt.New(t)

	first := pgtypeext.Types()
	first["vector"] = "something-else"
	delete(first, "hstore")

	second := pgtypeext.Types()
	c.Assert(second["vector"], qt.Equals, "vector")
	c.Assert(second["hstore"], qt.Equals, "hstore")
}
