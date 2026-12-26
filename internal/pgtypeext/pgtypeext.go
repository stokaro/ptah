// Package pgtypeext answers which PostgreSQL extension provides a type.
//
// A column declared `vector(384)` is a declaration that pgvector is needed, the
// same way a foreign key is a declaration that another table is. Something has
// to know that, and the place that needs it most -- schema comparison -- runs
// against a description that may have come from a file, with no catalog to ask.
//
// So the answer is written down here, and a live test asks a real server the
// same question and fails when the two disagree. The package exists rather than
// a map inside the comparator because the test that can measure it lives in the
// integration tree, which cannot import a package under
// migration/schemadiff/internal.
package pgtypeext

import (
	"maps"

	"ptah.run/internal/pgtypename"
)

// byType names the extension that provides a type.
//
// Deliberately short. Every entry has to be installable where the control runs,
// because an entry nothing verifies is worse than an absent one: it reads as
// handled. Adding one means adding it to the control's fixture too.
var byType = map[string]string{
	"vector":    "vector",
	"halfvec":   "vector",
	"sparsevec": "vector",
	"hstore":    "hstore",
	"citext":    "citext",
	"ltree":     "ltree",
}

// ExtensionFor reports which extension provides a declared column type, and
// the schema the declaration finds the type in, empty where it names none. The
// extension is the one installed in that schema: app.citext, where citext is
// installed in public, is a type of the author's own.
//
// The declaration is read as the server reads it, so a schema, quotes, a
// modifier or an array marker does not hide the answer: citext,
// extensions.citext, "citext" and citext[3] all need citext.
func ExtensionFor(declared string) (extension, schema string, found bool) {
	ref, ok := pgtypename.Parse(declared)
	if !ok {
		return "", "", false
	}
	extension, found = byType[ref.Name]
	if !found {
		return "", "", false
	}
	return extension, ref.Schema, true
}

// Types returns what this package claims, for the control that measures it.
func Types() map[string]string {
	return maps.Clone(byType)
}
