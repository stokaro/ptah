// Package tablereference decides which declared table a foreign key's reference
// names. It is the one answer for the table graph of a description
// ([ptah.run/core/schemamodel.TableGraphOf]), which knows no target, and for
// the planners and the renderer, which read the reference as their target does
// ([ptah.run/internal/tablelookup]).
package tablereference

import (
	"slices"

	"ptah.run/internal/tableref"
)

// Rules are how a target reads the table a reference names. The zero value
// reads it with no target: names compare as written, and a name without a
// schema is looked for in the referencing table's own schema first.
type Rules struct {
	// DefaultSchema is the schema a table declared without one is created in,
	// and empty where that is not known.
	DefaultSchema string
	// Path is the schemas a name without a schema is looked for in, in order,
	// whichever schema holds the referencing table. Nil looks in the
	// referencing table's own schema, and then for the only table of the name.
	// An empty schema on the path is one whose name is not known: it holds the
	// tables declared without a schema.
	Path []string
	// BeyondPath looks for a name without a schema that no schema of Path
	// holds as a nil Path does.
	BeyondPath bool
	// Same reports whether two names of schemas are one. Nil compares them as
	// written.
	Same func(a, b string) bool
}

// Resolve returns which table reference names, as its position in schemas, or -1
// where none of them is the one. schemas is the schema of each declared table
// that has the name of reference, in the order they are declared, and current
// the schema of the table that holds the foreign key.
//
// A table declared without a schema is in the default schema, so a reference
// that names that schema finds it, and a table declared in it under that name is
// preferred.
func (r Rules) Resolve(schemas []string, current string, reference tableref.Ref) int {
	if reference.Qualified {
		if r.DefaultSchema == "" || !r.same(reference.Schema, r.DefaultSchema) {
			return -1
		}
		return r.inSchema(schemas, reference.Schema)
	}
	if r.Path != nil {
		for _, schema := range r.Path {
			if found := r.inSchema(schemas, schema); found >= 0 {
				return found
			}
		}
		if !r.BeyondPath {
			return -1
		}
	}
	for i, schema := range schemas {
		if r.own(schema, current) {
			return i
		}
	}
	if len(schemas) == 1 {
		return 0
	}
	return -1
}

// inSchema is the position of the table in schema, or else of the one without a
// schema where schema is the default one, or -1. An empty schema is a default one
// whose name is not known.
func (r Rules) inSchema(schemas []string, schema string) int {
	if schema == "" {
		return slices.Index(schemas, "")
	}
	isDefault := r.DefaultSchema != "" && r.same(schema, r.DefaultSchema)
	unqualified := -1
	for i, declared := range schemas {
		switch {
		case declared == "":
			if isDefault {
				unqualified = i
			}
		case r.same(declared, schema):
			return i
		}
	}
	return unqualified
}

// own reports whether a table of schema is in current, reading an empty schema
// as the default one.
func (r Rules) own(schema, current string) bool {
	if schema == current {
		return true
	}
	return r.DefaultSchema != "" && (schema == "" && current == r.DefaultSchema || current == "" && schema == r.DefaultSchema)
}

func (r Rules) same(a, b string) bool {
	if r.Same == nil {
		return a == b
	}
	return r.Same(a, b)
}
