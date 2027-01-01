package schemaext

import "ptah.run/core/objectidentity"

// SchemaNameHolder is implemented by the value of a feature object that holds
// its name in the object namespace of its schema: the namespace in which an
// engine keeps the tables, views and other named objects of a schema, and
// refuses a second object of a name. On SQL Server that namespace holds the
// constraints of the schema's tables too, so a constraint name Ptah derives
// passes over the names of the objects the plan keeps; an object the plan
// drops is dropped ahead of the constraint and does not count. A synonym and
// a SQL Server security policy are such objects.
//
// The method answers for the object as it is and performs no I/O. A value
// that does not implement the interface holds no name there. The answer is a
// bool rather than the presence of the method so that one value type can
// serve objects of which only some hold a name, such as a type whose
// variants live in different namespaces.
type SchemaNameHolder interface {
	// HoldsSchemaName reports whether the object holds its name, its
	// identity's Name in its identity's Schema, in that namespace.
	HoldsSchemaName() bool
}

// SchemaNames returns the identities of the objects whose value holds its
// name in the object namespace of its schema ([SchemaNameHolder]), each once,
// in object identity order ([CompareRefs]). The zero collection returns nil,
// and so does a collection with no such object.
//
// Each identity is a value independent of the collection: its parts are
// strings and immutable interned tuples, so a caller can keep or change one
// without affecting the collection or another result.
//
// The caller filters by schema: the identity's Schema says where the name is
// held, and Schema.Defaulted reports that the declaration left it to the
// target's default schema. A caller deriving a name compares Name.Source,
// the spelling the engine holds, under the target's rules for names in that
// namespace; SQL Server compares them without regard to case under its
// default collation, and Ptah's constraint naming does the same.
func SchemaNames(objects Objects) []objectidentity.ID {
	var result []objectidentity.ID
	holds := func(value Value) bool {
		holder, ok := value.(SchemaNameHolder)
		return ok && holder.HoldsSchemaName()
	}
	for _, object := range objects.orderedWhere(holds) {
		result = append(result, object.Ref)
	}
	return result
}
