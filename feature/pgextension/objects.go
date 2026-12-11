package pgextension

import (
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// Names returns the names of the extensions objects holds, declared or
// observed, in identity order. Every other object is passed over.
func Names(objects schemaext.Objects) []string {
	var names []string
	for _, ref := range objects.Refs() {
		if ref.Kind == objectidentity.Kind(ExtensionKind) {
			names = append(names, Name(ref))
		}
	}
	return names
}

// Select returns objects without the extensions keep refuses, by name. Every
// other object stays, and objects is not changed.
func Select(objects schemaext.Objects, keep func(name string) bool) schemaext.Objects {
	return objects.Select(func(ref objectidentity.ID) bool {
		return ref.Kind != objectidentity.Kind(ExtensionKind) || keep(Name(ref))
	})
}

// serverSchema is the schema a server installs the extensions it creates in
// every database into.
const serverSchema = "pg_catalog"

// WithServerInstalled returns objects with an observation of each extension
// names lists that objects does not hold, as a server creates it in every
// database: installed into pg_catalog. Its version and comment are those its
// control file gives, which only a read can say, so both are left empty, as
// a document leaves them when it names none. objects is not changed, and an
// extension objects already holds keeps what objects says of it.
//
// A comparison whose current side is a document reads it as the database a
// server builds from it, and that database holds the extensions the server
// installs. Left out, a diff from such a document to a database plans
// CREATE EXTENSION for each.
func WithServerInstalled(objects schemaext.Objects, names []string) (schemaext.Objects, error) {
	out := objects
	for _, name := range names {
		ref := Ref(name)
		if _, held, err := out.Get(ref); err != nil || held {
			if err != nil {
				return schemaext.Objects{}, err
			}
			continue
		}
		object, err := ObservedObject(ref, ObservedExtension{Schema: serverSchema})
		if err != nil {
			return schemaext.Objects{}, err
		}
		if out, err = out.With(object); err != nil {
			return schemaext.Objects{}, err
		}
	}
	return out, nil
}
