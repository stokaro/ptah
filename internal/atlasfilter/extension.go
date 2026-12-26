package atlasfilter

import (
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgextension"
)

// ownedExtension is one of the extension owner's objects as the filters read
// it: its name and the schema it is installed into, declared or observed.
type ownedExtension struct {
	object schemaext.Object
	name   string
	schema string
}

// ownedExtensions lists the extension owner's objects in identity order.
func ownedExtensions(objects schemaext.Objects) ([]ownedExtension, error) {
	all, err := objects.All()
	if err != nil {
		return nil, err
	}
	var owned []ownedExtension
	for _, object := range all {
		extension := ownedExtension{object: object, name: pgextension.Name(object.Ref)}
		switch value := object.Value.(type) {
		case *pgextension.DesiredExtension:
			extension.schema = value.Schema
		case *pgextension.ObservedExtension:
			extension.schema = value.Schema
		default:
			continue
		}
		owned = append(owned, extension)
	}
	return owned, nil
}

// filterExtensionFeatures subtracts the extension owner's objects, on either
// side of a comparison: an extension an exclusion names, or whose installation
// schema is excluded, leaves with its coverage, and a version an exclusion names
// is left to the server.
//
// A database holds one extension of a name, whatever schema it is in. So a
// declared one is judged with the one the database holds: where a selector takes
// the installed extension out, the declared one leaves too, and where it takes
// out only the schema the declaration means, the extension stays where it is.
// Judged by the declaration alone, `--exclude public` would drop the pg_trgm that
// is installed in extensions and declared without a schema.
func (s *exclusionState) filterExtensionFeatures(objects schemaext.Objects, coverage schemaext.Coverage) (schemaext.Objects, schemaext.Coverage, error) {
	owned, err := ownedExtensions(objects)
	if err != nil {
		return schemaext.Objects{}, schemaext.Coverage{}, err
	}
	excluded := make(map[objectidentity.Key]bool)
	for _, extension := range owned {
		installed, held := s.liveKeys.extensionSchema(extension.name)
		left := s.extensionExcluded(extension.schema, extension.name)
		if held && s.extensionExcluded(installed, extension.name) || !held && left {
			excluded[extension.object.Ref.Key()] = true
			continue
		}
		if left {
			extension.schema, extension.object = installed, inSchema(extension.object, installed)
			if objects, err = objects.Replace(extension.object); err != nil {
				return schemaext.Objects{}, schemaext.Coverage{}, err
			}
		}
		names := extensionNameCandidates(s.effectiveSchema(extension.schema), extension.name)
		if !s.matchesField("extension", "version", names...) {
			continue
		}
		if objects, err = objects.Replace(withoutVersion(extension.object)); err != nil {
			return schemaext.Objects{}, schemaext.Coverage{}, err
		}
	}
	keep := func(ref objectidentity.ID) bool { return !excluded[ref.Key()] }
	return objects.Select(keep), coverage.SelectSubjects(keep), nil
}

// extensionExcluded reports whether a selector takes out the extension name
// that is installed in schema.
func (s *exclusionState) extensionExcluded(schema, name string) bool {
	named := s.matches("extension", extensionNameCandidates(s.effectiveSchema(schema), name)...)
	return s.schemaExcluded(schema) || named
}

// inSchema returns the declared object installed into schema.
func inSchema(object schemaext.Object, schema string) schemaext.Object {
	if value, ok := object.Value.(*pgextension.DesiredExtension); ok {
		value.Schema = schema
	}
	return object
}

// withoutVersion returns object with its version left to the server.
func withoutVersion(object schemaext.Object) schemaext.Object {
	switch value := object.Value.(type) {
	case *pgextension.DesiredExtension:
		value.Version = ""
	case *pgextension.ObservedExtension:
		value.Version = ""
	}
	return object
}

// projectExtensions projects the extension owner's objects and their
// coverage in place, and returns the installation schemas of the extensions
// it kept.
func (s *scopeSelection) projectExtensions(objects *schemaext.Objects, coverage *schemaext.Coverage) ([]string, error) {
	var err error
	if *objects, *coverage, err = s.selectExtensionFeatures(*objects, *coverage); err != nil {
		return nil, err
	}
	return s.ownedExtensionSchemas(*objects)
}

// selectExtensionFeatures is the scope's projection of the extension owner's
// objects: every extension rides along when the scope keeps extensions as
// support or a non-extension resource matched, and otherwise only the
// extensions the selectors name stay.
func (s *scopeSelection) selectExtensionFeatures(objects schemaext.Objects, coverage schemaext.Coverage) (schemaext.Objects, schemaext.Coverage, error) {
	owned, err := ownedExtensions(objects)
	if err != nil {
		return schemaext.Objects{}, schemaext.Coverage{}, err
	}
	support := s.extensionSupport || s.nonExtensionMatched
	dropped := make(map[objectidentity.Key]bool)
	for _, extension := range owned {
		if !s.selectedExtension(extension.schema, extension.name) && !support {
			dropped[extension.object.Ref.Key()] = true
		}
	}
	keep := func(ref objectidentity.ID) bool { return !dropped[ref.Key()] }
	return objects.Select(keep), coverage.SelectSubjects(keep), nil
}

// ownedExtensionSchemas lists the installation schema of each of the
// extension owner's objects, as the scope keeps a schema an extension is in.
func (s *scopeSelection) ownedExtensionSchemas(objects schemaext.Objects) ([]string, error) {
	owned, err := ownedExtensions(objects)
	if err != nil {
		return nil, err
	}
	schemas := make([]string, 0, len(owned))
	for _, extension := range owned {
		schemas = append(schemas, s.effectiveExtensionSchema(extension.schema))
	}
	return schemas, nil
}
