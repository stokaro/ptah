package schemadiff

import (
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
)

// refuseUnmodeledObjects keeps a declaration from being treated as an
// addition at a name the server already holds in a form we cannot describe.
func refuseUnmodeledObjects(desired *schemamodel.Database, current *catalog.Database, dialect string, semantics identifier.Semantics) error {
	if len(current.UnmodeledObjects) == 0 {
		return nil
	}
	ids := objectidentity.NewBuilder(semantics)
	declared := make(map[objectidentity.Key]bool)
	record := func(kind objectidentity.Kind, name string) {
		declared[ids.SchemaScoped(kind, name).Key()] = true
	}
	for _, sequence := range desired.Sequences {
		record(objectidentity.KindSequence, sequence.QualifiedName())
	}
	for _, view := range desired.MaterializedViews {
		record(objectidentity.KindMatView, view.Name)
	}
	for _, function := range desired.Functions {
		kind := objectidentity.KindFunction
		if strings.EqualFold(function.Kind, "procedure") {
			kind = objectidentity.KindProcedure
		}
		record(kind, function.Name)
	}
	for _, object := range current.UnmodeledObjects {
		if object.DefinitionIncomplete || object.Table != "" || object.Name == "" {
			continue
		}
		ref := ids.SchemaScopedParts(objectidentity.Kind(object.Kind), object.Schema, object.Name)
		if declared[ref.Key()] {
			return &ptaherr.CapabilityError{Dialect: dialect, Feature: ref.String(), Err: ptaherr.ErrUnsupportedFeature,
				Message: fmt.Sprintf("%s: %s", ref, object.Reason)}
		}
	}
	return nil
}
