package goschematodb

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
)

// definedFunctions are the routines owners define as GRANT names them: a
// function with a name and argument types.
func definedFunctions(objects schemaext.Objects) []schemamodel.Function {
	var functions []schemamodel.Function
	for _, defined := range schemaext.DefinedRoutines(objects) {
		functions = append(functions, schemamodel.Function{
			Name: schemamodel.QualifyTableName(defined.ID.Schema.Authored(), defined.ID.Name.Source), Parameters: defined.Arguments()})
	}
	return functions
}

// routineUses are the calls of the routines owners define, such as a PostgreSQL
// aggregate, that the database the document stands for would report. A document
// names a called function without its argument types, so each function of the
// name is one.
func routineUses(out *catalog.Database, semantics identifier.Semantics) []catalog.RoutineUse {
	builder := objectidentity.NewBuilder(semantics)
	var uses []catalog.RoutineUse
	for _, defined := range schemaext.DefinedRoutines(out.FeatureObjects) {
		called := make(map[objectidentity.Key]bool)
		for _, name := range defined.Calls {
			called[builder.Table(name).Key()] = true
		}
		for _, function := range out.Functions {
			if strings.EqualFold(function.Kind, "procedure") || !called[builder.Table(function.QualifiedName()).Key()] {
				continue
			}
			use := catalog.RoutineUse{Schema: function.Schema, Name: function.Name, By: defined.ID, Label: defined.Label}
			if arguments := function.DropIdentity(); arguments != nil {
				use.Arguments = *arguments
			}
			uses = append(uses, use)
		}
	}
	return uses
}
