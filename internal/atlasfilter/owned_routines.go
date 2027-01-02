package atlasfilter

import (
	"cmp"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/routineargs"
)

// ownedRoutine identifies a routine an owner defines, such as a PostgreSQL
// aggregate, as a grant names it: by schema, name and input argument types.
type ownedRoutine struct{ schema, name, arguments string }

func newOwnedRoutine(schema, name, arguments, defaultSchema string) ownedRoutine {
	return ownedRoutine{schema: cmp.Or(schema, defaultSchema), name: name, arguments: routineargs.InputTypes(arguments)}
}

// declaredOwnedRoutine is the routine a declared grant names.
func declaredOwnedRoutine(grant schemamodel.Grant, defaultSchema string) ownedRoutine {
	schema, name := splitQualified(grant.OnRoutine)
	return newOwnedRoutine(schema, name, grant.RoutineArguments, defaultSchema)
}

// ownedRoutines are the routines the objects define. A grant on one rides the
// object, as a grant on a function rides the function.
func ownedRoutines(objects schemaext.Objects, defaultSchema string) map[ownedRoutine]bool {
	routines := make(map[ownedRoutine]bool)
	for _, defined := range schemaext.DefinedRoutines(objects) {
		routines[newOwnedRoutine(defined.ID.Schema.Authored(), defined.ID.Name.Source, defined.Arguments(), defaultSchema)] = true
	}
	return routines
}

// excludedRoutines are the routines the objects before define and the objects
// after do not.
func excludedRoutines(before, after schemaext.Objects, defaultSchema string) map[ownedRoutine]bool {
	routines := ownedRoutines(before, defaultSchema)
	for kept := range ownedRoutines(after, defaultSchema) {
		delete(routines, kept)
	}
	return routines
}
