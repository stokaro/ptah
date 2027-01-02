package compare

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/tableref"
)

// RoutinesInUse takes out of the functions diff drops each one that a routine
// an owner defines calls and the plan keeps, such as a PostgreSQL aggregate's
// state function, and reports it as unmanaged. The server refuses such a drop,
// and with CASCADE the drop takes the caller along.
//
// changes are the changes of the owners' objects. A caller the plan drops holds
// nothing back, since an owner drops its routine before the functions. One the
// desired state holds calls the functions its declaration names, so a function
// it stops calling is dropped. Any other caller, outside the schemas of the
// read or left out by the selection, keeps every function it calls.
//
// A declaration names a function without its argument types, so a function of
// that name stays only where the desired state declares none of the name: with
// one declared, the overload the database holds beside it is free to go.
//
// A changed function that such a routine calls records its caller, for the
// planner to refuse a replacement the server would.
func RoutinesInUse(
	diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, changes []schemaext.ChangeRecord, semantics identifier.Semantics,
) {
	builder := objectidentity.NewBuilder(semantics)
	replaceOverloadsInUse(diff, current, builder)
	for i, change := range diff.FunctionsModified {
		if change.CurrentSignature == nil || change.Desired.IsProcedure() {
			continue
		}
		held := difftypes.RoutineChange{Function: schemamodel.Function{Name: cmp.Or(change.CurrentName, change.FunctionName)}, Signature: change.CurrentSignature}
		if use := slices.IndexFunc(current.RoutineUses, func(use catalog.RoutineUse) bool { return usesRoutine(builder, use, held) }); use >= 0 {
			diff.FunctionsModified[i].CalledBy = current.RoutineUses[use].Label
		}
	}
	if len(diff.FunctionsRemoved) == 0 {
		return
	}
	declared := schemaext.DefinedRoutines(desired.FeatureObjects)
	callers := make(map[objectidentity.Key]bool, len(declared))
	for _, routine := range declared {
		callers[routineKey(builder, routine.ID)] = true
	}
	dropped := make(map[objectidentity.Key]bool)
	for _, change := range changes {
		if schemaext.RemovesState(change.Value) {
			dropped[routineKey(builder, change.Subject)] = true
		}
	}
	named := make(map[objectidentity.Key]bool, len(desired.Functions))
	for _, function := range desired.Functions {
		named[builder.Table(function.Name).Key()] = true
	}
	diff.FunctionsRemoved = slices.DeleteFunc(diff.FunctionsRemoved, func(removal difftypes.RoutineChange) bool {
		caller := ""
		for _, routine := range declared {
			if caller == "" && !named[builder.Table(removal.Name).Key()] && callsByName(builder, routine, removal.Name) {
				caller = routine.Label
			}
		}
		for _, use := range current.RoutineUses {
			key := routineKey(builder, use.By)
			if caller == "" && !dropped[key] && !callers[key] && usesRoutine(builder, use, removal) {
				caller = use.Label
			}
		}
		if caller == "" {
			return false
		}
		diff.UnmanagedFeatures = append(diff.UnmanagedFeatures, schemaext.UnmanagedObject{
			Subject: builder.Function(removal.Name, routineSignature(removal)), Label: "function",
			Reason: "the schema does not declare it, and it is kept because " + caller + " calls it",
		})
		return true
	})
	slices.SortStableFunc(diff.UnmanagedFeatures, func(a, b schemaext.UnmanagedObject) int { return strings.Compare(a.Note(), b.Note()) })
}

// replaceOverloadsInUse plans a function whose argument types change, and that a
// routine an owner defines calls, as a new function and the removal of the held
// one. The two are overloads of one name, so the new one is created ahead of
// the change that makes its caller use it, such as another state type of an
// aggregate, and the held one leaves once nothing calls it. Planned as one
// change, the function is dropped first, which the server refuses.
func replaceOverloadsInUse(diff *difftypes.SchemaDiff, current *catalog.Database, builder objectidentity.Builder) {
	diff.FunctionsModified = slices.DeleteFunc(diff.FunctionsModified, func(change difftypes.FunctionDiff) bool {
		if change.CurrentSignature == nil || change.Desired.IsProcedure() ||
			routineargs.InputTypes(*change.CurrentSignature) == routineargs.InputTypes(change.Desired.Parameters) {
			return false
		}
		held := slices.IndexFunc(current.Functions, func(function catalog.Function) bool {
			signature := function.DropIdentity()
			return !strings.EqualFold(function.Kind, "procedure") && signature != nil && *signature == *change.CurrentSignature &&
				builder.Table(function.QualifiedName()).Key() == builder.Table(cmp.Or(change.CurrentName, change.FunctionName)).Key()
		})
		if held < 0 {
			return false
		}
		removal := reportedRoutine(current.Functions[held])
		if !slices.ContainsFunc(current.RoutineUses, func(use catalog.RoutineUse) bool { return usesRoutine(builder, use, removal) }) {
			return false
		}
		diff.FunctionsAdded = append(diff.FunctionsAdded, declaredRoutineNamed(change.Desired, change.FunctionName))
		diff.FunctionsRemoved = append(diff.FunctionsRemoved, removal)
		return true
	})
	sortRoutines(diff.FunctionsAdded)
	sortRoutines(diff.FunctionsRemoved)
}

// routineKey identifies a routine under the connection's identifier rules,
// whatever kind the object that defines it has.
func routineKey(builder objectidentity.Builder, ref objectidentity.ID) objectidentity.Key {
	key := builder.TablePartsVerbatim(ref.Schema.Authored(), ref.Name.Source)
	key.Kind, key.Signature = objectidentity.KindFunction, builder.Function("f", routineargs.InputTypes(schemaext.DefinedRoutine{ID: ref}.Arguments())).Signature
	return key.Key()
}

func routineSignature(removal difftypes.RoutineChange) string {
	arguments := removal.Parameters
	if removal.Signature != nil {
		arguments = *removal.Signature
	}
	return routineargs.InputTypes(arguments)
}

// callsByName reports whether a routine's definition names the function called
// name.
func callsByName(builder objectidentity.Builder, routine schemaext.DefinedRoutine, name string) bool {
	return slices.ContainsFunc(routine.Calls, func(call string) bool { return builder.Table(call).Key() == builder.Table(name).Key() })
}

// usesRoutine reports whether use is of the function a removal drops.
func usesRoutine(builder objectidentity.Builder, use catalog.RoutineUse, removal difftypes.RoutineChange) bool {
	return builder.Table(tableref.CanonicalExact(use.Schema, use.Name)).Key() == builder.Table(removal.Name).Key() &&
		routineargs.InputTypes(use.Arguments) == routineSignature(removal)
}
