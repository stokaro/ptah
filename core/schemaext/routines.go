package schemaext

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
)

// DefinedRoutine is a routine a feature object defines, as a host that orders
// routines and views by the names they call reads it.
type DefinedRoutine struct {
	// ID is the routine's identity under [objectidentity.KindFunction], with
	// its argument types, in the spelling the declaration or the catalog gave
	// it.
	ID objectidentity.ID
	// Label names the routine for a reader, such as "aggregate sumsq(double
	// precision)".
	Label string
	// Calls are the routines the definition names, each spelled as the
	// definition writes it. A host creates a routine after the ones it calls
	// and keeps those as long as it keeps the routine.
	Calls []string
	// Types are the types the definition names, its argument types among them,
	// each spelled as the definition writes it. The row type of a table holds
	// that table, as it does for a function.
	Types []string
	// Recreated says that a change drops the routine and creates it again,
	// which takes the privileges granted on it along, so a host grants them
	// again. [DefinedRoutines] never sets it.
	Recreated bool
}

// RoutineDefiner is a feature value whose object defines a routine a query may
// call by its name, such as a PostgreSQL aggregate. A host reads the routine
// through it without importing the owner: to create a function or a view that
// calls the routine after it, and to keep a function the routine calls.
//
// DefinedRoutine is given the object's identity, which holds the routine's
// schema and name, and returns the routine the object defines.
type RoutineDefiner interface {
	DefinedRoutine(ref objectidentity.ID) DefinedRoutine
}

// RoutineCreator is a change value whose plan creates a routine, or drops one
// and creates it again, as [RoutineDefiner] describes the routine.
//
// CreatedRoutine is given the change's subject. It reports false for a change
// that creates none, such as a drop or a change in place.
type RoutineCreator interface {
	CreatedRoutine(subject objectidentity.ID) (DefinedRoutine, bool)
}

// RoutineRemover is a change value whose plan drops a routine and does not
// create it again, as [RoutineDefiner] describes the routine. A host drops it
// after the functions and views that call it and before the routines it calls.
//
// RemovedRoutine is given the change's subject. It reports false for a change
// that keeps the routine.
type RoutineRemover interface {
	RemovedRoutine(subject objectidentity.ID) (DefinedRoutine, bool)
}

// DefinedRoutines returns the routines the objects define, in identity order.
// An object whose value is not a [RoutineDefiner] defines none.
func DefinedRoutines(objects Objects) []DefinedRoutine {
	var result []DefinedRoutine
	for _, object := range objects.orderedWhere(implements[RoutineDefiner]) {
		result = append(result, object.Value.(RoutineDefiner).DefinedRoutine(object.Ref).Clone())
	}
	return result
}

// CreatedRoutines returns the routines the changes create or create again, in
// change order. A change whose value is not a [RoutineCreator], or that reports
// no routine, creates none. An answer that is no function, or that has no name,
// is refused with [ErrInvalidValue]: a host that cannot see a routine orders as
// if it did not exist.
func CreatedRoutines(changes []ChangeRecord) ([]DefinedRoutine, error) {
	return changedRoutines(changes, func(change ChangeRecord) (DefinedRoutine, bool) {
		creator, ok := change.Value.(RoutineCreator)
		if !ok {
			return DefinedRoutine{}, false
		}
		return creator.CreatedRoutine(change.Subject)
	})
}

// RemovedRoutines returns the routines the changes drop for good, in change
// order, as [CreatedRoutines] returns the created ones and with its refusals.
func RemovedRoutines(changes []ChangeRecord) ([]DefinedRoutine, error) {
	return changedRoutines(changes, func(change ChangeRecord) (DefinedRoutine, bool) {
		remover, ok := change.Value.(RoutineRemover)
		if !ok {
			return DefinedRoutine{}, false
		}
		return remover.RemovedRoutine(change.Subject)
	})
}

func changedRoutines(changes []ChangeRecord, of func(ChangeRecord) (DefinedRoutine, bool)) ([]DefinedRoutine, error) {
	var result []DefinedRoutine
	for _, change := range changes {
		routine, found := of(change)
		if !found {
			continue
		}
		if err := routine.Validate(); err != nil {
			return nil, fmt.Errorf("change of %s: %w", change.Subject, err)
		}
		result = append(result, routine.Clone())
	}
	return result, nil
}

// Arguments are the argument types of the routine's identity, joined by a comma
// and a space, as a GRANT names them. It is empty for a routine over none.
func (d DefinedRoutine) Arguments() string {
	parts := d.ID.Signature.Values()
	types := make([]string, len(parts))
	for i, part := range parts {
		types[i] = part.Source
	}
	return strings.Join(types, ", ")
}

// Validate requires the identity of a function with a name. It returns
// [ErrInvalidValue] for any other, the zero value included, and reads none of
// Label, Calls and Types.
func (d DefinedRoutine) Validate() error {
	if d.ID.Kind != objectidentity.KindFunction {
		return fmt.Errorf("%w: a defined routine is a function, not %q", ErrInvalidValue, d.ID.Kind)
	}
	if d.ID.Name.Source == "" || d.ID.Name.Normalized == "" {
		return fmt.Errorf("%w: a defined routine has a name", ErrInvalidValue)
	}
	return nil
}

// Clone returns an independent copy of the calls and the types and preserves
// the identity, the order of both and a nil Calls or Types.
func (d DefinedRoutine) Clone() DefinedRoutine {
	d.Calls, d.Types = slices.Clone(d.Calls), slices.Clone(d.Types)
	return d
}
