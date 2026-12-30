// Package objectpairs joins declarations, observations and coverage under
// the identifier rules selected for one comparison.
package objectpairs

import (
	"context"
	"maps"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
)

// Evidence describes both sides of one resolved object. For an operand
// that exists, only a limitation specific to that operand makes it unknown.
type Evidence struct {
	DesiredKnowledge, CurrentKnowledge schemaext.Knowledge
}

// Resolve maps an authored identity to its identity on the target.
type Resolve func(identifier.Semantics, objectidentity.ID) objectidentity.ID

// Match pairs objects after resolving both sides of the comparison. The
// owner's capture function validates refs, operands and duplicate identities.
// Coverage uses exactly the same resolver as pairing, since an unread object
// can have a different spelling from the declaration that names it.
func Match[P any](ctx context.Context, request schemaext.ObjectComparisonRequest, kind schemaext.Kind, resolve Resolve,
	capture func(*P, schemaext.Object, schemaext.Representation) error, evidence func(*P) *Evidence,
) ([]P, error) {
	type entry struct {
		pair             P
		subject          objectidentity.ID
		desired, current schemaext.Knowledge
	}
	pairs := make(map[objectidentity.Key]*entry)
	for _, source := range []struct {
		state     schemaext.ObjectState
		direction schemaext.Representation
	}{{request.Desired, schemaext.Desired}, {request.Current, schemaext.Observed}} {
		objects, err := source.state.Objects.All()
		if err != nil {
			return nil, err
		}
		for _, object := range objects {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			key := resolve(request.Identifiers, object.Ref).Key()
			found := pairs[key]
			if found == nil {
				found = &entry{subject: object.Ref}
				pairs[key] = found
			}
			if err := capture(&found.pair, object, source.direction); err != nil {
				return nil, err
			}
			if source.direction == schemaext.Desired {
				found.desired = schemaext.Knowledge{State: schemaext.Complete}
			} else {
				found.current = schemaext.Knowledge{State: schemaext.Complete}
			}
		}
	}
	desired := subjects(request.Desired.Coverage, kind, request.Identifiers, resolve)
	current := subjects(request.Current.Coverage, kind, request.Identifiers, resolve)
	result := make([]P, 0, len(pairs))
	for _, key := range slices.SortedFunc(maps.Keys(pairs), func(a, b objectidentity.Key) int { return schemaext.CompareRefs(pairs[a].subject, pairs[b].subject) }) {
		found := pairs[key]
		proof := evidence(&found.pair)
		proof.DesiredKnowledge = desired.lookup(key, request.Desired.Coverage, kind, found.subject, found.desired)
		proof.CurrentKnowledge = current.lookup(key, request.Current.Coverage, kind, found.subject, found.current)
		result = append(result, found.pair)
	}
	return result, nil
}

type known map[objectidentity.Key]schemaext.Knowledge

func subjects(c schemaext.Coverage, kind schemaext.Kind, names identifier.Semantics, resolve Resolve) known {
	result := make(known)
	for _, record := range c.SubjectRecords() {
		if record.Kind == kind {
			key := resolve(names, record.Subject).Key()
			if prior, found := result[key]; !found || !Unknown(prior) {
				result[key] = record.Knowledge
			}
		}
	}
	return result
}

func (records known) lookup(key objectidentity.Key, c schemaext.Coverage, kind schemaext.Kind, ref objectidentity.ID, captured schemaext.Knowledge) schemaext.Knowledge {
	if k, found := records[key]; found {
		return k
	}
	if captured.State == schemaext.Complete {
		return captured
	}
	return c.Lookup(kind, ref)
}

// Unknown reports an observation or absence the comparison cannot decide.
func Unknown(k schemaext.Knowledge) bool {
	return k.State == schemaext.Uninspected || k.State == schemaext.Unrepresentable
}

// Adopt keeps the source's claims and records the observations adopted
// into the declaration. Enroll the kind even if other kinds already exist.
func Adopt(source schemaext.Coverage, kind schemaext.Kind, adopted []schemaext.SubjectCoverage, enroll func() (schemaext.Coverage, error)) (schemaext.Coverage, error) {
	kinds := source.KindRecords()
	if !slices.ContainsFunc(kinds, func(record schemaext.KindCoverage) bool { return record.Model.Kind == kind }) {
		enrolled, err := enroll()
		if err != nil {
			return schemaext.Coverage{}, err
		}
		kinds = append(kinds, enrolled.KindRecords()...)
	}
	records := make(map[objectidentity.Key]schemaext.SubjectCoverage)
	for _, record := range source.SubjectRecords() {
		records[record.Subject.Key()] = record
	}
	for _, record := range adopted {
		records[record.Subject.Key()] = record
	}
	return schemaext.NewCoverage(schemaext.Desired, kinds, slices.Collect(maps.Values(records)))
}
