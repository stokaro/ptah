// Package namedobject implements the stages of an owner whose object has a name
// and one value, such as a synonym with its target and a SQL Server extended
// property with its text. The owner supplies what differs by nature: the
// identity, what counts as the same value, and the words of a refusal. It
// keeps its models, its plan steps and its statements.
package namedobject

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/ownerservice"
)

// Value is one of the two models of an object.
type Value interface {
	schemaext.Value
	comparable
}

// Model is how an owner describes its object to the shared stages. D is the
// declared model, O the observed one, and C the change of one object, which has
// to say whether it removes state: an additive apply leaves out a change that
// does.
type Model[D, O Value, C schemaext.StateRemoval] struct {
	ownerservice.Owner
	ownerservice.Models[D, O]

	Kind       schemaext.Kind
	ChangeKind schemaext.Kind
	// Metric counts the objects in a report.
	Metric string

	// ValidateRef refuses an identity that is not the object's.
	ValidateRef func(objectidentity.ID) error
	// Key is the identity of an object under a target's identifier rules, and
	// false for an identity the owner did not make.
	Key func(semantics identifier.Semantics, ref objectidentity.ID) (objectidentity.Key, bool)
	// DesiredLabel and ObservedLabel name an object, for the order of a
	// comparison.
	DesiredLabel  func(D) string
	ObservedLabel func(O) string
	// Accept refuses a declaration the target cannot hold. Nil accepts each.
	Accept func(target string, declared D) error
	// SameValue reports whether the two sides hold one value under a target's
	// identifier rules.
	SameValue func(semantics identifier.Semantics, declared D, observed O) bool
	// Duplicate refuses two objects of one side that are one on the target.
	Duplicate func(first, second schemaext.Object) error

	// Change is the change from observed to declared, either of which can be
	// nil, and Operands returns the two of a valid change.
	Change   func(observed O, declared D) C
	Operands func(change C) (observed O, declared D, err error)
}

// article is the indefinite article in front of noun.
func article(noun string) string {
	if strings.ContainsAny(noun[:1], "aeiou") {
		return "an"
	}
	return "a"
}

// entry is one object of a side: its identity and its value.
type entry[V any] struct {
	ref   objectidentity.ID
	value V
}

// Compare returns a complete comparison of a request, and counts the objects it
// compares: the ones both sides hold, the additions and the drops. An object the
// read found and could not describe is undecided, since an addition would fail
// on the one the database holds. One the database holds and a source that
// cannot declare the kind leaves out is adopted into the declaration rather
// than dropped. Neither is counted.
func (m Model[D, O, C]) Compare(ctx context.Context, request schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
	if err := m.Check(ctx, request.Target, "comparison"); err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{m.Kind}) || len(request.Requests) != 0 {
		return schemaext.ObjectComparisonResult{}, fmt.Errorf("%w: %s comparison takes only its own kind and no change request",
			schemaext.ErrInvalidValue, m.Noun)
	}
	desired, err := collect(m, request.Identifiers, request.Desired.Objects, func(declared D) error {
		if m.Accept == nil {
			return nil
		}
		return m.Accept(request.Target, declared)
	})
	if err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	current, err := collect(m, request.Identifiers, request.Current.Objects, func(O) error { return nil })
	if err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	undescribed := m.undescribed(request.Identifiers, request.Current.Coverage)
	result := schemaext.ObjectComparisonResult{Complete: true, Desired: request.Desired, Counts: []schemaext.ObjectCount{{Kind: m.ChangeKind}}}
	var noDesired D
	var noObserved O
	for _, key := range m.keys(desired, current) {
		if err := ctx.Err(); err != nil {
			return schemaext.ObjectComparisonResult{}, err
		}
		wanted, held := desired[key], current[key]
		switch {
		case held.value == noObserved && undescribed[key].State == schemaext.Unrepresentable:
			result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: m.Kind, Subject: wanted.ref, Reason: undescribed[key].Reason})
		case held.value == noObserved:
			result.Changes = append(result.Changes, m.record(wanted.ref, noObserved, wanted.value))
			result.Counts[0].Added++
		case wanted.value == noDesired && !knowsAbsence(request.Desired.Coverage, m.Kind, held.ref):
			adopted := schemaext.Object{Ref: held.ref, Value: m.Desired(held.value)}
			if result.Desired.Objects, err = result.Desired.Objects.With(adopted); err != nil {
				return schemaext.ObjectComparisonResult{}, err
			}
		case wanted.value == noDesired:
			result.Changes = append(result.Changes, m.record(held.ref, held.value, noDesired))
			result.Counts[0].Removed++
		default:
			result.Counts[0].Matched++
			if !m.SameValue(request.Identifiers, wanted.value, held.value) {
				result.Changes = append(result.Changes, m.record(wanted.ref, held.value, wanted.value))
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	return result, nil
}

func (m Model[D, O, C]) record(subject objectidentity.ID, observed O, declared D) schemaext.ChangeRecord {
	return schemaext.ChangeRecord{Subject: subject, Value: m.Change(observed, declared)}
}

// keys are the objects of both sides in the order of their labels: without
// case, then as written, so two names a case-sensitive target keeps apart still
// take one order.
func (m Model[D, O, C]) keys(desired map[objectidentity.Key]entry[D], current map[objectidentity.Key]entry[O]) []objectidentity.Key {
	labels := make(map[objectidentity.Key]string, len(desired)+len(current))
	for key, held := range current {
		labels[key] = m.ObservedLabel(held.value)
	}
	for key, wanted := range desired {
		labels[key] = m.DesiredLabel(wanted.value)
	}
	keys := make([]objectidentity.Key, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b objectidentity.Key) int {
		x, y := labels[a], labels[b]
		return cmp.Or(cmp.Compare(loose(x), loose(y)), cmp.Compare(x, y))
	})
	return keys
}

// loose is a name without its case and its trailing spaces.
func loose(name string) string { return strings.ToLower(strings.TrimRight(name, " ")) }

// undescribed is the knowledge of every object a read found and could not
// describe, keyed as [collect] keys an object, so a declaration that spells the
// name another way finds the one the read recorded.
func (m Model[D, O, C]) undescribed(semantics identifier.Semantics, coverage schemaext.Coverage) map[objectidentity.Key]schemaext.Knowledge {
	known := make(map[objectidentity.Key]schemaext.Knowledge)
	for _, record := range coverage.SubjectRecords() {
		if record.Kind != m.Kind || record.Knowledge.State != schemaext.Unrepresentable {
			continue
		}
		if key, ok := m.Key(semantics, record.Subject); ok {
			known[key] = record.Knowledge
		}
	}
	return known
}

// knowsAbsence reports whether a source that leaves an object out says by that
// that it is absent: it can declare the kind, so leaving one out asks for its
// drop.
func knowsAbsence(coverage schemaext.Coverage, kind schemaext.Kind, ref objectidentity.ID) bool {
	state := coverage.Lookup(kind, ref).State
	return state == schemaext.Complete || state == schemaext.Absent
}

// collect keys each object of a side by its identity under the target's
// identifier rules, and keeps the identity it was given, which a change names.
// Two objects the rules make one are refused: a source may declare Syn and syn,
// which a case-insensitive database holds as one.
func collect[D, O Value, C schemaext.StateRemoval, V Value](
	m Model[D, O, C], semantics identifier.Semantics, objects schemaext.Objects, accept func(V) error,
) (map[objectidentity.Key]entry[V], error) {
	all, err := objects.All()
	if err != nil {
		return nil, err
	}
	values := make(map[objectidentity.Key]entry[V], len(all))
	for _, object := range all {
		if err := m.ValidateRef(object.Ref); err != nil {
			return nil, err
		}
		value, ok := object.Value.(V)
		var none V
		if !ok || value == none {
			return nil, fmt.Errorf("%w: unexpected %s value %T", schemaext.ErrInvalidValue, m.Noun, object.Value)
		}
		if err := accept(value); err != nil {
			return nil, err
		}
		key, ok := m.Key(semantics, object.Ref)
		if !ok {
			return nil, fmt.Errorf("%w: invalid %s identity %v", schemaext.ErrInvalidValue, m.Noun, object.Ref)
		}
		if previous, seen := values[key]; seen {
			return nil, m.Duplicate(schemaext.Object{Ref: previous.ref, Value: previous.value}, object)
		}
		values[key] = entry[V]{ref: object.Ref, value: value}
	}
	return values, nil
}

// Reverse preserves input order. An added object is dropped, a dropped one
// created again with the value it had, and a changed one set back to that
// value. The forward state of each change is complete: the object as the
// declaration leaves it, or its absence after a drop.
func (m Model[D, O, C]) Reverse(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return m.Owner.Reverse(ctx, request, func(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
		change, ok := record.Value.(C)
		if !ok {
			return schemaext.Reversal{}, fmt.Errorf("%w: reversal requires %s %s change", schemaext.ErrInvalidValue, article(m.Noun), m.Noun)
		}
		before, after, err := m.Operands(change)
		if err != nil {
			return schemaext.Reversal{}, err
		}
		var left O
		var restored D
		forward := schemaext.ProjectedValue{Placement: schemaext.ObjectPlacement, Kind: m.Kind}
		if after != *new(D) {
			if left, err = m.Observed(after); err != nil {
				return schemaext.Reversal{}, err
			}
			forward.Value = left.Clone()
		}
		if before != *new(O) {
			restored = m.Desired(before)
		}
		return schemaext.Reversal{
			Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: m.Change(left, restored)},
			ForwardState: []schemaext.ProjectedValue{forward},
			Strategy:     fmt.Sprintf("restore the %s as the read found it", m.Noun),
		}, nil
	})
}

// Convert converts an ordered batch without mutating inputs.
func (m Model[D, O, C]) Convert(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return m.Owner.Convert(ctx, request, m.Models.Convert)
}

// Report counts each value of the requested representation once.
func (m Model[D, O, C]) Report(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return m.Owner.Report(ctx, request, func(as schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
		if err := m.Validate(as, value); err != nil {
			return schemaext.ValueReport{}, err
		}
		return ownerservice.Count(m.Kind, m.Metric), nil
	})
}
