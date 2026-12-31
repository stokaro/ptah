package schemaext

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Merge combines source knowledge conservatively. Missing knowledge in either
// source remains uninspected. A scalar subject claim must hold across every
// retained target name; partial target authority stays unknown. Conflicting
// explicit claims or model definitions
// are errors. An accumulator must start with its first source's coverage; the
// zero value describes an unknown source, not an identity for this operation.
func (c Coverage) Merge(other Coverage) (Coverage, error) {
	direction := c.representation
	if direction == "" {
		direction = other.representation
	}
	if direction == "" {
		return Coverage{}, nil
	}
	if other.representation != "" && other.representation != direction {
		return Coverage{}, fmt.Errorf("%w: coverage directions differ", ErrInvalidValue)
	}
	models := maps.Clone(c.kinds)
	if models == nil {
		models = make(map[Kind]KindCoverage)
	}
	for kind, record := range other.kinds {
		if held, found := models[kind]; found && held.Model != record.Model {
			return Coverage{}, fmt.Errorf("%w: conflicting coverage definitions for %q", ErrIncompatibleCodec, kind)
		}
		models[kind] = record
	}
	kinds := make([]KindCoverage, 0, len(models))
	for kind, record := range models {
		knowledge, err := c.kindKnowledge(kind).Intersect(other.kindKnowledge(kind))
		if err != nil {
			return Coverage{}, err
		}
		record.Knowledge = knowledge
		kinds = append(kinds, record)
	}
	subjects := maps.Clone(c.subjects)
	if subjects == nil {
		subjects = make(map[subjectKey]SubjectCoverage)
	}
	maps.Copy(subjects, other.subjects)
	overrides := make([]SubjectCoverage, 0, len(subjects))
	for key, record := range subjects {
		targets := mergeTargets(c.subjects, other.subjects, key)
		knowledge, err := mergeKnowledge(c.lookupForMerge(record.Kind, record.Subject, targets), other.lookupForMerge(record.Kind, record.Subject, targets))
		if err != nil {
			return Coverage{}, err
		}
		record.Knowledge = knowledge
		record.Targets = targets
		overrides = append(overrides, record)
	}
	return NewCoverage(direction, kinds, overrides)
}

func (c Coverage) kindKnowledge(kind Kind) KnowledgeDomain {
	if record, found := c.kinds[kind]; found {
		return record.Knowledge
	}
	return GlobalKnowledge(Knowledge{State: Uninspected, Reason: "one source did not describe the feature kind"})
}

func mergeKnowledge(a, b Knowledge) (Knowledge, error) {
	if a.State == Unrepresentable || b.State == Unrepresentable || a.State == Uninspected || b.State == Uninspected {
		state := Uninspected
		if a.State == Unrepresentable || b.State == Unrepresentable {
			state = Unrepresentable
		}
		return Knowledge{State: state, Reason: joinReasons(a.Reason, b.Reason)}, nil
	}
	if a.State == Complete {
		return b, nil
	}
	if b.State == Complete || a.State == b.State {
		return a, nil
	}
	return Knowledge{}, fmt.Errorf("%w: conflicting feature coverage claims %q and %q", ErrInvalidValue, a.State, b.State)
}

// reasonSeparator stands between the reasons of a merged claim.
const reasonSeparator = "; "

// joinReasons is every distinct reason of a and b, in order. Either may be
// joined itself, so both are read at the separator first: merging one source
// again adds nothing, and neither the number nor the order of the sources
// changes the result. A reason that holds the separator is read as its parts.
func joinReasons(a, b string) string {
	reasons := append(strings.Split(a, reasonSeparator), strings.Split(b, reasonSeparator)...)
	slices.Sort(reasons)
	reasons = slices.DeleteFunc(slices.Compact(reasons), func(reason string) bool { return reason == "" })
	return strings.Join(reasons, reasonSeparator)
}

// mergeTargets is the scope of a claim both sources may make: every target
// either source makes it for. A source that does not make the claim adds no
// target, and a claim either source makes on every target applies on every
// target.
func mergeTargets(a, b map[subjectKey]SubjectCoverage, key subjectKey) []string {
	var targets []string
	for _, records := range []map[subjectKey]SubjectCoverage{a, b} {
		record, found := records[key]
		if !found {
			continue
		}
		if len(record.Targets) == 0 {
			return nil
		}
		targets = append(targets, record.Targets...)
	}
	slices.Sort(targets)
	return slices.Compact(targets)
}
