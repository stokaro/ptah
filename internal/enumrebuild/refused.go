package enumrebuild

import (
	"errors"
	"fmt"
	"slices"

	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
)

// RefusedError is the refusal of a plan that has to create a type again while
// something it cannot convert uses the type. The rest of the plan does not
// depend on that change; see [Shown].
type RefusedError struct {
	// Enum is the name of the enum, or empty for another type, which Type names.
	Enum string
	Type objectidentity.ID
	// Reason names the change, what stops it and what to do.
	Reason string
}

// Error returns the reason behind the sentinel's text.
func (e *RefusedError) Error() string {
	return fmt.Sprintf("%v: %s", ptaherr.ErrUnsupportedFeature, e.Reason)
}

// Unwrap returns [ptaherr.ErrUnsupportedFeature].
func (e *RefusedError) Unwrap() error { return ptaherr.ErrUnsupportedFeature }

// without is diff without the refused change.
func (e *RefusedError) without(diff *difftypes.SchemaDiff) *difftypes.SchemaDiff {
	result := *diff
	if e.Enum != "" {
		result.EnumsModified = slices.DeleteFunc(slices.Clone(diff.EnumsModified), func(enum difftypes.EnumDiff) bool { return enum.EnumName == e.Enum })
		return &result
	}
	result.FeatureChanges = slices.DeleteFunc(slices.Clone(diff.FeatureChanges), func(change schemaext.ChangeRecord) bool { return change.Subject.Key() == e.Type.Key() })
	return &result
}

// Shown plans diff for a report nobody runs. A change plan refuses as a
// [RefusedError] is left out of the plan, and its refusal is among refused, so
// the report shows it beside every other change. Any other error stops it.
//
// A change of order nobody asked for is among refused as well; see
// [KeepOrder].
func Shown[T any](diff *difftypes.SchemaDiff, plan func(*difftypes.SchemaDiff) (T, error)) (planned T, refused []*RefusedError, err error) {
	diff, kept := KeepOrder(diff)
	for _, reason := range kept {
		refused = append(refused, &RefusedError{Reason: reason})
	}
	for {
		planned, err = plan(diff)
		stopped, ok := errors.AsType[*RefusedError](err)
		if !ok {
			return planned, refused, err
		}
		diff, refused = stopped.without(diff), append(refused, stopped)
	}
}
