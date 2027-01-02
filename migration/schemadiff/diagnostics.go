package schemadiff

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// ErrIncompleteComparison means source knowledge could not establish every
// requested state. A non-reporting comparison returns no diff in this case.
var ErrIncompleteComparison = errors.New("schema comparison is incomplete")

// Diagnostics retains common-object and feature-model knowledge limits from
// one comparison. Feature subjects use structured identities, including the
// model kind when a diagnostic concerns its whole table-owned namespace.
type Diagnostics struct {
	Common   []coverage.Object           `json:"common,omitempty"`
	Features []schemaext.UndecidedChange `json:"features,omitempty"`
	// Unstated are the parts of an object both sides hold whose values the two do
	// not state, such as the value of a named collection that the schema names an
	// environment variable for. They are no limits: the comparison is complete
	// without them, and Empty, Count and Err pass over them. A caller reports them
	// beside the limits, since a plan without a change for one reads as if the two
	// sides agreed on it. A report that has a place for them lists them there, so
	// they are not encoded here.
	Unstated []schemaext.UnstatedPart `json:"-"`
}

// Empty reports whether the comparison established every requested state.
func (d Diagnostics) Empty() bool { return len(d.Common) == 0 && len(d.Features) == 0 }

// IsZero reports whether an encoded report can omit these diagnostics.
func (d Diagnostics) IsZero() bool { return d.Empty() }

// Count counts knowledge limits, including whole feature namespaces.
// It is not a count of absent objects or executable changes.
func (d Diagnostics) Count() int { return len(d.Common) + len(d.Features) }

// Clone returns diagnostics whose slices can be retained or edited independently.
func (d Diagnostics) Clone() Diagnostics {
	return Diagnostics{Common: slices.Clone(d.Common), Features: slices.Clone(d.Features), Unstated: slices.Clone(d.Unstated)}
}

// Partial returns the limits on a part of an object whose other parts match, see
// [schemaext.UndecidedChange.Partial], and the parts neither side states.
func (d Diagnostics) Partial() Diagnostics {
	return Diagnostics{Features: d.features(true), Unstated: slices.Clone(d.Unstated)}
}

// Unknown returns the limits that leave the state of an object unknown: all but
// the ones of [Diagnostics.Partial].
func (d Diagnostics) Unknown() Diagnostics {
	return Diagnostics{Common: slices.Clone(d.Common), Features: d.features(false)}
}

func (d Diagnostics) features(partial bool) []schemaext.UndecidedChange {
	return slices.DeleteFunc(slices.Clone(d.Features), func(change schemaext.UndecidedChange) bool { return change.Partial != partial })
}

// Err returns nil for complete evidence, or an error retaining the structured
// diagnostics. Callers that render partial reports must display the limits.
func (d Diagnostics) Err() error {
	if d.Empty() {
		return nil
	}
	return &IncompleteComparisonError{Diagnostics: d.Clone()}
}

// IncompleteComparisonError exposes knowledge limits to callers through
// errors.As while errors.Is recognizes ErrIncompleteComparison.
type IncompleteComparisonError struct{ Diagnostics Diagnostics }

// Unwrap returns ErrIncompleteComparison.
func (*IncompleteComparisonError) Unwrap() error { return ErrIncompleteComparison }

// Error formats identities for display; these strings are never comparison keys.
func (e *IncompleteComparisonError) Error() string {
	descriptions := make([]string, 0, len(e.Diagnostics.Common)+len(e.Diagnostics.Features))
	for _, object := range e.Diagnostics.Common {
		descriptions = append(descriptions, fmt.Sprintf("%s %q", object.Kind, object.Name))
	}
	for _, diagnostic := range e.Diagnostics.Features {
		ref := diagnostic.Subject
		if ref == (objectidentity.ID{}) {
			descriptions = append(descriptions, fmt.Sprintf("%s namespace: %s", diagnostic.Kind, diagnostic.Reason))
			continue
		}
		if !ref.Database.Empty() || !ref.Namespace.IsZero() {
			descriptions = append(descriptions, fmt.Sprintf("%s (%s): %s", diagnostic.Kind, ref, diagnostic.Reason))
			continue
		}
		descriptions = append(descriptions, fmt.Sprintf("%s (catalog %q, schema %q, parent %q, %s %q, signature %q): %s", diagnostic.Kind,
			ref.Catalog.Source, ref.Schema.Source, ref.Parent.Source, ref.Kind, ref.Name.Source, ref.SignatureText(), diagnostic.Reason))
	}
	return ErrIncompleteComparison.Error() + ": " + strings.Join(descriptions, "; ")
}

func completeComparison(diff *difftypes.SchemaDiff, diagnostics Diagnostics, err error) (*difftypes.SchemaDiff, error) {
	if err != nil {
		return nil, err
	}
	if err := diagnostics.Err(); err != nil {
		return nil, err
	}
	return diff, nil
}
