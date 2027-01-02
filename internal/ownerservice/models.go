package ownerservice

import (
	"fmt"

	"ptah.run/core/schemaext"
)

// Models are the declared and the observed form of one kind of value, with how
// its owner checks each and turns one into the other.
type Models[D, O schemaext.Value] struct {
	// Noun names one value in a refusal, such as "synonym".
	Noun string

	ValidateDesired  func(D) error
	ValidateObserved func(O) error
	// Observed is what a declaration leaves on the server, and Desired is the
	// declaration that keeps what was observed. Each is given a valid value.
	Observed func(D) (O, error)
	Desired  func(O) D
}

// Validate refuses a value that is not a valid one of the representation as.
func (m Models[D, O]) Validate(as schemaext.Representation, value schemaext.Value) error {
	if as == schemaext.Desired {
		_, err := checked("a desired "+m.Noun, value, m.ValidateDesired)
		return err
	}
	_, err := checked("an observed "+m.Noun, value, m.ValidateObserved)
	return err
}

// Convert returns value, which is in the representation from, in the other one.
func (m Models[D, O]) Convert(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	if from == schemaext.Desired {
		declared, err := checked("a desired "+m.Noun, value, m.ValidateDesired)
		if err != nil {
			return nil, err
		}
		observed, err := m.Observed(declared)
		if err != nil {
			return nil, err
		}
		return observed, nil
	}
	observed, err := checked("an observed "+m.Noun, value, m.ValidateObserved)
	if err != nil {
		return nil, err
	}
	return m.Desired(observed), nil
}

// CountOnce returns the report of one value for [Report]: a valid value counts
// once under metric.
func (m Models[D, O]) CountOnce(kind schemaext.Kind, metric string) func(schemaext.Representation, schemaext.Value) (schemaext.ValueReport, error) {
	return func(as schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
		if err := m.Validate(as, value); err != nil {
			return schemaext.ValueReport{}, err
		}
		return Count(kind, metric), nil
	}
}

// checked returns value as the type V, which what names in a refusal.
func checked[V schemaext.Value](what string, value schemaext.Value, validate func(V) error) (V, error) {
	typed, ok := value.(V)
	if !ok {
		var none V
		return none, fmt.Errorf("%w: expected %s, got %T", schemaext.ErrInvalidValue, what, value)
	}
	return typed, validate(typed)
}
