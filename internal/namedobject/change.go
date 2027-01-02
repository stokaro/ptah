package namedobject

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/schemaext"
)

// Removes reports whether a change from before to after takes the object away.
// A change of the value drops nothing an additive apply wants kept.
func Removes[O, D any](before *O, after *D) bool { return before != nil && after == nil }

// Copy returns an independent copy of an operand, and nil for nil.
func Copy[T any](operand *T) *T {
	if operand == nil {
		return nil
	}
	return new(*operand)
}

// ValidateOperands refuses a change of noun with no operand, with one its
// validator refuses, and with two that paired refuses.
func ValidateOperands[O, D any](
	noun string, before *O, after *D, observed func(*O) error, desired func(*D) error, paired func(*O, *D) error,
) error {
	if before == nil && after == nil {
		return fmt.Errorf("%w: %s %s change requires an operand", schemaext.ErrInvalidValue, article(noun), noun)
	}
	if before != nil {
		if err := observed(before); err != nil {
			return err
		}
	}
	if after != nil {
		if err := desired(after); err != nil {
			return err
		}
	}
	if before == nil || after == nil {
		return nil
	}
	return paired(before, after)
}

// ChangeCodec is the strict version-one codec of a change that encodes its
// operands as "before" and "after". name opens a refusal. observed and desired
// are the codecs of the two operands.
func ChangeCodec[C interface {
	comparable
	schemaext.StateRemoval
}](
	name, definition string, prototype C, observed, desired schemaext.Codec, validate func(C) error, clone func(C) C,
) schemaext.Codec {
	shape := schemaext.ObjectShape{Name: name, Allowed: []string{"before", "after"}}
	return schemaext.ModelCodec[C]{
		Prototype: prototype, Representation: schemaext.Change, Version: 1, Definition: json.RawMessage(definition),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, shape)
			if err != nil {
				return err
			}
			for _, operand := range []struct {
				key   string
				codec schemaext.Codec
			}{{"before", observed}, {"after", desired}} {
				raw, found := fields[operand.key]
				if !found {
					continue
				}
				if _, err := operand.codec.Decode(raw); err != nil {
					return err
				}
			}
			return nil
		},
		Validate: validate, Clone: clone,
	}.Codec()
}
