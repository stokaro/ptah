// Package wireshape checks the wire document of a change or an operation whose
// parts are models with codecs of their own. [schemaext.ModelCodec] decodes the
// whole document into one Go value; the shape functions here hold each part to
// its codec first, so a part is refused inside a change exactly as it is refused
// alone.
//
// It is below the engine owners, which build their codecs with it, and above
// core/schemaext, and it names no model.
package wireshape

import (
	"encoding/json"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
)

// Object returns the shape function of a document that is one object of shape
// and holds no part with a codec.
func Object(shape schemaext.ObjectShape) func(json.RawMessage) error {
	return func(data json.RawMessage) error {
		_, err := schemaext.DecodeObject(data, shape)
		return err
	}
}

// Change returns the shape function of a change: an object of shape whose
// operand before is held to the observed codec among models, and after to the
// desired one. An operand the document omits or writes as null, where shape
// allows either, is a side the change does not have.
func Change(shape schemaext.ObjectShape, models []schemaext.Codec) func(json.RawMessage) error {
	return func(data json.RawMessage) error {
		fields, err := schemaext.DecodeObject(data, shape)
		if err != nil {
			return err
		}
		for _, side := range []struct {
			key            string
			representation schemaext.Representation
		}{{key: "before", representation: schemaext.Observed}, {key: "after", representation: schemaext.Desired}} {
			operand, found := fields[side.key]
			if !found || string(operand) == "null" {
				continue
			}
			for _, codec := range models {
				if codec.Representation != side.representation {
					continue
				}
				if _, err := codec.Decode(operand); err != nil {
					return err
				}
			}
		}
		return nil
	}
}

// Operation returns the shape function of an operation: an object of shape
// whose value under key is held to codec. The value is checked only where the
// document has it, so a shape that requires it says so.
func Operation(shape schemaext.ObjectShape, key string, codec schemaext.Codec) func(json.RawMessage) error {
	return func(data json.RawMessage) error {
		fields, err := schemaext.DecodeObject(data, shape)
		if err != nil {
			return err
		}
		part, found := fields[key]
		if !found {
			return nil
		}
		_, err = codec.Decode(part)
		return err
	}
}

// CloneChange is the Clone of the [schemaext.ModelCodec] of a change.
func CloneChange[T schemaext.ChangeValue](change T) T {
	cloned, _ := change.CloneChange().(T)
	return cloned
}

// CloneOperation is the Clone of the [schemaext.ModelCodec] of an operation.
func CloneOperation[T ast.ExtensionPayload](operation T) T {
	cloned, _ := operation.CloneExtension().(T)
	return cloned
}
