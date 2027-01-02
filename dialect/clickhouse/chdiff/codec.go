package chdiff

import (
	"encoding/json"
	"fmt"
	"slices"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/wireshape"
)

// Codecs returns the table-change codec. Its operands use the exact desired
// and observed table wire models, including refusal of missing or null fields.
// Canonical encoding preserves SQL text and does not resolve defaults. Every
// refusal is a [schemaext.InvalidModelError].
func Codecs() []schemaext.Codec {
	return []schemaext.Codec{directionalCodec(&Table{}, "table", chschema.WireDefinition(), chschema.Codecs(), Validate)}
}

// IndexCodecs returns the versioned index-change codec. Both operands use the
// strict index wire models, and the desired operand must be fully resolved.
// Canonical encoding retains type spelling and the full uint64 granularity.
// Every refusal is a [schemaext.InvalidModelError].
func IndexCodecs() []schemaext.Codec {
	return []schemaext.Codec{directionalCodec(&Index{}, "index", chschema.IndexWireDefinition(), chschema.IndexCodecs(), ValidateIndex)}
}

// directionalCodec encodes a change as its complete before and after operands.
// A document holds exactly both, neither of them null, and each is held to the
// owner's model codec for its representation.
func directionalCodec[T schemaext.ChangeValue](prototype T, noun string, operands json.RawMessage, models []schemaext.Codec, validate func(T) error) schemaext.Codec {
	sides := []string{"before", "after"}
	return schemaext.ModelCodec[T]{
		Prototype: prototype, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(fmt.Sprintf(`{"operands":%s,"before":"required non-null observed %s","after":"required non-null resolved desired %s"}`, operands, noun, noun)),
		Shape:      wireshape.Change(schemaext.ObjectShape{Name: "ClickHouse " + noun + " change", Allowed: sides, Required: sides}, models),
		Validate:   validate,
		Clone:      wireshape.CloneChange[T],
	}.Codec()
}

// optionalSides is the wire object of a change whose sides are each null where
// the change does not have them. access adds the assessment of an access change.
func optionalSides(name string, access ...string) schemaext.ObjectShape {
	sides := []string{"before", "after"}
	keys := slices.Concat(sides, access)
	return schemaext.ObjectShape{Name: name, Allowed: keys, Required: keys, Nullable: sides}
}
