package pgextension

import (
	"encoding/json"
	"slices"

	"ptah.run/core/schemaext"
)

const (
	prerequisites     = `"requires":{"type":"array","minItems":1,"uniqueItems":true,"items":{"type":"string","minLength":1}},"source_order":{"type":"integer","minimum":1},`
	desiredDefinition = `{"type":"object","additionalProperties":false,"properties":{` + prerequisites +
		`"schema":{"type":"string","minLength":1},"version":{"type":"string","minLength":1},` +
		`"comment":{"type":"string","minLength":1},"if_not_exists":{"const":true},` +
		`"provides":{"type":"array","minItems":1,"uniqueItems":true,"items":{"type":"string","minLength":1}}}}`
	observedDefinition = `{"type":"object","required":["schema","version","relocatable"],"additionalProperties":false,"properties":{` + prerequisites +
		`"schema":{"type":"string"},"version":{"type":"string"},"relocatable":{"type":"boolean"},` +
		`"comment":{"type":"string"},"provides":{"type":"array","minItems":1,"uniqueItems":true,"items":{"type":"string","minLength":1}},` +
		`"dependent_foreign_tables":{"type":"array","minItems":1,"uniqueItems":true,"items":{"type":"string","minLength":1}}}}`
)

// The wire shapes. A key the encoder leaves out while it is empty is
// NonEmpty, unless it holds a pointer, whose empty value is a value.
var (
	desiredShape = schemaext.ObjectShape{Name: "extension",
		Allowed:  []string{"schema", "version", "comment", "if_not_exists", "provides", "requires", "source_order"},
		NonEmpty: []string{"schema", "version", "comment", "if_not_exists", "provides", "requires", "source_order"}}
	observedShape = schemaext.ObjectShape{Name: "extension",
		Allowed:  []string{"schema", "version", "relocatable", "comment", "provides", "dependent_foreign_tables", "requires", "source_order"},
		Required: []string{"schema", "version", "relocatable"}, NonEmpty: []string{"provides", "dependent_foreign_tables", "requires", "source_order"}}
)

// Codecs returns every codec the owner registers, all of version one: the
// desired and the observed one of the extension model, in that order, then
// those of [ChangeCodec] and [OperationCodecs]. Each call returns independent
// definitions. The codecs validate representation invariants; they resolve no
// defaults and claim no support. A decoder accepts only the spelling the
// encoder writes, so an omitted value written out, such as an empty version,
// is refused. The codecs write the members sorted and once each. Every
// refusal is a [schemaext.InvalidModelError] wrapping
// [schemaext.ErrInvalidValue].
func Codecs() []schemaext.Codec {
	return slices.Concat(modelCodecs(), []schemaext.Codec{ChangeCodec()}, OperationCodecs())
}

// modelCodecs are the codecs of a declared and of a read extension.
func modelCodecs() []schemaext.Codec {
	return []schemaext.Codec{
		schemaext.ModelCodec[*DesiredExtension]{
			Prototype: &DesiredExtension{}, Representation: schemaext.Desired, Version: 1, Definition: json.RawMessage(desiredDefinition),
			Shape: shape(desiredShape), Validate: ValidateDesired, Canonical: canonicalDesired,
		}.Codec(),
		schemaext.ModelCodec[*ObservedExtension]{
			Prototype: &ObservedExtension{}, Representation: schemaext.Observed, Version: 1, Definition: json.RawMessage(observedDefinition),
			Shape: shape(observedShape), Validate: ValidateObserved, Canonical: canonicalObserved,
		}.Codec(),
	}
}

func shape(object schemaext.ObjectShape) func(json.RawMessage) error {
	return func(data json.RawMessage) error {
		_, err := schemaext.DecodeObject(data, object)
		return err
	}
}

func canonicalObserved(value *ObservedExtension) *ObservedExtension {
	canonical := value.Copy()
	canonical.Provides = sortedMembers(canonical.Provides)
	canonical.Requires = sortedMembers(canonical.Requires)
	canonical.DependentForeignTables = sortedMembers(canonical.DependentForeignTables)
	if len(canonical.Provides) == 0 {
		canonical.Provides = nil
	}
	if len(canonical.DependentForeignTables) == 0 {
		canonical.DependentForeignTables = nil
	}
	return canonical
}

func canonicalDesired(value *DesiredExtension) *DesiredExtension {
	canonical := value.Copy()
	canonical.Provides = sortedMembers(canonical.Provides)
	canonical.Requires = sortedMembers(canonical.Requires)
	if len(canonical.Provides) == 0 {
		canonical.Provides = nil
	}
	return canonical
}
