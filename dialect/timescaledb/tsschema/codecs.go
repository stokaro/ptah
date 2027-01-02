package tsschema

import (
	"encoding/json"

	"ptah.run/core/schemaext"
	"ptah.run/internal/wireshape"
)

const (
	desiredHypertableDefinition = `{"type":"object","required":["column"],"additionalProperties":false,"properties":{` +
		`"column":{"type":"string","minLength":1},"chunk_interval":{"type":"string"},"if_not_exists":{"type":"boolean"},"comment":{"type":"string"}}}`
	observedHypertableDefinition = `{"type":"object","required":["column","dimensions"],"additionalProperties":false,"properties":{` +
		`"column":{"type":"string","minLength":1},"column_type":{"type":"string"},"chunk_interval":{"type":"string"},"dimensions":{"type":"integer","minimum":1}}}`
	desiredAggregateDefinition = `{"type":"object","required":["body"],"additionalProperties":false,"properties":{` +
		`"body":{"type":"string","minLength":1},"materialized_only":{"type":"boolean"},"comment":{"type":"string"},"struct_name":{"type":"string"},` +
		`"normalized":{"type":"object","required":["body"],"additionalProperties":false,"properties":{"body":{"type":"string"}}}}}`
	observedAggregateDefinition = `{"type":"object","required":["definition"],"additionalProperties":false,"properties":{` +
		`"definition":{"type":"string","minLength":1},"materialized_only":{"type":"boolean"},"hypertable_schema":{"type":"string"},"hypertable_name":{"type":"string"},` +
		`"reads":{"type":"array","items":{"type":"object","required":["name"],"additionalProperties":false,"properties":{"schema":{"type":"string"},"name":{"type":"string","minLength":1}}}}}}`
)

// Codecs returns the version-one desired and observed codecs of both models.
// Each call returns independent definitions. The codecs validate
// representation invariants; they resolve no defaults and claim no support.
// Every refusal is a [schemaext.InvalidModelError].
func Codecs() []schemaext.Codec {
	return append(HypertableCodecs(), ContinuousAggregateCodecs()...)
}

// HypertableCodecs returns the desired and observed hypertable codecs, in that
// order.
func HypertableCodecs() []schemaext.Codec {
	return []schemaext.Codec{
		schemaext.ModelCodec[*DesiredHypertable]{
			Prototype: &DesiredHypertable{}, Representation: schemaext.Desired, Version: 1, Definition: json.RawMessage(desiredHypertableDefinition),
			Shape: wireshape.Object(schemaext.ObjectShape{Name: "TimescaleDB hypertable",
				Allowed: []string{"column", "chunk_interval", "if_not_exists", "comment"}, Required: []string{"column"}}),
			Validate: ValidateDesiredHypertable,
		}.Codec(),
		schemaext.ModelCodec[*ObservedHypertable]{
			Prototype: &ObservedHypertable{}, Representation: schemaext.Observed, Version: 1, Definition: json.RawMessage(observedHypertableDefinition),
			Shape: wireshape.Object(schemaext.ObjectShape{Name: "TimescaleDB hypertable",
				Allowed: []string{"column", "column_type", "chunk_interval", "dimensions"}, Required: []string{"column", "dimensions"}}),
			Validate: ValidateObservedHypertable,
		}.Codec(),
	}
}

// ContinuousAggregateCodecs returns the desired and observed aggregate codecs,
// in that order.
func ContinuousAggregateCodecs() []schemaext.Codec {
	return []schemaext.Codec{
		schemaext.ModelCodec[*DesiredContinuousAggregate]{
			Prototype: &DesiredContinuousAggregate{}, Representation: schemaext.Desired, Version: 1, Definition: json.RawMessage(desiredAggregateDefinition),
			Shape: desiredAggregateShape, Validate: ValidateDesiredContinuousAggregate,
		}.Codec(),
		schemaext.ModelCodec[*ObservedContinuousAggregate]{
			Prototype: &ObservedContinuousAggregate{}, Representation: schemaext.Observed, Version: 1, Definition: json.RawMessage(observedAggregateDefinition),
			Shape: observedAggregateShape, Validate: ValidateObservedContinuousAggregate,
		}.Codec(),
	}
}

func desiredAggregateShape(data json.RawMessage) error {
	body := []string{"body"}
	fields, err := schemaext.DecodeObject(data, schemaext.ObjectShape{Name: "TimescaleDB continuous aggregate",
		Allowed: []string{"body", "materialized_only", "comment", "struct_name", "normalized"}, Required: body})
	if err != nil {
		return err
	}
	if normalized, found := fields["normalized"]; found {
		_, err = schemaext.DecodeObject(normalized, schemaext.ObjectShape{Name: "TimescaleDB normalized body", Allowed: body, Required: body})
	}
	return err
}

func observedAggregateShape(data json.RawMessage) error {
	fields, err := schemaext.DecodeObject(data, schemaext.ObjectShape{Name: "TimescaleDB continuous aggregate",
		Allowed: []string{"definition", "materialized_only", "hypertable_schema", "hypertable_name", "reads"}, Required: []string{"definition"}})
	if err != nil {
		return err
	}
	encoded, found := fields["reads"]
	if !found {
		return nil
	}
	reads, err := schemaext.DecodeJSON[[]json.RawMessage](encoded)
	if err != nil {
		return err
	}
	for _, read := range reads {
		if _, err := schemaext.DecodeObject(read, schemaext.ObjectShape{Name: "TimescaleDB aggregate name",
			Allowed: []string{"schema", "name"}, Required: []string{"name"}}); err != nil {
			return err
		}
	}
	return nil
}
