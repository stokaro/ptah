package chschema

import (
	_ "embed" // Embed the exact definition bound to data-skipping values.
	"encoding/json"
	"slices"

	"ptah.run/core/schemaext"
	"ptah.run/internal/wireshape"
)

//go:embed index-codecs.json
var indexDefinition []byte

// IndexWireDefinition returns an independent description of both index models.
func IndexWireDefinition() json.RawMessage { return slices.Clone(indexDefinition) }

// IndexCodecs returns strict versioned codecs for desired and observed indexes.
// Every refusal is a [schemaext.InvalidModelError]. Registration understands the
// model but grants no target or server support.
func IndexCodecs() []schemaext.Codec {
	names := []string{"index_type", "granularity"}
	return []schemaext.Codec{
		schemaext.ModelCodec[*DesiredIndex]{
			Prototype: &DesiredIndex{}, Representation: schemaext.Desired, Version: 1, Definition: IndexWireDefinition(),
			Shape: func(data json.RawMessage) error {
				settings, err := schemaext.DecodeObject(data, schemaext.ObjectShape{Name: "ClickHouse index", Allowed: names})
				if err != nil {
					return err
				}
				return settingsShape(settings, func(name string) string { return "ClickHouse index " + name })
			},
			Validate: ValidateDesiredIndex,
		}.Codec(),
		schemaext.ModelCodec[*ObservedIndex]{
			Prototype: &ObservedIndex{}, Representation: schemaext.Observed, Version: 1, Definition: IndexWireDefinition(),
			Shape:    wireshape.Object(schemaext.ObjectShape{Name: "ClickHouse index", Allowed: names, Required: names}),
			Validate: ValidateObservedIndex,
		}.Codec(),
	}
}
