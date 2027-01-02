package chschema

import (
	_ "embed" // Embed the definition that identifies this wire format.
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"ptah.run/core/schemaext"
)

//go:embed table-codecs.json
var tableDefinition []byte

// WireDefinition returns an independent description of the table wire model.
// The definition covers both representations and their omission semantics.
func WireDefinition() json.RawMessage { return slices.Clone(tableDefinition) }

// Codecs returns the versioned table codecs. Each call returns independent
// definitions. These pure local codecs validate representation invariants;
// they do not resolve defaults, normalize SQL, or claim server support. Every
// refusal is a [schemaext.InvalidModelError].
func Codecs() []schemaext.Codec {
	return []schemaext.Codec{
		schemaext.ModelCodec[*DesiredTable]{
			Prototype: &DesiredTable{}, Representation: schemaext.Desired, Version: 1, Definition: WireDefinition(),
			Shape: desiredTableShape, Validate: ValidateDesired,
		}.Codec(),
		schemaext.ModelCodec[*ObservedTable]{
			Prototype: &ObservedTable{}, Representation: schemaext.Observed, Version: 1, Definition: WireDefinition(),
			Shape: observedTableShape, Validate: ValidateObserved,
		}.Codec(),
	}
}

func desiredTableShape(data json.RawMessage) error {
	properties, err := schemaext.DecodeObject(data, schemaext.ObjectShape{Name: "ClickHouse table", Allowed: tablePropertyNames()})
	if err != nil {
		return err
	}
	return settingsShape(properties, func(string) string { return "ClickHouse table" })
}

// settingsShape checks the declared settings of an object in the order of their
// names, so one document is refused with one message. model names the object a
// setting is, for a refusal.
func settingsShape(settings map[string]json.RawMessage, model func(name string) string) error {
	for _, name := range slices.Sorted(maps.Keys(settings)) {
		shape := schemaext.ObjectShape{Name: model(name), Allowed: []string{"state", "value"}, Required: []string{"state"}}
		if _, err := schemaext.DecodeObject(settings[name], shape); err != nil {
			return fmt.Errorf("ClickHouse %s: %w", name, err)
		}
	}
	return nil
}

func observedTableShape(data json.RawMessage) error {
	names := tablePropertyNames()
	fields, err := schemaext.DecodeObject(data, schemaext.ObjectShape{Name: "ClickHouse table",
		Allowed: append(slices.Clone(names), replicaDefaultsProperty), Required: names})
	if err != nil {
		return err
	}
	return replicaDefaultsShape(fields)
}

// replicaDefaultsShape checks the replica defaults among the fields of an
// observation, where a read recorded any.
func replicaDefaultsShape(fields map[string]json.RawMessage) error {
	defaults, found := fields[replicaDefaultsProperty]
	if !found {
		return nil
	}
	names := []string{"path", "name"}
	_, err := schemaext.DecodeObject(defaults, schemaext.ObjectShape{Name: "ClickHouse replica defaults", Allowed: names, Required: names})
	return err
}

// replicaDefaultsProperty is the observed property no declaration has: the
// server fact [ObservedTable.ReplicaDefaults], present only where a read
// recorded one.
const replicaDefaultsProperty = "replica_defaults"

func tablePropertyNames() []string {
	var names []string
	for _, property := range new(DesiredTable).properties() {
		names = append(names, property.name)
	}
	return names
}
