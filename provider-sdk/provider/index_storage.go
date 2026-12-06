package provider

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// IndexStorageParametersFeature lets an engine compare persisted settings of
// common indexes. Preparation spells the explicit settings as inspection
// does. An engine leaves out implicit defaults on both sides.
const IndexStorageParametersFeature = "schema.index-storage-parameters"

func validateIndexStorageParametersFeature(description *protocol.Description, engine *protocol.Engine) error {
	if slices.Contains(engine.GetFeatures(), IndexStorageParametersFeature) &&
		(!slices.Contains(description.GetFeatures(), IndexStorageParametersFeature) ||
			!EngineOffers(description, engine.GetId(), ObservedIndexesFeature) ||
			!EngineOffers(description, engine.GetId(), PrepareTablesFeature)) {
		return fmt.Errorf("%w: index storage parameters require the provider's feature, observed indexes and table preparation", ErrProtocol)
	}
	return nil
}

func validatePreparedIndexStorage(declared *protocol.DeclaredIndex, prepared *protocol.PreparedIndex) error {
	parameters := prepared.GetStorageParameters()
	if len(parameters) != len(declared.GetStorageParameters()) {
		return fmt.Errorf("%w: preparation omits or adds an explicit storage parameter of index %q", ErrProtocol, declared.GetName())
	}
	return validateStorageParameters(prepared.GetName(), parameters)
}

func validateStorageParameters(name string, parameters map[string]string) error {
	for key, value := range parameters {
		if key == "" || value == "" || strings.TrimSpace(key) != key || strings.TrimSpace(value) != value ||
			!utf8.ValidString(key) || !utf8.ValidString(value) || strings.ContainsRune(key, 0) || strings.ContainsRune(value, 0) {
			return fmt.Errorf("%w: index %q has an invalid storage parameter", ErrProtocol, name)
		}
	}
	return nil
}
