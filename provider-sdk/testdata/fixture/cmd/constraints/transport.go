package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"ptah.run/provider-sdk/modeljson"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// transportModes are the values of FIXTURE_TRANSPORT, each with the feature
// that keeps the definitions of a request's models down. Either one does it
// alone, so a mode lists one and a test sees the host use it.
var transportModes = map[string]string{"references": provider.ModelReferencesFeature, "shared": provider.SharedCoverageFeature}

// wideDefinitionBytes is how much text the definition of the retention model
// holds in those modes. A request covers the model once for each state of
// each table, so the definition sent with every record passes the bound on one
// message, runtime.LargeMessageBytes, within a schema of a hundred tables.
const wideDefinitionBytes = 1 << 20

// widenTransport lists feature and the larger message bound, which belong to
// the provider alone, and pads the definition of the retention models.
func widenTransport(description *protocol.Description, feature string) {
	description.SemanticIdentity += "-wide"
	description.Features = append(description.Features, provider.LargeMessagesFeature, feature)
	for _, model := range description.GetEngines()[0].GetValueModels() {
		if model.GetKind() != retentionKind {
			continue
		}
		var definition map[string]any
		if err := json.Unmarshal(model.GetDefinitionJson(), &definition); err != nil {
			panic(err) // A malformed static definition is a fixture programming error.
		}
		definition["description"] = strings.Repeat("x", wideDefinitionBytes)
		encoded, err := json.Marshal(definition)
		if err != nil {
			panic(err)
		}
		canonical, err := modeljson.Canonical(encoded)
		if err != nil {
			panic(err)
		}
		digest := sha256.Sum256(canonical)
		model.DefinitionJson, model.DefinitionSha256 = canonical, hex.EncodeToString(digest[:])
	}
}
