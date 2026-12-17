// Package main is a provider of an engine without SQL: a document store whose
// one object kind, a collection with a capacity, is a native object. It
// describes no table and lists no sql.analyze. It reads collections from HCL
// with a number attribute, inspects and renders them as native values,
// executes native units, and keeps its versioned migrations in a format of its
// own, fixture.json. A unit binds the collection instance it was planned
// against by its UUID; the FILE form renders units without it, which a file
// holds. The store is a JSON file at the address's path, so two processes read
// one database.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"

	"ptah.run/provider-sdk/modeljson"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

const (
	providerID = "example.org/document"
	engineID   = "document"
	// collectionKind is the model kind of a collection, and the kind of its
	// identity.
	collectionKind  = "example.org/document/collection"
	canonicalFormat = "example.org/document/collection/v1"
	// migrationFormat is the extension of the engine's migration files.
	migrationFormat = "fixture.json"
)

// collectionDefinition is the model's definition. The digest binds its
// grammar; it is not a fingerprint of a value.
const collectionDefinition = `{"encoding":"json","kind":"example.org/document/collection","schema_version":1,` +
	`"representations":{"desired":{"capacity":"a whole number"},"observed":{"capacity":"a whole number","uuid":"the instance the store created"},` +
	`"operation":{"op":"create, resize or drop","capacity":"a whole number","uuid":"the instance the operation expects, rechecked when it runs"}},` +
	`"source":{"formats":["hcl"],"block":"collection","naming":"schema and name"},"unknown_fields":"refused"}`

// collectionModels are the desired, observed and operation models of a
// collection.
func collectionModels() []*protocol.ValueModel {
	definition, err := modeljson.Canonical([]byte(collectionDefinition))
	if err != nil {
		panic(err) // The definition is a constant: an error is a defect of this program.
	}
	digest := sha256.Sum256(definition)
	var models []*protocol.ValueModel
	for _, representation := range []protocol.ValueInput_Representation{protocol.ValueInput_DESIRED, protocol.ValueInput_OBSERVED, protocol.ValueInput_OPERATION} {
		models = append(models, &protocol.ValueModel{Kind: collectionKind, Representation: representation, SchemaVersion: 1,
			Encoding: "json", DefinitionJson: definition, DefinitionSha256: hex.EncodeToString(digest[:]), CanonicalFormat: canonicalFormat})
	}
	// An operation is no object, so only the desired and observed models
	// carry the name a report shows.
	models[0].DisplayName, models[1].DisplayName = "collections", "collections"
	models[0].SourceFormats = []protocol.SourceDocument_Format{protocol.SourceDocument_HCL}
	return models
}

// identifierRules are how the host compares the names of the engine's
// objects. A collection stands where a table would, and its fields where
// columns would.
func identifierRules() *protocol.IdentifierRules {
	return &protocol.IdentifierRules{TableNames: protocol.IdentifierRules_EXACT, ColumnNames: protocol.IdentifierRules_EXACT,
		IndexNames: protocol.IdentifierRules_EXACT, IndexNamespace: protocol.IdentifierRules_TABLE}
}

func description() *protocol.Description {
	engineFeatures := []string{provider.HCLSourceFeature, provider.HCLNumbersFeature, provider.TransactionsFeature, provider.HistoryFeature,
		provider.MigrationSplitFeature, provider.MigrationFormatFeature, provider.RenderFileUnitsFeature}
	features := append([]string{provider.InspectFeature, provider.RenderFeature, provider.ExecuteFeature, provider.NormalizeValuesFeature,
		provider.DecodeSourceFeature}, engineFeatures...)
	return &protocol.Description{Revision: provider.Revision, ProviderId: providerID, Version: "1.0.0", SemanticIdentity: "document-1", Features: features,
		Engines: []*protocol.Engine{{
			Id: engineID, Features: engineFeatures, Identifiers: identifierRules(), ValueModels: collectionModels(),
			HclSource: &protocol.HCLSourceDeclaration{Blocks: []*protocol.HCLSourceBlock{{
				Site: protocol.HCLSourceBlock_TOP_LEVEL, Type: "collection", Naming: protocol.HCLSourceBlock_SCHEMA_AND_NAME, Selector: "collection",
				Models: []string{collectionKind}, Attributes: []*protocol.HCLSourceAttribute{{Name: "capacity", Kind: protocol.HCLSourceAttribute_NUMBER}},
			}}},
			MigrationFormats: []*protocol.MigrationFormat{{Extension: migrationFormat}},
		}},
	}
}

func main() {
	owner := newDocumentOwner()
	if err := runtime.Serve(runtime.Server{Description: description(), Sessions: owner, Inspector: owner, Renderer: owner, Executor: owner,
		ValueNormalizer: owner, SourceDecoder: owner, Transactions: owner, History: owner, MigrationSplits: owner, MigrationEncoder: owner}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
