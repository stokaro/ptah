// Package main serves docfix, an engine without SQL, for the host's own
// tests: a document store whose one object kind, a collection with a
// capacity and a shape, is a native object. It describes no table and lists neither
// sql.analyze nor schema.validate, and it converts observed values to desired
// ones only, as a provider of a document database may. It reads collections
// from a top-level HCL block whose capacity is an HCL number, selects them by
// schema and name as a table is selected, compares, plans, reverses, renders
// and executes them
// as native values, keeps a native revision history under session locks, and
// writes its versioned migrations in a format of its own, docfix.json. A
// change of a collection runs outside any transaction, so a schema apply runs
// with --tx-mode none. The store cannot change a collection's shape in place:
// the change replaces the collection, and the provider plans the drop and the
// creation itself.
//
// The store names each collection it creates anew with an instance. A
// resize or a drop planned against a collection expects its instance, so a
// plan for schema apply is refused on a collection dropped and created again
// since. A migration file applies to any store at its version, so the
// provider lists render.file-units: the FILE form leaves the instance out,
// and its encoder refuses a unit that carries one, naming it. With
// FIXTURE_NO_FILE_UNITS set, the provider lists no render.file-units, as a
// provider of contract 26.8 does: the host renders a file's units in the ANY
// form, the encoder writes them with their instances, and the file applies
// only to the store it was planned against.
//
// With FIXTURE_CREATE_FIRST set, the provider orders a replacement's creation
// ahead of its drop, so a test can watch the host refuse the plan before the
// creation meets the collection it replaces.
//
// With FIXTURE_UNSELECTED set, the engine declares no scope selection, and a
// read reports each collection under the identity a declaration gives it,
// which names no store, while its knowledge of collections is a region of the
// session's store, as a document database's provider may report a kind it
// does not select by name. Its identities name a collection's group as a
// namespace path rather than as a schema, as such a provider names an index
// by its collection.
//
// With FIXTURE_UNREAD_SCHEMAS set, the engine's schemas nest under "/", and a
// read leaves out the schemas the variable names, comma-separated, with every
// schema below them, as a provider leaves out the directories its engine keeps
// for itself. To a host that lists schema.subtree-coverage the read claims
// every other schema, one that does not exist included; any other host learns
// only of the schemas that hold a collection. A collection of a schema the read
// says nothing about is undecided.
//
// The store is a JSON file. Its address is a seed list net/url refuses,
// docfix://[user[:password]@]host:port[,host:port...]/?path=<escaped absolute
// path>, so a host reaches the provider only by the address's scheme. The
// hosts are not contacted; a password other than "fixture" is refused, so a
// test can watch how the host reports a refused address.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"

	"ptah.run/provider-sdk/modeljson"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

const (
	providerID = "example.com/docfix"
	engineID   = "docfix"
	// collectionKind is the model kind of a collection in its desired,
	// observed and operation representations, and the kind of its identity.
	collectionKind = "example.com/docfix/collection"
	// changeKind is the model kind of a compared change to a collection.
	changeKind = "example.com/docfix/collection-change"
	// migrationFormat is the extension of the engine's migration files.
	migrationFormat = "docfix.json"
	// serviceID names the comparison, the planning and the reversal service.
	serviceID = "collections"
	// unwritableName is a collection the engine runs but its migration
	// format cannot hold, so a test can watch a generation refused.
	unwritableName = "unwritable"
	// interruptedName is a collection whose creation the store takes in two
	// steps with a checkpoint between them. The first attempt keeps the
	// checkpoint and answers UNKNOWN, as a backfill does when its client is
	// killed; a rerun continues from the checkpoint.
	interruptedName = "interrupted"
	// unrepeatableName is a collection whose first creation commits and
	// answers UNKNOWN. A rerun finds the collection, so its precondition
	// fails and the store refuses the rerun as NOT_APPLIED rather than
	// create it twice.
	unrepeatableName = "unrepeatable"
	// stalledName is a collection whose creation the store never finishes
	// answering: every attempt keeps a checkpoint and answers UNKNOWN, as a
	// backfill does that outlasts every client sent to finish it.
	stalledName = "stalled"
	// blankDescription is a migration description whose files the provider
	// writes as white space alone, which the SDK's validator accepts, so a
	// test can watch the host refuse such a file.
	blankDescription = "blank"
	// unselectedVariable, set to any value, the empty one included, starts
	// the engine with no scope selection.
	unselectedVariable = "FIXTURE_UNSELECTED"
	// noFileUnitsVariable, set to any value, the empty one included, starts
	// the provider without render.file-units.
	noFileUnitsVariable = "FIXTURE_NO_FILE_UNITS"
	// createFirstVariable, set to any value, the empty one included, starts
	// the provider ordering a replacement's creation ahead of its drop.
	createFirstVariable = "FIXTURE_CREATE_FIRST"
	// unreadSchemasVariable names the schemas a read leaves out with all that
	// is below them, under schemaSeparator.
	unreadSchemasVariable = "FIXTURE_UNREAD_SCHEMAS"
	schemaSeparator       = "/"
	// pinnedName is a collection whose change the engine writes only against
	// the instance it was planned for: a FILE render of it refuses with
	// NO_FILE_FORM, so a test can watch a generation stopped.
	pinnedName = "pinned"
	// sqlUnitName is a collection whose unit of a migration file the split
	// returns as SQL, which the contract allows in a file of a declared
	// format, so a test can watch the host refuse the file before it runs. A
	// collection named sqlDataUnitName is such a unit that commits with its
	// checkpoint.
	sqlUnitName     = "as-sql"
	sqlDataUnitName = "as-sql-data"
)

// collectionDefinition is the definition of the collection models. The digest
// binds the grammar; it is not a fingerprint of a value.
const collectionDefinition = `{"encoding":"json","kind":"example.com/docfix/collection","schema_version":1,` +
	`"representations":{"desired":{"capacity":"a whole number","shape":"a string"},"observed":{"capacity":"a whole number","shape":"a string"},` +
	`"operation":{"op":"create, resize or drop","capacity":"a whole number","shape":"a string"}},` +
	`"source":{"formats":["hcl"],"block":"collection","naming":"schema and name"},"unknown_fields":"refused"}`

// changeDefinition is the definition of the change model.
const changeDefinition = `{"encoding":"json","kind":"example.com/docfix/collection-change","schema_version":1,` +
	`"fields":{"op":"create, resize, replace or drop","capacity":"the capacity the change leaves","shape":"the shape the change leaves",` +
	`"before":"the capacity the change finds","before_shape":"the shape the change finds"},` +
	`"unknown_fields":"refused"}`

// model returns a model of a kind and representation over a definition.
func model(kind, definition, format string, representation protocol.ValueInput_Representation) *protocol.ValueModel {
	canonical, err := modeljson.Canonical([]byte(definition))
	if err != nil {
		panic(err) // The definition is a constant: an error is a defect of this program.
	}
	digest := sha256.Sum256(canonical)
	return &protocol.ValueModel{Kind: kind, Representation: representation, SchemaVersion: 1, Encoding: "json", DefinitionJson: canonical,
		DefinitionSha256: hex.EncodeToString(digest[:]), CanonicalFormat: format}
}

// valueModels are the engine's models: a collection in each representation,
// and its change.
func valueModels() []*protocol.ValueModel {
	desired := model(collectionKind, collectionDefinition, "example.com/docfix/collection/v1", protocol.ValueInput_DESIRED)
	desired.DisplayName, desired.SourceFormats = "collections", []protocol.SourceDocument_Format{protocol.SourceDocument_HCL}
	observed := model(collectionKind, collectionDefinition, "example.com/docfix/collection/v1", protocol.ValueInput_OBSERVED)
	observed.DisplayName = "collections"
	return []*protocol.ValueModel{desired, observed,
		model(collectionKind, collectionDefinition, "example.com/docfix/collection/v1", protocol.ValueInput_OPERATION),
		model(changeKind, changeDefinition, "example.com/docfix/collection-change/v1", protocol.ValueInput_CHANGE)}
}

// modelOf returns the engine's model of a kind and representation.
func modelOf(kind string, representation protocol.ValueInput_Representation) *protocol.ValueModel {
	for _, candidate := range valueModels() {
		if candidate.GetKind() == kind && candidate.GetRepresentation() == representation {
			return candidate
		}
	}
	panic("no model of " + kind) // The models are constants: a miss is a defect of this program.
}

// identifierRules are how the host compares the names of the engine's
// objects. A collection stands where a table would. separator is the character
// that separates nested schemas, or empty where schemas do not nest.
func identifierRules(separator string) *protocol.IdentifierRules {
	return &protocol.IdentifierRules{TableNames: protocol.IdentifierRules_EXACT, ColumnNames: protocol.IdentifierRules_EXACT,
		IndexNames: protocol.IdentifierRules_EXACT, IndexNamespace: protocol.IdentifierRules_TABLE, SchemaSeparator: separator}
}

// engineFeatures are the features the engine lists, with scope selections
// when the engine selects collections. The two-way features of planning are
// listed by the engine as well as the provider.
func (o *documentOwner) engineFeatures() []string {
	features := []string{provider.HCLSourceFeature, provider.HCLNumbersFeature, provider.TransactionsFeature, provider.HistoryFeature, provider.LocksFeature,
		provider.MigrationSplitFeature, provider.MigrationFormatFeature, provider.ReverseChangesFeature, provider.PlanningPolicyFeature,
		provider.PlanningStatementStyleFeature}
	if o.selected {
		features = append(features, provider.ScopeSelectionsFeature)
	}
	if o.fileUnits {
		features = append(features, provider.RenderFileUnitsFeature)
	}
	if len(o.unread) != 0 {
		features = append(features, provider.SchemaSubtreeCoverageFeature)
	}
	return features
}

// description describes the provider and its one engine.
func (o *documentOwner) description() *protocol.Description {
	features := append([]string{provider.InspectFeature, provider.RenderFeature, provider.ExecuteFeature, provider.NormalizeValuesFeature,
		provider.DecodeSourceFeature, provider.ConvertValuesFeature, provider.CompareModelsFeature, provider.PlanFeaturesFeature,
		provider.ErrorReasonsFeature}, o.engineFeatures()...)
	result := &protocol.Description{Revision: provider.Revision, ProviderId: providerID, Version: "1.0.0", SemanticIdentity: "docfix-1", Features: features,
		Engines: []*protocol.Engine{{
			Id: engineID, Features: o.engineFeatures(), Identifiers: identifierRules(o.separator()), ValueModels: valueModels(),
			HclSource: &protocol.HCLSourceDeclaration{Blocks: []*protocol.HCLSourceBlock{{
				Site: protocol.HCLSourceBlock_TOP_LEVEL, Type: "collection", Naming: protocol.HCLSourceBlock_SCHEMA_AND_NAME, Selector: "collection",
				Models: []string{collectionKind}, Attributes: []*protocol.HCLSourceAttribute{{Name: "capacity", Kind: protocol.HCLSourceAttribute_NUMBER},
					{Name: "shape", Kind: protocol.HCLSourceAttribute_STRING}},
			}}},
			Comparisons: []*protocol.ModelComparison{{Id: serviceID, Placement: protocol.ModelComparison_OBJECTS, Kinds: []string{collectionKind},
				ChangeKinds: []string{changeKind}}},
			Planning:         []*protocol.ModelPlanning{{Id: serviceID, ChangeKinds: []string{changeKind}, OperationKinds: []string{collectionKind}}},
			Reversals:        []*protocol.ModelReversal{{Id: serviceID, ChangeKinds: []string{changeKind}}},
			MigrationFormats: []*protocol.MigrationFormat{{Extension: migrationFormat}},
			// A collection is named in the store as a table is in a database,
			// so a read reports it in the session's store and the host
			// compares it with a declaration that names no store.
			ScopeSelections: []*protocol.ScopeSelection{{Kind: collectionKind, SelectorType: "collection", Naming: protocol.ScopeSelection_IN_SCHEMA}},
		}},
	}
	if !o.selected {
		result.Engines[0].ScopeSelections = nil
	}
	// An encoder that refuses a unit bound to an instance needs a host that
	// sends the FILE form, which contract 26.9 added.
	if o.fileUnits {
		result.MinContract = &protocol.ContractVersion{Major: provider.Revision, Minor: 9}
	}
	return result
}

func main() {
	if path := os.Getenv("PTAH_FIXTURE_PID_FILE"); path != "" {
		if err := os.WriteFile(path, []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil { // #nosec G703 -- the host selects this fixture PID file in its private test directory
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	owner := newDocumentOwner()
	if err := runtime.Serve(runtime.Server{Description: owner.description(), Sessions: owner, Inspector: owner, Renderer: owner, Executor: owner,
		ValueNormalizer: owner, ValueConverter: owner, SourceDecoder: owner, ModelComparer: owner, FeaturePlanner: owner, ChangeReverser: owner, Transactions: owner,
		History: owner, Locks: owner, MigrationSplits: owner, MigrationEncoder: owner}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
