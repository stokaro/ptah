//go:build integration

package integration_test

import (
	"encoding/json"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	"ptah.run/provider-sdk/conformance"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	transport "ptah.run/provider-sdk/runtime"
)

// The sdk-native-only program is a provider of an engine without SQL: a
// document store of collections. It describes no table, lists no
// sql.analyze, and keeps its migrations in a format of its own,
// fixture.json. These tests drive it through the SDK's client and the
// conformance suite, as a host would.

const (
	documentProviderID = "example.org/document"
	documentEngine     = "document"
	collectionKind     = "example.org/document/collection"
)

// documentAddress is the address of a store file of the document engine in a
// directory of its own.
func documentAddress(c *qt.C) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "store.json")
	return (&url.URL{Scheme: documentEngine, Path: "/" + strings.TrimPrefix(filepath.ToSlash(path), "/")}).String()
}

// documentOptions starts the program under a host that lists hostFeatures and
// requires what the host requires of every provider.
func documentOptions(c *qt.C, hostFeatures []string) transport.Options {
	c.Helper()
	binary := buildSDKFixture(c, "sdk-native-only")
	return transport.Options{Executable: binary, SHA256: digestOf(c, binary), ProviderID: documentProviderID,
		RequiredFeatures: fixtureRequiredFeatures(), HostFeatures: hostFeatures}
}

func collection(name string) *protocol.Reference {
	return &protocol.Reference{Engine: documentEngine, Kind: collectionKind, Schema: "app", Name: name}
}

// collectionModel is the engine's collection model of a representation.
func collectionModel(c *qt.C, client *transport.Client, representation protocol.ValueInput_Representation) *protocol.ValueModel {
	c.Helper()
	models := client.Description().GetEngines()[0].GetValueModels()
	index := slices.IndexFunc(models, func(model *protocol.ValueModel) bool { return model.GetRepresentation() == representation })
	c.Assert(index, qt.Not(qt.Equals), -1)
	return models[index]
}

// collectionOperation is an operation on a collection, normalized by the
// provider as a planner would before it renders the operation.
func collectionOperation(c *qt.C, client *transport.Client, id, name, payload string) *protocol.NormalizedValue {
	c.Helper()
	model := collectionModel(c, client, protocol.ValueInput_OPERATION)
	input := &protocol.ValueInput{Id: id, Representation: protocol.ValueInput_OPERATION, Value: &protocol.Envelope{ProviderId: documentProviderID,
		Kind: collectionKind, SchemaVersion: model.GetSchemaVersion(), Encoding: model.GetEncoding(), DefinitionSha256: model.GetDefinitionSha256(),
		Owner: collection(name), Payload: []byte(payload)}}
	normalized, err := client.NormalizeValues(c.Context(), &protocol.NormalizeValuesRequest{Engine: documentEngine, Values: []*protocol.ValueInput{input}})
	c.Assert(err, qt.IsNil)
	return normalized.GetValues()[0]
}

func nativeChange(value *protocol.NormalizedValue) *protocol.Change {
	return &protocol.Change{Id: value.GetId(), Object: proto.CloneOf(value.GetValue().GetOwner()),
		Operation: &protocol.Change_Native{Native: &protocol.NativeOperation{Value: value, Role: protocol.NativeOperation_STATEMENT}}}
}

// renderCollections renders operations into the units Execute runs.
func renderCollections(c *qt.C, client *transport.Client, values ...*protocol.NormalizedValue) []*protocol.Unit {
	c.Helper()
	return renderForm(c, client, protocol.RenderRequest_ANY, values...)
}

// renderForm renders operations in form.
func renderForm(c *qt.C, client *transport.Client, form protocol.RenderRequest_Form, values ...*protocol.NormalizedValue) []*protocol.Unit {
	c.Helper()
	request := &protocol.RenderRequest{Engine: documentEngine, Form: form}
	for _, value := range values {
		request.Changes = append(request.Changes, nativeChange(value))
	}
	rendered, err := client.Render(c.Context(), request)
	c.Assert(err, qt.IsNil)
	return rendered.GetUnits()
}

// observed is the payload of an inspected collection.
type observed struct {
	Capacity int64  `json:"capacity"`
	UUID     string `json:"uuid"`
}

// inspectCollections reads the database and returns its collections by name.
func inspectCollections(c *qt.C, client *transport.Client, session *protocol.Session) map[string]observed {
	c.Helper()
	snapshot, err := client.Inspect(c.Context(), &protocol.InspectRequest{SessionId: session.GetId()})
	c.Assert(err, qt.IsNil)
	c.Assert(snapshot.GetTables(), qt.HasLen, 0)
	collections := make(map[string]observed)
	for _, object := range snapshot.GetNativeObjects() {
		var value observed
		c.Assert(json.Unmarshal(object.GetPayload(), &value), qt.IsNil)
		collections[object.GetOwner().GetName()] = value
	}
	return collections
}

// The engine describes no table and no SQL analysis. It claims a top-level
// HCL block with a NUMBER attribute and declares its migration format.
func TestNativeOnlyEngineDescription(t *testing.T) {
	c := qt.New(t)
	client := start(c, documentOptions(c, provider.TwoWayFeatures()))
	description := client.Description()
	engine := description.GetEngines()[0]

	c.Assert(description.GetFeatures(), qt.Not(qt.Contains), provider.AnalyzeSQLFeature)
	c.Assert(description.GetFeatures(), qt.Not(qt.Contains), provider.ColumnsFeature)
	c.Assert(engine.GetFeatures(), qt.Contains, provider.HCLNumbersFeature)
	c.Assert(engine.GetFeatures(), qt.Contains, provider.MigrationFormatFeature)
	c.Assert(engine.GetFeatures(), qt.Contains, provider.RenderFileUnitsFeature)
	c.Assert(engine.GetMigrationFormats(), qt.HasLen, 1)
	c.Assert(engine.GetMigrationFormats()[0].GetExtension(), qt.Equals, "fixture.json")
	c.Assert(engine.GetHclSource().GetBlocks(), qt.HasLen, 1)
	c.Assert(engine.GetHclSource().GetBlocks()[0].GetSite(), qt.Equals, protocol.HCLSourceBlock_TOP_LEVEL)
	c.Assert(engine.GetHclSource().GetBlocks()[0].GetAttributes()[0].GetKind(), qt.Equals, protocol.HCLSourceAttribute_NUMBER)
}

// collectionDocument is an HCL document of one collection block whose
// capacity the host evaluated to number.
func collectionDocument(c *qt.C, client *transport.Client, number string) *protocol.DecodeSourceRequest {
	c.Helper()
	span := &protocol.SourceSpan{Start: &protocol.SourcePosition{Line: 1, Column: 1}, End: &protocol.SourcePosition{ByteOffset: 48, Line: 3, Column: 2}}
	claim := client.Description().GetEngines()[0].GetHclSource().GetBlocks()[0]
	block := &protocol.SourceBlock{Type: "collection", Span: span, Labels: []*protocol.SourceLabel{{Value: "app", Span: span}, {Value: "items", Span: span}},
		Attributes: &protocol.SourceMapping{Entries: []*protocol.SourceEntry{{Key: "capacity", KeySpan: span,
			Value: &protocol.SourceValue{Span: span, Value: &protocol.SourceValue_Number{Number: number}}}}}}
	document := &protocol.SourceDocument{Id: "schema", Format: protocol.SourceDocument_HCL, File: "schema.hcl", ByteLength: 48,
		Models: []*protocol.ValueModel{proto.CloneOf(collectionModel(c, client, protocol.ValueInput_DESIRED))},
		Fragments: []*protocol.SourceFragment{{Id: "items", Selector: claim.GetSelector(), HclBlock: proto.CloneOf(claim), Span: span,
			Content: &protocol.SourceFragment_Block{Block: block}}}}
	return &protocol.DecodeSourceRequest{Engine: documentEngine, Documents: []*protocol.SourceDocument{document}}
}

// The provider reads the HCL number as the exact decimal text the host
// sends: 1e3 and 1000 are one capacity.
func TestNativeOnlyEngineDecodesAnHCLNumber(t *testing.T) {
	c := qt.New(t)
	client := start(c, documentOptions(c, provider.TwoWayFeatures()))
	for _, number := range []string{"1000", "1e3", "1000.0"} {
		t.Run(number, func(t *testing.T) {
			c := qt.New(t)

			decoded, err := client.DecodeSource(c.Context(), collectionDocument(c, client, number))

			c.Assert(err, qt.IsNil)
			value := decoded.GetDocuments()[0].GetFragments()[0].GetValues()[0]
			c.Assert(value.GetPlacement(), qt.Equals, protocol.SourceModelValue_NATIVE_OBJECT)
			c.Assert(proto.Equal(value.GetValue().GetValue().GetOwner(), collection("items")), qt.IsTrue)
			c.Assert(string(value.GetValue().GetValue().GetPayload()), qt.Equals, `{"capacity":1000}`)
		})
	}
}

// A capacity that is not a whole number is the provider's refusal. The client
// reports a refusal by the call and its code, and quotes no text the
// provider wrote.
func TestNativeOnlyEngineDecodesAnHCLNumber_FailurePath(t *testing.T) {
	c := qt.New(t)
	client := start(c, documentOptions(c, provider.TwoWayFeatures()))

	decoded, err := client.DecodeSource(c.Context(), collectionDocument(c, client, "0.5"))

	c.Assert(err, qt.ErrorMatches, `provider decode source failed \(Unknown\)`)
	c.Assert(decoded, qt.IsNil)
}

// The engine applies native units. A unit carries its precondition, the
// UUID of the collection it expects, and the provider rechecks it when the
// unit runs: a stale one applies nothing.
func TestNativeOnlyEngineAppliesNativeUnits(t *testing.T) {
	c := qt.New(t)
	client := start(c, documentOptions(c, provider.TwoWayFeatures()))
	session, err := client.Open(c.Context(), &protocol.OpenRequest{Engine: documentEngine, Address: documentAddress(c)})
	c.Assert(err, qt.IsNil)
	c.Assert(inspectCollections(c, client, session), qt.HasLen, 0)

	create := renderCollections(c, client, collectionOperation(c, client, "create", "items", `{"op":"create","capacity":10}`))
	created, err := client.Execute(c.Context(), &protocol.ExecuteRequest{SessionId: session.GetId(), RequestId: "create", Units: create})
	c.Assert(err, qt.IsNil)
	c.Assert(created.GetOutcome(), qt.Equals, protocol.Execution_APPLIED)
	items := inspectCollections(c, client, session)["items"]
	c.Assert(items.Capacity, qt.Equals, int64(10))

	stale := renderCollections(c, client, collectionOperation(c, client, "drop", "items", `{"op":"drop","uuid":"another-instance"}`))
	refused, err := client.Execute(c.Context(), &protocol.ExecuteRequest{SessionId: session.GetId(), RequestId: "stale", Units: stale})
	var executionError *provider.ExecutionError
	c.Assert(err, qt.ErrorAs, &executionError)
	c.Assert(refused.GetOutcome(), qt.Equals, protocol.Execution_NOT_APPLIED)
	c.Assert(inspectCollections(c, client, session), qt.DeepEquals, map[string]observed{"items": items})

	current := renderCollections(c, client, collectionOperation(c, client, "drop", "items", `{"op":"drop","uuid":"`+items.UUID+`"}`))
	dropped, err := client.Execute(c.Context(), &protocol.ExecuteRequest{SessionId: session.GetId(), RequestId: "drop", Units: current})
	c.Assert(err, qt.IsNil)
	c.Assert(dropped.GetOutcome(), qt.Equals, protocol.Execution_APPLIED)
	c.Assert(inspectCollections(c, client, session), qt.HasLen, 0)
}

// encodedUp is the file EncodeMigration writes for the creation and the
// resize of items, byte for byte.
const encodedUp = `{
  "format": "fixture.json/1",
  "direction": "up",
  "description": "add items",
  "units": [
    {
      "schema": "app",
      "name": "items",
      "operation": {
        "op": "create",
        "capacity": 1000
      }
    },
    {
      "schema": "app",
      "name": "items",
      "operation": {
        "op": "resize",
        "capacity": 2000
      }
    }
  ]
}
`

// The provider encodes units as a file of its format, and the split of the
// file returns the units it encoded, in order, each with its own text as the
// file writes it.
func TestNativeOnlyEngineMigrationFilesRoundTrip(t *testing.T) {
	c := qt.New(t)
	client := start(c, documentOptions(c, provider.TwoWayFeatures()))
	units := renderCollections(c, client, collectionOperation(c, client, "create", "items", `{"op":"create","capacity":1000}`),
		collectionOperation(c, client, "resize", "items", `{"op":"resize","capacity":2000}`))
	request := &protocol.EncodeMigrationRequest{Engine: documentEngine, Format: "fixture.json", Direction: protocol.EncodeMigrationRequest_UP,
		Description: "add items", Units: units}

	encoded, err := client.EncodeMigration(c.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(encoded.GetBody(), qt.Equals, encodedUp)

	split, err := client.SplitMigration(c.Context(), &protocol.SplitMigrationRequest{Engine: documentEngine, Format: "fixture.json", Body: encoded.GetBody()})
	c.Assert(err, qt.IsNil)
	c.Assert(provider.ValidateMigrationRoundTrip(request, split), qt.IsNil)
	c.Assert(split.GetUnits()[0].GetSource(), qt.Equals, "{\n      \"schema\": \"app\",\n      \"name\": \"items\",\n      \"operation\": {\n        \"op\": \"create\",\n        \"capacity\": 1000\n      }\n    }")
	c.Assert(split.GetUnits()[1].GetPlacement(), qt.Equals, protocol.MigrationUnit_OUTSIDE)
}

// The provider refuses to encode a unit it cannot write back unchanged, and
// splits only its own format.
func TestNativeOnlyEngineMigrationFiles_FailurePath(t *testing.T) {
	c := qt.New(t)
	client := start(c, documentOptions(c, provider.TwoWayFeatures()))
	sql := []*protocol.Unit{{ChangeId: "select", Body: &protocol.Unit_Sql{Sql: "SELECT 1"}}}

	encoded, err := client.EncodeMigration(c.Context(), &protocol.EncodeMigrationRequest{Engine: documentEngine, Format: "fixture.json",
		Direction: protocol.EncodeMigrationRequest_DOWN, Units: sql})
	c.Assert(err, qt.IsNil)
	c.Assert(encoded.GetBody(), qt.Equals, "")
	c.Assert(encoded.GetRefusal().GetChangeId(), qt.Equals, "select")
	c.Assert(encoded.GetRefusal().GetReason(), qt.Equals, "the document engine runs no SQL")

	split, err := client.SplitMigration(c.Context(), &protocol.SplitMigrationRequest{Engine: documentEngine, Body: "SELECT 1;\n"})
	c.Assert(err, qt.IsNil)
	c.Assert(split.GetUnits(), qt.HasLen, 0)
	c.Assert(split.GetRefusal().GetReason(), qt.Equals, "the document engine reads fixture.json files only")
}

// boundOperations are a resize and a drop of items planned against the
// collection instance uuid.
func boundOperations(c *qt.C, client *transport.Client, uuid string) []*protocol.NormalizedValue {
	c.Helper()
	return []*protocol.NormalizedValue{
		collectionOperation(c, client, "resize", "items", `{"op":"resize","capacity":20,"uuid":"`+uuid+`"}`),
		collectionOperation(c, client, "drop", "items", `{"op":"drop","uuid":"`+uuid+`"}`),
	}
}

// createItems creates the collection items in a new store, and returns the
// session and the UUID the store gave the collection.
func createItems(c *qt.C, client *transport.Client) (*protocol.Session, string) {
	c.Helper()
	session, err := client.Open(c.Context(), &protocol.OpenRequest{Engine: documentEngine, Address: documentAddress(c)})
	c.Assert(err, qt.IsNil)
	create := renderCollections(c, client, collectionOperation(c, client, "create", "items", `{"op":"create","capacity":10}`))
	created, err := client.Execute(c.Context(), &protocol.ExecuteRequest{SessionId: session.GetId(), RequestId: "create", Units: create})
	c.Assert(err, qt.IsNil)
	c.Assert(created.GetOutcome(), qt.Equals, protocol.Execution_APPLIED)
	return session, inspectCollections(c, client, session)["items"].UUID
}

// The FILE form renders the units without the UUID the ANY form keeps, and
// those units encode and split back unchanged.
func TestNativeOnlyEngineRendersFileUnits(t *testing.T) {
	c := qt.New(t)
	client := start(c, documentOptions(c, provider.TwoWayFeatures()))
	operations := boundOperations(c, client, "planned-instance")

	bound := renderForm(c, client, protocol.RenderRequest_ANY, operations...)
	file := renderForm(c, client, protocol.RenderRequest_FILE, operations...)
	request := &protocol.EncodeMigrationRequest{Engine: documentEngine, Format: "fixture.json", Direction: protocol.EncodeMigrationRequest_UP,
		Description: "drop items", Units: file}
	encoded, err := client.EncodeMigration(c.Context(), request)
	c.Assert(err, qt.IsNil)
	split, err := client.SplitMigration(c.Context(), &protocol.SplitMigrationRequest{Engine: documentEngine, Format: "fixture.json", Body: encoded.GetBody()})
	c.Assert(err, qt.IsNil)

	c.Assert(string(bound[0].GetNative().GetPayload()), qt.Equals, `{"op":"resize","capacity":20,"uuid":"planned-instance"}`)
	c.Assert(string(bound[1].GetNative().GetPayload()), qt.Equals, `{"op":"drop","uuid":"planned-instance"}`)
	c.Assert(string(file[0].GetNative().GetPayload()), qt.Equals, `{"op":"resize","capacity":20}`)
	c.Assert(string(file[1].GetNative().GetPayload()), qt.Equals, `{"op":"drop"}`)
	c.Assert(encoded.GetRefusal(), qt.IsNil)
	c.Assert(provider.ValidateMigrationRoundTrip(request, split), qt.IsNil)
}

// A unit of the ANY form applies only to the instance it was planned
// against. The same change, rendered in the FILE form and read back from its
// file, applies to the collection of that name in another store too.
func TestNativeOnlyEngineFileUnitsApplyToAnotherDatabase(t *testing.T) {
	c := qt.New(t)
	client := start(c, documentOptions(c, provider.TwoWayFeatures()))
	_, planned := createItems(c, client)
	other, _ := createItems(c, client)
	resize := boundOperations(c, client, planned)[:1]
	encoded, err := client.EncodeMigration(c.Context(), &protocol.EncodeMigrationRequest{Engine: documentEngine, Format: "fixture.json",
		Direction: protocol.EncodeMigrationRequest_UP, Units: renderForm(c, client, protocol.RenderRequest_FILE, resize...)})
	c.Assert(err, qt.IsNil)
	split, err := client.SplitMigration(c.Context(), &protocol.SplitMigrationRequest{Engine: documentEngine, Format: "fixture.json", Body: encoded.GetBody()})
	c.Assert(err, qt.IsNil)
	fromFile := []*protocol.Unit{{ChangeId: "resize", Body: &protocol.Unit_Native{Native: split.GetUnits()[0].GetNative()}}}

	refused, err := client.Execute(c.Context(), &protocol.ExecuteRequest{SessionId: other.GetId(), RequestId: "bound",
		Units: renderForm(c, client, protocol.RenderRequest_ANY, resize...)})
	var executionError *provider.ExecutionError
	c.Assert(err, qt.ErrorAs, &executionError)
	c.Assert(refused.GetOutcome(), qt.Equals, protocol.Execution_NOT_APPLIED)
	applied, err := client.Execute(c.Context(), &protocol.ExecuteRequest{SessionId: other.GetId(), RequestId: "file", Units: fromFile})

	c.Assert(err, qt.IsNil)
	c.Assert(applied.GetOutcome(), qt.Equals, protocol.Execution_APPLIED)
	c.Assert(inspectCollections(c, client, other)["items"].Capacity, qt.Equals, int64(20))
}

// The encoder refuses a unit bound to a collection instance, and names it,
// rather than write the unit without its UUID.
func TestNativeOnlyEngineMigrationFilesRefuseABoundUnit(t *testing.T) {
	c := qt.New(t)
	client := start(c, documentOptions(c, provider.TwoWayFeatures()))
	bound := renderForm(c, client, protocol.RenderRequest_ANY, boundOperations(c, client, "planned-instance")...)

	encoded, err := client.EncodeMigration(c.Context(), &protocol.EncodeMigrationRequest{Engine: documentEngine, Format: "fixture.json",
		Direction: protocol.EncodeMigrationRequest_UP, Units: bound})

	c.Assert(err, qt.IsNil)
	c.Assert(encoded.GetBody(), qt.Equals, "")
	c.Assert(encoded.GetRefusal().GetChangeId(), qt.Equals, "resize")
	c.Assert(encoded.GetRefusal().GetReason(), qt.Equals, "the unit is bound to the collection instance it was planned against; render it in the FILE form")
}

// The file names a collection by its schema and name alone, so a unit whose
// owner carries more is refused rather than written without it.
func TestNativeOnlyEngineMigrationFilesRefuseAWiderOwner(t *testing.T) {
	for _, test := range []struct {
		name  string
		owner *protocol.Reference
	}{
		{"a database", &protocol.Reference{Engine: documentEngine, Kind: collectionKind, Database: "other", Schema: "app", Name: "items"}},
		{"a catalog", &protocol.Reference{Engine: documentEngine, Kind: collectionKind, Catalog: "other", Schema: "app", Name: "items"}},
		{"a path", &protocol.Reference{Engine: documentEngine, Kind: collectionKind, Schema: "app", Path: []string{"parent"}, Name: "items"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			client := start(c, documentOptions(c, provider.TwoWayFeatures()))
			units := renderCollections(c, client, collectionOperation(c, client, "create", "items", `{"op":"create","capacity":5}`))
			units[0].GetNative().Owner = test.owner

			encoded, err := client.EncodeMigration(c.Context(), &protocol.EncodeMigrationRequest{Engine: documentEngine, Format: "fixture.json",
				Direction: protocol.EncodeMigrationRequest_UP, Units: units})

			c.Assert(err, qt.IsNil)
			c.Assert(encoded.GetBody(), qt.Equals, "")
			c.Assert(encoded.GetRefusal().GetChangeId(), qt.Equals, units[0].GetChangeId())
			c.Assert(encoded.GetRefusal().GetReason(), qt.Equals, "the unit is not a collection operation of this engine")
		})
	}
}

// A host that does not list source.hcl-numbers and units.migration-format
// receives no NUMBER claim, no migration format and no FILE form, and the
// client refuses EncodeMigration and a FILE render before they reach the
// provider.
func TestNativeOnlyEngineWithoutTheHostsFeatures(t *testing.T) {
	c := qt.New(t)
	features := slices.DeleteFunc(provider.TwoWayFeatures(), func(feature string) bool {
		return feature == provider.HCLNumbersFeature || feature == provider.MigrationFormatFeature
	})
	client := start(c, documentOptions(c, features))
	engine := client.Description().GetEngines()[0]

	c.Assert(engine.GetHclSource().GetBlocks(), qt.HasLen, 0)
	c.Assert(engine.GetMigrationFormats(), qt.HasLen, 0)
	c.Assert(collectionModel(c, client, protocol.ValueInput_DESIRED).GetSourceFormats(), qt.HasLen, 0)
	encoded, err := client.EncodeMigration(c.Context(), &protocol.EncodeMigrationRequest{Engine: documentEngine, Format: "fixture.json",
		Direction: protocol.EncodeMigrationRequest_UP})
	c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
	c.Assert(err, qt.ErrorMatches, `.*the feature was not negotiated`)
	c.Assert(encoded, qt.IsNil)
	c.Assert(engine.GetFeatures(), qt.Not(qt.Contains), provider.RenderFileUnitsFeature)
	rendered, err := client.Render(c.Context(), &protocol.RenderRequest{Engine: documentEngine, Form: protocol.RenderRequest_FILE})
	c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
	c.Assert(err, qt.ErrorMatches, `.*render\.file-units was not negotiated`)
	c.Assert(rendered, qt.IsNil)
}

// documentConformance checks the program offline and against a store file:
// a decoded HCL number, a render of units bound to a collection instance,
// which the suite also renders in the FILE form and writes as a file, and an
// encoded file as offline calls, a collection created and dropped as the live
// change, and a drop that expects another instance as the refused unit.
func documentConformance(c *qt.C) conformance.Config {
	c.Helper()
	options := documentOptions(c, provider.TwoWayFeatures())
	client := start(c, options)
	create := collectionOperation(c, client, "create", "conformance", `{"op":"create","capacity":5}`)
	drop := collectionOperation(c, client, "drop", "conformance", `{"op":"drop"}`)
	resize := collectionOperation(c, client, "resize", "conformance", `{"op":"resize","capacity":6,"uuid":"planned-instance"}`)
	stale := renderCollections(c, client, collectionOperation(c, client, "stale", "conformance", `{"op":"drop","uuid":"another-instance"}`))
	return conformance.Config{
		Target:           conformance.Executable(options.Executable, options.SHA256),
		ProviderID:       documentProviderID,
		RequiredFeatures: fixtureRequiredFeatures(),
		Calls: []conformance.Call{
			{Name: "decode-number", Request: collectionDocument(c, client, "1e3")},
			{Name: "render-bound", Request: &protocol.RenderRequest{Engine: documentEngine, Changes: []*protocol.Change{nativeChange(create), nativeChange(resize)}}},
			{Name: "encode-create", Request: &protocol.EncodeMigrationRequest{Engine: documentEngine, Format: "fixture.json",
				Direction: protocol.EncodeMigrationRequest_UP, Description: "create", Units: renderCollections(c, client, create)}},
		},
		Live: &conformance.Live{Address: documentAddress(c), Refused: stale, Changes: []conformance.Change{{
			Name:   "collection",
			Apply:  conformance.Step{Render: &protocol.RenderRequest{Changes: []*protocol.Change{nativeChange(create)}}},
			Revert: conformance.Step{Render: &protocol.RenderRequest{Changes: []*protocol.Change{nativeChange(drop)}}},
		}}},
	}
}

// The program passes the suite through its executable, offline and against
// a store file, with the features the host requires of every provider and
// without sql.analyze.
func TestConformanceOfTheNativeOnlyProvider(t *testing.T) {
	c := qt.New(t)
	config := documentConformance(c)

	report, err := conformance.Check(c.Context(), config)

	c.Assert(err, qt.IsNil)
	c.Assert(report.Err(), qt.IsNil)
	outcomes := statuses(report)
	for _, id := range []string{"migrations.formats", "migrations.file-units", "calls.decode-number", "calls.render-bound", "calls.encode-create",
		"live.changes.collection", "live.refused", "live.transactions"} {
		c.Assert(outcomes[id], qt.Equals, conformance.Passed, qt.Commentf("%s", id))
	}
}

// The command passes the program with its default -require, which leaves
// out sql.analyze.
func TestConformanceCommandOfTheNativeOnlyProvider(t *testing.T) {
	c := qt.New(t)
	binary := buildSDKFixture(c, "sdk-native-only")
	command := buildConformanceCommand(c)
	run := exec.CommandContext(c.Context(), command, "-json", "-executable", binary, "-provider-id", documentProviderID)
	run.Env = append(os.Environ(), "PTAH_CONFORMANCE_ADDRESS="+documentAddress(c))

	stdout, err := run.Output()

	c.Assert(err, qt.IsNil, qt.Commentf("%s", stdout))
	var report conformance.Report
	c.Assert(json.Unmarshal(stdout, &report), qt.IsNil)
	c.Assert(report.Failures(), qt.HasLen, 0)
	outcomes := statuses(&report)
	c.Assert(outcomes["migrations.formats"], qt.Equals, conformance.Passed)
	c.Assert(outcomes["live.inspect"], qt.Equals, conformance.Passed)
}
