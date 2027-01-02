// Package main runs the fixture with the HCL claims of contract 25.3: a
// top-level retention block that names its table, a retention block in a
// table, and a retention attribute of the frontend's index block that reads
// the index type with it. A document's ptah:not-described retention entries
// name tables whose retention it leaves undescribed, and the program refuses
// a document that also declares one of them. A decode reply records no
// subject a document leaves undescribed, so refusing is all a provider can do
// with such an entry.
//
// A retention suits an ordered index only, so the program refuses one on an
// index whose type says it is a hash index.
//
// It writes the retention of a table back in HCL as the block in the table,
// and of an index as the index's attribute; HCL has no spelling it writes for
// a column's retention, which it reports as a loss. In Go annotations it
// writes each as the directive or attribute it reads, and an INTEGER column
// as an int64 field.
//
// With FIXTURE_READ_RETENTION=1 a read gives every table a retention, and a
// read of selected schemas knows it only in their namespaces. The program then
// refuses to write a source whose request does not carry the knowledge a host
// owes it: complete, for a read that knows every namespace it listed, and the
// read's regions, for one that also reports a namespace it did not read
// (FIXTURE_READ_HIDDEN=1).
//
// With FIXTURE_READ_UNREAD=1 the engine also describes a legacy model no HCL
// block writes, and a read records the legacy object audit as one it lists
// and does not describe.
//
// With FIXTURE_REPORT_COUNTS=1 the engine reports the retention models with
// the count metrics of retentionMetrics and the program counts their values.
// With FIXTURE_REPORT_COUNTS=omissions its reports also name what an export
// that leaves a retention out counts: the retained seconds (contract 25.36).
//
// With FIXTURE_READ_OBJECTS=1 a read also holds the retention objects of
// readObjects, and the program writes each in Go annotations as a directive of
// the document, which it does not read, at the place of readObjects
// (contract 25.26).
//
// With FIXTURE_RETENTION_PREDECESSOR=1 the engine names retentionPredecessor
// as an earlier identity of its desired retention model, so a document a
// former owner captured the model's claims under reads as the same claim.
// With FIXTURE_RETENTION_OWN_PREDECESSOR=1 it names ownRetentionPredecessor,
// an earlier definition of the same model, under models.own-predecessors.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"example.com/ptah-fixture-provider/backend"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

const retentionKind = "example.org/fixture/retention"

// retentionPredecessor is the identity a former owner named the retention
// model under: its owner, its kind and its definition digest, schema version 1.
var retentionPredecessor = &protocol.ModelPredecessor{Kind: retentionKind, Representation: protocol.ValueInput_DESIRED,
	FormerOwner: "example.org/builtin", FormerKind: "example.org/builtin/retention", SchemaVersion: 1,
	DefinitionSha256: strings.Repeat("ab", 32)}

// ownRetentionPredecessor is an earlier identity of the retention model of
// the provider owner: the same owner and kind, schema version 1 and another
// definition digest, as a file exported before a definition text changed
// names the model.
func ownRetentionPredecessor(owner string) *protocol.ModelPredecessor {
	return &protocol.ModelPredecessor{Kind: retentionKind, Representation: protocol.ValueInput_DESIRED, FormerOwner: owner, FormerKind: retentionKind,
		SchemaVersion: 1, DefinitionSha256: strings.Repeat("cd", 32)}
}

func main() {
	owner := &hclClaims{Provider: &backend.Provider{}}
	server := runtime.Server{Description: description(), Sessions: owner, Inspector: owner, Renderer: owner, Executor: owner, SQLAnalyzer: owner,
		ValueNormalizer: owner, SourceDecoder: owner, ValueConverter: owner, SourceEncoder: owner}
	if reportCountsEnabled() {
		server.ValueReporter = owner
	}
	err := runtime.Serve(server)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// description is the base fixture with the program's HCL claims, the Go
// claims beyond table scope, and source encoding.
func description() *protocol.Description {
	description := backend.Description()
	description.SemanticIdentity += "-hcl-claims"
	description.Features = append(description.Features, provider.HCLSourceFeature, provider.EncodeSourceFeature)
	engine := description.GetEngines()[0]
	engine.Features = append(engine.Features, provider.HCLSourceFeature, provider.EncodeSourceFeature)
	if sourceLimitsEnabled() {
		description.Features = append(description.Features, provider.SourceLimitsFeature)
		engine.Features = append(engine.Features, provider.SourceLimitsFeature)
		engine.GoHeaderKinds = []string{"retention"}
	}
	if readUnread() {
		engine.ValueModels = append(engine.ValueModels, legacyModels()...)
	}
	if os.Getenv("FIXTURE_SOURCE_GROUPS") == "1" {
		description.Features = append(description.Features, provider.EncodeGroupsFeature)
		engine.Features = append(engine.Features, provider.EncodeGroupsFeature)
	}
	if reportCountsEnabled() {
		description.Features = append(description.Features, provider.ReportCountsFeature)
		engine.Features = append(engine.Features, provider.ReportCountsFeature)
		for _, model := range engine.GetValueModels() {
			if model.GetKind() == retentionKind {
				engine.Reports = append(engine.Reports, retentionReport(model.GetRepresentation()))
			}
		}
		if omissionCountsEnabled() {
			description.Features = append(description.Features, provider.OmissionCountsFeature)
			engine.Features = append(engine.Features, provider.OmissionCountsFeature)
		}
	}
	if objectsRead() {
		description.Features = append(description.Features, provider.GoPlacementsFeature)
		engine.Features = append(engine.Features, provider.GoPlacementsFeature)
		engine.GoSourceDirectives = append(engine.GoSourceDirectives, objectDirective())
	}
	if os.Getenv("FIXTURE_RETENTION_PREDECESSOR") == "1" {
		engine.ModelPredecessors = append(engine.ModelPredecessors, proto.CloneOf(retentionPredecessor))
	}
	if os.Getenv("FIXTURE_RETENTION_OWN_PREDECESSOR") == "1" {
		description.Features = append(description.Features, provider.OwnPredecessorsFeature)
		engine.Features = append(engine.Features, provider.OwnPredecessorsFeature)
		engine.ModelPredecessors = append(engine.ModelPredecessors, ownRetentionPredecessor(description.GetProviderId()))
	}
	if len(engine.ModelPredecessors) != 0 {
		description.Features = append(description.Features, provider.ModelPredecessorsFeature)
		engine.Features = append(engine.Features, provider.ModelPredecessorsFeature)
	}
	engine.GoSourceDirectives = append(engine.GoSourceDirectives, backend.ScopedGoSourceDirectives()...)
	seconds := []*protocol.HCLSourceAttribute{{Name: "seconds", Kind: protocol.HCLSourceAttribute_TEXT}}
	models := []string{retentionKind}
	engine.HclSource = &protocol.HCLSourceDeclaration{HeaderKinds: []string{"retention"}, Blocks: []*protocol.HCLSourceBlock{
		{Site: protocol.HCLSourceBlock_TOP_LEVEL, Type: "retention", Naming: protocol.HCLSourceBlock_SCHEMA_AND_NAME, Attributes: seconds,
			Selector: "retention", Models: models},
		{Site: protocol.HCLSourceBlock_IN_TABLE, Type: "retention", Attributes: seconds, Selector: "retention", Models: models},
		{Site: protocol.HCLSourceBlock_INDEX_ATTRIBUTES, Type: "index", Attributes: []*protocol.HCLSourceAttribute{{Name: "retention_seconds", Kind: protocol.HCLSourceAttribute_TEXT}},
			Selector: "retention", Models: models, Inherited: []string{"type"}},
	}}
	return description
}

type hclClaims struct{ *backend.Provider }

// DecodeSource reads the program's HCL fragments and leaves every other
// format to the base fixture. Each fragment declares the retention of what it
// is about: the table a top-level block names, the table a block stands in,
// or the index whose attribute it is.
func (p *hclClaims) DecodeSource(ctx context.Context, request *protocol.DecodeSourceRequest) (*protocol.DecodedSource, error) {
	if request.GetDocuments()[0].GetFormat() != protocol.SourceDocument_HCL {
		result, err := p.Provider.DecodeSource(ctx, request)
		if err != nil {
			return nil, err
		}
		return decodeLimits(request, result)
	}
	result := &protocol.DecodedSource{Complete: true}
	for _, document := range request.GetDocuments() {
		decoded := &protocol.DecodedSourceDocument{Id: document.GetId(), Coverage: &protocol.ModelCoverage{Representation: protocol.ValueInput_DESIRED}}
		for _, model := range document.GetModels() {
			decoded.Coverage.Kinds = append(decoded.Coverage.Kinds, &protocol.ModelKindCoverage{Model: proto.CloneOf(model), Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}})
		}
		undescribed := make(map[string]bool)
		for _, limit := range document.GetLimits() {
			undescribed[limit.GetName()] = true
		}
		for _, fragment := range document.GetFragments() {
			value, err := p.retention(ctx, document, fragment)
			if err != nil {
				return nil, err
			}
			if owner := value.GetValue().GetValue().GetOwner(); owner.GetKind() == "table" && undescribed[owner.GetName()] {
				return nil, fmt.Errorf("the document leaves the retention of table %q undescribed and declares it", owner.GetName())
			}
			decoded.Fragments = append(decoded.Fragments, &protocol.DecodedSourceFragment{Id: fragment.GetId(), Values: []*protocol.SourceModelValue{value}})
			decoded.Coverage.Subjects = append(decoded.Coverage.Subjects, &protocol.ModelSubjectCoverage{Kind: retentionKind,
				Subject: proto.CloneOf(value.GetValue().GetValue().GetOwner()), NormalizedSubject: proto.CloneOf(value.GetValue().GetNormalizedOwner()),
				Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}})
		}
		result.Documents = append(result.Documents, decoded)
	}
	return decodeLimits(request, result)
}

// retention decodes one fragment's retention for what the fragment is about.
func (p *hclClaims) retention(ctx context.Context, document *protocol.SourceDocument, fragment *protocol.SourceFragment) (*protocol.SourceModelValue, error) {
	attributes, owner := fragment.GetValue().GetMapping(), fragment.GetSubject()
	switch fragment.GetHclBlock().GetSite() {
	case protocol.HCLSourceBlock_TOP_LEVEL:
		// The host sends the schema the block names, when it names one, and
		// the name as the labels.
		labels := fragment.GetBlock().GetLabels()
		owner = &protocol.Reference{Engine: "fixture", Kind: "table", Name: labels[len(labels)-1].GetValue()}
		if len(labels) == 2 {
			owner.Schema = labels[0].GetValue()
		}
		attributes = fragment.GetBlock().GetAttributes()
	case protocol.HCLSourceBlock_IN_TABLE:
		for _, binding := range document.GetBindings() {
			if binding.GetId() == fragment.GetBindingId() {
				owner = proto.CloneOf(binding.GetObject())
			}
		}
		attributes = fragment.GetBlock().GetAttributes()
	case protocol.HCLSourceBlock_INDEX_ATTRIBUTES:
		for _, entry := range fragment.GetInheritedAttributes().GetEntries() {
			if entry.GetKey() == "type" && strings.EqualFold(entry.GetValue().GetText(), "hash") {
				return nil, fmt.Errorf("a fixture retention needs an ordered index, and index %q is a hash index", owner.GetName())
			}
		}
	}
	fields := make(map[string]uint64)
	for _, entry := range attributes.GetEntries() {
		number, err := strconv.ParseUint(entry.GetValue().GetText(), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("retention %s requires an exact number", entry.GetKey())
		}
		fields["seconds"] = number
	}
	payload, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	model := backend.Description().GetEngines()[0].GetValueModels()[0]
	input := &protocol.ValueInput{Id: fragment.GetId(), Representation: protocol.ValueInput_DESIRED, Value: &protocol.Envelope{ProviderId: "example.org/fixture",
		Kind: retentionKind, SchemaVersion: model.GetSchemaVersion(), Encoding: model.GetEncoding(), DefinitionSha256: model.GetDefinitionSha256(), Owner: owner, Payload: payload}}
	normalized, err := p.NormalizeValues(ctx, &protocol.NormalizeValuesRequest{Engine: "fixture", Values: []*protocol.ValueInput{input}})
	if err != nil {
		return nil, err
	}
	return &protocol.SourceModelValue{Placement: protocol.SourceModelValue_FACET, Value: normalized.GetValues()[0],
		Source: &protocol.SourceTrace{DocumentId: document.GetId(), FragmentId: fragment.GetId(), Root: protocol.SourceTrace_CONTENT}}, nil
}

// EncodeSource writes each retention in HCL as the program reads it back: a
// table's as a retention block in the table, an index's as its
// retention_seconds attribute. A column's has no HCL spelling and is a loss.
func (p *hclClaims) EncodeSource(ctx context.Context, request *protocol.EncodeSourceRequest) (*protocol.EncodedSource, error) {
	if err := requireReadRegions(request); err != nil {
		return nil, err
	}
	if request.GetFormat() == protocol.SourceDocument_GO_ANNOTATIONS {
		encoded, err := encodeGo(request)
		if err == nil && slices.Contains(provider.HostFeatures(ctx), provider.GoPlacementsFeature) {
			placeObjects(encoded)
		}
		return encoded, err
	}
	if request.GetFormat() != protocol.SourceDocument_HCL {
		return nil, fmt.Errorf("the fixture writes HCL and Go annotations only")
	}
	claims := make(map[protocol.HCLSourceBlock_Site]*protocol.HCLSourceBlock)
	for _, block := range description().GetEngines()[0].GetHclSource().GetBlocks() {
		claims[block.GetSite()] = block
	}
	result := &protocol.EncodedSource{Complete: true}
	for _, value := range request.GetValues() {
		var seconds struct {
			Seconds uint64 `json:"seconds"`
		}
		if err := json.Unmarshal(value.GetValue().GetCanonicalProjection(), &seconds); err != nil {
			return nil, err
		}
		text := func(key string) *protocol.SourceMapping {
			return &protocol.SourceMapping{Entries: []*protocol.SourceEntry{{Key: key,
				Value: &protocol.SourceValue{Value: &protocol.SourceValue_Text{Text: strconv.FormatUint(seconds.Seconds, 10)}}}}}
		}
		owner := value.GetValue().GetValue().GetOwner()
		switch owner.GetKind() {
		case "table":
			claim := claims[protocol.HCLSourceBlock_IN_TABLE]
			result.Fragments = append(result.Fragments, &protocol.EncodedFragment{ValueIds: []string{value.GetValue().GetId()}, Placement: protocol.EncodedFragment_WITHIN_TABLE,
				Fragment: &protocol.SourceFragment{Id: strconv.Itoa(len(result.Fragments)), HclBlock: claim, Selector: claim.GetSelector(), BindingId: value.GetBindingId(),
					Content: &protocol.SourceFragment_Block{Block: &protocol.SourceBlock{Type: claim.GetType(), Attributes: text("seconds")}}}})
		case "index":
			claim := claims[protocol.HCLSourceBlock_INDEX_ATTRIBUTES]
			result.Fragments = append(result.Fragments, &protocol.EncodedFragment{ValueIds: []string{value.GetValue().GetId()},
				Fragment: &protocol.SourceFragment{Id: strconv.Itoa(len(result.Fragments)), HclBlock: claim, Selector: claim.GetSelector(), BindingId: value.GetBindingId(),
					Subject: proto.CloneOf(owner),
					Content: &protocol.SourceFragment_Value{Value: &protocol.SourceValue{Value: &protocol.SourceValue_Mapping{Mapping: text("retention_seconds")}}}}})
		default:
			result.Losses = append(result.Losses, &protocol.EncodeLoss{ValueId: value.GetValue().GetId(), Message: "the retention of " + owner.GetKind() + " " +
				strconv.Quote(owner.GetName()) + " has no HCL spelling"})
		}
	}
	return encodeLimits(request, result)
}

// encodeGo writes each retention as a Go annotation the program reads back: a
// table's with its own ptah:fixture:retention directive, a column's and an
// index's as the seconds attribute of the frontend's field and index
// directives. An INTEGER column is an int64 field. A retention object is a
// directive of the document.
func encodeGo(request *protocol.EncodeSourceRequest) (*protocol.EncodedSource, error) {
	claims := make(map[string]*protocol.GoSourceDirective)
	for _, claim := range description().GetEngines()[0].GetGoSourceDirectives() {
		claims[claim.GetDirective()] = claim
	}
	directives := map[string]string{"table": "ptah:fixture:retention", "column": "ptah:schema:field", "index": "ptah:schema:index"}
	result := &protocol.EncodedSource{Complete: true}
	for _, value := range request.GetValues() {
		var seconds struct {
			Seconds uint64 `json:"seconds"`
		}
		if err := json.Unmarshal(value.GetValue().GetCanonicalProjection(), &seconds); err != nil {
			return nil, err
		}
		owner := value.GetValue().GetValue().GetOwner()
		if owner.GetKind() == retentionKind {
			result.Fragments = append(result.Fragments, encodeObject(strconv.Itoa(len(result.Fragments)), value.GetValue().GetId(), owner.GetName(), seconds.Seconds))
			continue
		}
		claim := claims[directives[owner.GetKind()]]
		if claim == nil {
			result.Losses = append(result.Losses, &protocol.EncodeLoss{ValueId: value.GetValue().GetId(), Message: "the retention of " + owner.GetKind() + " " +
				strconv.Quote(owner.GetName()) + " has no Go spelling"})
			continue
		}
		fragment := &protocol.SourceFragment{Id: strconv.Itoa(len(result.Fragments)), GoDirective: claim, Selector: claim.GetSelector(), BindingId: value.GetBindingId(),
			Content: &protocol.SourceFragment_Value{Value: &protocol.SourceValue{Value: &protocol.SourceValue_Mapping{Mapping: &protocol.SourceMapping{Entries: []*protocol.SourceEntry{
				{Key: "seconds", Value: &protocol.SourceValue{Value: &protocol.SourceValue_Text{Text: strconv.FormatUint(seconds.Seconds, 10)}}}}}}}}}
		if owner.GetKind() != "table" {
			fragment.Subject = proto.CloneOf(owner)
		}
		result.Fragments = append(result.Fragments, &protocol.EncodedFragment{Fragment: fragment, ValueIds: []string{value.GetValue().GetId()}})
	}
	for _, column := range request.GetColumns() {
		if strings.EqualFold(column.GetType(), "INTEGER") {
			result.FieldTypes = append(result.FieldTypes, &protocol.EncodedFieldType{BindingId: column.GetBindingId(), Column: column.GetName(), GoType: "int64"})
		}
	}
	return encodeLimits(request, result)
}
