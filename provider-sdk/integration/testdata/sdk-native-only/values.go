package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strconv"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// Operations a unit of the engine runs.
const (
	opCreate = "create"
	opResize = "resize"
	opDrop   = "drop"
)

// payload is every field a collection value holds in some representation.
// Which fields a representation takes is checked by fields.
type payload struct {
	Op       string `json:"op,omitempty"`
	Capacity *int64 `json:"capacity,omitempty"`
	// UUID is the instance an observed collection is, and the instance an
	// operation expects. The operation's expectation is its precondition:
	// Execute rechecks it and applies nothing when it no longer holds.
	UUID string `json:"uuid,omitempty"`
}

// decodePayload reads a payload strictly: an unknown field, a second value
// and a field the representation does not take are refused.
func decodePayload(representation protocol.ValueInput_Representation, raw []byte) (payload, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var value payload
	if err := decoder.Decode(&value); err != nil {
		return payload{}, errors.New("a collection payload is a JSON object of known fields")
	}
	if decoder.More() {
		return payload{}, errors.New("a collection payload is one JSON object")
	}
	return value, value.fields(representation)
}

func (p payload) fields(representation protocol.ValueInput_Representation) error {
	validCapacity := p.Capacity != nil && *p.Capacity >= 0
	switch representation {
	case protocol.ValueInput_DESIRED:
		if p.Op != "" || p.UUID != "" || !validCapacity {
			return errors.New("a desired collection holds its capacity alone")
		}
	case protocol.ValueInput_OBSERVED:
		if p.Op != "" || p.UUID == "" || !validCapacity {
			return errors.New("an observed collection holds its capacity and its UUID")
		}
	case protocol.ValueInput_OPERATION:
		switch {
		case p.Op == opCreate && validCapacity && p.UUID == "":
		case p.Op == opResize && validCapacity:
		case p.Op == opDrop && p.Capacity == nil:
		default:
			return errors.New("an operation creates a collection of a capacity, resizes one, or drops one")
		}
	default:
		return errors.New("the engine has no collection model of that representation")
	}
	return nil
}

// canonical is the payload's canonical JSON: its fields in declaration order,
// with no insignificant space.
func (p payload) canonical() []byte {
	encoded, err := json.Marshal(p)
	if err != nil {
		panic(err) // A payload of strings and integers always encodes.
	}
	return encoded
}

// capacityOf reads an exact decimal number as a whole capacity. The host sends
// the HCL number's exact text, such as 1e3 or 1000.0 for one thousand.
func capacityOf(text string) (int64, error) {
	number, ok := new(big.Rat).SetString(text)
	if !ok || !number.IsInt() || number.Sign() < 0 || !number.Num().IsInt64() {
		return 0, fmt.Errorf("a capacity is a whole number from 0 to %d", int64(^uint64(0)>>1))
	}
	return number.Num().Int64(), nil
}

// collectionOwner is the identity of the collection a schema and a name
// name.
func collectionOwner(schema, name string) *protocol.Reference {
	return &protocol.Reference{Engine: engineID, Kind: collectionKind, Schema: schema, Name: name}
}

// envelope is a collection value of a representation.
func envelope(representation protocol.ValueInput_Representation, owner *protocol.Reference, value payload) *protocol.Envelope {
	model := collectionModels()[representationIndex(representation)]
	return &protocol.Envelope{ProviderId: providerID, Kind: collectionKind, SchemaVersion: model.GetSchemaVersion(), Encoding: model.GetEncoding(),
		DefinitionSha256: model.GetDefinitionSha256(), Owner: proto.CloneOf(owner), Payload: value.canonical()}
}

func representationIndex(representation protocol.ValueInput_Representation) int {
	switch representation {
	case protocol.ValueInput_OBSERVED:
		return 1
	case protocol.ValueInput_OPERATION:
		return 2
	default:
		return 0
	}
}

// semantics are an operation's effects, which the host reads to classify
// a plan.
func semantics(op string) *protocol.OperationSemantics {
	impact := map[string]protocol.ChangeSemantics_Impact{opCreate: protocol.ChangeSemantics_ADDITIVE, opResize: protocol.ChangeSemantics_BEHAVIORAL,
		opDrop: protocol.ChangeSemantics_DESTRUCTIVE}[op]
	return &protocol.OperationSemantics{Impact: impact, Reason: "a collection " + op + " changes what the collection holds",
		Access: protocol.ChangeSemantics_UNCHANGED, AccessReason: "the engine has no privileges"}
}

func (o *documentOwner) NormalizeValues(ctx context.Context, request *protocol.NormalizeValuesRequest) (*protocol.NormalizedValues, error) {
	result := &protocol.NormalizedValues{Complete: true}
	for _, input := range request.GetValues() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		value := input.GetValue()
		if value.GetKind() != collectionKind || value.GetEncoding() != "json" || value.GetSchemaVersion() != 1 || len(value.GetRequiredFeatures()) != 0 {
			return nil, errors.New("the engine normalizes collections of schema version 1 in JSON only")
		}
		decoded, err := decodePayload(input.GetRepresentation(), value.GetPayload())
		if err != nil {
			return nil, err
		}
		normalized := &protocol.NormalizedValue{Id: input.GetId(), Value: proto.CloneOf(value), NormalizedOwner: proto.CloneOf(value.GetOwner()),
			CanonicalFormat: canonicalFormat, CanonicalProjection: decoded.canonical()}
		if input.GetRepresentation() == protocol.ValueInput_OPERATION {
			normalized.OperationSemantics = semantics(decoded.Op)
		}
		result.Values = append(result.Values, normalized)
	}
	return result, nil
}

// DecodeSource reads collection blocks: one label names the collection, two
// name its schema and the collection, and capacity is an HCL number.
func (o *documentOwner) DecodeSource(ctx context.Context, request *protocol.DecodeSourceRequest) (*protocol.DecodedSource, error) {
	result := &protocol.DecodedSource{Complete: true}
	for _, document := range request.GetDocuments() {
		decoded := &protocol.DecodedSourceDocument{Id: document.GetId(), Coverage: &protocol.ModelCoverage{Representation: protocol.ValueInput_DESIRED}}
		for _, model := range document.GetModels() {
			decoded.Coverage.Kinds = append(decoded.Coverage.Kinds, &protocol.ModelKindCoverage{Model: proto.CloneOf(model),
				Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}})
		}
		for _, fragment := range document.GetFragments() {
			value, err := o.decodeCollection(ctx, request, document, fragment)
			if err != nil {
				return nil, err
			}
			decoded.Fragments = append(decoded.Fragments, &protocol.DecodedSourceFragment{Id: fragment.GetId(), Values: []*protocol.SourceModelValue{value}})
			decoded.Coverage.Subjects = append(decoded.Coverage.Subjects, &protocol.ModelSubjectCoverage{Kind: collectionKind,
				Subject: proto.CloneOf(value.GetValue().GetValue().GetOwner()), NormalizedSubject: proto.CloneOf(value.GetValue().GetNormalizedOwner()),
				Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}})
		}
		result.Documents = append(result.Documents, decoded)
	}
	return result, nil
}

func (o *documentOwner) decodeCollection(ctx context.Context, request *protocol.DecodeSourceRequest, document *protocol.SourceDocument,
	fragment *protocol.SourceFragment,
) (*protocol.SourceModelValue, error) {
	block := fragment.GetBlock()
	if block.GetType() != "collection" || len(block.GetChildren()) != 0 {
		return nil, errors.New("the engine reads collection blocks only")
	}
	var schema, name string
	switch labels := block.GetLabels(); len(labels) {
	case 1:
		name = labels[0].GetValue()
	case 2:
		schema, name = labels[0].GetValue(), labels[1].GetValue()
	default:
		return nil, errors.New("a collection block names its collection")
	}
	var capacity *int64
	for _, entry := range block.GetAttributes().GetEntries() {
		number, ok := entry.GetValue().GetValue().(*protocol.SourceValue_Number)
		if entry.GetKey() != "capacity" || !ok {
			return nil, errors.New("a collection block holds its capacity as a number")
		}
		value, err := capacityOf(number.Number)
		if err != nil {
			return nil, err
		}
		capacity = &value
	}
	if capacity == nil {
		return nil, errors.New("a collection block needs its capacity")
	}
	input := &protocol.ValueInput{Id: fragment.GetId(), Representation: protocol.ValueInput_DESIRED,
		Value: envelope(protocol.ValueInput_DESIRED, collectionOwner(schema, name), payload{Capacity: capacity})}
	normalized, err := o.NormalizeValues(ctx, &protocol.NormalizeValuesRequest{Engine: request.GetEngine(), TargetFeatures: request.GetTargetFeatures(),
		Values: []*protocol.ValueInput{input}})
	if err != nil {
		return nil, err
	}
	return &protocol.SourceModelValue{Placement: protocol.SourceModelValue_NATIVE_OBJECT, Value: normalized.GetValues()[0],
		Source: &protocol.SourceTrace{DocumentId: document.GetId(), FragmentId: fragment.GetId(), Root: protocol.SourceTrace_CONTENT}}, nil
}

// Inspect reads every collection of the database as a native object. The
// engine has no table, and its snapshot holds none.
func (o *documentOwner) Inspect(ctx context.Context, request *protocol.InspectRequest) (*protocol.Schema, error) {
	if len(request.GetSchemas()) != 0 {
		return nil, errors.New("the engine reads a whole database")
	}
	o.mu.Lock()
	s, err := o.lookup(request.GetSessionId())
	var current *state
	if err == nil {
		current, _, err = s.view(s.active)
	}
	o.mu.Unlock()
	if err != nil {
		return nil, err
	}
	snapshot := &protocol.Schema{Complete: true, Engine: engineID, Coverage: &protocol.ModelCoverage{Representation: protocol.ValueInput_OBSERVED,
		Kinds: []*protocol.ModelKindCoverage{{Model: collectionModels()[1], Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}}}}}
	for _, stored := range current.collections() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		capacity, err := strconv.ParseInt(stored.Capacity, 10, 64)
		if err != nil {
			return nil, errors.New("the database holds a collection this engine did not write")
		}
		owner := collectionOwner(stored.Schema, stored.Name)
		snapshot.NativeObjects = append(snapshot.NativeObjects, envelope(protocol.ValueInput_OBSERVED, owner, payload{Capacity: &capacity, UUID: stored.UUID}))
		snapshot.Coverage.Subjects = append(snapshot.Coverage.Subjects, &protocol.ModelSubjectCoverage{Kind: collectionKind, Subject: proto.CloneOf(owner),
			NormalizedSubject: proto.CloneOf(owner), Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}})
	}
	return snapshot, nil
}

// Render turns each native operation into a native unit: the operation's
// value, which carries its preconditions. A unit of the ANY form keeps the
// UUID the operation expects, so it applies only to the collection instance
// it was planned against. A unit of the FILE form, which a migration file
// holds, leaves the UUID out: it applies to the collection of its schema and
// name on any database at the plan's version.
func (o *documentOwner) Render(_ context.Context, request *protocol.RenderRequest) (*protocol.RenderResult, error) {
	result := &protocol.RenderResult{Complete: true}
	for _, change := range request.GetChanges() {
		operation := change.GetNative()
		if operation == nil || operation.GetRole() != protocol.NativeOperation_STATEMENT {
			return nil, errors.New("the engine renders native collection operations only")
		}
		value, err := decodePayload(protocol.ValueInput_OPERATION, operation.GetValue().GetValue().GetPayload())
		if err != nil {
			return nil, err
		}
		native := proto.CloneOf(operation.GetValue().GetValue())
		if request.GetForm() == protocol.RenderRequest_FILE {
			value.UUID = ""
			native.Payload = value.canonical()
		}
		result.Units = append(result.Units, &protocol.Unit{ChangeId: change.GetId(), Body: &protocol.Unit_Native{Native: native}})
	}
	return result, nil
}

var (
	_ provider.ValueNormalizer = (*documentOwner)(nil)
	_ provider.SourceDecoder   = (*documentOwner)(nil)
	_ provider.Inspector       = (*documentOwner)(nil)
	_ provider.Renderer        = (*documentOwner)(nil)
)
