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

// Operations a change and a unit of the engine make.
const (
	opCreate = "create"
	opResize = "resize"
	opDrop   = "drop"
)

// payload is every field a collection value holds in some representation:
// the operation, the capacity it leaves, in a change the capacity it finds,
// and the instance of the collection an observed value is and a resize or a
// drop expects. Which fields a representation takes is checked by fields.
type payload struct {
	Op       string `json:"op,omitempty"`
	Capacity *int64 `json:"capacity,omitempty"`
	Before   *int64 `json:"before,omitempty"`
	Instance string `json:"instance,omitempty"`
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
	valid := func(capacity *int64) bool { return capacity != nil && *capacity >= 0 }
	switch representation {
	case protocol.ValueInput_DESIRED, protocol.ValueInput_OBSERVED:
		if p.Op != "" || p.Before != nil || !valid(p.Capacity) || (representation == protocol.ValueInput_DESIRED && p.Instance != "") {
			return errors.New("a collection holds its capacity, and an observed one the instance the store created")
		}
	case protocol.ValueInput_OPERATION:
		switch {
		case p.Before != nil:
		case p.Op == opCreate && valid(p.Capacity) && p.Instance == "", p.Op == opResize && valid(p.Capacity), p.Op == opDrop && p.Capacity == nil:
			return nil
		}
		return errors.New("an operation creates a collection of a capacity, resizes one, or drops one")
	case protocol.ValueInput_CHANGE:
		switch {
		case p.Op == opCreate && valid(p.Capacity) && p.Before == nil && p.Instance == "", p.Op == opResize && valid(p.Capacity) && valid(p.Before),
			p.Op == opDrop && p.Capacity == nil && valid(p.Before):
			return nil
		}
		return errors.New("a change creates a collection of a capacity, resizes one from a capacity, or drops one of a capacity")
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
		return 0, fmt.Errorf("a capacity is a whole number from 0 to %d, and %s is not", int64(^uint64(0)>>1), text)
	}
	return number.Num().Int64(), nil
}

// collectionOwner is the identity of the collection a schema and a name
// name.
func collectionOwner(schema, name string) *protocol.Reference {
	return &protocol.Reference{Engine: engineID, Kind: collectionKind, Schema: schema, Name: name}
}

// envelope is a collection value of a kind and representation.
func envelope(kind string, representation protocol.ValueInput_Representation, owner *protocol.Reference, value payload) *protocol.Envelope {
	model := modelOf(kind, representation)
	return &protocol.Envelope{ProviderId: providerID, Kind: kind, SchemaVersion: model.GetSchemaVersion(), Encoding: model.GetEncoding(),
		DefinitionSha256: model.GetDefinitionSha256(), Owner: proto.CloneOf(owner), Payload: value.canonical()}
}

// impactOf is the effect of an operation or a change on what a collection
// holds.
func impactOf(op string) (protocol.ChangeSemantics_Impact, string) {
	switch op {
	case opCreate:
		return protocol.ChangeSemantics_ADDITIVE, "a collection create adds an empty collection"
	case opResize:
		return protocol.ChangeSemantics_BEHAVIORAL, "a collection resize changes how many documents the collection holds"
	default:
		return protocol.ChangeSemantics_DESTRUCTIVE, "a collection drop deletes its documents"
	}
}

// normalized is a value of the engine as NormalizeValues returns it.
func normalized(id string, representation protocol.ValueInput_Representation, value *protocol.Envelope) (*protocol.NormalizedValue, error) {
	model := modelOf(value.GetKind(), representation)
	if value.GetProviderId() != providerID || value.GetEncoding() != model.GetEncoding() || value.GetSchemaVersion() != model.GetSchemaVersion() ||
		value.GetDefinitionSha256() != model.GetDefinitionSha256() || len(value.GetRequiredFeatures()) != 0 {
		return nil, errors.New("the engine normalizes its own models of schema version 1 in JSON only")
	}
	decoded, err := decodePayload(representation, value.GetPayload())
	if err != nil {
		return nil, err
	}
	result := &protocol.NormalizedValue{Id: id, Value: proto.CloneOf(value), NormalizedOwner: proto.CloneOf(value.GetOwner()),
		CanonicalFormat: model.GetCanonicalFormat(), CanonicalProjection: decoded.canonical()}
	impact, reason := impactOf(decoded.Op)
	switch representation {
	case protocol.ValueInput_OPERATION:
		result.OperationSemantics = &protocol.OperationSemantics{Impact: impact, Reason: reason,
			Access: protocol.ChangeSemantics_UNCHANGED, AccessReason: "the engine has no privileges"}
	case protocol.ValueInput_CHANGE:
		result.ChangeSemantics = &protocol.ChangeSemantics{Impact: impact, Reason: reason, Access: protocol.ChangeSemantics_UNCHANGED,
			AccessReason: "the engine has no privileges", ReplacesOwner: new(false), RemovesState: new(decoded.Op == opDrop)}
	}
	return result, nil
}

func (o *documentOwner) NormalizeValues(ctx context.Context, request *protocol.NormalizeValuesRequest) (*protocol.NormalizedValues, error) {
	result := &protocol.NormalizedValues{Complete: true}
	for _, input := range request.GetValues() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		kind := input.GetValue().GetKind()
		if kind != collectionKind && kind != changeKind || (kind == changeKind) != (input.GetRepresentation() == protocol.ValueInput_CHANGE) {
			return nil, errors.New("the engine normalizes collections and their changes only")
		}
		value, err := normalized(input.GetId(), input.GetRepresentation(), input.GetValue())
		if err != nil {
			return nil, err
		}
		result.Values = append(result.Values, value)
	}
	return result, nil
}

// ConvertValues converts collections between their desired and observed
// representations, which hold the same capacity.
func (o *documentOwner) ConvertValues(ctx context.Context, request *protocol.ConvertValuesRequest) (*protocol.NormalizedValues, error) {
	if request.GetFrom() != protocol.ValueInput_OBSERVED || request.GetTo() != protocol.ValueInput_DESIRED {
		return nil, errors.New("the docfix engine converts observed values to desired ones only")
	}
	result := &protocol.NormalizedValues{Complete: true}
	for _, source := range request.GetValues() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if source.GetValue().GetKind() != collectionKind {
			return nil, errors.New("the engine converts collections only")
		}
		value, err := decodePayload(request.GetFrom(), source.GetValue().GetPayload())
		if err != nil {
			return nil, err
		}
		value.Instance = ""
		converted, err := normalized(source.GetId(), request.GetTo(), envelope(collectionKind, request.GetTo(), source.GetValue().GetOwner(), value))
		if err != nil {
			return nil, err
		}
		result.Values = append(result.Values, converted)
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
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			value, err := decodeCollection(document, fragment)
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

func decodeCollection(document *protocol.SourceDocument, fragment *protocol.SourceFragment) (*protocol.SourceModelValue, error) {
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
		return nil, fmt.Errorf("collection %s needs its capacity", name)
	}
	value, err := normalized(fragment.GetId(), protocol.ValueInput_DESIRED,
		envelope(collectionKind, protocol.ValueInput_DESIRED, collectionOwner(schema, name), payload{Capacity: capacity}))
	if err != nil {
		return nil, err
	}
	return &protocol.SourceModelValue{Placement: protocol.SourceModelValue_NATIVE_OBJECT, Value: value,
		Source: &protocol.SourceTrace{DocumentId: document.GetId(), FragmentId: fragment.GetId(), Root: protocol.SourceTrace_CONTENT}}, nil
}

// Inspect reads every collection of the database as a native object. The
// engine has no table, and its snapshot holds none.
func (o *documentOwner) Inspect(ctx context.Context, request *protocol.InspectRequest) (*protocol.Schema, error) {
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
	// The read knows every collection of its own store, in every schema, and
	// nothing of another store. An engine that selects collections reports
	// each in the store; one that does not reports it as a declaration names
	// it, in no store.
	database := &protocol.NamespaceComponent{Source: s.path, Normalized: s.path}
	snapshot := &protocol.Schema{Complete: true, Engine: engineID, TargetFeatures: o.engineFeatures(), Coverage: &protocol.ModelCoverage{Representation: protocol.ValueInput_OBSERVED,
		Kinds: []*protocol.ModelKindCoverage{{Model: modelOf(collectionKind, protocol.ValueInput_OBSERVED),
			Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_UNINSPECTED, Reason: "the read knows the collections of its own store alone"},
			Regions: []*protocol.ModelNamespaceKnowledge{{Scope: &protocol.ModelNamespace{Database: database},
				Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}}}}}}}
	for _, stored := range current.collections() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		owner := collectionOwner(stored.Schema, stored.Name)
		if o.selected {
			owner.Database = s.path
		}
		snapshot.NativeObjects = append(snapshot.NativeObjects, envelope(collectionKind, protocol.ValueInput_OBSERVED, owner,
			payload{Capacity: &stored.Capacity, Instance: stored.Instance}))
		snapshot.Coverage.Subjects = append(snapshot.Coverage.Subjects, &protocol.ModelSubjectCoverage{Kind: collectionKind, Subject: proto.CloneOf(owner),
			NormalizedSubject: proto.CloneOf(owner), Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}})
	}
	return snapshot, nil
}

// Render turns each native operation into a native unit: the operation's
// value, which carries its preconditions. A unit of the ANY form keeps the
// instance a resize or a drop expects, so it applies only to the collection
// it was planned against. A unit of the FILE form, which a migration file
// holds, leaves the instance out: it applies to the collection of its schema
// and name in any store at the plan's version. A change of pinnedName has no
// FILE form.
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
			if native.GetOwner().GetName() == pinnedName {
				return &protocol.RenderResult{Refusal: &protocol.RenderRefusal{ChangeId: change.GetId(), Reason: protocol.RenderRefusal_NO_FILE_FORM,
					Message: "the store changes collection " + pinnedName + " only as the instance the plan read"}}, nil
			}
			value.Instance = ""
			native.Payload = value.canonical()
		}
		result.Units = append(result.Units, &protocol.Unit{ChangeId: change.GetId(), Body: &protocol.Unit_Native{Native: native}})
	}
	return result, nil
}

// record finds the record of a subject in a comparison state.
func record(state *protocol.ComparisonState, subject *protocol.ComparisonRecord) *protocol.ComparisonRecord {
	for _, candidate := range state.GetRecords() {
		if candidate.GetValue() != nil && candidate.GetKind() == subject.GetKind() && provider.CompareIdentities(candidate.GetSubject(), subject.GetSubject()) == 0 {
			return candidate
		}
	}
	return nil
}

// instanceIn reads the instance of an observed record.
func instanceIn(found *protocol.ComparisonRecord) (string, error) {
	value, err := decodePayload(protocol.ValueInput_OBSERVED, found.GetValue().GetValue().GetPayload())
	return value.Instance, err
}

// capacityIn reads the capacity of a desired or observed record.
func capacityIn(representation protocol.ValueInput_Representation, found *protocol.ComparisonRecord) (int64, error) {
	value, err := decodePayload(representation, found.GetValue().GetValue().GetPayload())
	if err != nil {
		return 0, err
	}
	return *value.Capacity, nil
}

// change is a compared change of a collection the record names.
func change(id string, found *protocol.ComparisonRecord, value payload) (*protocol.ComparedChange, error) {
	owner := found.GetValue().GetValue().GetOwner()
	normalizedChange, err := normalized(id, protocol.ValueInput_CHANGE,
		envelope(changeKind, protocol.ValueInput_CHANGE, collectionOwner(owner.GetSchema(), owner.GetName()), value))
	if err != nil {
		return nil, err
	}
	return &protocol.ComparedChange{Kind: found.GetKind(), Subject: proto.CloneOf(found.GetSubject()), Value: normalizedChange}, nil
}

// CompareModels compares the declared collections with the stored ones: a
// collection only declared is created, one only stored is dropped, and one
// of another capacity is resized.
func (o *documentOwner) CompareModels(ctx context.Context, request *protocol.CompareModelsRequest) (*protocol.ComparedModels, error) {
	result := &protocol.ComparedModels{Complete: true, Desired: proto.CloneOf(request.GetDesired())}
	for _, desired := range request.GetDesired().GetRecords() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if desired.GetValue() == nil {
			continue
		}
		after, err := capacityIn(protocol.ValueInput_DESIRED, desired)
		if err != nil {
			return nil, err
		}
		id := "change/" + strconv.Itoa(len(result.Changes))
		current := record(request.GetCurrent(), desired)
		if current == nil {
			created, err := change(id, desired, payload{Op: opCreate, Capacity: &after})
			if err != nil {
				return nil, err
			}
			result.Changes = append(result.Changes, created)
			continue
		}
		before, err := capacityIn(protocol.ValueInput_OBSERVED, current)
		if err != nil {
			return nil, err
		}
		if before == after {
			continue
		}
		instance, err := instanceIn(current)
		if err != nil {
			return nil, err
		}
		resized, err := change(id, desired, payload{Op: opResize, Capacity: &after, Before: &before, Instance: instance})
		if err != nil {
			return nil, err
		}
		result.Changes = append(result.Changes, resized)
	}
	for _, current := range request.GetCurrent().GetRecords() {
		if current.GetValue() == nil || record(request.GetDesired(), current) != nil {
			continue
		}
		before, err := capacityIn(protocol.ValueInput_OBSERVED, current)
		if err != nil {
			return nil, err
		}
		instance, err := instanceIn(current)
		if err != nil {
			return nil, err
		}
		dropped, err := change("change/"+strconv.Itoa(len(result.Changes)), current, payload{Op: opDrop, Before: &before, Instance: instance})
		if err != nil {
			return nil, err
		}
		result.Changes = append(result.Changes, dropped)
	}
	return result, nil
}

// effectOf is what an operation does to its collection.
func effectOf(op string) protocol.PlanningEffect_Action {
	switch op {
	case opCreate:
		return protocol.PlanningEffect_CREATE
	case opResize:
		return protocol.PlanningEffect_ALTER
	default:
		return protocol.PlanningEffect_DROP
	}
}

// PlanFeatures plans each change as one operation: the change's operation,
// the capacity it leaves, and the instance a resize or a drop expects.
func (o *documentOwner) PlanFeatures(ctx context.Context, request *protocol.PlanFeaturesRequest) (*protocol.PlannedFeatures, error) {
	contribution := &protocol.PlanningContribution{Owner: providerID}
	result := &protocol.PlannedFeatures{Complete: true}
	for i, planned := range request.GetChanges() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		value, err := decodePayload(protocol.ValueInput_CHANGE, planned.GetValue().GetValue().GetPayload())
		if err != nil {
			return nil, err
		}
		name := "collection/" + strconv.Itoa(i)
		owner := planned.GetValue().GetValue().GetOwner()
		operation, err := normalized(name, protocol.ValueInput_OPERATION, envelope(collectionKind, protocol.ValueInput_OPERATION,
			collectionOwner(owner.GetSchema(), owner.GetName()), payload{Op: value.Op, Capacity: value.Capacity, Instance: value.Instance}))
		if err != nil {
			return nil, err
		}
		id := &protocol.StepIdentity{Owner: providerID, Name: name}
		contribution.Steps = append(contribution.Steps, &protocol.PlanningStep{Id: id,
			Operation: &protocol.PlanningOperation{Value: operation, Role: protocol.NativeOperation_STATEMENT},
			Metadata: &protocol.PlanningMetadata{Transaction: protocol.PlanningMetadata_ALLOWED, Impact: operation.GetOperationSemantics().GetImpact(),
				Reason:  operation.GetOperationSemantics().GetReason(),
				Effects: []*protocol.PlanningEffect{{Subject: proto.CloneOf(planned.GetSubject()), Action: effectOf(value.Op)}}}})
		result.Changes = append(result.Changes, &protocol.PlanningReceipt{Subject: proto.CloneOf(planned.GetSubject()), Kind: changeKind,
			Strategy: "Run the collection " + value.Op, Steps: []*protocol.StepIdentity{proto.CloneOf(id)}})
	}
	if len(contribution.Steps) > 0 {
		result.Contributions = append(result.Contributions, contribution)
	}
	return result, nil
}

// ReverseChanges undoes each change: a create by a drop, a resize by a
// resize back of the same instance, and a drop by a create of the capacity
// the drop found. The instance a create makes is unknown until it runs, so
// the drop that undoes it expects none. A drop deletes the documents, so its
// reverse names that limitation.
func (o *documentOwner) ReverseChanges(ctx context.Context, request *protocol.ReverseChangesRequest) (*protocol.ReversedChanges, error) {
	result := &protocol.ReversedChanges{Complete: true}
	for i, forward := range request.GetChanges() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		value, err := decodePayload(protocol.ValueInput_CHANGE, forward.GetValue().GetValue().GetPayload())
		if err != nil {
			return nil, err
		}
		owner := forward.GetValue().GetValue().GetOwner()
		owner = collectionOwner(owner.GetSchema(), owner.GetName())
		reversed := &protocol.ReversedChange{Subject: proto.CloneOf(forward.GetSubject()), Strategy: "Undo the collection " + value.Op}
		var reverse payload
		state := &protocol.ForwardState{Placement: protocol.ForwardState_OBJECT, Kind: collectionKind}
		switch value.Op {
		case opCreate:
			reverse = payload{Op: opDrop, Before: value.Capacity}
		case opResize:
			reverse = payload{Op: opResize, Capacity: value.Before, Before: value.Capacity, Instance: value.Instance}
		default:
			reverse = payload{Op: opCreate, Capacity: value.Before}
			reversed.Limitations = []string{"the rollback creates the collection empty: the documents the drop deleted are not restored"}
		}
		if value.Op != opDrop {
			state.Value, err = normalized("forward/"+strconv.Itoa(i), protocol.ValueInput_OBSERVED,
				envelope(collectionKind, protocol.ValueInput_OBSERVED, owner, payload{Capacity: value.Capacity, Instance: value.Instance}))
			if err != nil {
				return nil, err
			}
		}
		reversed.ForwardState = []*protocol.ForwardState{state}
		reversed.Value, err = normalized(forward.GetValue().GetId(), protocol.ValueInput_CHANGE, envelope(changeKind, protocol.ValueInput_CHANGE, owner, reverse))
		if err != nil {
			return nil, err
		}
		result.Changes = append(result.Changes, reversed)
	}
	return result, nil
}

var (
	_ provider.ValueNormalizer = (*documentOwner)(nil)
	_ provider.ValueConverter  = (*documentOwner)(nil)
	_ provider.SourceDecoder   = (*documentOwner)(nil)
	_ provider.Inspector       = (*documentOwner)(nil)
	_ provider.Renderer        = (*documentOwner)(nil)
	_ provider.ModelComparer   = (*documentOwner)(nil)
	_ provider.FeaturePlanner  = (*documentOwner)(nil)
	_ provider.ChangeReverser  = (*documentOwner)(nil)
)
