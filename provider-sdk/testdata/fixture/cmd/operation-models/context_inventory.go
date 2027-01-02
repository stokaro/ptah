package main

import (
	"context"
	"fmt"
	"os"
	"slices"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// readsContextInventory reports FIXTURE_CONTEXT_INVENTORY=true: the database
// holds the dependent object elsewhere.reader, which reads every table of it.
// A filtered read leaves the object out of its scope and carries it as the
// planning context (contract 25.11), so a plan that drops a table refuses.
func readsContextInventory() bool { return os.Getenv("FIXTURE_CONTEXT_INVENTORY") == "true" }

// outlinesTables reports FIXTURE_TABLE_OUTLINES=true: the object service reads
// the outline of each table in place of its whole capture (contract 25.27).
func outlinesTables() bool { return os.Getenv("FIXTURE_TABLE_OUTLINES") == "true" }

// configureContextInputs has the object service take what the two variables
// select, and returns the observed model of its objects.
func configureContextInputs(description *protocol.Description) *protocol.ValueModel {
	engine := description.Engines[0]
	add := func(feature string) {
		description.Features = append(description.Features, feature)
		engine.Features = append(engine.Features, feature)
	}
	if readsContextInventory() {
		description.SemanticIdentity += "-context-inventory"
		add(provider.PlanningContextInventoryFeature)
	}
	if outlinesTables() {
		description.SemanticIdentity += "-table-outlines"
		add(provider.TableOutlinesFeature)
		engine.Planning[len(engine.Planning)-1].Tables = protocol.PlanningTables_PLANNING_TABLES_OUTLINED
	}
	for _, model := range engine.GetValueModels() {
		if model.GetKind() == contextObjectKind && model.GetRepresentation() == protocol.ValueInput_OBSERVED {
			return model
		}
	}
	return nil
}

// contextReads are the features of a read that carries the planning context,
// for a host that lists it.
func contextReads(ctx context.Context, features []string) []string {
	if !readsContextInventory() || !slices.Contains(provider.HostFeatures(ctx), provider.PlanningContextInventoryFeature) {
		return features
	}
	return append(slices.Clone(features), provider.PlanningObjectContextFeature, provider.PlanningContextInventoryFeature)
}

// Inspect reads the base fixture's tables and, for selected schemas, carries
// the object outside them as the planning context.
func (p *owner) Inspect(ctx context.Context, request *protocol.InspectRequest) (*protocol.Schema, error) {
	snapshot, err := p.Provider.Inspect(ctx, request)
	if err != nil {
		return nil, err
	}
	snapshot.TargetFeatures = contextReads(ctx, snapshot.GetTargetFeatures())
	if !slices.Contains(snapshot.GetTargetFeatures(), provider.PlanningContextInventoryFeature) || len(request.GetSchemas()) == 0 {
		return snapshot, nil
	}
	value := proto.CloneOf(p.operationEnvelope)
	value.Kind, value.Payload = contextObjectKind, []byte(`{"action":"create"}`)
	value.Owner = &protocol.Reference{Engine: "fixture", Database: snapshot.GetScopeBindings()[0].GetNamespaces()[0].GetDatabase().GetSource(),
		Kind: contextObjectKind, Schema: "elsewhere", Name: "reader"}
	snapshot.PlanningContext = &protocol.PlanningContextInventory{Objects: []*protocol.Envelope{value}, Coverage: &protocol.ModelCoverage{
		Representation: protocol.ValueInput_OBSERVED,
		Kinds:          []*protocol.ModelKindCoverage{{Model: proto.CloneOf(p.contextModel), Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}}},
		Subjects: []*protocol.ModelSubjectCoverage{{Kind: contextObjectKind, Subject: proto.CloneOf(value.GetOwner()),
			NormalizedSubject: proto.CloneOf(value.GetOwner()), Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}}}}}
	return snapshot, nil
}

// contextRefusal says why the objects outside the read's scope keep a table
// the plan drops, or what the service learned of a table under the name
// "reported", which a test reads in the refusal. It is empty otherwise.
func contextRefusal(request *protocol.PlanFeaturesRequest) string {
	for _, table := range request.GetTables() {
		if table.GetCurrent().GetName() == "reported" {
			return fmt.Sprintf("The service read %d columns of table reported", len(table.GetCurrent().GetColumns()))
		}
		for _, reader := range request.GetContextInventory().GetRecords() {
			if table.GetAction() == protocol.PlanningTable_DROP {
				return fmt.Sprintf("Object %s.%s outside the read reads table %s", reader.GetSubject().GetSchema().GetSource(),
					reader.GetSubject().GetName().GetSource(), table.GetCurrent().GetName())
			}
		}
	}
	return ""
}
