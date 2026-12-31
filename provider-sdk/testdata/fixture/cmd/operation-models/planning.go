package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

func normalizeChange(input *protocol.ValueInput) (*protocol.NormalizedValue, error) {
	if input.GetValue().GetKind() != changeKind {
		return nil, fmt.Errorf("unknown change")
	}
	operation := proto.CloneOf(input)
	operation.Representation = protocol.ValueInput_OPERATION
	operation.Value.Kind = operationKind
	normalized, err := normalize(operation)
	if err != nil {
		return nil, err
	}
	facts := normalized.OperationSemantics
	normalized.Value.Kind = changeKind
	normalized.ChangeSemantics = &protocol.ChangeSemantics{Impact: facts.Impact, Reason: facts.Reason, Access: facts.Access, AccessReason: facts.AccessReason,
		ReplacesOwner: new(false), RemovesState: new(facts.Impact == protocol.ChangeSemantics_DESTRUCTIVE)}
	normalized.OperationSemantics = nil
	return normalized, nil
}

// PlanFeatures is offline. Executable table operations are derived from the
// captured change, and only the host can order them against its common graph.
func (p *owner) PlanFeatures(ctx context.Context, request *protocol.PlanFeaturesRequest) (*protocol.PlannedFeatures, error) {
	if request.GetPlanningId() == "object-context" {
		return p.planObjectContext(ctx, request)
	}
	transactional, known := request.GetCapabilities()["transactional_ddl"]
	if !known || transactional {
		return &protocol.PlannedFeatures{Complete: true, Diagnostics: []*protocol.PlanningDiagnostic{{Code: protocol.PlanningDiagnostic_UNSUPPORTED_FEATURE, Kind: "table", Message: "Fixture requires explicit nontransactional DDL"}}}, nil
	}
	contribution := &protocol.PlanningContribution{Owner: "example.org/fixture"}
	result := &protocol.PlannedFeatures{Complete: true}
	for i, change := range request.GetChanges() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		step, err := p.planTableChange(change, strconv.Itoa(i), request.GetPolicy().GetStatementStyle())
		if err != nil {
			return nil, err
		}
		contribution.Steps = append(contribution.Steps, step)
		result.Changes = append(result.Changes, &protocol.PlanningReceipt{Subject: proto.CloneOf(change.GetSubject()), Kind: changeKind, Strategy: "Apply the captured table action", Steps: []*protocol.StepIdentity{proto.CloneOf(step.Id)}})
	}
	for _, table := range request.GetTables() {
		if table.GetAction() == protocol.PlanningTable_CONTEXT {
			continue
		}
		steps, rewrites, err := p.planColumnRewrites(request, table)
		if p.ownedEdits {
			steps, err = p.planOwnedEdit(table)
			rewrites = nil
		}
		if err != nil {
			return &protocol.PlannedFeatures{Complete: true, Diagnostics: []*protocol.PlanningDiagnostic{{
				Code: protocol.PlanningDiagnostic_UNSUPPORTED_FEATURE, Kind: "column", Message: err.Error(),
			}}}, nil
		}
		contribution.Steps = append(contribution.Steps, steps...)
		result.Rewrites = append(result.Rewrites, rewrites...)
		if p.comments {
			contribution.Dependencies = append(contribution.Dependencies, commentDependencies(request, table, steps)...)
		}
		var ids []*protocol.StepIdentity
		for _, step := range steps {
			ids = append(ids, proto.CloneOf(step.Id))
		}
		if p.ownedEdits && table.GetDesired().GetName() == "omitted" {
			continue
		}
		for _, kind := range request.GetParentKinds() {
			result.Parents = append(result.Parents, &protocol.PlanningParentReceipt{Action: table.GetAction(), Receipt: &protocol.PlanningReceipt{
				Subject: proto.CloneOf(table.GetSubject()), Kind: kind, Strategy: "Assess common operations and replace supported column additions", Steps: ids}})
		}
	}
	if len(contribution.Steps) > 0 {
		result.Contributions = append(result.Contributions, contribution)
	}
	return result, nil
}

//nolint:nestif // Only a drop in statement style mode checks the requested spelling.
func (p *owner) planTableChange(change *protocol.PlanningChange, id string, style protocol.PlanningStatementStyle) (*protocol.PlanningStep, error) {
	envelope := proto.CloneOf(change.GetValue().GetValue())
	envelope.Kind = operationKind
	if p.statementStyle {
		var op operation
		if err := json.Unmarshal(envelope.Payload, &op); err != nil {
			return nil, err
		}
		if op.Action == "drop" {
			if style != protocol.PlanningStatementStyle_PLANNING_STATEMENT_STYLE_ANNOTATED && style != protocol.PlanningStatementStyle_PLANNING_STATEMENT_STYLE_EXACT {
				return nil, fmt.Errorf("unknown statement style %d", style)
			}
			op.IfExists = new(style == protocol.PlanningStatementStyle_PLANNING_STATEMENT_STYLE_ANNOTATED)
			var err error
			envelope.Payload, err = json.Marshal(op)
			if err != nil {
				return nil, err
			}
		}
	}
	value, err := normalize(&protocol.ValueInput{Id: "table/" + id, Value: envelope, Representation: protocol.ValueInput_OPERATION})
	if err != nil {
		return nil, err
	}
	var op operation
	if err := json.Unmarshal(value.Value.Payload, &op); err != nil {
		return nil, err
	}
	role, action := protocol.NativeOperation_STATEMENT, protocol.PlanningEffect_CREATE
	var parent *protocol.ComparisonIdentity
	switch op.Action {
	case "drop":
		action = protocol.PlanningEffect_DROP
	case "rename", "add-column":
		role, action = protocol.NativeOperation_ALTER_TABLE, protocol.PlanningEffect_ALTER
		parent = proto.CloneOf(change.GetSubject())
	}
	transaction := protocol.PlanningMetadata_FORBIDDEN
	if op.Transaction == "required" {
		transaction = protocol.PlanningMetadata_REQUIRED
	}
	return &protocol.PlanningStep{Id: &protocol.StepIdentity{Owner: "example.org/fixture", Name: "table/" + id},
		Operation: &protocol.PlanningOperation{Value: value, Role: role, Parent: parent},
		Metadata: &protocol.PlanningMetadata{Transaction: transaction, Impact: value.OperationSemantics.Impact, Reason: value.OperationSemantics.Reason,
			Effects: []*protocol.PlanningEffect{{Subject: proto.CloneOf(change.GetSubject()), Action: action}}}}, nil
}

// commentDependencies orders the host's comment steps of table after the
// steps the fixture makes on it: a comment is set on an object that exists.
// A step that only removes is left out, as the YDB provider leaves it out:
// the host places a removal after the comments, so a comment ordered after
// one closes a cycle, and no comment the plan sets names what a removal
// drops.
func commentDependencies(request *protocol.PlanFeaturesRequest, table *protocol.PlanningTable, steps []*protocol.PlanningStep) []*protocol.PlanningDependency {
	var result []*protocol.PlanningDependency
	for _, common := range request.GetCommonSteps() {
		if common.GetCommonObject().GetSetComment() == nil || !proto.Equal(common.GetParent(), table.GetSubject()) {
			continue
		}
		for _, step := range steps {
			if !removalOnly(step) {
				result = append(result, &protocol.PlanningDependency{Before: proto.CloneOf(step.GetId()), After: proto.CloneOf(common.GetId())})
			}
		}
	}
	return result
}

// removalOnly reports a step whose effects read and drop, and drop
// something, as a column's removal reads its table and drops the column.
func removalOnly(step *protocol.PlanningStep) bool {
	dropped := false
	for _, effect := range step.GetMetadata().GetEffects() {
		switch effect.GetAction() {
		case protocol.PlanningEffect_DROP:
			dropped = true
		case protocol.PlanningEffect_READ:
		default:
			return false
		}
	}
	return dropped
}
