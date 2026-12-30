package providerhost

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	"ptah.run/core/renderer"
	"ptah.run/dbschema"
	"ptah.run/internal/rolepassword"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

type preparedExecution struct {
	units  []*protocol.Unit
	inputs []*protocol.ExecutionInput
}

var _ dbschema.UnitInputPreparer = (*session)(nil)

// PrepareUnitInputs discovers references without resolving any input value.
// The caller must approve and retain the returned fragments before execution.
func (s *session) PrepareUnitInputs(ctx context.Context, fragments []renderer.Fragment) ([]renderer.Fragment, error) {
	units, snapshots, err := s.encodeUnits(ctx, fragments)
	if err != nil {
		return nil, err
	}
	inputs, err := discoverInputs(ctx, units, s.target.executionInputs)
	if err != nil {
		return nil, err
	}
	for i, refs := range inputs {
		snapshots[i].Inputs = refs
	}
	return snapshots, ctx.Err()
}

func (t *target) executionInputs(ctx context.Context, units []*protocol.Unit) ([]*protocol.ExecutionInput, error) {
	if !t.negotiated(provider.SensitiveInputsFeature) {
		return nil, ctx.Err()
	}
	result, err := t.host.client.DescribeExecutionInputs(ctx, &protocol.DescribeExecutionInputsRequest{Engine: t.engine.GetId(), Units: units})
	if err != nil {
		return nil, err
	}
	return result.GetInputs(), ctx.Err()
}

// A batch with no references needs only one call. Split batches with
// references until each input belongs to a single unit. A password in
// one unit then costs two calls per level of the split.
func discoverInputs(ctx context.Context, units []*protocol.Unit, describe func(context.Context, []*protocol.Unit) ([]*protocol.ExecutionInput, error)) ([][]renderer.InputReference, error) {
	if len(units) == 0 {
		return nil, ctx.Err()
	}
	inputs, err := describe(ctx, units)
	if err != nil || len(inputs) == 0 {
		return nil, err
	}
	refs := make([][]renderer.InputReference, len(units))
	if len(units) == 1 {
		for _, input := range inputs {
			refs[0] = append(refs[0], renderer.InputReference{Source: renderer.InputEnvironment, Name: input.GetName()})
		}
		return refs, nil
	}
	mid := len(units) / 2
	left, err := discoverInputs(ctx, units[:mid], describe)
	if err != nil {
		return nil, err
	}
	right, err := discoverInputs(ctx, units[mid:], describe)
	if err != nil {
		return nil, err
	}
	copy(refs, left)
	copy(refs[mid:], right)
	return refs, nil
}

func wireInputs(refs []renderer.InputReference) ([]*protocol.ExecutionInput, error) {
	if err := renderer.ValidateInputReferences(refs); err != nil {
		return nil, err
	}
	var inputs []*protocol.ExecutionInput
	for _, ref := range refs {
		inputs = append(inputs, &protocol.ExecutionInput{Source: protocol.ExecutionInput_ENVIRONMENT, Name: ref.Name})
	}
	return inputs, nil
}

func (s *session) approvedInputs(ctx context.Context, fragments []renderer.Fragment, units []*protocol.Unit) ([]*protocol.ExecutionInput, error) {
	var empty []*protocol.Unit
	byName := make(map[string]*protocol.ExecutionInput)
	for i, fragment := range fragments {
		expected, err := wireInputs(fragment.Inputs)
		if err != nil {
			return nil, err
		}
		if len(expected) == 0 {
			empty = append(empty, units[i])
			continue
		}
		actual, err := s.target.executionInputs(ctx, units[i:i+1])
		if err != nil {
			return nil, err
		}
		if err := provider.CheckExecutionInputs(expected, actual); err != nil {
			return nil, err
		}
		for _, input := range expected {
			byName[input.GetName()] = input
		}
	}
	// Each unit with no approved input must also read none as a group.
	if len(empty) > 0 {
		actual, err := s.target.executionInputs(ctx, empty)
		if err != nil {
			return nil, err
		}
		if err := provider.CheckExecutionInputs(nil, actual); err != nil {
			return nil, err
		}
	}
	var inputs []*protocol.ExecutionInput
	for _, name := range slices.Sorted(maps.Keys(byName)) {
		inputs = append(inputs, byName[name])
	}
	return inputs, nil
}

// bindExecutionInputs checks the exact batch against approved references before
// reading any value. Neither discovery nor preflight reads the environment. A
// value is read through [rolepassword.Lookup]: a password the run declared,
// and otherwise the environment variable the reference names.
func (s *session) bindExecutionInputs(ctx context.Context, request *protocol.ExecuteRequest, expected []*protocol.ExecutionInput) error {
	if !slices.Contains(s.target.host.description.GetFeatures(), provider.SensitiveInputsFeature) {
		return nil
	}
	request.Engine = s.target.engine.GetId()
	actual, err := s.target.executionInputs(ctx, request.Units)
	if err != nil {
		return err
	}
	if err := provider.CheckExecutionInputs(expected, actual); err != nil {
		return err
	}
	lookup := rolepassword.Lookup(ctx)
	for _, input := range expected {
		if err := ctx.Err(); err != nil {
			return err
		}
		value, present := lookup(input.GetName())
		if !present {
			return fmt.Errorf("provider execution input environment variable %q is not set", input.GetName())
		}
		request.ExpectedInputs = append(request.ExpectedInputs, proto.CloneOf(input))
		request.InputBindings = append(request.InputBindings, &protocol.ExecutionInputBinding{Input: proto.CloneOf(input), Value: []byte(value)})
	}
	return ctx.Err()
}

func clearExecutionInputs(request *protocol.ExecuteRequest) {
	for _, binding := range request.InputBindings {
		clear(binding.Value)
	}
	request.InputBindings = nil
}
