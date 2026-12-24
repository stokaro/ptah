// Package featurehost lowers selected feature plans into contributions to a
// host's common operation graph. Target-specific phases remain with the host.
package featurehost

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/schemaext"
	"ptah.run/internal/featureops"
	"ptah.run/internal/tableref"
)

// Result retains lowered contributions and explicit common-step rewrites.
// The caller must apply the rewrites while scheduling the complete graph.
// Phases holds the phase of every contributed step whose owner asked for one
// other than [featureplan.PhaseDefault]; it is nil when none did.
// Replacements holds every planned change that replaces its subject, which
// [Graph.ScheduleSteps] reads to order the replacement's halves. A caller that
// merges two results merges their phases and replacements too.
type Result struct {
	Contributions []plangraph.Contribution[[]ast.Node]
	Rewrites      []plangraph.Rewrite
	Phases        map[plangraph.StepID]featureplan.Phase
	Replacements  []Replacement
}

// Replacement is a planned change whose owner replaces its subject
// ([schemaext.ReplacesOwner]), and the steps the owner planned for it.
type Replacement struct {
	Subject objectidentity.ID
	Steps   []plangraph.StepID
}

// Plan dispatches one contextual batch and converts complete operation replies
// into AST contributions without scheduling them independently. Names binds
// captured table identities, and the materialized views whose attached
// settings the request changes, to the host's source-spelled emission names.
// A parent without a binding cannot receive an ALTER operation. The caller must
// join these contributions to its common graph before returning any nodes.
//
// Accepted names the phases other than [featureplan.PhaseDefault] the caller
// has a window for. A step whose operation asks for any other phase is
// refused: placing it in the default window would reorder it silently.
func Plan(ctx context.Context, runtime featureplan.Runtime, request featureplan.Request, names map[objectidentity.Key]string, accepted ...featureplan.Phase) (Result, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return Result{}, err
	}
	names = maps.Clone(names)
	if err := validateNames(request, names); err != nil {
		return Result{}, err
	}
	result, err := runtime.PlanFeatures(ctx, request)
	if err != nil {
		return Result{}, err
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if err := result.Err(request); err != nil {
		return Result{}, err
	}
	contributions := make([]plangraph.Contribution[[]ast.Node], len(result.Contributions))
	var phases map[plangraph.StepID]featureplan.Phase
	for i, feature := range result.Contributions {
		contribution := plangraph.Contribution[[]ast.Node]{Owner: feature.Owner, Dependencies: slices.Clone(feature.Dependencies)}
		for _, step := range feature.Steps {
			nodes, err := featureops.Nodes(step.Payload, names, step.Transaction)
			if err != nil {
				return Result{}, err
			}
			contribution.Steps = append(contribution.Steps, plangraph.Step[[]ast.Node]{
				ID: step.ID, Payload: nodes, Effects: slices.Clone(step.Effects), Transaction: step.Transaction, Impact: step.Impact,
				Placement: step.Placement,
			})
			if step.Payload.Phase != featureplan.PhaseDefault {
				if !slices.Contains(accepted, step.Payload.Phase) {
					return Result{}, fmt.Errorf("%w: feature step %s/%s asks for the %q phase, which this host has no window for",
						schemaext.ErrInvalidValue, step.ID.Owner, step.ID.Name, step.Payload.Phase)
				}
				if phases == nil {
					phases = make(map[plangraph.StepID]featureplan.Phase)
				}
				phases[step.ID] = step.Payload.Phase
			}
		}
		contributions[i] = contribution
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	rewrites := make([]plangraph.Rewrite, len(result.Rewrites))
	for i, rewrite := range result.Rewrites {
		rewrites[i] = rewrite.Clone()
	}
	return Result{Contributions: contributions, Rewrites: rewrites, Phases: phases, Replacements: replacementsOf(request, result)}, nil
}

// replacementsOf pairs each change of request that replaces its subject with
// the steps result planned for it. A complete result has one plan per change,
// in the order of the changes.
func replacementsOf(request featureplan.Request, result featureplan.Result) []Replacement {
	var replacements []Replacement
	for i, change := range request.Changes {
		if i < len(result.Changes) && schemaext.ReplacesOwner(change.Value) {
			replacements = append(replacements, Replacement{Subject: change.Subject, Steps: slices.Clone(result.Changes[i].Steps)})
		}
	}
	return replacements
}

func validateNames(request featureplan.Request, names map[objectidentity.Key]string) error {
	captured := make(map[objectidentity.Key]featureplan.Table, len(request.Tables))
	for _, table := range request.Tables {
		captured[table.Subject.Key()] = table
	}
	views := make(map[objectidentity.Key]objectidentity.Kind)
	for _, change := range request.Changes {
		if change.Subject.Kind == objectidentity.KindView || change.Subject.Kind == objectidentity.KindMatView {
			views[change.Subject.Key()] = change.Subject.Kind
		}
	}
	builder := objectidentity.NewBuilder(request.Identifiers)
	for key, name := range names {
		parent, found := captured[key]
		table := found && matchesTableName(builder, parent, name)
		kind, changed := views[key]
		view := changed && builder.SchemaScoped(kind, name).Key() == key
		if name == "" || !table && !view {
			return fmt.Errorf("%w: feature table name disagrees with its captured identity", schemaext.ErrInvalidValue)
		}
	}
	return nil
}

// A captured model holds logical components. Its emission name escapes dots
// as SQL quotes, which must not become part of the captured identity. A request
// without a model holds only its authored identity and compares that spelling.
func matchesTableName(builder objectidentity.Builder, table featureplan.Table, name string) bool {
	if !table.Desired.HasTable() && !table.Current.HasTable() {
		return builder.Table(name).Key() == table.Subject.Key()
	}
	ref, ok := tableref.Parse(name)
	return ok && builder.TableParts(ref.Schema, ref.Name).Key() == table.Subject.Key()
}
