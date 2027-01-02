package chcollection

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/schemaext"
	"ptah.run/core/selectext"
	"ptah.run/dialect/clickhouse/internal/serverobject"
)

var model = serverobject.Model[*Desired, *Observed]{Kind: kind, ValidateDesired: ValidateDesired, ValidateCurrent: ValidateObserved,
	Observed: (*Desired).Observed, Desired: (*Observed).Desired}

// CompareService compares declared and read collections by name without database
// access. Its zero value is ready for concurrent use.
//
// A declared collection is created, or altered key by key where it differs, and
// every collection the declaration does not name is kept and reported in
// [schemaext.ObjectComparisonResult.Unmanaged]. So a comparison never drops a
// collection; a migration removes one with DROP NAMED COLLECTION. A collection
// of a configuration file is neither planned nor reported: a declaration of one
// is undecided, and the read holds no object for another.
//
// A value is compared only where one side states it and the server of the other
// shows it to the account. Any other value is left as it is: a server that hides
// the values, as ClickHouse 26.12 does by default, never gets one written again
// because Ptah could not read it. The comparison reports a stated value the
// server hides, and a declared OVERRIDABLE flag it does not show, as undecided, or
// with the change of the collection's other keys.
// A declaration that names a variable states no value, and neither does a
// collection read from a server, so nothing is left to compare;
// [Desired.Unstated] names such a key. Where both sides are declarations, as in a
// comparison of two schema files, they are compared by what they state: the same
// value, or the same variable.
type CompareService struct{}

// CompareObjects returns one change for each declared collection that differs,
// and counts the declared collections it compared. Invalid input, two keys that
// read one derived variable, and cancellation return a zero result.
func (CompareService) CompareObjects(ctx context.Context, request schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
	if err := kind.Check(ctx, request.Target, "comparison"); err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	states, err := serverobject.States[*Desired, *Observed](kind, request)
	if err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	shared := newVariables()
	result := schemaext.ObjectComparisonResult{Complete: true, Desired: request.Desired, Counts: []schemaext.ObjectCount{{Kind: ChangeKind}}}
	for _, state := range states {
		if err := shared.add(state.Ref.Name.Source, state.Desired); err != nil {
			return schemaext.ObjectComparisonResult{}, err
		}
		switch {
		case state.Desired == nil:
			result.Unmanaged = append(result.Unmanaged, kind.Unmanaged(state.Ref))
		case state.Current == nil:
			if undecided, unknown := kind.Unknown(request.Current.Coverage, state.Ref); unknown {
				result.Undecided = append(result.Undecided, undecided)
				continue
			}
			result.Counts[0].Added++
			result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: state.Ref, Value: &Change{After: state.Desired.Copy()}})
		default:
			result.Counts[0].Matched++
			change, unread := compareItems(state.Desired, state.Current)
			switch {
			case change != nil:
				change.NotCompared = unread
				result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: state.Ref, Value: change})
			case unread != "":
				result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: Kind, Subject: state.Ref, Reason: unread, Partial: true})
			}
		}
	}
	return result, ctx.Err()
}

// variables are the derived variables of a schema with the keys that read them.
type variables struct{ owners map[string]string }

func newVariables() variables { return variables{owners: make(map[string]string)} }

// add refuses a declaration with a key whose derived variable a key of another
// collection has, since one variable cannot hold both values.
func (v variables) add(name string, declared *Desired) error {
	if declared == nil {
		return nil
	}
	for _, item := range declared.Items {
		if item.Variable != "" {
			continue
		}
		owner, variable := fmt.Sprintf("the key %q of named collection %q", item.Key, name), VariableOf(name, item)
		if other, taken := v.owners[variable]; taken && other != owner {
			return refused("%s and %s read their values from one environment variable, %s; write the value of one as a reference to another $PTAH_SECRET_ variable",
				other, owner, variable)
		}
		v.owners[variable] = owner
	}
	return nil
}

// compareItems returns the change that makes held the declared collection, nil
// for none, and what it could not compare.
func compareItems(declared *Desired, held *Observed) (change *Change, unread string) {
	change = &Change{Before: held.Copy(), After: declared.Copy()}
	var hidden, flags []string
	for _, item := range declared.Items {
		index := slices.IndexFunc(held.Items, func(other Held) bool { return other.Key == item.Key })
		if index < 0 {
			change.Set = append(change.Set, item.Key)
			continue
		}
		current := held.Items[index]
		same, known := sameValue(item, current)
		if !known {
			hidden = append(hidden, item.Key)
		}
		switch {
		case known && !same:
			change.Set = append(change.Set, item.Key)
		case item.Overridable == nil:
		case held.Flagless:
			flags = append(flags, item.Key)
		case !sameFlag(item.Overridable, current.Overridable):
			change.Set = append(change.Set, item.Key)
		}
	}
	for _, item := range held.Items {
		if !slices.ContainsFunc(declared.Items, func(other Item) bool { return other.Key == item.Key }) {
			change.Delete = append(change.Delete, item.Key)
		}
	}
	var notes []string
	if len(hidden) > 0 {
		notes = append(notes, "the server does not show this account the values of "+strings.Join(hidden, ", ")+
			", so Ptah leaves them as they are; write a new value with ALTER NAMED COLLECTION in a migration")
	}
	if len(flags) > 0 {
		notes = append(notes, "this release of ClickHouse does not show whether the keys "+strings.Join(flags, ", ")+" are overridable")
	}
	if len(change.Set)+len(change.Delete) == 0 {
		change = nil
	}
	return change, strings.Join(notes, "; ")
}

// sameValue compares the value of item with the one of held. known is false for a
// value one side states and the server of the other hides. Two sides that state
// none pass as the same, and [Desired.Unstated] names their key.
func sameValue(item Item, held Held) (same, known bool) {
	switch {
	case !item.read && held.stated != nil:
		return item.statesValueOf(*held.stated), true
	case !item.declared.IsZero():
		return shownAs(held.matches, item.declared)
	case held.stated != nil && !held.stated.declared.IsZero():
		return shownAs(item.matches, held.stated.declared)
	}
	return true, true
}

// shownAs asks the read of a server, which may have no means to answer, whether the
// server holds value.
func shownAs(matches Matcher, value Secret) (same, known bool) {
	if matches == nil {
		return false, false
	}
	return matches(value.Reveal())
}

// Unstated returns the keys both sides have whose values neither comparison of
// [CompareService] covers: one side names a variable for the value, or both were
// read from a server. See [schemaext.PartlyStated].
func (v *Desired) Unstated(current schemaext.Value) []schemaext.UnstatedPart {
	held, ok := current.(*Observed)
	if v == nil || !ok || held == nil {
		return nil
	}
	var parts []schemaext.UnstatedPart
	for _, item := range v.Items {
		index := slices.IndexFunc(held.Items, func(other Held) bool { return other.Key == item.Key })
		if index < 0 || !item.declared.IsZero() {
			continue
		}
		stated := held.Items[index].stated
		var why string
		switch {
		case stated == nil && item.read:
			why = "Ptah reads no value from a server"
		case stated == nil, item.read && stated.declared.IsZero():
			why = "the schema names an environment variable in place of the value"
		default:
			continue
		}
		parts = append(parts, schemaext.UnstatedPart{Label: "named collection value", Name: item.Key,
			Reason: why + ", so only the key was compared; write a new value with ALTER NAMED COLLECTION in a migration"})
	}
	return parts
}

// PlanService plans collection changes and the collections a whole-schema
// render declares. Its zero value is ready for concurrent use.
//
// A table, a dictionary and a view may name a collection, and ClickHouse 26.12
// refuses to drop one a table names. So the host writes a collection and its keys
// before all of them, and drops a collection or a key after it has dropped and
// changed them: each step joins [featureplan.PhasePrerequisite].
type PlanService struct{}

// PlanFeatures returns complete receipts. Errors describe invalid requests or
// cancellation.
func (PlanService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if err := kind.Check(ctx, request.Target, "planning"); err != nil {
		return featureplan.Result{}, err
	}
	planned, dependencies, err := planChanges(ctx, request.Changes)
	if err != nil {
		return featureplan.Result{}, err
	}
	return serverobject.Plan(Owner, ChangeKind, planned, dependencies), ctx.Err()
}

// PlanDeclarations creates each declared collection for a whole-schema render,
// ahead of the tables.
func (PlanService) PlanDeclarations(ctx context.Context, request featureplan.DeclarationRequest) (featureplan.DeclarationResult, error) {
	if err := kind.Check(ctx, request.Target, "planning"); err != nil {
		return featureplan.DeclarationResult{}, err
	}
	shared := newVariables()
	changes := make([]schemaext.ChangeRecord, len(request.Objects))
	for i, object := range request.Objects {
		declared, ok := object.Value.(*Desired)
		if !ok {
			return featureplan.DeclarationResult{}, refused("expected a desired named collection, got %T", object.Value)
		}
		if err := shared.add(object.Ref.Name.Source, declared); err != nil {
			return featureplan.DeclarationResult{}, err
		}
		changes[i] = schemaext.ChangeRecord{Subject: object.Ref, Value: &Change{After: declared}}
	}
	planned, dependencies, err := planChanges(ctx, changes)
	if err != nil {
		return featureplan.DeclarationResult{}, err
	}
	return serverobject.Declarations(Owner, planned, dependencies), ctx.Err()
}

// planChanges plans each change as the steps it takes: one statement, or, for a
// change that both writes and deletes keys, one for each half. The keys a table
// of the plan may need are written before the tables are created, and the keys
// a dropped or changed table no longer needs are deleted after the last of them.
func planChanges(ctx context.Context, changes []schemaext.ChangeRecord) ([]serverobject.Planned, []plangraph.Dependency, error) {
	var planned []serverobject.Planned
	var dependencies []plangraph.Dependency
	for index, record := range changes {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		change, ok := record.Value.(*Change)
		if !ok {
			return nil, nil, refused("expected a named collection change, got %T", record.Value)
		}
		operation := &Operation{Name: record.Subject.Name.Source, Change: *change.Copy()}
		if err := operation.Validate(); err != nil {
			return nil, nil, err
		}
		entry := serverobject.Planned{Subject: record.Subject, Strategy: "change the keys in place with ALTER NAMED COLLECTION"}
		name := fmt.Sprintf("collection/%06d/", index)
		switch {
		case change.Before == nil:
			entry.Strategy = "create the collection with CREATE NAMED COLLECTION"
			entry.Steps = append(entry.Steps, step(name+"create", record.Subject, operation, plangraph.Create))
		case change.After == nil:
			entry.Strategy = "drop the collection with DROP NAMED COLLECTION"
			entry.Steps = append(entry.Steps, step(name+"drop", record.Subject, operation, plangraph.Drop))
		default:
			if len(change.Set) > 0 {
				written := operation.Copy()
				written.Change.Delete = nil
				entry.Steps = append(entry.Steps, step(name+"set", record.Subject, written, plangraph.Alter))
			}
			if len(change.Delete) > 0 {
				deleted := operation.Copy()
				deleted.Change.Set = nil
				deletion := step(name+"delete", record.Subject, deleted, plangraph.Alter)
				for _, key := range change.Delete {
					deletion.Effects = append(deletion.Effects, plangraph.Effect{Subject: keyRef(record.Subject, key), Action: plangraph.Drop})
				}
				entry.Steps = append(entry.Steps, deletion)
			}
			if len(entry.Steps) == 2 {
				dependencies = append(dependencies, plangraph.Dependency{Before: entry.Steps[0].ID, After: entry.Steps[1].ID})
			}
		}
		if change.NotCompared != "" {
			entry.Steps[0].Payload.Notes = []string{"Named collection " + operation.Name + ": " + change.NotCompared + "."}
		}
		planned = append(planned, entry)
	}
	return planned, dependencies, nil
}

func step(name string, subject objectidentity.ID, operation *Operation, action plangraph.Action) plangraph.Step[featureplan.Operation] {
	return plangraph.Step[featureplan.Operation]{
		ID:          plangraph.StepID{Owner: Owner, Name: name},
		Payload:     featureplan.Operation{Role: ast.StatementExtension, Payload: operation, Phase: featureplan.PhasePrerequisite},
		Effects:     []plangraph.Effect{{Subject: subject, Action: action}},
		Transaction: plangraph.TransactionForbidden,
		Impact:      operation.Effect(),
	}
}

// keyRef is the identity of one key of a collection, which a step that deletes
// the key drops.
func keyRef(collection objectidentity.ID, key string) objectidentity.ID {
	return objectidentity.ID{Kind: objectidentity.Kind(Kind + "-key"), Parent: collection.Name, Name: objectidentity.Part{Source: key, Normalized: key}}
}

// ReverseService reconstructs the prior collection from complete operands. Its
// zero value is ready for concurrent use and never reads a database.
//
// No operand holds a value, so a reversal that gives a key an earlier value
// reads it from the key's variable and states that as a limitation.
type ReverseService struct{}

// ReverseChanges preserves input order and returns no partial result on error
// or cancellation.
func (ReverseService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return kind.Owner().Reverse(ctx, request, reverseChange)
}

func reverseChange(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	change, ok := record.Value.(*Change)
	if !ok {
		return schemaext.Reversal{}, refused("reversal requires a named collection change, got %T", record.Value)
	}
	if err := ValidateChange(change); err != nil {
		return schemaext.Reversal{}, err
	}
	return reverse(record, change), nil
}

func reverse(record schemaext.ChangeRecord, change *Change) schemaext.Reversal {
	left := change.After.Observed()
	projection := schemaext.ProjectedValue{Placement: schemaext.ObjectPlacement, Kind: Kind}
	if left != nil {
		projection.Value = left.Copy()
	}
	reversed := &Change{Before: left, After: change.Before.Desired()}
	strategy := "drop the created collection"
	var written []string
	switch {
	case change.After == nil:
		strategy = "create the dropped collection again with its keys"
		for _, item := range change.Before.Items {
			written = append(written, item.Key)
		}
	case change.Before != nil:
		strategy = "delete the keys the change added and write the others again"
		for i, item := range reversed.After.Items {
			if index := slices.IndexFunc(change.After.Items, func(other Item) bool { return other.Key == item.Key }); index >= 0 {
				reversed.After.Items[i].Variable = change.After.Items[index].Variable
			}
		}
		for _, key := range change.Set {
			if slices.ContainsFunc(change.Before.Items, func(item Held) bool { return item.Key == key }) {
				reversed.Set = append(reversed.Set, key)
				continue
			}
			reversed.Delete = append(reversed.Delete, key)
		}
		reversed.Set = append(reversed.Set, change.Delete...)
		written = reversed.Set
	}
	reversal := schemaext.Reversal{Change: schemaext.ChangeRecord{Subject: record.Subject, Value: reversed},
		ForwardState: []schemaext.ProjectedValue{projection}, Strategy: strategy}
	if len(written) > 0 {
		names := make([]string, len(written))
		for i, key := range written {
			index := slices.IndexFunc(reversed.After.Items, func(item Item) bool { return item.Key == key })
			names[i] = VariableOf(record.Subject.Name.Source, reversed.After.Items[index])
		}
		reversal.Limitations = []string{fmt.Sprintf("the earlier values of named collection %q are not recorded; before the rollback, set %s to the values to restore",
			record.Subject.Name.Source, strings.Join(names, ", "))}
	}
	return reversal
}

// ConvertService converts collections between their representations. Neither
// direction carries a value.
type ConvertService struct{}

// ConvertFeatures converts an ordered batch without mutating inputs.
func (ConvertService) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return model.Convert(ctx, request)
}

// ReportService reports captured collections without inspecting a server. Its
// zero value is ready for concurrent use.
type ReportService struct{}

const metric = "clickhouse_named_collections"

// Definitions returns independent omission labels and count metadata.
func Definitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: Kind, DisplayName: "ClickHouse named collections",
		Metrics: []schemaext.MetricDefinition{{Name: metric, Help: "ClickHouse named collections SQL statements created"}}}}
}

// ReportValues returns one report per value. Errors and cancellation expose no
// partial report.
func (ReportService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return model.Report(ctx, request, metric)
}

// Selections is how a command's scope names a collection: by its name alone,
// under the type "named_collection".
func Selections() selectext.Extension {
	return selectext.Extension{Owner: Owner, Selections: []selectext.Selection{{Kind: Kind, Type: "named_collection", Naming: selectext.DatabaseWide}}}
}
