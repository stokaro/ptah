package chcompare

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// ViewStorageService compares where the materialized views both sides hold
// keep their rows: in a table of their own, which Ptah creates with
// `ENGINE = MergeTree ORDER BY tuple()`, or in the table a TO clause names.
//
// A view either side could not describe is undecided, with the reason that
// side recorded: a view a read saw stored another way is neither synchronized
// with a declaration nor something a plan could change. Two targets that name
// the same table, the view's own schema standing in for a target that names
// none, compare as nothing. A view whose source cannot state storage, which
// is any source whose coverage of [chschema.ViewStorageKind] is not complete,
// adopts the target the database holds, so a replacement of the view creates
// it again with that target. Any other difference is undecided: ClickHouse
// changes no view's storage in place, and Ptah does not replace a view to
// move its rows. Measured on 26.11, ALTER TABLE mv MODIFY TO dst is answered
// Code: 62, Syntax error, and MODIFY offers no storage clause. A view only one
// side holds compares as nothing here: creation and removal belong to the
// common view. The zero value is ready for concurrent use without database
// access.
type ViewStorageService struct{}

// CompareFacets returns a complete comparison with no changes, the desired
// declarations carrying each adopted target. Errors and cancellation return
// no partial result. Inputs remain unchanged.
func (ViewStorageService) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	if ctx == nil {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: view storage comparison requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	if request.Target != platform.ClickHouse {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: ClickHouse view storage comparison on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{chschema.ViewStorageKind}) {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: unsupported ClickHouse view storage comparison kinds", schemaext.ErrInvalidValue)
	}
	result := schemaext.FacetComparisonResult{Complete: true, Desired: request.Desired}
	result.Desired.Records = slices.Clone(result.Desired.Records)
	seen := make(map[objectidentity.Key]bool)
	for _, owner := range request.Owners {
		if err := ctx.Err(); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if owner.Subject.Kind != objectidentity.KindMatView || owner.Subject.Name.Empty() ||
			seen[owner.Subject.Key()] || (!owner.Desired && !owner.Current) {
			return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: invalid or duplicate ClickHouse materialized view owner", schemaext.ErrInvalidValue)
		}
		seen[owner.Subject.Key()] = true
		if !owner.Desired || !owner.Current || !request.Includes(chschema.ViewStorageKind, owner.Subject) {
			continue
		}
		if undecided, found := undescribedStorage(request, owner.Subject); found {
			result.Undecided = append(result.Undecided, undecided)
			continue
		}
		if err := compareViewTarget(request, owner.Subject, &result); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	return result, nil
}

// compareViewTarget compares the target of one view both sides describe.
func compareViewTarget(request schemaext.FacetComparisonRequest, subject objectidentity.ID, result *schemaext.FacetComparisonResult) error {
	desired, _, err := schemaext.FacetAs[*chschema.DesiredViewStorage](values(request.Desired, subject), chschema.ViewStorageKind)
	if err != nil {
		return err
	}
	current, _, err := schemaext.FacetAs[*chschema.ObservedViewStorage](values(request.Current, subject), chschema.ViewStorageKind)
	if err != nil {
		return err
	}
	for _, target := range []*chschema.ViewTarget{desiredTarget(desired), observedTarget(current)} {
		if target != nil {
			if err := chschema.ValidateViewTarget(target); err != nil {
				return err
			}
		}
	}
	stated := request.Desired.Coverage.Lookup(chschema.ViewStorageKind, subject).State == schemaext.Complete
	if desired == nil && !stated {
		return adoptViewTarget(result, subject, current)
	}
	schema := refreshSchema(request, subject)
	wanted, held := targetIn(desiredTarget(desired), schema), targetIn(observedTarget(current), schema)
	if wanted == held {
		return nil
	}
	result.Undecided = append(result.Undecided, schemaext.UndecidedChange{
		Kind: chschema.ViewStorageKind, Subject: subject,
		Reason: fmt.Sprintf("the database keeps the view's rows %s, and the desired source keeps them %s; ClickHouse changes no view's storage in place, "+
			"and Ptah does not replace the view to move its rows", held.place(), wanted.place()),
	})
	return nil
}

// adoptViewTarget keeps the target the database holds for a view whose
// source cannot state one, so a later replacement creates the view with it.
// A view that keeps its rows in a table of its own adopts nothing.
func adoptViewTarget(result *schemaext.FacetComparisonResult, subject objectidentity.ID, current *chschema.ObservedViewStorage) error {
	if current == nil {
		return nil
	}
	declared, err := current.Desired()
	if err != nil {
		return err
	}
	adopted, err := values(result.Desired, subject).With(declared)
	if err != nil {
		return err
	}
	for i := range result.Desired.Records {
		if result.Desired.Records[i].Subject.Key() == subject.Key() {
			result.Desired.Records[i].Values = adopted
			return nil
		}
	}
	result.Desired.Records = append(result.Desired.Records, schemaext.FacetRecord{Subject: subject, Values: adopted})
	return nil
}

func desiredTarget(value *chschema.DesiredViewStorage) *chschema.ViewTarget {
	if value == nil {
		return nil
	}
	return &value.ViewTarget
}

func observedTarget(value *chschema.ObservedViewStorage) *chschema.ViewTarget {
	if value == nil {
		return nil
	}
	return &value.ViewTarget
}

// heldTarget is where a view keeps its rows, compared as a value: the zero
// value is a table of the view's own.
type heldTarget chschema.ViewTarget

// targetIn is the table target names, qualified by the view's schema, or the
// zero value for a view that keeps its rows in a table of its own.
func targetIn(target *chschema.ViewTarget, schema string) heldTarget {
	if target == nil {
		return heldTarget{}
	}
	return heldTarget(target.In(schema))
}

// place describes where the view keeps its rows: in a table of its own, or in
// the target table.
func (t heldTarget) place() string {
	if t == (heldTarget{}) {
		return "in a table of its own"
	}
	return "in " + chschema.ViewTarget(t).Schema + "." + chschema.ViewTarget(t).Table
}

// undescribedStorage is the undecided change for a view whose storage the
// read, or else the desired source, could not describe.
func undescribedStorage(request schemaext.FacetComparisonRequest, subject objectidentity.ID) (schemaext.UndecidedChange, bool) {
	for _, side := range []struct {
		coverage schemaext.Coverage
		name     string
	}{{request.Current.Coverage, "the read"}, {request.Desired.Coverage, "the desired source"}} {
		knowledge, found := side.coverage.SubjectKnowledge(chschema.ViewStorageKind, subject)
		if found && (knowledge.State == schemaext.Unrepresentable || knowledge.State == schemaext.Uninspected) {
			return schemaext.UndecidedChange{
				Kind: chschema.ViewStorageKind, Subject: subject,
				Reason: side.name + " could not describe the ClickHouse materialized view's storage: " + knowledge.Reason,
			}, true
		}
	}
	return schemaext.UndecidedChange{}, false
}
