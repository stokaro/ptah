package chcompare

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/internal/chsql"
)

// ViewStorageService compares where the materialized views both sides hold
// keep their rows: in the table a TO clause names, or in an inner table of
// their own with the storage the view states. A view that carries no value has
// [chschema.DefaultInnerStorage].
//
// A view either side could not describe is undecided, with the reason that
// side recorded: it is neither synchronized with a declaration nor something a
// plan could change. Two targets that name the same table, the view's own
// schema standing in for a target that names none, compare as nothing, and so
// do two inner tables whose clauses agree by the rules that compare the storage
// of two tables. A view whose source states no storage for it, which is a view
// without a value under coverage of [chschema.ViewStorageKind] that is not
// complete, adopts the storage the database holds, so a replacement of the view
// creates it again with that storage. Any other difference is undecided:
// ClickHouse changes no view's storage in place, and Ptah does not replace a
// view to move its rows. A column list the source states for a view that stores
// the same columns is no difference, whether or not the view's query gives them. Measured on 26.11, ALTER TABLE mv MODIFY TO dst is
// answered Code: 62, Syntax error, and MODIFY offers no storage clause. A view
// only one side holds compares as nothing here: creation and removal belong to
// the common view. The zero value is ready for concurrent use without database
// access.
type ViewStorageService struct{}

// CompareFacets returns a complete comparison with no changes, the desired
// declarations carrying each adopted storage. Errors and cancellation return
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
		if err := compareViewStorage(request, owner.Subject, &result); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	return result, nil
}

// compareViewStorage compares the storage of one view both sides describe.
func compareViewStorage(request schemaext.FacetComparisonRequest, subject objectidentity.ID, result *schemaext.FacetComparisonResult) error {
	desired, declared, err := schemaext.FacetAs[*chschema.DesiredViewStorage](values(request.Desired, subject), chschema.ViewStorageKind)
	if err != nil {
		return err
	}
	current, held, err := schemaext.FacetAs[*chschema.ObservedViewStorage](values(request.Current, subject), chschema.ViewStorageKind)
	if err != nil {
		return err
	}
	if declared {
		if err := chschema.ValidateDesiredViewStorage(desired); err != nil {
			return err
		}
	}
	if held {
		if err := chschema.ValidateObservedViewStorage(current); err != nil {
			return err
		}
	}
	if !declared && request.Desired.Coverage.Lookup(chschema.ViewStorageKind, subject).State != schemaext.Complete {
		return adoptViewStorage(result, subject, current)
	}
	if !declared {
		desired = &chschema.DesiredViewStorage{Inner: new(chschema.DefaultInnerStorage())}
	}
	if !held {
		current = &chschema.ObservedViewStorage{Inner: new(chschema.DefaultInnerStorage())}
	}
	reason := storageDifference(desired, current, refreshSchema(request, subject))
	if reason != "" && !held && desired.Inner != nil && desired.Inner.Columns != "" {
		// The read reports a value for a view with the default storage only
		// where the view states columns of its own.
		reason += "; the database holds the columns the view's query gives, so leave the column list out of the source if it repeats them"
	}
	if reason != "" {
		result.Undecided = append(result.Undecided, schemaext.UndecidedChange{
			Kind: chschema.ViewStorageKind, Subject: subject, Reason: reason,
		})
	}
	return nil
}

// storageDifference says how the storage a view of schema is declared with
// differs from the storage the database holds, and why no plan follows. It is
// empty where the two are the same storage.
func storageDifference(desired *chschema.DesiredViewStorage, current *chschema.ObservedViewStorage, schema string) string {
	const unchanged = "ClickHouse changes no view's storage in place, and Ptah does not replace a view for its storage"
	if desired.Inner != nil && current.Inner != nil {
		changed := chsql.ChangedInner(current, *desired.Inner)
		if len(changed) == 0 {
			return ""
		}
		names := make([]string, len(changed))
		for i, clause := range changed {
			names[i] = string(clause)
		}
		return fmt.Sprintf("the database stores the view's rows with %s, and the desired source stores them with %s, which differs in %s; %s",
			current.Inner.Clause(), desired.Inner.Clause(), strings.Join(names, ", "), unchanged)
	}
	wanted, held := storagePlace(desired.ViewTarget, desired.Inner, schema), storagePlace(current.ViewTarget, current.Inner, schema)
	if wanted == held {
		return ""
	}
	return fmt.Sprintf("the database keeps the view's rows %s, and the desired source keeps them %s; %s", held, wanted, unchanged)
}

// storagePlace describes where a view of schema keeps its rows: in a table of
// its own, or in the target table.
func storagePlace(target chschema.ViewTarget, inner *chschema.InnerStorage, schema string) string {
	if inner != nil {
		return "in a table of its own"
	}
	target = target.In(schema)
	return "in " + target.Schema + "." + target.Table
}

// adoptViewStorage keeps the storage the database holds for a view whose
// source states none, so a later replacement creates the view with it. A view
// without a value adopts nothing.
func adoptViewStorage(result *schemaext.FacetComparisonResult, subject objectidentity.ID, current *chschema.ObservedViewStorage) error {
	if current == nil {
		return nil
	}
	declared, err := chsql.DeclaredViewStorage(current)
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
