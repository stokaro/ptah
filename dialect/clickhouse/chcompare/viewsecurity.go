package chcompare

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
)

// ViewSecurityService compares whose rights the plain and materialized views
// both sides hold run with: the mode, and the definer where the declaration
// names one under the DEFINER mode. A declaration that names no account is
// satisfied by any definer, and ClickHouse does not use an account stated
// beside another mode. A plain view without a clause runs as INVOKER does, so
// the two are the same.
//
// The desired side adopts what the database holds where it does not decide it,
// so that a plan that replaces the view creates it again with the same rights:
// the clause, for a view whose source states none, and the definer, for a
// clause that names none. The clause of a view of the other kind that holds the
// name, which a plan drops before it creates the desired one, is adopted too,
// except INVOKER, which a materialized view cannot have.
//
// A materialized view whose source says that it has no clause, under complete
// coverage of [chschema.ViewSecurityKind], is undecided while the database
// holds one, and adopts it: no ALTER takes the clause away. A view whose clause
// the read could not describe is undecided.
//
// A view only one side holds makes no change here: creation and removal belong
// to the common view. The zero value is ready for concurrent use without
// database access.
type ViewSecurityService struct{}

// CompareFacets reports one change per view whose clause differs, the desired
// declarations carrying each adopted clause. Errors and cancellation return no
// partial result. Inputs remain unchanged.
func (ViewSecurityService) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	if ctx == nil {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: view security comparison requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	if request.Target != platform.ClickHouse {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: ClickHouse view security comparison on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{chschema.ViewSecurityKind}) {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: unsupported ClickHouse view security comparison kinds", schemaext.ErrInvalidValue)
	}
	result := schemaext.FacetComparisonResult{Complete: true, Desired: request.Desired}
	result.Desired.Records = slices.Clone(result.Desired.Records)
	seen := make(map[objectidentity.Key]bool)
	for _, owner := range request.Owners {
		if err := ctx.Err(); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		view := owner.Subject.Kind == objectidentity.KindView || owner.Subject.Kind == objectidentity.KindMatView
		if !view || owner.Subject.Name.Empty() || seen[owner.Subject.Key()] || (!owner.Desired && !owner.Current) {
			return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: invalid or duplicate ClickHouse view owner", schemaext.ErrInvalidValue)
		}
		seen[owner.Subject.Key()] = true
		if !owner.Desired || !request.Includes(chschema.ViewSecurityKind, owner.Subject) {
			continue
		}
		if !owner.Current {
			if err := adoptFromOtherKind(request, owner.Subject, &result); err != nil {
				return schemaext.FacetComparisonResult{}, err
			}
			continue
		}
		if undecided, found := undescribed(request, chschema.ViewSecurityKind, owner.Subject, "the security clause of the ClickHouse view"); found {
			result.Undecided = append(result.Undecided, undecided)
			continue
		}
		if err := compareViewSecurity(request, owner.Subject, &result); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	return result, nil
}

// compareViewSecurity compares the clause of one view both sides describe.
func compareViewSecurity(request schemaext.FacetComparisonRequest, subject objectidentity.ID, result *schemaext.FacetComparisonResult) error {
	desired, declared, err := schemaext.FacetAs[*chschema.DesiredViewSecurity](values(request.Desired, subject), chschema.ViewSecurityKind)
	if err != nil {
		return err
	}
	current, held, err := schemaext.FacetAs[*chschema.ObservedViewSecurity](values(request.Current, subject), chschema.ViewSecurityKind)
	if err != nil {
		return err
	}
	if declared {
		if err := chschema.ValidateDesiredViewSecurity(desired); err != nil {
			return err
		}
	}
	if held {
		if err := chschema.ValidateObservedViewSecurity(current); err != nil {
			return err
		}
	}
	if !declared && request.Desired.Coverage.Lookup(chschema.ViewSecurityKind, subject).State != schemaext.Complete {
		if !held {
			return nil
		}
		return adoptFacet(result, subject, current.Desired())
	}
	if sameSecurity(subject.Kind, desired, current) {
		if declared && desired.Mode == chschema.SecurityDefiner && desired.Definer == "" {
			return nameDefiner(result, subject, current.Desired())
		}
		return nil
	}
	if !declared && subject.Kind == objectidentity.KindMatView {
		result.Undecided = append(result.Undecided, schemaext.UndecidedChange{
			Kind: chschema.ViewSecurityKind, Subject: subject,
			Reason: "the database holds the view with " + current.Clause() + ", and the desired source has the view without a clause; " +
				"ClickHouse has no ALTER that takes the clause away, so the view keeps it, also where the plan creates the view again; " +
				"state the clause in the source, or drop the view and apply again",
		})
		return adoptFacet(result, subject, current.Desired())
	}
	result.Changes = append(result.Changes, schemaext.FacetChange{
		Kind:   chschema.ViewSecurityKind,
		Change: schemaext.ChangeRecord{Subject: subject, Value: chdiff.NewViewSecurity(subject.Kind, current, desired)},
	})
	return nil
}

// nameDefiner replaces the declared clause of subject, which names no account,
// with held, which names the one the database has.
func nameDefiner(result *schemaext.FacetComparisonResult, subject objectidentity.ID, held *chschema.DesiredViewSecurity) error {
	for i := range result.Desired.Records {
		if result.Desired.Records[i].Subject.Key() != subject.Key() {
			continue
		}
		named, err := result.Desired.Records[i].Values.Replace(held)
		if err != nil {
			return err
		}
		result.Desired.Records[i].Values = named
		return nil
	}
	return nil
}

// adoptFromOtherKind gives the desired view subject, which the database does
// not hold, the clause of the view of the other kind that has its name. A
// materialized view that becomes a plain one, or the reverse, is dropped and
// created, and a source that states no clause does not ask for other rights. A
// source whose clause names no account keeps the definer, as it does for a view
// that keeps its kind. A clause the read could not describe is refused where the
// source states none, because the view would run with other rights and nothing
// would say so.
func adoptFromOtherKind(request schemaext.FacetComparisonRequest, subject objectidentity.ID, result *schemaext.FacetComparisonResult) error {
	other := subject
	other.Kind = objectidentity.KindMatView
	if subject.Kind == objectidentity.KindMatView {
		other.Kind = objectidentity.KindView
	}
	desired, declared, err := schemaext.FacetAs[*chschema.DesiredViewSecurity](values(request.Desired, subject), chschema.ViewSecurityKind)
	if err != nil {
		return err
	}
	complete := request.Desired.Coverage.Lookup(chschema.ViewSecurityKind, subject).State == schemaext.Complete
	if unread, found := request.Current.Coverage.SubjectKnowledge(chschema.ViewSecurityKind, other); found && !declared && !complete &&
		(unread.State == schemaext.Unrepresentable || unread.State == schemaext.Uninspected) {
		return fmt.Errorf("%w: %s takes the place of %s, whose security clause the read could not describe (%s); state the clause in the source",
			ptaherr.ErrUnsupportedFeature, subject, other, unread.Reason)
	}
	current, held, err := schemaext.FacetAs[*chschema.ObservedViewSecurity](values(request.Current, other), chschema.ViewSecurityKind)
	if err != nil || !held {
		return err
	}
	if err := chschema.ValidateObservedViewSecurity(current); err != nil {
		return err
	}
	if declared {
		if err := chschema.ValidateDesiredViewSecurity(desired); err != nil {
			return err
		}
		if desired.Mode != chschema.SecurityDefiner || desired.Definer != "" || current.Mode != chschema.SecurityDefiner {
			return nil
		}
		return nameDefiner(result, subject, current.Desired())
	}
	if complete || current.Mode == chschema.SecurityInvoker {
		return nil
	}
	return adoptFacet(result, subject, current.Desired())
}

// sameSecurity reports whether a view of kind held with current runs the way
// desired declares. A nil operand is a view without a clause.
func sameSecurity(kind objectidentity.Kind, desired *chschema.DesiredViewSecurity, current *chschema.ObservedViewSecurity) bool {
	if desired == nil && current == nil {
		return true
	}
	if desired == nil {
		return kind == objectidentity.KindView && current.Mode == chschema.SecurityInvoker
	}
	if current == nil {
		return kind == objectidentity.KindView && desired.Mode == chschema.SecurityInvoker
	}
	if desired.Mode != current.Mode {
		return false
	}
	return desired.Mode != chschema.SecurityDefiner || desired.Definer == "" || desired.Definer == current.Definer
}
