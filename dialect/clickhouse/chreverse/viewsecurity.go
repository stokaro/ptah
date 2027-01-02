package chreverse

import (
	"context"
	"fmt"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/ownerservice"
)

var viewSecurityOwner = ownerservice.On("ClickHouse view security", platform.ClickHouse)

// ViewSecurityService reconstructs the prior security clause of views from
// captured operands. It performs no inspection. Its zero value is ready for
// concurrent use.
type ViewSecurityService struct{}

// ReverseChanges returns ordered inverse clauses and the clause each forward
// change leaves. A view gets back the clause it had, and a plain view that had
// none runs as INVOKER again. A materialized view that had none keeps the clause the forward change gave it: ClickHouse has no
// statement that takes it away, and replacing the view would discard its rows,
// so that reversal carries no change and states the limitation. Errors and
// cancellation return no partial batch, and no input operand is changed.
func (ViewSecurityService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return viewSecurityOwner.Reverse(ctx, request, reverseViewSecurityChange)
}

func reverseViewSecurityChange(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	change, ok := record.Value.(*chdiff.ViewSecurity)
	view := record.Subject.Kind == objectidentity.KindView || record.Subject.Kind == objectidentity.KindMatView
	if !ok || !view || record.Subject.Name.Empty() {
		return schemaext.Reversal{}, fmt.Errorf("%w: reversal requires a ClickHouse security change on a view", schemaext.ErrInvalidValue)
	}
	if err := chdiff.ValidateViewSecurity(change); err != nil {
		return schemaext.Reversal{}, err
	}
	return reverseViewSecurity(record.Subject, change)
}

func reverseViewSecurity(subject objectidentity.ID, change *chdiff.ViewSecurity) (schemaext.Reversal, error) {
	// A nil Value states that the forward change leaves no clause.
	forward := schemaext.ProjectedValue{Placement: schemaext.FacetPlacement, Kind: chschema.ViewSecurityKind}
	var left *chschema.ObservedViewSecurity
	if change.After != nil {
		var err error
		if left, err = change.After.Observed(); err != nil {
			return schemaext.Reversal{}, err
		}
		forward.Value = left.Clone()
	}
	reversal := schemaext.Reversal{Change: schemaext.ChangeRecord{Subject: subject}, ForwardState: []schemaext.ProjectedValue{forward}}
	if subject.Kind == objectidentity.KindMatView && change.Before == nil {
		reversal.Strategy = "keep the security clause the change gave the materialized view"
		reversal.Limitations = []string{fmt.Sprintf("Materialized view %s had no SQL SECURITY clause, and ClickHouse has no statement that takes one away. "+
			"The view keeps the clause and its rows; to remove the clause, drop the view and create it again.", subject.Name.Source)}
		return reversal, nil
	}
	reversal.Change.Value = chdiff.NewViewSecurity(subject.Kind, left, change.Before.Desired())
	reversal.Strategy = "give the view back the security it had"
	return reversal, nil
}
