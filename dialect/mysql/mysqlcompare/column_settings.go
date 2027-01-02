package mysqlcompare

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/ownerservice"
)

var columnOwner = ownerservice.On("MySQL column", mysqlschema.Targets()...)

// ColumnService is the comparison owner of [mysqlschema.ColumnSettingsKind]
// on columns.
//
// The column comparison records an ON UPDATE change in the same column
// difference as a type change. Keep the requested settings intact so that
// one MODIFY COLUMN writes both. The collation comparison detects a change
// of character set through the collation it selects.
type ColumnService struct{}

// CompareFacets returns the declared settings unchanged, with no changes. It
// refuses another target, another kind and an owner that is not a column.
func (ColumnService) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	if err := columnOwner.Check(ctx, request.Target, "comparison"); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{mysqlschema.ColumnSettingsKind}) {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: unsupported MySQL column comparison kinds", schemaext.ErrInvalidValue)
	}
	for _, owner := range request.Owners {
		if owner.Subject.Kind != objectidentity.KindColumn {
			return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: MySQL column settings attached to %s", schemaext.ErrInvalidValue, owner.Subject)
		}
	}
	desired := schemaext.FacetState{Records: slices.Clone(request.Desired.Records), Coverage: request.Desired.Coverage}
	return schemaext.FacetComparisonResult{Complete: true, Desired: desired}, ctx.Err()
}
