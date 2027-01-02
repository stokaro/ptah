package mysqlconvert

import (
	"context"
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/ownerservice"
)

var columnOwner = ownerservice.On("MySQL", mysqlschema.Targets()...)

// ColumnService converts [mysqlschema.ColumnSettingsKind] values. An
// observation becomes the declaration that writes it exactly, the inherited
// character set included, so an exported column keeps the settings it was
// read with; a declaration becomes the observation a server reports for it.
type ColumnService struct{}

// ConvertFeatures converts a batch between the desired and the observed
// representation, in order. Another target, another direction and another
// value type are refused.
func (ColumnService) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return columnOwner.Convert(ctx, request, convertColumnSettings)
}

func convertColumnSettings(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	if from == schemaext.Desired {
		declared, ok := value.(*mysqlschema.DesiredColumnSettings)
		if !ok {
			return nil, fmt.Errorf("%w: expected desired MySQL column settings, got %T", schemaext.ErrInvalidValue, value)
		}
		if err := mysqlschema.ValidateDesiredColumnSettings(declared); err != nil {
			return nil, err
		}
		return declared.Observed(), nil
	}
	observed, ok := value.(*mysqlschema.ObservedColumnSettings)
	if !ok {
		return nil, fmt.Errorf("%w: expected observed MySQL column settings, got %T", schemaext.ErrInvalidValue, value)
	}
	if err := mysqlschema.ValidateObservedColumnSettings(observed); err != nil {
		return nil, err
	}
	return observed.Desired(), nil
}
