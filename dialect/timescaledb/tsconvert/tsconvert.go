// Package tsconvert projects TimescaleDB values between their desired and
// observed representations. A projection is a prediction, never a claim that
// a server was inspected; source coverage travels separately.
package tsconvert

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/timescaledb/tsschema"
	"ptah.run/internal/ownerservice"
)

var serviceOwner = ownerservice.Owner{Label: "TimescaleDB", Serves: platform.IsPostgresFamily}

// Service converts hypertable and continuous-aggregate values. Its zero value
// is ready for concurrent use and never reads a database.
type Service struct{}

// ConvertFeatures converts an ordered batch without mutating its inputs. It
// accepts PostgreSQL-family targets and opposite desired and observed
// representations. Any error, including cancellation, returns no partial
// result. A hypertable whose dimension the catalog did not report has no
// declaration and is refused rather than converted into one that names no
// column.
func (Service) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return serviceOwner.Convert(ctx, request, convert)
}

func convert(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	switch typed := value.(type) {
	case *tsschema.DesiredHypertable:
		if from == schemaext.Desired {
			return typed.Observed()
		}
	case *tsschema.ObservedHypertable:
		if from == schemaext.Observed {
			return typed.Desired()
		}
	case *tsschema.DesiredContinuousAggregate:
		if from == schemaext.Desired {
			return typed.Observed()
		}
	case *tsschema.ObservedContinuousAggregate:
		if from == schemaext.Observed {
			return typed.Desired()
		}
	}
	return nil, fmt.Errorf("%w: unexpected %s TimescaleDB value %T", schemaext.ErrInvalidValue, from, value)
}
