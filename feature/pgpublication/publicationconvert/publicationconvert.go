// Package publicationconvert projects PostgreSQL publications between their
// desired and observed representations for the owner of package pgpublication.
// A projection is a prediction, never a claim that a server was inspected;
// source coverage travels separately.
package publicationconvert

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgpublication"
	"ptah.run/internal/ownerservice"
)

var serviceOwner = ownerservice.On("PostgreSQL publication", platform.Postgres)

// Service converts publications. Its zero value is ready for concurrent use and
// never reads a database.
type Service struct{}

// ConvertFeatures converts an ordered batch without mutating its inputs. It
// accepts the PostgreSQL target and opposite desired and observed
// representations. A declaration projects to the observation it predicts
// (see [pgpublication.DesiredPublication.Observed]), and an observation to the
// declaration that keeps it as it is (see
// [pgpublication.ObservedPublication.Desired]). Any error, including
// cancellation, returns no partial result.
func (Service) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return serviceOwner.Convert(ctx, request, convert)
}

func convert(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	switch typed := value.(type) {
	case *pgpublication.DesiredPublication:
		if from == schemaext.Desired {
			if err := pgpublication.ValidateDesired(typed); err != nil {
				return nil, err
			}
			return typed.Observed(), nil
		}
	case *pgpublication.ObservedPublication:
		if from == schemaext.Observed {
			if err := pgpublication.ValidateObserved(typed); err != nil {
				return nil, err
			}
			return typed.Desired(), nil
		}
	}
	return nil, fmt.Errorf("%w: unexpected %s publication value %T", schemaext.ErrInvalidValue, from, value)
}
