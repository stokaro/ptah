// Package privilegeconvert projects PostgreSQL default privileges between their
// desired and observed representations for the owner of package pgdefaultprivilege.
// A projection is a prediction, never a claim that a server was inspected;
// source coverage travels separately.
package privilegeconvert

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/internal/ownerservice"
)

var serviceOwner = ownerservice.Owner{Label: "PostgreSQL default privilege", Serves: platform.IsPostgresFamily}

// Service converts default privileges. Its zero value is ready for concurrent use and
// never reads a database.
type Service struct{}

// ConvertFeatures converts an ordered batch without mutating its inputs. It
// accepts PostgreSQL-family targets and opposite desired and observed
// representations. A declaration projects to the observation it predicts
// (see [pgdefaultprivilege.Desired.Observed]), and an observation to the
// declaration that keeps it as it is (see
// [pgdefaultprivilege.Observed.Desired]). Any error, including
// cancellation, returns no partial result.
func (Service) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return serviceOwner.Convert(ctx, request, convert)
}

func convert(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	switch typed := value.(type) {
	case *pgdefaultprivilege.Desired:
		if from == schemaext.Desired {
			if err := pgdefaultprivilege.ValidateDesired(typed); err != nil {
				return nil, err
			}
			return typed.Observed(), nil
		}
	case *pgdefaultprivilege.Observed:
		if from == schemaext.Observed {
			if err := pgdefaultprivilege.ValidateObserved(typed); err != nil {
				return nil, err
			}
			return typed.Desired(), nil
		}
	}
	return nil, fmt.Errorf("%w: unexpected %s default privilege value %T", schemaext.ErrInvalidValue, from, value)
}
