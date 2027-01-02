// Package mssqlconvert projects SQL Server security policies, and the options
// a routine's header writes, between their desired and observed
// representations. A projection is a prediction, never a claim that a server
// was inspected; source coverage travels separately.
package mssqlconvert

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/internal/ownerservice"
)

var serviceOwner = ownerservice.On("SQL Server feature", platform.SQLServer)

// Service converts security policy and EXECUTE AS values. Its zero value is
// ready for concurrent use and never reads a database.
type Service struct{}

// ConvertFeatures converts an ordered batch without mutating its inputs. It
// accepts SQL Server and opposite desired and observed representations. A
// declaration converts with its defaults resolved, and an observation into a
// declaration that names every value. Any error, including cancellation,
// returns no partial result.
func (Service) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return serviceOwner.Convert(ctx, request, convert)
}

func convert(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	switch typed := value.(type) {
	case *mssqlschema.DesiredSecurityPolicy:
		if from == schemaext.Desired {
			return typed.Observed()
		}
	case *mssqlschema.ObservedSecurityPolicy:
		if from == schemaext.Observed {
			return typed.Desired()
		}
	case *mssqlschema.DesiredRoutineOptions:
		if from == schemaext.Desired {
			return typed.Observed()
		}
	case *mssqlschema.ObservedRoutineOptions:
		if from == schemaext.Observed {
			return typed.Desired()
		}
	}
	return nil, fmt.Errorf("%w: unexpected %s SQL Server feature value %T", schemaext.ErrInvalidValue, from, value)
}
