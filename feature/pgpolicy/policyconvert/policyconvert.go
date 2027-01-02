// Package policyconvert projects PostgreSQL row-security values between their
// desired and observed representations for the owner of package pgpolicy. A
// projection is a prediction, never a claim that a server was inspected;
// source coverage travels separately.
package policyconvert

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgpolicy"
	"ptah.run/internal/ownerservice"
)

var serviceOwner = ownerservice.Owner{Label: "PostgreSQL row-security", Serves: platform.IsPostgresFamily}

// Service converts policies and table switches. Its zero value is ready for
// concurrent use and never reads a database.
type Service struct{}

// ConvertFeatures converts an ordered batch without mutating its inputs. It
// accepts PostgreSQL-family targets and opposite desired and observed
// representations. Any error, including cancellation, returns no partial
// result.
//
// A declaration projects with PostgreSQL's defaults resolved, and through the
// server's spelling where a probe attached one. A policy TO CURRENT_ROLE,
// CURRENT_USER or SESSION_USER without that spelling is refused: the catalog
// records the role the keyword resolved to when the policy was created, and
// no prediction can name it. An observation projects to the declaration that
// asks for exactly what it holds.
func (Service) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return serviceOwner.Convert(ctx, request, convert)
}

func convert(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	switch typed := value.(type) {
	case *pgpolicy.DesiredPolicy:
		if from == schemaext.Desired {
			return typed.Observed()
		}
	case *pgpolicy.ObservedPolicy:
		if from == schemaext.Observed {
			return typed.Desired()
		}
	case *pgpolicy.DesiredTableState:
		if from == schemaext.Desired {
			return typed.Observed()
		}
	case *pgpolicy.ObservedTableState:
		if from == schemaext.Observed {
			return typed.Desired()
		}
	}
	return nil, fmt.Errorf("%w: unexpected %s row-security value %T", schemaext.ErrInvalidValue, from, value)
}
