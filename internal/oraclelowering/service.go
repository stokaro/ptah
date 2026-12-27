// Package oraclelowering rewrites a declared schema into the shape a read of an
// Oracle database reports, before the two are compared.
package oraclelowering

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
)

// Service lowers a declared schema for Oracle. Its zero value is ready for
// concurrent use.
type Service struct{}

// LowerDesired returns a copy of the declared schema without what Oracle gives
// a column through its domain, or the schema itself where that changes nothing.
// The input is not modified. A nil context or schema, a canceled context, and
// another target than Oracle return an error and no schema, and so does a
// declared table that only another statement than CREATE TABLE creates, where
// the database does not hold it.
func (Service) LowerDesired(ctx context.Context, request schemapreparation.LoweringRequest) (*schemamodel.Database, error) {
	if ctx == nil || request.Desired == nil {
		return nil, fmt.Errorf("%w: Oracle lowering requires a context and a desired schema", schemapreparation.ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if platform.NormalizeDialect(request.Target) != platform.Oracle {
		return nil, fmt.Errorf("%w: Oracle lowering on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if err := refuseKeptTables(request.Desired, request.Current); err != nil {
		return nil, err
	}
	return withoutDomainDefaults(request.Desired, request.Current, request.Semantics.DefaultSchema)
}
