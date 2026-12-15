package mssqlreverse

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemaprojection"
	"ptah.run/internal/mssqlkey"
)

// Constraints projects what a SQL Server key, foreign key or CHECK change
// does to the rest of the table a reverse plan starts from. Its zero value is
// ready for concurrent use.
//
// The answer is nothing. The SQL Server catalog read holds a primary key or a
// UNIQUE constraint without its backing index, so adding or dropping one
// changes no captured index. SQL Server takes a primary key only over columns
// declared NOT NULL, refusing a nullable one with error 8111, and dropping the
// key leaves them NOT NULL, so no column changes either. A foreign key and a
// CHECK create nothing beside themselves. The table after the change is the
// one the request states.
//
// A key's rowstore clustering affects its backing index and no separate
// captured object. Other facets require their owner's lifecycle projection.
type Constraints struct{}

// ProjectConstraints returns the request's After state, or an unavailable
// reason for a change whose constraint carries facets. It refuses a request
// for any target but SQL Server.
func (Constraints) ProjectConstraints(ctx context.Context, request schemaprojection.ConstraintRequest) (schemaprojection.ConstraintResult, error) {
	if ctx == nil {
		return schemaprojection.ConstraintResult{}, fmt.Errorf("%w: context is required", schemaprojection.ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return schemaprojection.ConstraintResult{}, err
	}
	if request.Target != platform.SQLServer {
		return schemaprojection.ConstraintResult{}, fmt.Errorf("%w: SQL Server constraint projection received target %q", schemaprojection.ErrInvalid, request.Target)
	}
	for _, change := range request.Changes {
		for _, operand := range []*catalog.Constraint{change.Before, change.After} {
			if operand != nil && !operand.Facets.Without(mssqlkey.Kind).IsZero() {
				return schemaprojection.ConstraintResult{Unavailable: "constraint facets require their owner's lifecycle projection"}, nil
			}
		}
	}
	state := request.After.Clone()
	return schemaprojection.ConstraintResult{State: &state}, nil
}
