package schemascope

import (
	"context"
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/core/selectext"
)

func validateFilter(ctx context.Context, selections selectext.Set) error {
	if !selections.Selected() {
		return selectext.ErrUnselected
	}
	if ctx == nil {
		return fmt.Errorf("%w: schema filtering requires a context", schemaext.ErrInvalidValue)
	}
	return ctx.Err()
}
