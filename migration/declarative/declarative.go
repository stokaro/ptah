// Package declarative scopes a schema comparison and executes a rendered plan
// without writing a migration revision.
package declarative

import (
	"context"
	"fmt"
	"io"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasschema"
	"ptah.run/migration/migrator"
	"ptah.run/migration/planner"
)

// Selection applies the schema CLI's selectors to both sides of a comparison.
// Include narrows the selection and Exclude removes matching objects.
// Diagnostics receives warnings about unmatched exclusions when set.
type Selection struct {
	Include     []string
	Exclude     []string
	Diagnostics io.Writer
}

// Filter pairs the observed and desired schemas under the connection's name
// rules. Compare the returned pair together. The connection resolves catalog
// names, and runtime supplies the same feature selectors as the comparison.
func (s Selection) Filter(ctx context.Context, conn *dbschema.DatabaseConnection, runtime selectext.Runtime,
	current *catalog.Database, desired *schemamodel.Database) (*catalog.Database, *schemamodel.Database, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if conn == nil || runtime == nil || current == nil || desired == nil {
		return nil, nil, fmt.Errorf("schema selection requires a connection, runtime and both schemas")
	}
	selection := atlasschema.LiveSelection{Names: conn, Include: s.Include, Exclude: s.Exclude, Diagnostics: s.Diagnostics}
	if err := selection.Validate(runtime.Selections()); err != nil {
		return nil, nil, err
	}
	return selection.Apply(ctx, runtime, conn.Info(), current, desired)
}

// Apply executes a trusted plan rendered for conn. Use the same target for
// comparison, rendering and execution. The caller owns approval, locking,
// and checking that the schema still matches the reviewed starting state.
// A failed batch may have taken effect in part unless [RolledBack] reports
// that the server rolled back the entire batch.
func Apply(ctx context.Context, conn *dbschema.DatabaseConnection, plan planner.RenderedPlan, mode migrator.MigrationTxMode) error {
	return atlasschema.ApplyRendered(ctx, conn, plan, mode)
}

// RolledBack reports whether a failed apply confirmed a complete rollback.
// False alone does not establish that any statement took effect.
func RolledBack(err error) bool { return atlasschema.RolledBack(err) }
