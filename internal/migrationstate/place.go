// Package migrationstate reads the two states a migration is planned from:
// the desired schema, named as the migration file will name it, and the
// database, read at the scope a comparison with that schema needs and
// narrowed by the run's selection. [Read] is the whole step and [Place] is
// the part that decides names.
//
// `ptah migrations generate` writes a migration from these states through
// [ptah.run/migration/generator.PlanMigration], and `ptah migrations plan`
// prints one from them. Both call [Read], which is what keeps the printed
// plan a preview of the written file: two copies of the read agree when the
// second is written and stop agreeing when the first changes.
package migrationstate

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/readscope"
	"ptah.run/internal/schemaprep"
)

// Place returns desired with every name it writes without a schema placed in
// the current schema of the connection info describes, and ctx asking the read
// of that database to name every object's schema, the current schema's
// included, even when the connection's URL pins search_path. A migration file
// runs later, on a session whose search path nobody knows when it is planned,
// so both sides of the comparison name each object by its schema, and so does
// every statement planned from them: an ALTER, a COMMENT, a GRANT, a foreign
// key and a user-type reference reach the object compared, and not a
// same-named object the search path of the session the file runs on finds
// first, such as one in pg_catalog. Placing only a rendered DROP would leave
// the others free to resolve elsewhere.
//
// On an engine that does not resolve names along a search path, desired is
// returned as it is; the context asks for qualified names there too, and a
// reader with nothing to qualify ignores the request. desired is not modified.
//
// The returned context is for the read of the database and the steps that
// pair its names with desired. The comparison and the planning after it take
// the caller's context.
func Place(ctx context.Context, info catalog.ServerInfo, desired *schemamodel.Database) (context.Context, *schemamodel.Database, error) {
	described, found := platform.Lookup(info.Dialect)
	if !found || described.Schemas.Selection != descriptor.SchemaSelectionSearchPath {
		return readscope.FullyQualified(ctx), desired, nil
	}
	placed, err := schemaprep.PlaceUnqualified(desired, info.Schema, info.Dialect)
	if err != nil {
		return ctx, nil, fmt.Errorf("place migration object names: %w", err)
	}
	return readscope.FullyQualified(ctx), placed, nil
}
