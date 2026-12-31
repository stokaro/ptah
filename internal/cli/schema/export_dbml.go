package schema

import (
	"context"

	"ptah.run/core/schemamodel"
	"ptah.run/core/schemaproperties"
)

// ownedTableOptions gives the options of db's tables the form a database read
// has, so the export reports the engine, character set or STRICT of a file under
// the name it reports them for a database.
//
// Options the owner refuses stay as the source states them. This export writes
// none of them, so it has no use for the refusal, which the commands that plan
// or render the table give; the renderer still counts such a table as one with
// options it leaves out.
func ownedTableOptions(
	ctx context.Context, db *schemamodel.Database, dialect string, runtime schemaproperties.Runtime,
) (*schemamodel.Database, error) {
	if dialect == "" {
		return db, nil
	}
	decoded, err := schemaproperties.DecodeTables(ctx, db, dialect, runtime)
	if err == nil {
		return decoded, nil
	}
	return db, ctx.Err()
}
