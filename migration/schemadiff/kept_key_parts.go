package schemadiff

import (
	"context"
	"fmt"
	"log/slog"

	"ptah.run/internal/rundiag"
	"ptah.run/migration/schemadiff/internal/compare"
)

// warnKeptKeyParts raises one warning for each primary key the comparison keeps
// with a direction or a prefix length the desired schema does not state
// ([compare.CheckPrimaryKeyParts]).
func warnKeptKeyParts(ctx context.Context, kept []compare.KeptPrimaryKey) {
	stream := rundiag.Stream(ctx)
	for _, key := range kept {
		_ = rundiag.Warn(ctx, stream, rundiag.KeptKeyParts, rundiag.Record{
			Key: key.Table,
			Line: fmt.Sprintf("table %s: the database holds %s, and the schema states no sort direction or prefix length for the key, "+
				"so the key is kept as it is. A Go annotation, a YAML file and a key written on its column cannot state one; "+
				"a table key in an SQL or HCL file can", key.Table, key.Key),
			Attrs: []slog.Attr{slog.String("table", key.Table), slog.String("key", key.Key)},
		})
	}
}
