package schemaload

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemafile"
)

// sqlReader reads the SQL sources of a load with opts.
type sqlReader func(ctx context.Context, opts schemafile.Options) (*schemamodel.Database, error)

// loadSQL runs read with the load's own options. Where the operator named no
// dialect and the source is refused, the refusal ends with the dialects that
// do read it.
//
// Without a dialect the reader takes only what every engine writes the same
// way, and a command's default dialect reads one engine's SQL, so a refusal of
// a clause another engine owns, such as ClickHouse's EPHEMERAL, says nothing
// about the file. Ptah's own SQL export is such a file: a schema inspected
// from a server is written in that server's SQL. Every command that loads
// without a dialect of the operator's takes --dialect.
//
// Only a refused load pays for the other reads, and none of them reaches past
// the files: a SQL source is parsed, never run.
func (o Options) loadSQL(ctx context.Context, read sqlReader) (*schemamodel.Database, error) {
	db, err := read(ctx, o.schemaFileOptions())
	if err == nil || (o.Dialect != "" && !o.DialectAssumed) {
		return db, err
	}
	var reading []string
	for _, dialect := range capability.DefaultDialects() {
		trial := o
		trial.Dialect = dialect
		trial.Logf = nil
		if _, trialErr := read(ctx, trial.schemaFileOptions()); trialErr == nil {
			reading = append(reading, "--dialect "+dialect)
		}
	}
	if len(reading) == 0 || ctx.Err() != nil {
		return nil, err
	}
	return nil, fmt.Errorf("%w; no dialect is set, and the source reads with %s", err, strings.Join(reading, " or "))
}
