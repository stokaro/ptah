package schemaload

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/sqlschema"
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
// the files: a SQL source is parsed, never run. A dialect whose grammar refuses
// the document at fault is ruled out by that document alone, so a typing
// mistake in a large schema is not read again in full.
func (o Options) loadSQL(ctx context.Context, read sqlReader) (*schemamodel.Database, error) {
	db, err := read(ctx, o.schemaFileOptions())
	if err == nil || (o.Dialect != "" && !o.DialectAssumed) {
		return db, err
	}
	refused := refusedDocument(err)
	// A warning of a reader nobody asked for would read as one about the
	// schema, so the trials run under a report of their own that has no stream.
	unread := rundiag.With(ctx, rundiag.New(rundiag.Options{}))
	var reading []string
	for _, dialect := range capability.DefaultDialects() {
		if refused != nil && !sqlschema.CanParse(refused, dialect, sqlschema.Options{Owners: o.sql(), NameFolding: o.NameFolding}) {
			continue
		}
		trial := o
		trial.Dialect = dialect
		trial.Logf = nil
		if _, trialErr := read(unread, trial.schemaFileOptions()); trialErr == nil {
			reading = append(reading, "--dialect "+dialect)
		}
	}
	if len(reading) == 0 || ctx.Err() != nil {
		return nil, err
	}
	readAs := "no dialect is set"
	if o.Dialect != "" {
		readAs = "it was read as " + o.Dialect + ", the default"
	}
	return nil, fmt.Errorf("%w; %s, and the source reads with %s", err, readAs, strings.Join(reading, " or "))
}

// refusedDocument returns the text of the document err refuses, and nil where
// err names none or it cannot be read.
func refusedDocument(err error) []byte {
	refusal, ok := errors.AsType[*ptaherr.ParseError](err)
	if !ok || refusal.File == "" {
		return nil
	}
	data, readErr := os.ReadFile(refusal.File)
	if readErr != nil {
		return nil
	}
	return data
}
