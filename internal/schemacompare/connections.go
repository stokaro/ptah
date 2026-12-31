package schemacompare

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/atlascheckform"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/readscope"
	"ptah.run/internal/schemastate"
	"ptah.run/internal/sqlitevirtual"
)

// DiffConnections compares open databases. Each read stays on the caller's
// session, including private in-memory databases that share the same URL.
func DiffConnections(ctx context.Context, from, to *dbschema.DatabaseConnection, opts Options) (atlasreport.SchemaDiff, *difftypes.SchemaDiff, error) {
	ctx = opts.Policy.PlanningContext(ctx, opts.Diagnostics)
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}
	dialect := from.Info().Dialect
	if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}
	ctx = readscope.Qualified(atlasfilter.ReadScope(ctx, opts.Runtime.Selections(), opts.Exclude, opts.Include))
	read := schemastate.ResolveOptions{
		Runtime: opts.Runtime, Dialect: dialect, ServerScope: true, RequestedSchemas: opts.Schemas,
		Schemas: opts.Schemas, Include: opts.Include, Exclude: opts.Exclude, ReportIgnored: opts.Diagnostics,
	}
	current, err := read.ReadDatabase(ctx, from, "--from")
	if err != nil {
		return atlasreport.SchemaDiff{}, nil, fmt.Errorf("load --from schema: %w", err)
	}
	read.BuiltByCaller = opts.ToReplaysMigrations
	desired, err := ComparedWith(read, current).ReadDatabase(ctx, to, "--to")
	if err != nil {
		return atlasreport.SchemaDiff{}, nil, fmt.Errorf("load --to schema: %w", err)
	}
	if err := RefuseHiddenNames(current, desired); err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}
	server := func(context.Context, *schemamodel.Database, *catalog.Database) (Server, error) {
		return Server{Capabilities: backslashmode.ForLater(from.Info().Capabilities)}, nil
	}
	result, err := Compare(ctx, from, current, desired, dialect, server, DevServerSides{}, opts)
	if err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}
	return result.Plan(ctx, opts, dialect, atlascheckform.Spellings{})
}
