package migrationstate

import (
	"context"
	"fmt"
	"io"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/devclean"
	"ptah.run/internal/portablegrants"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/schemavalidate"
	"ptah.run/internal/tablelookup"
	"ptah.run/internal/unmodelednote"
)

// Request is what narrows the two states [Read] returns. The zero value reads
// the schemas the connection's URL covers and the desired schema names,
// leaves out only what the dialect's reader leaves out by default, and
// selects everything.
type Request struct {
	// Targets resolves the engine the desired schema is scoped to for the check
	// of the columns its keys and indexes name. It is required; see
	// [schemavalidate.RefuseColumnReferences].
	Targets schemaext.TargetResolver
	// ServerObjects are the kinds of objects that belong to the whole server. A
	// read of a replayed history describes the ones the history writes; see
	// [devclean.Baseline.ReadContext].
	ServerObjects []schemaext.ServerObjectKind
	// Selections is the selector vocabulary of the run's owners, which the
	// feature objects of a history table leave by; see
	// [atlasfilter.NewHistoryTables].
	Selections selectext.Set
	// Schemas are the schemas the caller asked to read. Empty lets the URL
	// decide, together with every schema the desired schema names; see
	// [schemascope.ComparisonReadNames].
	Schemas []string
	// RevisionTables names the migrator's bookkeeping tables beside the Atlas
	// revision table. The current state leaves out each one the desired schema
	// does not declare, so a plan never drops the record of the migrations
	// already applied; see [atlasfilter.HistoryTables]. RevisionTableSchemas
	// limits the names to the schemas the migrator writes in.
	RevisionTables       []string
	RevisionTableSchemas []string
	// Environment names the extensions and publications the database held
	// before a replay built the current state from a migration directory. The
	// current state leaves out each one the desired schema does not declare.
	// A run that reads the target itself, rather than a database it built,
	// leaves it zero, which leaves out nothing; see [devclean.WithoutKept].
	Environment devclean.Environment
	// Exclusion leaves the objects it names out of both states.
	Exclusion atlasfilter.Exclusion
	// ExcludeSources names, for a selector of Exclusion, the source the caller
	// read it from, for the warning about a selector that matched nothing.
	ExcludeSources atlasfilter.ExcludeSources
	// Inclusion keeps only the objects it selects on both states, after
	// Exclusion. Selectors that select nothing are refused.
	Inclusion schemacompare.Inclusion
	// Diagnostics receives the warning about an exclude selector that matched
	// nothing on either state. Nil discards it.
	Diagnostics io.Writer
}

// States are the two sides a migration is planned from, and the schemas the
// database was read at.
type States struct {
	// Desired is the desired schema, placed by [Place] and narrowed by the
	// selection.
	Desired *schemamodel.Database
	// Current is the database as read, narrowed by the selection, with its
	// grants made relative to the database a statement runs in.
	Current *catalog.Database
	// Schemas are the schemas the database was read at.
	Schemas []string
}

// Read reads the database conn is connected to and returns it beside desired
// as the two states a migration is planned from.
//
// The desired schema is placed by [Place], and the database is read with the
// names placement expects. Both are filtered by the exclusion: desired once
// before the read, because the schemas a read covers are resolved from what
// desired declares and an excluded object must not bring its schema in, and
// both again after the read, when the database says which spelling and which
// key each declared name pairs with. The inclusion applies last. The current
// state leaves out the revision tables and the environment the request names,
// and its grants on the connected database name the database a statement runs
// in rather than the one read ([portablegrants.Relative]): the file may run in
// a database of another name.
//
// It is one function, not one per command, because the SQL `migrations plan`
// prints has to be the SQL `migrations generate` writes. Each step here
// changes a statement both commands render, and a step one command took and
// the other did not has made them differ twice (stokaro/ptah#7269,
// stokaro/ptah#7273). A step a caller does not need is a field of [Request]
// it leaves zero, never a second copy of the read.
func Read(ctx context.Context, conn *dbschema.DatabaseConnection, desired *schemamodel.Database, request Request) (States, error) {
	info := conn.Info()
	// The read and the pairing see the placed names; the selection reads
	// only what it keeps.
	readCtx, desired, err := Place(request.Inclusion.ReadContext(ctx), info, desired)
	if err != nil {
		return States{}, err
	}
	desired, err = schemaprep.PrepareTableReferences(desired, tablelookup.ConnectionScopeOf(info))
	if err != nil {
		return States{}, err
	}
	// Checked on the placed schema and ahead of the selection, as `schema apply`
	// checks it; see [schemavalidate.CollectTargetColumnReferenceProblems].
	if err := schemavalidate.RefuseColumnReferences(request.Targets, desired, info.Dialect); err != nil {
		return States{}, err
	}
	exclusion := request.Exclusion
	naming := atlasfilter.NativeNaming(info)
	declared := desired
	desired, _, err = exclusion.Desired(desired, naming)
	if err != nil {
		return States{}, fmt.Errorf("apply exclude selectors to the desired schema: %w", atlasfilter.NameSource(err, request.ExcludeSources))
	}
	schemas, err := schemascope.ComparisonReadNames(readCtx, info, request.Schemas, conn, desired)
	if err != nil {
		return States{}, fmt.Errorf("error reading database schema: %w", err)
	}
	source, _ := ctx.Value(replayKey{}).(replaySource)
	replayed := source.conn != nil && source.conn == conn
	if replayed {
		readCtx = source.baseline.ReadContext(readCtx, request.ServerObjects)
	}
	current, err := dbschema.ReadSchemaWithSchemasContext(exclusion.ReadContext(readCtx), conn, schemas)
	if err != nil {
		return States{}, fmt.Errorf("error reading database schema: %w", err)
	}
	if replayed {
		if err := source.baseline.RestorePreview(current); err != nil {
			return States{}, fmt.Errorf("restore replayed objects: %w", err)
		}
	}
	current = devclean.WithoutKept(current, request.Environment, devclean.DeclaredEnvironment(desired))
	// Found before the selection narrows either side, and left out after it, so
	// a selector that names a history table still names a table the run read.
	history := atlasfilter.NewHistoryTables(request.Selections, info, revisiontable.Tables{Names: request.RevisionTables, Schemas: request.RevisionTableSchemas})
	historyTables, err := history.In(current, declared)
	if err != nil {
		return States{}, fmt.Errorf("find the migration history tables: %w", err)
	}
	target := schemascope.Target{Info: info, Names: conn}
	// A selector meets one spelling of a name the target reads as one on both
	// sides, the spelling the read found; see [schemascope.Pairing].
	if exclusion.Excludes() || request.Inclusion.Includes() {
		declared, err = target.Respell(readCtx, declared, current)
		if err != nil {
			return States{}, fmt.Errorf("apply the selection: %w", err)
		}
	}
	// The desired side names a declared key by the key the database holds,
	// which only the read can say; the first pass decided which schemas to
	// read.
	naming.LiveKeys = atlasfilter.KeysOf(current)
	desired, desiredReport, err := exclusion.Desired(declared, naming)
	if err != nil {
		return States{}, fmt.Errorf("apply exclude selectors to the desired schema: %w", atlasfilter.NameSource(err, request.ExcludeSources))
	}
	current, currentReport, err := exclusion.Observed(current, naming)
	if err != nil {
		return States{}, fmt.Errorf("apply exclude selectors to the database schema: %w", atlasfilter.NameSource(err, request.ExcludeSources))
	}
	atlasfilter.ReportUnmatched(request.Diagnostics, request.ExcludeSources, desiredReport, currentReport)
	unmodelednote.Report(ctx, request.Diagnostics, "the database", current)
	current, err = history.Observed(current, historyTables)
	if err != nil {
		return States{}, fmt.Errorf("leave out the migration history tables: %w", err)
	}
	current = portablegrants.Relative(current)
	current, desired, err = request.Inclusion.Apply(ctx, target, naming, current, desired)
	if err != nil {
		return States{}, err
	}
	return States{Desired: desired, Current: current, Schemas: schemas}, nil
}

type replayKey struct{}

type replaySource struct {
	conn     *dbschema.DatabaseConnection
	baseline devclean.Baseline
}

// WithReplay supplies the declarations the replay guard kept outside its
// temporary database. Only the exact replay session uses this state.
func WithReplay(ctx context.Context, conn *dbschema.DatabaseConnection, baseline devclean.Baseline) context.Context {
	return context.WithValue(ctx, replayKey{}, replaySource{conn: conn, baseline: baseline})
}
