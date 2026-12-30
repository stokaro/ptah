package schemacompare

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/atlaschange"
	"ptah.run/internal/atlascheckform"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/clickhouserbac"
	"ptah.run/internal/concurrentindex"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/definer"
	"ptah.run/internal/devclean"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/invalidindex"
	"ptah.run/internal/omissionnote"
	"ptah.run/internal/pgsystemschema"
	"ptah.run/internal/planstyle"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/routineloss"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemamode"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/schemaremoval"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/schemaselection"
	"ptah.run/internal/schemastate"
	"ptah.run/internal/schemavalidate"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/tablelookup"
	"ptah.run/internal/undecidednote"
	"ptah.run/internal/unmodelednote"
	"ptah.run/internal/unreadtables"
	"ptah.run/internal/valuecontext"
	"ptah.run/internal/viewrename"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// moveToFromContext moves the desired values of a --to side read from a
// database to the context of the database the --from side was read from: the
// --from database, or the dev database a --from file or directory was created
// on. An executable provider binds every value it reads to the database it
// read (ADR 0046), and refuses a comparison that holds values bound to two
// databases. The values move as a rehearsal moves the target's (ADR 0086);
// where [valuecontext.Move] moves nothing, or either side is no read, the
// states come back as they are. A --to file is bound to the database the diff
// names already; see [sourceDatabaseURL]. The --to state is the diff's own, so
// its values are replaced in place.
//
// When a side that moved was read in a dev realm, both sides leave out the
// permissions on the database root, as a rehearsal's baseline does; see
// [devclean.WithoutDatabaseGrants].
func moveToFromContext(
	ctx context.Context, runtime engine.SchemaRuntime, dialect string, fromState, toState schemastate.State,
) (from, to schemastate.State, err error) {
	if fromState.Address == "" || toState.Address == "" || toState.Schema == nil {
		return fromState, toState, nil
	}
	moved, err := valuecontext.Move(ctx, runtime, dialect, toState.Address, fromState.Address, toState.Schema)
	if err != nil {
		return fromState, toState, fmt.Errorf("bind the --to schema to the --from database: %w", err)
	}
	if !moved {
		return fromState, toState, nil
	}
	realm, err := readsADevRealm(ctx, runtime, dialect, fromState.Address, toState.Address)
	if err != nil {
		return fromState, toState, err
	}
	if realm {
		fromState.DB, toState.Schema = devclean.WithoutDatabaseGrants(fromState.DB, toState.Schema)
	}
	return fromState, toState, nil
}

// readsADevRealm reports whether any of addresses names a dev realm: a context
// whose database is not the root its authored references are read against, as
// [namesDevRealm] reads a connection's.
func readsADevRealm(ctx context.Context, contexts schemaext.DatabaseContextResolver, dialect string, addresses ...string) (bool, error) {
	for _, address := range addresses {
		bound, err := contexts.ResolveDatabaseContext(ctx, schemaext.DatabaseContextRequest{Target: dialect, Address: address})
		if err != nil {
			return false, err
		}
		if !bound.IsZero() && bound.Database != bound.SourceDatabase {
			return true, nil
		}
	}
	return false, nil
}

// Server is what a schema diff plans for: the capability set, the
// character set facts a --from document is projected with, and how the dev
// server compares the names of two documents, nil where it was not asked.
// plannedFor names the server the set describes where the run names no
// version and holds no connection, as [offlinePlannedFor] says it, and is
// empty otherwise.
type Server struct {
	Capabilities capability.Capabilities
	PlannedFor   string
	Facts        goschematodb.ServerFacts
	Identifiers  *identifier.Semantics
}

// offlineCapabilityRefusal adds to err, a comparison's failure, the way to
// plan for another server, where err refuses a declaration for a capability
// the target lacks and the run could have named that server: plannedFor names
// the server it planned for (see [offlinePlannedFor]), and its surface has a
// flag for a version. Every other error comes back as it is. The refusal
// stays reachable through errors.Is and errors.As.
func offlineCapabilityRefusal(err error, opts Options, plannedFor string) error {
	capErr, refused := errors.AsType[*ptaherr.CapabilityError](err)
	if !refused || plannedFor == "" || opts.ServerVersionFlag == "" ||
		!slices.Contains(capability.All(), capability.Capability(capErr.Feature)) {
		return err
	}
	return fmt.Errorf("%w; the run plans for %s, and %s names the version of another server to plan for",
		err, plannedFor, opts.ServerVersionFlag)
}

// checkDiffSelections settles what the selectors of a comparison matched,
// once both sides are scoped and before the dev database root is set or
// anything is compared.
//
// One empty side is how a create or a drop looks. An --include selection that
// matched neither side cannot answer the requested comparison, so it fails
// instead of reporting a false synced result to CI.
//
// An exclude selector that matched nothing on either side gets the same
// split: diff previews rather than executes, so it keeps its exit status and
// says on Diagnostics that the selector protected nothing, while a caller that
// executes the plan sets [Options.RefuseUnmatchedExclude] and receives the
// [atlasfilter.UnmatchedExcludeError] instead.
func checkDiffSelections(fromErr, toErr error, fromReport, toReport atlasfilter.ExcludeReport, opts Options) error {
	if EmptySelection(fromErr) && EmptySelection(toErr) {
		return fromErr
	}
	unmatched := opts.ExcludeSources.Written(atlasfilter.UnmatchedAcrossStates(fromReport, toReport))
	stored := atlasfilter.StoredSpellings(fromReport, toReport)
	if opts.RefuseUnmatchedExclude && len(unmatched) > 0 {
		return &atlasfilter.UnmatchedExcludeError{Selectors: unmatched, Sources: opts.ExcludeSources, Stored: stored}
	}
	ReportUnmatchedExclude(opts.Diagnostics, unmatched, opts.ExcludeSources, stored)
	return nil
}

// replaysCurrent reports whether the --from side of a comparison through
// conn is a migration directory replayed on the dev database rather than a
// read of a database. Its account and definers are the replay's, not those of
// the database a plan is applied to.
func replaysCurrent(conn *dbschema.DatabaseConnection, fromState schemastate.State) bool {
	return conn != nil && fromState.Kind != schemastate.KindDatabase
}

// scopedDiffSides prepares the two resolved sides for scoping: both are
// narrowed on a dev server, the one-database rule reads the narrowed sides, the
// documents' unqualified names are placed, and the constraint owners and
// indexes of each document are checked before selection can hide them.
func scopedDiffSides(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	resolver schemaext.TargetResolver,
	fromState, toState schemastate.State,
	dialect string,
	sides DevServerSides,
	devSource, devURL string,
) (from, to schemastate.State, err error) {
	// The dev-server scope comes first: it refuses what CE refuses on a dev
	// server, in CE's words, and narrows a one-schema document to the one
	// database. The one-database rule then reads the narrowed sides.
	fromState, toState, err = ScopeOnDevServer(fromState, toState, sides)
	if err != nil {
		return schemastate.State{}, schemastate.State{}, err
	}
	if err := validateResolvedDiffScope(fromState, toState, dialect); err != nil {
		return schemastate.State{}, schemastate.State{}, err
	}
	toState, err = placeToScope(fromState, toState, dialect)
	if err != nil {
		return schemastate.State{}, schemastate.State{}, err
	}
	fromState, toState, err = placeDiffDocuments(ctx, conn, fromState, toState, dialect, devSource, devURL)
	if err != nil {
		return schemastate.State{}, schemastate.State{}, err
	}
	defaultSchema, _ := DiffPatternScope(dialect, fromState, toState)
	if fromState.DB == nil && toState.DB == nil {
		if pinnedSchema, pinned := schemaselection.URLScope(devURL); pinned {
			defaultSchema = pinnedSchema
		}
	}
	names := tablelookup.ScopeOf(dialect, defaultSchema)
	for _, read := range []schemastate.State{toState, fromState} {
		if read.IdentifierSemantics != nil {
			names = tablelookup.SessionScopeOf(dialect, *read.IdentifierSemantics).In(defaultSchema)
		}
	}
	for _, state := range []*schemastate.State{&fromState, &toState} {
		if state.DB != nil {
			continue
		}
		state.Schema, err = schemaprep.PrepareTableReferences(state.Schema, names)
		if err != nil {
			return schemastate.State{}, schemastate.State{}, fmt.Errorf("compare schemas: %w", err)
		}
	}
	if err := refuseDocumentColumnReferenceProblems(resolver, dialect, fromState, toState); err != nil {
		return schemastate.State{}, schemastate.State{}, err
	}
	return fromState, toState, nil
}

// refuseDocumentColumnReferenceProblems checks declared indexes and keys on
// each file side, before selection. Database and replay sources have already
// been checked by the server.
func refuseDocumentColumnReferenceProblems(resolver schemaext.TargetResolver, dialect string, sides ...schemastate.State) error {
	for _, side := range sides {
		if side.DB != nil {
			continue
		}
		problems, err := schemavalidate.CollectTargetColumnReferenceProblems(resolver, side.Schema, dialect)
		if err != nil {
			return err
		}
		if len(problems) != 0 {
			return errors.New(problems[0].String())
		}
	}
	return nil
}

// diffNameFolding is how the servers of a diff's sides compare database and
// table names, for its selectors to meet names by; see
// [atlasfilter.Scope.NameFolding]. A side read from a database or replayed on
// a dev database states its server's folding. The sides fold names when one
// of them folds and every other such side does too; a side read from a
// document says nothing, and a server that keeps names apart by case keeps
// the selectors exact on both sides.
func diffNameFolding(sides ...schemastate.State) catalog.NameFolding {
	folding := catalog.NameFoldingUnknown
	for _, side := range sides {
		switch side.NameFolding {
		case catalog.NameFoldingFolds:
			folding = catalog.NameFoldingFolds
		case catalog.NameFoldingExact:
			return catalog.NameFoldingExact
		}
	}
	return folding
}

// requireDiffDatabases is [requireServerDatabases] for a diff whose --from side
// is a whole server.
func requireDiffDatabases(fromState, toState schemastate.State, scope atlasfilter.Scope) error {
	if !fromState.WholeServer {
		return nil
	}
	return requireServerDatabases(toState.Schema, scope)
}

// selectionOfDiff is the scope both sides of a diff are filtered by, captured
// over the two of them.
func selectionOfDiff(ctx context.Context, sides diffSides, dialect string, opts Options) (atlasfilter.Scope, error) {
	from, to := sides.from, sides.to
	scope := atlasfilter.Scope{
		Schemas:        sides.schemas,
		Include:        opts.Include,
		IncludeSource:  opts.IncludeSource,
		Exclude:        opts.Exclude,
		ExcludeSources: opts.ExcludeSources,
		Selections:     opts.Runtime.Selections(),
		Dialect:        dialect,
		NameFolding:    diffNameFolding(from, to),
	}
	scope.DefaultSchema, scope.RealmRelativePatterns = DiffPatternScope(dialect, from, to)
	scope.DevSchema = diffDevSchema(from, to)
	var err error
	scope.Bindings, err = ScopeBindings(ctx, opts.Runtime, dialect, sides.identifiers, scope, generatedSide(from.Schema), DatabaseSide(from.DB),
		generatedSide(to.Schema), DatabaseSide(to.DB))
	if err != nil {
		return atlasfilter.Scope{}, err
	}
	if scope.ForeignKeyIndexes, err = ScopeForeignKeyIndexes(opts.Runtime, dialect); err != nil {
		return atlasfilter.Scope{}, err
	}
	return scope, requireDiffDatabases(from, to, scope)
}

// Compare is the part of a schema diff that runs once both sides
// are resolved: scoping, the refusals, the comparison and the plan.
//
// conn is the connection the --from side was read on, while it is still open,
// or nil when the --from side is not a database or a replayed migration
// directory. With it, the comparison asks that server how it spells each
// expression the --to side declares; without it, the two are compared as
// text. See [withResolvedDiffSources] for when it is held.
func Compare(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	fromState, toState schemastate.State,
	dialect string,
	resolveServer func(context.Context, *schemamodel.Database, *catalog.Database) (Server, error),
	sides DevServerSides,
	opts Options,
) (Result, error) {
	// A side read from the dev database holds that database's own
	// extensions and publications, which neither source declared,
	// and the starting point a docker block gave it.
	fromState, toState = fromState.WithoutEnvironment(toState.Holds()),
		toState.WithoutEnvironment(fromState.Holds())
	originalFrom := fromState
	var err error
	fromState, err = fromState.WithoutStartingPoint(ctx, toState, dialect, opts.Runtime)
	if err != nil {
		return Result{}, err
	}
	toState, err = toState.WithoutStartingPoint(ctx, originalFrom, dialect, opts.Runtime)
	if err != nil {
		return Result{}, err
	}
	fromState, toState, err = moveToFromContext(ctx, opts.Runtime, dialect, fromState, toState)
	if err != nil {
		return Result{}, err
	}
	opts.Policy = opts.Policy.ForDialect(dialect)
	prepared, err := preparedDiffSides(ctx, conn, fromState, toState, dialect, sides, opts)
	if err != nil {
		return Result{}, err
	}
	fromState, toState = prepared.from, prepared.to

	scope, err := selectionOfDiff(ctx, prepared, dialect, opts)
	if err != nil {
		return Result{}, err
	}
	fromSide, toSide := scopeDiffStates(ctx, fromState, toState, scope, dialect, opts.Runtime)
	if err := cmp.Or(fromSide.err, toSide.err); err != nil {
		return Result{}, err
	}
	fromSide, toSide, err = withoutDiffHistory(fromState, toState, fromSide, toSide, dialect, opts)
	if err != nil {
		return Result{}, err
	}
	from, fromReport, fromErr := fromSide.schema, fromSide.report, fromSide.selectionErr
	to, toReport, toErr := toSide.schema, toSide.report, toSide.selectionErr
	ApplyExtensionSupportCoverage(to, fromSide.selection, toSide.selection)
	fromSide, baselineErr := withDocumentBaseline(fromState, fromSide, dialect)
	if baselineErr != nil {
		return Result{}, baselineErr
	}
	if err := checkDiffSelections(fromErr, toErr, fromReport, toReport, opts); err != nil {
		return Result{}, err
	}

	if err := setDiffRoot(ctx, dialect, opts.DevURL, fromSide.database, opts.Runtime); err != nil {
		return Result{}, err
	}
	// A comparison on a held connection runs the SQLite virtual-table guard
	// itself, and the guard reads the drop policy from here; see
	// [DiffPolicy.CompareOptions]. schema apply sets the same fields.
	compareOpts := opts.Policy.CompareOptions()
	if err := opts.Policy.RequestReorder(compareOpts); err != nil {
		return Result{}, err
	}
	compareOpts.Dialect = dialect
	// Two whole MySQL-family servers are compared database by database too,
	// as the pinned community binary v1.3.0 compares them: measured on MySQL
	// 8.4.11 and MariaDB 11.8.9, `schema diff` between two servers plans
	// CREATE DATABASE and DROP DATABASE (stokaro/ptah#3789).
	compareOpts.ServerSchemas = comparesTwoServers(fromState, toState)
	compareOpts.DesiredGrantsComplete = desiredGrantsComplete(toState, opts)
	compareOpts.DesiredOrigin, compareOpts.CurrentOrigin = stateOrigin(toState), stateOrigin(fromState)
	compareOpts.DesiredReadGrants = desiredReadGrants(toState, opts)

	// Offline comparisons have no live target metadata, so this adapter applies
	// the target validation that the connected comparison performs.
	// A SQLite virtual table on the --from side is an object --to cannot
	// declare, so comparing them plans a DROP nobody asked for
	// (stokaro/ptah#1028).
	//
	// It gets the same diff policy that filters the diff below, because the
	// refusal is a claim about a statement and a skipped drop deletes that
	// statement before it is rendered.
	virtualPolicy := opts.Policy.VirtualTablePolicy()
	if err := sqlitevirtual.ValidateComparison(dialect, to, fromSide.database, virtualPolicy); err != nil {
		return Result{}, err
	}

	if err := validateClickHouseRBAC(dialect, to, fromSide.database); err != nil {
		return Result{}, err
	}
	server, fromSide, err := plannedServer(ctx, resolveServer, to, fromSide, fromState, dialect, opts.Runtime)
	if err != nil {
		return Result{}, err
	}
	capabilities := server.Capabilities
	unvalidated, err := validateDiffDeclarations(
		ctx, conn, opts.Runtime, fromState, toState, to, fromSide.database, dialect, capabilities, server.Identifiers,
	)
	if err != nil {
		return Result{}, err
	}

	// Both documents and live reads may carry knowledge limits. Preserve them
	// beside the established changes; silence cannot establish agreement.
	WithSecretRotation(compareOpts, opts.Policy)
	if conn == nil {
		compareOpts.IdentifierSemantics = offlineDiffSemantics(toState, server.Identifiers)
	}
	compareOpts.ReplayedCurrent = replaysCurrent(conn, fromState)
	// The comparison plans for the server validation and rendering plan for;
	// see [diffCapabilities]. A comparison on conn reads the connection's
	// capabilities instead.
	compared, undecided, err := compareDiffSides(ctx, conn, to, fromSide.database, compareOpts, capabilities, opts.Runtime)
	if err != nil {
		return Result{}, offlineCapabilityRefusal(err, opts, server.PlannedFor)
	}
	// A held connection's comparison records the check it went without
	// itself; see [schemadiff.ValidateDesiredSchema].
	if unvalidated != "" {
		compared.UnvalidatedTarget = unvalidated
	}
	// A database the diff policy keeps has no drop for the selection to block.
	planned, _ := ApplyDiffPolicy(compared, opts.Policy, dialect)
	if err := reportDiffNotes(ctx, opts.Diagnostics, undecided, planned); err != nil {
		return Result{}, err
	}
	if compareOpts.ReplayedCurrent {
		definer.WarnUnnamedViews(opts.Diagnostics, compared, dialect)
	}
	// Neither side's objects of a kind Ptah does not model reach the comparison,
	// so a report that the two match says nothing about them. Each side is the
	// scoped one, so an object the selection left out is not named.
	unmodelednote.Report(ctx, opts.Diagnostics, "--from", fromSide.database)
	unmodelednote.Report(ctx, opts.Diagnostics, "--to", toSide.database)
	// A feature object --from holds that --to does not manage gets no
	// statement either, and is named for the same reason.
	ReportSkipped(opts.Diagnostics, compared.SkippedFeatures)
	ReportUnmanagedWithDenies(opts.Diagnostics, compared, opts.ReportDenies)
	invalidindex.ReportReplaced(opts.Diagnostics, compared.InvalidIndexesReplaced)
	ReportUnvalidated(opts.Diagnostics, compared.UnvalidatedTarget)
	ReportUndecidedExpressions(opts.Diagnostics, compared.UndecidedExpressions)
	unreadtables.ReportDeclared(opts.Diagnostics, compared.KeptTablesDeclared)
	viewrename.Report(opts.Diagnostics, compared, dialect)
	routineloss.Report(opts.Diagnostics, compared, dialect)
	diff, err := reviewedDiff(opts, dialect, compared, to, fromSide.database, virtualPolicy, capabilities, fromState, toState)
	if err != nil {
		return Result{}, err
	}
	concurrency := concurrentindex.Policy{Create: opts.Policy.ConcurrentIndexCreate, Drop: opts.Policy.ConcurrentIndexDrop}
	drops, policyErr := concurrency.ResolveForTarget(diff, to, fromSide.database, dialect, capabilities)
	if policyErr != nil {
		return Result{}, policyErr
	}
	return Result{
		Compared: compared,
		Planned:  diff,
		Desired:  to,
		planOptions: planext.Options{
			Capabilities:         capabilities,
			ConcurrentIndexes:    opts.Policy.ConcurrentIndexCreate,
			OnlineAlter:          opts.Policy.OnlineAlter,
			NotNullLockSafe:      opts.Policy.NotNullLockSafe,
			MaterializedLockSafe: opts.Policy.MaterializedLockSafe,
			Clauses:              opts.Policy.Clauses,

			ConcurrentIndexDropRefs: drops,
			ConcurrentIndexRefs: DeclaredConcurrentIndexRefs(
				opts.Policy, diff, to, fromSide.database, dialect, capabilities,
			),
			OmitNullBackfill:    opts.OmitNullBackfill,
			AllowTableRebuild:   opts.Policy.AllowsTableRebuild(dialect),
			TableRebuildRequest: opts.Policy.TableRebuildRequest,
			RecreateMovedTables: opts.Policy.RecreateMovedTables,
			MovedTablesRequest:  opts.Policy.MovedTablesRequest,
			SkipCheckScan:       opts.Policy.SkipCheckScan,
			SkipChangeKinds:     opts.Policy.SkipChangeKinds,
			Statements:          planstyle.Statements,
			Shape:               opts.Shape,
		},
		report: atlasreport.SchemaDiffOptions{
			Dialect: dialect, From: from, To: to,
			Limits: diffComparisonLimits(fromState, toState, fromSide.database, toSide.database),
		},
	}, nil
}

// Result is a schema diff compared and not yet planned: the comparison,
// the comparison with the diff policy applied, the --to declaration it was
// made against, and what the plan and the report are made with.
type Result struct {
	Compared, Planned *difftypes.SchemaDiff
	Desired           *schemamodel.Database
	planOptions       planext.Options
	report            atlasreport.SchemaDiffOptions
}

// Plan renders the diff, each CHECK it adds written as spellings say, and
// returns the report with the diff the policy left.
func (d Result) Plan(
	ctx context.Context,
	opts Options,
	dialect string,
	spellings atlascheckform.Spellings,
) (atlasreport.SchemaDiff, *difftypes.SchemaDiff, error) {
	respelled := *d.Compared
	spellings.Respell(&respelled)
	changes, explaining, err := plannedDiffChanges(ctx, opts, &respelled, d.Planned, dialect, d.planOptions)
	if err != nil {
		return atlasreport.SchemaDiff{}, nil, err
	}
	report := d.report
	report.Changes, report.ExplainingLines = changes, explaining
	return atlasreport.NewSchemaDiff(report), d.Planned, nil
}

// diffComparisonLimits names the source coverage a SQL diff cannot infer from
// an empty plan. A whole-server MySQL-family read sees the databases visible
// to its account; a refused role read cannot compare grants even when neither
// side declares a role. Neither limitation is a schema change.
func diffComparisonLimits(fromState, toState schemastate.State, from, to *catalog.Database) []atlasreport.SchemaDiffLimit {
	var limits []atlasreport.SchemaDiffLimit
	for _, side := range []struct {
		name  string
		state schemastate.State
		read  *catalog.Database
	}{
		{name: "--from", state: fromState, read: from},
		{name: "--to", state: toState, read: to},
	} {
		if side.state.DB == nil || side.read == nil {
			continue
		}
		if _, limited := side.read.NotDescribed.Limit(coverage.Role); limited {
			limits = append(limits, atlasreport.SchemaDiffLimit{
				Side: side.name, Kind: "roles and grants", Reason: "the source did not describe this kind",
			})
		}
		if side.state.WholeServer {
			limits = append(limits, atlasreport.SchemaDiffLimit{
				Side: side.name, Kind: "database list", Reason: "only databases visible to the connected account were read",
			})
		}
	}
	return limits
}

// reviewedDiff checks compared, the comparison of the desired state with
// current, before it is planned, and returns it with opts.Policy applied.
//
// The planned-change half of target validation applies to offline
// comparisons as well: a table both sides name and describe differently is
// rebuilt by the SQLite planner, which destroys a module's storage as surely
// as a drop (stokaro/ptah#1028). A database side read at one schema is noted,
// and refused where a key leaves that schema
// ([refuseReferencesBeyondOneSchemaReads]). The drops a schema mode leaves
// undecided are refused as well ([schemamode.RefuseDrops]).
func reviewedDiff(
	opts Options,
	dialect string,
	compared *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	current *catalog.Database,
	virtualPolicy sqlitevirtual.Policy,
	capabilities capability.Capabilities,
	fromState, toState schemastate.State,
) (*difftypes.SchemaDiff, error) {
	if err := sqlitevirtual.ValidatePlannedChanges(dialect, current, compared, virtualPolicy); err != nil {
		return nil, err
	}
	if err := opts.Policy.ReviewOtherDialects(opts.Diagnostics, compared, dialect, capabilities); err != nil {
		return nil, err
	}
	diff, omitted := ApplyDiffPolicy(compared, opts.Policy, dialect)
	if !diff.HasChanges() {
		ReportOmitted(opts.Diagnostics, omitted)
	}
	noteOneSchemaReads(opts, dialect, fromState, toState)
	if err := refuseReferencesBeyondOneSchemaReads(oneSchemaReads(dialect, opts.Schemas, fromState, toState)); err != nil {
		return nil, err
	}
	if err := schemamode.RefuseDrops(opts.Runtime, opts.Policy.UndecidedSchemaObjects, diff, desired); err != nil {
		return nil, err
	}
	return diff, nil
}

// and beyond the schemas the other side, other, names that it was not read at.
type oneSchemaRead struct {
	side, other, schema string
	beyond              []string
	// declared is the other side's desired state, and references is how the
	// database side's server reads a reference written without a schema
	// ([refuseReferencesBeyondOneSchemaReads]).
	declared   *schemamodel.Database
	references tablelookup.Scope
}

// oneSchemaReads names each database side of a diff read at one schema of a
// database that holds others, on an engine whose desired state declares
// schemas ([descriptor.Comparison.DeclaredSchemas]) but reads one schema by
// default. A URL that selects the whole database sets RealmScoped and needs
// no warning. A side whose read found no other schema
// ([catalog.Database.SchemasOutOfScope] empty) is left out: the note would
// send the operator to schemas the database does not have, and every object
// the other side declares elsewhere is absent from it indeed. A read that did
// not list them keeps the note. SQL Server in schema mode reads the
// schema its schema parameter names, or else at the default schema of the
// connection's user, and the other schemas of the database are not compared.
// Measured on SQL Server 2025, a --from database holding app.t1 beside a --to
// file declaring app.t1 plans CREATE TABLE [app].[t1], which fails on that
// database.
func oneSchemaReads(dialect string, requested []string, fromState, toState schemastate.State) []oneSchemaRead {
	described, ok := platform.Lookup(dialect)
	if !ok || len(requested) > 0 || !described.Comparison.DeclaredSchemas {
		return nil
	}
	if selection := described.Schemas.Selection; selection != "" && selection != descriptor.SchemaSelectionMode {
		return nil
	}
	var reads []oneSchemaRead
	for _, side := range []struct {
		name, otherName string
		state, other    schemastate.State
	}{
		{name: "--from", otherName: "--to", state: fromState, other: toState},
		{name: "--to", otherName: "--from", state: toState, other: fromState},
	} {
		state := side.state
		if state.Kind != schemastate.KindDatabase || state.RealmScoped || state.WholeServer || state.DefaultSchema == "" {
			continue
		}
		if state.DB != nil && state.DB.SchemasOutOfScope != nil && len(state.DB.SchemasOutOfScope) == 0 {
			continue
		}
		read := oneSchemaRead{
			side: side.name, other: side.otherName, schema: state.DefaultSchema,
			declared: side.other.Schema, references: tablelookup.ScopeOf(dialect, state.DefaultSchema),
		}
		if state.IdentifierSemantics != nil {
			read.references = tablelookup.SessionScopeOf(dialect, *state.IdentifierSemantics)
		}
		// Two databases read at one schema each are compared as one schema
		// ([placeToScope]), so the schema the other side was read at is not
		// beyond this one.
		paired := ""
		if readAtOneSchema(state) && readAtOneSchema(side.other) {
			paired = side.other.DefaultSchema
		}
		// A declaration DeclaredSchemaNames cannot read names no schema here;
		// the comparison that follows refuses it.
		declared, _ := schemascope.DeclaredSchemaNames(side.other.Schema)
		for _, name := range declared {
			if !strings.EqualFold(name, state.DefaultSchema) && !strings.EqualFold(name, paired) {
				read.beyond = append(read.beyond, name)
			}
		}
		reads = append(reads, read)
	}
	return reads
}

// noteOneSchemaReads reports the database sides of a diff read at one schema
// ([oneSchemaReads]) to opts.Diagnostics where opts.NoteOneSchemaReads asks
// for it.
func noteOneSchemaReads(opts Options, dialect string, fromState, toState schemastate.State) {
	if opts.NoteOneSchemaReads {
		reportOneSchemaReads(opts.Diagnostics, oneSchemaReads(dialect, opts.Schemas, fromState, toState))
	}
}

// reportOneSchemaReads writes a note to diagnostics, which may be nil, for
// each of reads: the schema it was read at, and the schemas the other side
// declares beyond it, whose objects the plan reads as absent.
func reportOneSchemaReads(diagnostics io.Writer, reads []oneSchemaRead) {
	if diagnostics == nil {
		return
	}
	for _, read := range reads {
		note := fmt.Sprintf("Note: the %s database was read at schema %q alone; pass --schemas to compare others",
			read.side, read.schema)
		if len(read.beyond) > 0 {
			quoted := make([]string, 0, len(read.beyond))
			for _, name := range read.beyond {
				quoted = append(quoted, strconv.Quote(name))
			}
			note += fmt.Sprintf(". %s declares objects in %s, which this diff compares as absent from the database",
				read.other, strings.Join(quoted, ", "))
		}
		fmt.Fprintln(diagnostics, note+".")
	}
}

// plannedDiffChanges is the statements of diff's plan, each carrying the comment
// that names its change where the verb writes one.
func plannedDiffChanges(
	ctx context.Context,
	opts Options,
	compared, diff *difftypes.SchemaDiff,
	dialect string,
	planOptions planext.Options,
) ([]atlasreport.SchemaChange, []int, error) {
	if !enumrebuild.Plans(diff) {
		return nil, nil, nil
	}
	// diff is compared with the diff policy applied, and says whether there is
	// anything to plan. The plan is made from compared with the kinds the
	// policy skips, as schema apply makes it: the planner removes the same
	// changes again, and the statements open with a comment for each.
	var changes []atlasreport.SchemaChange
	planned := func(diff *difftypes.SchemaDiff) (plan planner.RenderedPlan, err error) {
		changes, plan, err = PlanChanges(ctx, opts.Runtime, diff, dialect, planOptions)
		return plan, err
	}
	var plan planner.RenderedPlan
	var refused []*enumrebuild.RefusedError
	var err error
	if opts.ShowRefusedChanges {
		plan, refused, err = enumrebuild.Shown(compared, planned)
	} else {
		plan, err = planned(compared)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("generate schema diff SQL: %w", err)
	}
	var explaining []int
	if opts.ChangeComments {
		if explaining, err = NameDiffChanges(changes, plan, dialect); err != nil {
			return nil, nil, fmt.Errorf("generate schema diff SQL: %w", err)
		}
		explaining = append(explaining, make([]int, len(refused))...)
	}
	for _, change := range refused {
		changes = append(changes, atlasreport.SchemaChange{Cmd: "-- NOT PLANNED: " + strings.ReplaceAll(change.Reason, "\n", " ")})
	}
	return changes, explaining, nil
}

// PlanChanges plans compared and returns its statements, with the plan that
// rendered them for [NameDiffChanges].
func PlanChanges(
	ctx context.Context,
	runtime planner.Runtime,
	compared *difftypes.SchemaDiff,
	dialect string,
	planOptions planext.Options,
) ([]atlasreport.SchemaChange, planner.RenderedPlan, error) {
	plan, err := planner.GenerateSchemaDiffTextPlan(ctx, runtime, compared, dialect, planOptions)
	if err != nil {
		return nil, planner.RenderedPlan{}, err
	}
	omissionnote.Report(ctx, rundiag.Stream(ctx), plan.Result.Omissions)
	statements, err := plan.Statements()
	if err != nil {
		return nil, planner.RenderedPlan{}, err
	}
	changes := make([]atlasreport.SchemaChange, 0, len(statements))
	for _, statement := range statements {
		changes = append(changes, atlasreport.SchemaChange{Cmd: statement})
	}
	return changes, plan, nil
}

// NameDiffChanges writes the comment that names each change on the first statement
// its node renders, as a migration file does. It returns, at the index of each
// change, how many of the comment lines the change's statement opens with
// explain it, which go below that comment; see [atlaschange.Explanation].
func NameDiffChanges(changes []atlasreport.SchemaChange, plan planner.RenderedPlan, dialect string) ([]int, error) {
	planned, err := plan.PlannedStatements()
	if err != nil {
		return nil, err
	}
	fragments, err := plan.Result.SQLFragments()
	if err != nil {
		return nil, err
	}
	names := atlaschange.For(dialect).Forward(plan.Request.Nodes)
	explaining := make([]int, len(changes))
	heading := -1
	at := 0
	for _, piece := range planned {
		if strings.TrimSpace(sqlutil.StripCommentsForDialect(piece.SQL, dialect)) == "" {
			continue
		}
		if at < len(changes) && piece.Node >= 0 && piece.Node != heading {
			changes[at].Comment = names[piece.Node]
			_, explaining[at] = atlaschange.Explanation(plan.Request.Nodes, fragments, heading+1, piece.Node)
			heading = piece.Node
		}
		at++
	}
	return explaining, nil
}

// compareDiffSides runs the comparison on conn when there is one, and offline
// otherwise.
//
// Without a connection, an expression the server rewrites -- a CHECK, a policy
// clause, an index predicate, a column default -- is compared as the text each
// side carries, and a --from database or replayed directory holds the server's
// text while a --to file holds the author's. Compared offline, a diff between a
// migration directory and the schema file it was written from drops and
// re-creates every one of them (stokaro/ptah#3651).
//
// caps are what an offline comparison plans for, and the zero set takes the
// dialect's default preset. A comparison on conn plans for the connection's
// server and ignores them.
func compareDiffSides(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	desired *schemamodel.Database,
	current *catalog.Database,
	opts *config.CompareOptions,
	caps capability.Capabilities,
	runtime schemadiff.DatabaseRuntime,
) (*difftypes.SchemaDiff, schemadiff.Diagnostics, error) {
	if conn == nil {
		return schemadiff.CompareReportingUndecidedAdditionsFor(ctx, desired, current, opts, caps, runtime)
	}
	compared, undecided, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(ctx, conn, desired, current, opts, runtime)
	if err != nil {
		return nil, schemadiff.Diagnostics{}, fmt.Errorf("compare schemas: %w", err)
	}
	return compared, undecided, nil
}

// offlineDiffSemantics is the identifier rules a diff without a held
// connection pairs names by: those a server answered for the names of both
// sides (resolved, nil where none was asked; see [documentIdentifiers] and
// [databaseIdentifiers]), those of the server the --to database was read
// from, and the dialect's offline rules otherwise.
//
// A --to database is read on a connection the diff does not hold for the
// comparison, and a URL that pins a schema -- a MySQL database, a PostgreSQL
// search_path -- reports its objects without that schema. Paired by the
// offline rules, which know nothing of the pinned schema, a --from file naming
// `f3a.t1` and the database's `t1` were two tables: measured on MySQL 8.4,
// MariaDB 11.4 and PostgreSQL 18, `schema diff --from <file> --to <database>`
// planned CREATE TABLE `t1` and DROP TABLE `f3a`.`t1` for a table both sides
// hold.
//
// A server is asked only on a dialect whose offline rules leave every name to
// the catalog, and there the rules a --to database was read with cover none
// of its names: preferred to the answer for both sides, they made every
// SQL Server `schema diff --from <file> --to <database>` fail with an invalid
// identifier semantics snapshot (stokaro/ptah#6749).
func offlineDiffSemantics(to schemastate.State, resolved *identifier.Semantics) *identifier.Semantics {
	switch {
	case resolved != nil:
		return new(resolved.Clone())
	case to.IdentifierSemantics != nil:
		return new(to.IdentifierSemantics.Clone())
	}
	return nil
}

// validateDesiredDiffComparison checks the target declaration before the
// document comparator, which does not otherwise validate target capabilities.
// It returns the target's name when the target's engine offers no validation
// service, which the comparison goes on without and the diff reports; see
// [difftypes.SchemaDiff.UnvalidatedTarget].
func validateDesiredDiffComparison(
	ctx context.Context,
	service schemavalidation.Runtime,
	desired *schemamodel.Database,
	current *catalog.Database,
	dialect string,
	capabilities capability.Capabilities,
	identifiers *identifier.Semantics,
) (string, error) {
	info := catalog.ServerInfo{Dialect: dialect, Capabilities: capabilities}
	if identifiers != nil {
		info.IdentifierSemantics = identifiers.Clone()
	}
	validated := schemadiff.ValidateDesiredSchema(ctx, service, desired, info)
	if validated != nil && !errors.Is(validated, schemavalidation.ErrNoService) {
		return "", validated
	}
	selected, err := service.ResolveTarget(dialect)
	if err != nil {
		return "", err
	}
	unvalidated := ""
	if validated != nil {
		unvalidated = selected.Name()
	}
	return unvalidated, schemadiff.ValidateRolePasswordComparison(desired, current, selected)
}

// validateDiffDeclarations runs the target validation of both sides before
// the declarations reach planning: the referenced-key rule of every side read
// from a document first, see [refuseDocumentReferenceProblems], then the --to
// declaration.
//
// Without a held connection, the --to declaration is validated here using the
// selected target's offline facts (stokaro/ptah#2315), or the identifier
// rules the dev server answered for two documents where it was asked
// (identifiers; see [documentIdentifiers]). A held connection
// validates the same schema with the identifier semantics that server
// resolves. Run here instead, the validation would use the offline rules, and
// on SQL Server those keep no two names apart: every table with two columns
// would be refused (stokaro/ptah#4122). A --from read from a document has no
// held connection, since conn is the connection the --from side was read on.
func validateDiffDeclarations(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	service schemavalidation.Runtime,
	fromState, toState schemastate.State,
	to *schemamodel.Database,
	current *catalog.Database,
	dialect string,
	capabilities capability.Capabilities,
	identifiers *identifier.Semantics,
) (string, error) {
	if err := refuseDocumentReferenceProblems(service, dialect, capabilities, fromState, toState); err != nil {
		return "", err
	}
	if conn != nil {
		return "", nil
	}
	return validateDesiredDiffComparison(ctx, service, to, current, dialect, capabilities, identifiers)
}

// refuseDocumentReferenceProblems refuses a side read from a document that
// holds a foreign key its engine's server refuses to create, as the community
// binary refuses it: that binary creates each document whole on its dev
// database, and measured with v1.3.0 on PostgreSQL, a --from or a --to that
// references a column no unique key covers exits 1 with the server's 42830,
// whatever --exclude selects. So the check reads the placed document whole,
// as [refuseDocumentColumnReferenceProblems] does, not the tables a run selects: a key
// whose referenced table is excluded is still checked. A --from refusal
// names the side, `load --from schema: ...`, as a --from that does not load
// is named; a --to refusal is the line the --to declaration's validation
// writes.
//
// Only the referenced-key rule is checked
// ([schemavalidate.CollectTargetForeignKeyReferenceProblems]), and only on an
// engine whose server applies it at CREATE TABLE
// ([ptah.run/core/platform/descriptor.Dialect.ForeignKeyReferencesCheckedAtCreate]).
// A --from document describes the state a plan starts from, and a server that
// takes a table the rule refuses, as SQLite does, can hold that state: a diff
// from it to a document that adds the key is the repair. The other target
// rules are left to the --to side for the same reason.
//
// A side read from a database or replayed from a migration directory holds
// only what its server accepted, and is not checked.
func refuseDocumentReferenceProblems(
	resolver schemaext.TargetResolver,
	dialect string,
	capabilities capability.Capabilities,
	fromState, toState schemastate.State,
) error {
	if !Descriptor(dialect).ForeignKeyReferencesCheckedAtCreate {
		return nil
	}
	for _, side := range []struct {
		state  schemastate.State
		prefix string
	}{
		{state: fromState, prefix: "load --from schema: "},
		{state: toState},
	} {
		if side.state.DB != nil {
			continue
		}
		problems, err := schemavalidate.CollectTargetForeignKeyReferenceProblems(resolver, side.state.Schema, dialect, capabilities)
		if err != nil {
			return err
		}
		if len(problems) != 0 {
			return fmt.Errorf("%s%w", side.prefix, problems[0])
		}
	}
	return nil
}

func validateDiffSystemSchemaStates(
	fromState, toState schemastate.State,
	dialect string,
) error {
	if err := validateDiffSystemSchemaState(fromState, dialect, "--from"); err != nil {
		return err
	}
	if err := validateDiffSystemSchemaState(toState, dialect, "--to"); err != nil {
		return err
	}
	return nil
}

func validateDiffSystemSchemaState(state schemastate.State, dialect, flag string) error {
	// Database and migration-directory states are introspected snapshots. Their
	// schema lists describe server namespaces; a migration directory's authored
	// SQL has already been executed and validated by replay before this point.
	if state.DB != nil {
		for _, schema := range state.DB.Schemas {
			if !pgsystemschema.IsPostgresFamilySystemSchema(dialect, schema.Name) {
				continue
			}
			return fmt.Errorf("validate %s database schema: %w", flag, &ptaherr.PlanError{
				Err: ptaherr.ErrInvalidSchemaDiff,
				Message: fmt.Sprintf(
					"observed server-owned PostgreSQL schema %q cannot be compared safely; its catalog objects are not migration-managed state",
					schema.Name,
				),
			})
		}
		return nil
	}
	if err := pgsystemschema.ValidateDeclaredPostgresSystemSchemas(
		dialect,
		state.Schema.Schemas,
	); err != nil {
		return fmt.Errorf("validate %s schema: %w", flag, err)
	}
	return nil
}

// RefuseHiddenNames is [schemastate.RefuseHiddenNames] for a diff, whose plan
// brings the database of fromState to toState. One side at most was read as the
// server of the other resolves names.
func RefuseHiddenNames(fromState, toState schemastate.State) error {
	return errors.Join(
		schemastate.RefuseHiddenNames(toState.NamesThere, fromState.Names),
		schemastate.RefuseHiddenNames(toState.Names, fromState.NamesThere),
	)
}

// ComparedWith is opts for the side of a diff that is resolved after first and
// compared with it. The later side is read as the server of the first resolves
// names, whichever side that is, since a diff has no target of its own: read
// under two search paths, the texts of two equal objects differ. A side no
// server was read for leaves opts as it is.
func ComparedWith(opts schemastate.ResolveOptions, first schemastate.State) schemastate.ResolveOptions {
	opts.CurrentServer = first.Server
	if first.Names != nil {
		opts.CurrentPath = func(context.Context) ([]string, error) { return first.Names.Path(), nil }
	}
	return opts
}

type scopedDiffState struct {
	schema       *schemamodel.Database
	database     *catalog.Database
	report       atlasfilter.ExcludeReport
	selection    atlasfilter.SelectionReport
	selectionErr error
	err          error
}

// scopeDiffStates projects both original comparison sides and repeats both
// projections in extension-support mode when either side matched a
// non-extension resource, and with the --to side's requirements when either
// side kept an object for a requirement alone (see [requirementScope]). The
// second pass is deliberately pair-wide: a match can exist on only one side
// while an unselected extension already exists on both, and filtering the
// other side would manufacture a change.
func scopeDiffStates(
	ctx context.Context,
	fromState, toState schemastate.State,
	scope atlasfilter.Scope,
	dialect string,
	runtime schemastate.StateRuntime,
) (fromSide, toSide scopedDiffState) {
	fromSide = scopeDiffState(ctx, fromState, withLiveKeys(scope, fromState, toState), "--from schema", dialect, runtime)
	toSide = scopeDiffState(ctx, toState, withLiveKeys(scope, toState, fromState), "--to schema", dialect, runtime)
	if fromSide.err != nil || toSide.err != nil {
		return fromSide, toSide
	}
	supportScope, supportChanged := extensionSupportScope(scope, fromSide.selection, toSide.selection)
	pairScope, requirementsChanged := requirementScope(supportScope, toSide.selection, fromSide.selection)
	if supportChanged || requirementsChanged {
		fromSide = scopeDiffState(ctx, fromState, withLiveKeys(pairScope, fromState, toState), "--from schema", dialect, runtime)
		toSide = scopeDiffState(ctx, toState, withLiveKeys(pairScope, toState, fromState), "--to schema", dialect, runtime)
	}
	if fromSide.err != nil || toSide.err != nil {
		return fromSide, toSide
	}
	return pairDiffSchemas(fromState, toState, fromSide, toSide)
}

// reportDiffNotes names on diagnostics what a diff leaves out of the SQL it
// prints: the declared objects the comparison could not decide, and each drop
// the selection blocked. A diff prints SQL and runs none, so neither stops it;
// a caller with nowhere to name them is refused instead.
func reportDiffNotes(ctx context.Context, diagnostics io.Writer, undecided schemadiff.Diagnostics, diff *difftypes.SchemaDiff) error {
	if diagnostics == nil {
		return cmp.Or(undecided.Err(), schemaremoval.RefuseBlocked(diff))
	}
	undecidednote.Report(ctx, diagnostics, undecided, "--from", "--to")
	schemaremoval.Report(diagnostics, diff)
	return nil
}

// pairDiffSchemas keeps a schema on both projected sides of a diff wherever
// one side's projection kept it and the other side has it; see
// [atlasfilter.PairSchemas]. The --from side is compared through its catalog
// and the --to side through its model, so those are the lists each side's
// kept names come from, and both representations of a side are restored.
func pairDiffSchemas(fromState, toState schemastate.State, fromSide, toSide scopedDiffState) (from, to scopedDiffState) {
	if fromSide.database == nil || toSide.schema == nil {
		return fromSide, toSide
	}
	fromKept, toKept := CatalogSchemaNames(fromSide.database), ModelSchemaNames(schemaprep.ServerDatabases(toSide.schema))
	return restoreDiffSchemas(fromState, fromSide, toKept), restoreDiffSchemas(toState, toSide, fromKept)
}

// restoreDiffSchemas restores on side, as [atlasfilter.PairSchemas] does, the
// schemas of state that other names, without changing a value side shares
// with state.
func restoreDiffSchemas(state schemastate.State, side scopedDiffState, other []string) scopedDiffState {
	if side.schema != nil && state.Schema != nil {
		if paired := atlasfilter.PairSchemas(schemaprep.ServerDatabases(state.Schema), side.schema.Schemas, other, modelSchemaName); len(paired) != len(side.schema.Schemas) {
			schema := *side.schema
			schema.Schemas = paired
			side.schema = &schema
		}
	}
	if side.database != nil {
		held := state.DB
		var all []catalog.Schema
		switch {
		case held != nil:
			all = held.Schemas
		case state.Schema != nil:
			all = goschematodb.SchemaEntries(schemaprep.ServerDatabases(state.Schema))
		}
		if paired := atlasfilter.PairSchemas(all, side.database.Schemas, other, CatalogSchemaName); len(paired) != len(side.database.Schemas) {
			database := *side.database
			database.Schemas = paired
			side.database = &database
		}
	}
	return side
}

// diffSides is the two sides of a schema diff once they are scoped and
// paired, with the --schemas names the selection takes.
type diffSides struct {
	from, to schemastate.State
	schemas  []string
	// identifiers are the rules the pairing compared names under, which the
	// scope's bindings are captured under; see [schemascope.Pairing.Identifiers].
	identifiers identifier.Semantics
}

// preparedDiffSides scopes the two sides, see [scopedDiffSides], and then
// pairs them, see [pairedDiffSides].
func preparedDiffSides(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	from, to schemastate.State,
	dialect string,
	sides DevServerSides,
	opts Options,
) (diffSides, error) {
	from, to, err := scopedDiffSides(ctx, conn, opts.Runtime, from, to, dialect, sides, opts.DevSource, opts.DevURL)
	if err != nil {
		return diffSides{}, err
	}
	return pairedDiffSides(ctx, conn, from, to, dialect, opts)
}

// pairedDiffSides spells the --schemas names, and every schema and relation
// name the document side declares, as the database side holds them, so that
// each selector meets one spelling of a name the target reads as one on both
// sides; see [schemascope.Pairing].
//
// The database side is paired on conn, the connection the diff holds to it,
// and otherwise by what its read recorded: the folding of a MySQL or MariaDB
// server, and for SQL Server nothing, so a name that differs from one on the
// other side only in case is refused there. Two documents are paired as the
// target compares names with no connection to say how: a name of the --to
// document that matches one of the --from document only in case is refused.
// Two databases, a run with no selector, and a target that compares names as
// bytes are returned as they came.
//
// Without it, `schema diff --from <server> --to <file> --schemas sales`
// against a server started with lower_case_table_names=1 keeps the held
// sales.t, leaves out the declared Sales.t, and plans DROP DATABASE `sales`
// (stokaro/ptah#6785).
func pairedDiffSides(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	from, to schemastate.State,
	dialect string,
	opts Options,
) (diffSides, error) {
	unpaired := diffSides{from: from, to: to, schemas: opts.Schemas, identifiers: identifier.ForDialect(dialect)}
	if len(opts.Schemas) == 0 && len(opts.Include) == 0 && len(opts.Exclude) == 0 ||
		from.DB != nil && to.DB != nil {
		return unpaired, nil
	}
	held, document := from, &to
	if from.DB == nil && to.DB != nil {
		held, document = to, &from
	}
	target := schemascope.Target{Info: catalog.ServerInfo{
		Dialect: dialect, Schema: held.DefaultSchema, NameFolding: held.NameFolding,
	}}
	if conn != nil && held.DB != nil {
		target = schemascope.Target{Info: conn.Info(), Names: conn}
	}
	pairing, err := target.Pairing(ctx, opts.Schemas, document.Schema, held.DB)
	if err != nil {
		return diffSides{}, fmt.Errorf("apply the selection: %w", err)
	}
	if pairing.Exact() {
		unpaired.identifiers = pairing.Identifiers()
		return unpaired, nil
	}
	var schemas []string
	var respelled *schemamodel.Database
	if held.DB != nil {
		schemas, respelled, err = pairing.Selection(opts.Schemas, document.Schema, held.DB)
	} else {
		schemas, respelled, err = pairing.DocumentSelection(opts.Schemas, document.Schema, held.Schema)
	}
	if err != nil {
		return diffSides{}, fmt.Errorf("apply the selection: %w", err)
	}
	document.Schema = respelled
	return diffSides{from: from, to: to, schemas: schemas, identifiers: pairing.Identifiers()}, nil
}

// withLiveKeys returns scope naming a declared key of side by the key the
// database holds: side's own read where side is a database, and otherwise
// the read of the other side, the database a document is compared with. Two
// documents name a key by the name each predicts.
func withLiveKeys(scope atlasfilter.Scope, side, other schemastate.State) atlasfilter.Scope {
	read := side.DB
	if read == nil {
		read = other.DB
	}
	scope.LiveKeys = atlasfilter.KeysOf(read)
	return scope
}

// withDocumentBaseline returns the --from side with what a server gives every
// database it builds, when that side is a document: the current side stands
// for the database a server builds from the document, default schema
// included. See [goschematodb.WithDefaultSchemaBaseline]. A side read from a
// server already holds it.
//
// The extensions the server installs in every database are part of that
// baseline too (see [pgextension.WithServerInstalled]), added here rather than
// in goschematodb because a neutral package links the conversion and may not
// link an owner.
func withDocumentBaseline(state schemastate.State, side scopedDiffState, dialect string) (scopedDiffState, error) {
	if state.DB != nil {
		return side, nil
	}
	side.database = goschematodb.WithDefaultSchemaBaseline(side.database, side.schema, dialect)
	described, _ := platform.Lookup(dialect)
	if side.database == nil || len(described.Conversion.ServerExtensions) == 0 {
		return side, nil
	}
	objects, err := pgextension.WithServerInstalled(side.database.FeatureObjects, described.Conversion.ServerExtensions)
	if err != nil {
		return scopedDiffState{}, fmt.Errorf("add the extensions the server installs: %w", err)
	}
	database := *side.database
	database.FeatureObjects = objects
	side.database = &database
	return side, nil
}

// plannedServer resolves the server a diff of desired with the --from side
// plans for, and projects a --from document again from its character set
// facts; see [withDevCharsetFacts]. It returns the server and the --from
// side.
func plannedServer(
	ctx context.Context,
	resolveServer func(context.Context, *schemamodel.Database, *catalog.Database) (Server, error),
	desired *schemamodel.Database,
	fromSide scopedDiffState,
	fromState schemastate.State,
	dialect string,
	runtime schemastate.StateRuntime,
) (Server, scopedDiffState, error) {
	server, err := resolveServer(ctx, desired, fromSide.database)
	if err != nil {
		return Server{}, fromSide, err
	}
	fromSide, err = withDevCharsetFacts(ctx, fromSide, fromState, dialect, runtime, server.Facts)
	return server, fromSide, err
}

// withDevCharsetFacts projects a --from document again from the character set
// facts the dev server answered, in place of the target descriptor's static
// table, so its tables hold the defaults that server gives them. The first
// projection runs before the dev server is opened, since the refusals decided
// from the sources alone come first; see [DiffReportingChanges]. A side read
// from a server, or facts that name no defaults, leave side as it is.
func withDevCharsetFacts(
	ctx context.Context,
	side scopedDiffState,
	state schemastate.State,
	dialect string,
	runtime schemastate.StateRuntime,
	facts goschematodb.ServerFacts,
) (scopedDiffState, error) {
	if state.DB != nil || side.database == nil || facts.CharsetDefaultCollations == nil {
		return side, nil
	}
	database, err := goschematodb.ToDBSchemaOn(ctx, side.schema, dialect, runtime, facts)
	if err != nil {
		return side, err
	}
	database.DatabasePath = side.database.DatabasePath
	side.database = database
	return withDocumentBaseline(state, side, dialect)
}

// scopeDiffState projects one resolved comparison side without asking either
// of its representations to answer questions it cannot answer. Generated
// schema owns desired SQL and cross-scope dependency validation. For a
// database-backed source, catalog state owns selector match truth, exclusion
// reporting, and the current-side comparison. The generated projection keeps
// the desired dependency closure and every selectable identity.
func scopeDiffState(
	ctx context.Context,
	state schemastate.State,
	scope atlasfilter.Scope,
	side,
	dialect string,
	runtime schemastate.StateRuntime,
) scopedDiffState {
	desired, generatedReports, generatedErr := scopeGeneratedSide(state.Schema, scope, side)
	if generatedErr != nil && !EmptySelection(generatedErr) {
		return scopedDiffState{report: generatedReports.Exclude, err: generatedErr}
	}
	if state.DB == nil {
		database, err := goschematodb.ToDBSchema(ctx, desired, dialect, runtime)
		if err != nil {
			return scopedDiffState{err: err}
		}
		return scopedDiffState{
			schema:       desired,
			database:     database,
			report:       generatedReports.Exclude,
			selection:    generatedReports.Selection,
			selectionErr: generatedErr,
		}
	}

	filteredDatabase, databaseReports, databaseErr := ScopeDatabaseSide(state.DB, scope, side)
	if databaseErr != nil && !EmptySelection(databaseErr) {
		return scopedDiffState{report: databaseReports.Exclude, err: databaseErr}
	}
	if !scope.Positive() {
		return scopedDiffState{
			schema:       desired,
			database:     filteredDatabase,
			report:       databaseReports.Exclude,
			selection:    databaseReports.Selection,
			selectionErr: databaseErr,
		}
	}

	// An authoritative miss must not be turned back into a match by a lossy
	// conversion. Positive matches need no catalog compensation because every
	// independently selectable identity survives conversion.
	if EmptySelection(databaseErr) {
		var err error
		desired, err = schemastate.DesiredFromRead(ctx, filteredDatabase, dialect, runtime)
		if err != nil {
			return scopedDiffState{err: err}
		}
	}

	return scopedDiffState{
		schema:       desired,
		database:     filteredDatabase,
		report:       databaseReports.Exclude,
		selection:    databaseReports.Selection,
		selectionErr: databaseErr,
	}
}

// placeDiffDocuments places the names a document side writes without a schema.
//
// Beside a --from database, conn is the connection it was read on, and the --to
// document's names are placed where `schema apply` places them against that
// database; see [NamingFor]. A --to database is read with its own names and is
// left as it is.
//
// When both sides are documents, conn is nil and both are placed where the dev
// database resolves a name, since the community binary creates each document
// there and reads it back. On a realm-scoped dev URL it then writes every name
// with its schema: measured with v1.3.0 on PostgreSQL 18, `schema diff --from
// file://a.sql --to file://b.sql` against a dev URL without search_path writes
// `DROP INDEX "public"."i"` and `CREATE TABLE "public"."u"`, and with
// `search_path=public` it writes the bare names. A --from document compared
// with a --to database is created on the dev database and read back, so it
// reaches this function as a database and holds its names already.
func placeDiffDocuments(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	fromState, toState schemastate.State,
	dialect, devSource, devURL string,
) (from, to schemastate.State, err error) {
	if toState.DB != nil || toState.Schema == nil {
		return fromState, toState, nil
	}
	if conn != nil {
		naming, err := ResolveDesiredNaming(ctx, conn.Info(), devSource, devURL)
		if err != nil {
			return schemastate.State{}, schemastate.State{}, err
		}
		toState.Schema, err = naming.Place(toState.Schema, conn.Info().Dialect)
		if err != nil {
			return schemastate.State{}, schemastate.State{}, err
		}
		return fromState, toState, nil
	}
	if fromState.DB != nil || fromState.Schema == nil {
		return fromState, toState, nil
	}
	naming, err := resolveDevNaming(ctx, dialect, devSource, devURL)
	if err != nil {
		return schemastate.State{}, schemastate.State{}, err
	}
	if fromState.Schema, err = naming.Place(fromState.Schema, dialect); err != nil {
		return schemastate.State{}, schemastate.State{}, err
	}
	if toState.Schema, err = naming.Place(toState.Schema, dialect); err != nil {
		return schemastate.State{}, schemastate.State{}, err
	}
	// The --from document stands for what the dev database holds once it is
	// created there, and that database holds the schema it resolves names to.
	// Without it, a table the plan creates there also creates its schema.
	fromState.Schema = naming.Held(fromState.Schema)
	return fromState, toState, nil
}

// DiffPatternScope resolves both halves of an exclude pattern's scope for one
// diff: the schema that owns unqualified objects, and whether the run describes
// a whole realm.
//
// Both sides must share one default, so a database-backed side pins it
// (--from first), and local-file-only diffs fall back to the dialect default.
// The realm answer comes from the SAME side, deliberately: a diff that counted
// a pattern against one state's schema while taking the other state's idea of
// what the run describes would refuse a pattern for a scope neither side has.
func DiffPatternScope(dialect string, fromState, toState schemastate.State) (defaultSchema string, realmRelative bool) {
	if fromState.DefaultSchema != "" {
		return fromState.DefaultSchema, fromState.RealmScoped
	}
	if toState.DefaultSchema != "" {
		return toState.DefaultSchema, toState.RealmScoped
	}
	// Neither side connected to anything, so nothing named a scope. The
	// dialect's own default owns unqualified objects, and a pattern stays
	// relative to it -- which is what a run over two local files has always
	// done.
	return dialectDefaultSchema(dialect), false
}

// diffDevSchema is the default schema of [DiffPatternScope] where it is the name
// of the dev database: a document or a directory was created there, and the side
// that pins the default is no database of the user's.
func diffDevSchema(fromState, toState schemastate.State) string {
	for _, state := range []schemastate.State{fromState, toState} {
		if state.DefaultSchema == "" {
			continue
		}
		if state.Kind == schemastate.KindDatabase {
			return ""
		}
		return state.DefaultSchema
	}
	return ""
}

// validateClickHouseRBAC applies the ClickHouse role and grant refusals to a
// `schema diff`, and returns nil for every other dialect.
//
// It is here for the reason sqlitevirtual.ValidateComparison is: this surface
// reaches the comparator through the variant that returns no error, so a
// refusal this seam does not make is one nothing makes. Rendering the diff's
// SQL does reach internal/clickhouserbac, which covers a diff that plans
// something — but a diff that plans nothing renders nothing, and without this
// call `ptah-compat schema diff` answered exit 0 with no changes for a
// declaration every other surface refuses (stokaro/ptah#1025).
//
// The empty default database matches the native seam's, so one set of
// declarations cannot be accepted by one surface and refused by the other.
func validateClickHouseRBAC(dialect string, to *schemamodel.Database, from *catalog.Database) error {
	if to == nil {
		return nil
	}
	if err := clickhouserbac.ValidateDeclared(dialect, to.Roles, to.Grants, ""); err != nil {
		return err
	}
	return clickhouserbac.ValidateLive(dialect, to, from)
}

// comparesTwoServers reports whether both sides of a diff were read from a
// whole MySQL or MariaDB server, a connection that selected no database.
func comparesTwoServers(fromState, toState schemastate.State) bool {
	return fromState.WholeServer && toState.WholeServer
}

// Two file sources carry no live catalog root. The explicit dev URL still
// supplies the path needed to render database permissions; retain it only
// as comparison context, never as part of the portable desired schema.
//
// The engines this applies to name objects by absolute paths under a database
// root, and the root is the one their root reader reads from the dev URL; see
// [schemafile.RootReader]. A dev URL that names none is refused in the
// reader's words. An engine an executable provider serves has no root reader:
// its provider interprets the dev URL (schemaext.DatabaseContext), and the root
// is the one authored references are read against, SourceDatabase.
func setDiffRoot(ctx context.Context, dialect, devURL string, current *catalog.Database, contexts schemaext.DatabaseContextResolver) error {
	if current.DatabasePath != "" || devURL == "" {
		return nil
	}
	reader, err := schemafile.RootReader(dialect)
	if err != nil {
		return err
	}
	if reader == nil {
		if contexts == nil || platform.NormalizeDialect(dialect) != "" {
			return nil
		}
		bound, err := contexts.ResolveDatabaseContext(ctx, schemaext.DatabaseContextRequest{Target: dialect, Address: devURL})
		if err != nil {
			return err
		}
		current.DatabasePath = bound.SourceDatabase
		return nil
	}
	root, err := schemafile.SourceRoot(dialect, devURL)
	if err != nil {
		return reader.DiffRefusal()
	}
	current.DatabasePath = root
	return nil
}

// desiredGrantsComplete reports whether the --to side of a diff holds every
// grant on what it describes. A --to database is a whole answer: a grant it
// does not hold is one it does not have. Read as a declaration, a grant to a
// role --to does not name, or to PUBLIC, reads as synced in this direction
// and as a GRANT in the other. A database the caller filled by replaying a
// migration directory is not one; see [Options.ToReplaysMigrations].
func desiredGrantsComplete(toState schemastate.State, opts Options) bool {
	return toState.Kind == schemastate.KindDatabase && !opts.ToReplaysMigrations
}

// stateOrigin is where a comparison side was read from: a database, which
// includes a migration directory replayed on the dev database, or a schema
// document, which carries no read ([schemastate.State.DB] is nil, as
// [withDocumentBaseline] reads it).
func stateOrigin(state schemastate.State) schemaext.Origin {
	if state.DB != nil {
		return schemaext.OriginRead
	}
	return schemaext.OriginDocument
}

// desiredReadGrants is the grants of the read behind a desired state that holds
// every grant on what it describes.
func desiredReadGrants(toState schemastate.State, opts Options) []catalog.Grant {
	if !desiredGrantsComplete(toState, opts) {
		return nil
	}
	return toState.DB.Grants
}

// validateResolvedDiffScope applies scope refusals after dev-server projection.
func validateResolvedDiffScope(fromState, toState schemastate.State, dialect string) error {
	if err := refuseOutsideComparedDatabase(dialect, fromState, toState); err != nil {
		return err
	}
	if err := RefuseMismatchedSides(StateSide(fromState), StateSide(toState)); err != nil {
		return err
	}
	if err := validateDiffSystemSchemaStates(fromState, toState, dialect); err != nil {
		return err
	}

	return nil
}

// Options selects the comparison and planning policy for resolved schema states.
type Options struct {
	DevSource              string
	Runtime                engine.SchemaRuntime
	ChangeComments         bool
	Shape                  planext.StatementShape
	DevURL                 string
	Exclude                []string
	ExcludeSources         atlasfilter.ExcludeSources
	HistoryTables          revisiontable.Tables
	RefuseUnmatchedExclude bool
	Schemas                []string
	Include                []string
	IncludeSource          string
	Policy                 DiffPolicy
	ShowRefusedChanges     bool
	Diagnostics            io.Writer
	ReportDenies           func(io.Writer, []difftypes.GrantRef)
	NoteOneSchemaReads     bool
	ServerVersionFlag      string
	OmitNullBackfill       bool
	ToReplaysMigrations    bool
}
