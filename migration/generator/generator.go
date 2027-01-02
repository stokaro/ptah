package generator

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"slices"
	"sync"
	"time"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/dbschema"
	"ptah.run/internal/definer"
	"ptah.run/internal/devclean"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/fsnapshot"
	"ptah.run/internal/invalidindex"
	"ptah.run/internal/migrationstate"
	"ptah.run/internal/migrationwrite"
	"ptah.run/internal/routineloss"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemaremoval"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/unreadtables"
	"ptah.run/internal/viewrename"
	"ptah.run/migration/diffpolicy"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/schemadiff"
	"ptah.run/migration/shadow"
)

// GenerateMigrationOptions contains options for migration generation
type GenerateMigrationOptions struct {
	// Runtime selects feature services and codecs for this operation. It is required.
	Runtime Runtime
	// GoEntitiesDir is the directory to scan for Go entities
	GoEntitiesDir string
	// GoEntitiesFS is the filesystem to use for reading entities (optional, defaults to os.DirFS)
	GoEntitiesFS fs.FS
	// Generated is a pre-parsed desired schema (optional). When set, it is used
	// directly and GoEntitiesDir/GoEntitiesFS are ignored, letting a caller supply
	// a composite schema merged from several sources.
	Generated *schemamodel.Database
	// DatabaseURL is the connection string for the database
	DatabaseURL string
	// ConnectTimeout bounds the attempt to open DatabaseURL, and nothing after
	// it. Zero leaves the connect bounded only by the caller's context.
	//
	// It is a field rather than a deadline on the context the caller passes,
	// because that context governs the whole generation -- planning, rendering,
	// and publishing the files. A connect budget spent as a run budget expires
	// somewhere later, and reports whatever step happened to notice:
	//
	//	error creating migration files: context deadline exceeded
	//
	// which named file publication for a run whose connect took milliseconds
	// (stokaro/ptah#1749).
	ConnectTimeout time.Duration
	// DBConn is the database connection (optional, if not provided, a new connection will be created)
	DBConn *dbschema.DatabaseConnection
	// MigrationName is the name for the migration (optional, defaults to "migration")
	MigrationName string
	// OutputDir is the directory where migration files will be saved (always real filesystem)
	OutputDir string
	// AllowedOutputRoot constrains OutputDir when set. Embedders that accept
	// user-supplied output paths should set this to the project/workspace root.
	AllowedOutputRoot string
	// CompareOptions are the options to use when comparing schemas
	CompareOptions *config.CompareOptions
	// Schemas restricts database introspection to the listed schemas when the
	// connected dialect supports schema scoping. Empty reads the schemas the
	// connection's URL covers, every schema of the database when it pins none,
	// together with every schema the desired state names: the scope `schema
	// apply` reads, so a declared object in another schema is compared with
	// what the database holds rather than planned as an addition. The shadow
	// verification resolves its read the same way on its own connection. A
	// SchemaQualifier requires at most one schema here.
	Schemas []string
	// RevisionTables names the migrator's bookkeeping tables in the database
	// the plan reads: the revision table and, for Ptah's native format, the
	// operation log beside it. Each one the desired schema does not declare is
	// left out of the comparison, so a plan never drops the record of the
	// migrations already applied. Names compare as the server compares table
	// names. RevisionTableSchemas limits where the names count. The Atlas revision table,
	// atlas_schema_revisions, and Ptah's native
	// tables under their default names need no entry. A revision table under
	// another name that is not listed is compared as an ordinary table.
	RevisionTables []string
	// RevisionTableSchemas limits RevisionTables to these schemas. An empty
	// name means the connection's schema. Nil matches every schema.
	RevisionTableSchemas []string
	// Exclude keeps the objects these selectors name out of both sides of the
	// comparison, so the migration neither creates nor drops them. It filters
	// the desired schema, the read of the database the plan is made against
	// (DBConn may be a dev database a migration directory was replayed on),
	// and the shadow verification's read-back, through
	// [ptah.run/migration/shadow.MigrationVerifyOptions.Exclude].
	//
	// The selectors take the grammar `ptah schema diff --exclude` takes:
	// Atlas-style globs over an object's name, optionally qualified by its
	// schema and narrowed by type, such as "audit_log", "public.legacy_*" or
	// "*[type=policy]", repeated or comma-separated. A provider names its own
	// object types to them through [ptah.run/core/selectext]. A selector that
	// excludes every policy, such as "*[type=policy]", also leaves each
	// table's row-security switch out of both sides, so the migration neither
	// enables nor disables it; one that names a single policy does not. On
	// MySQL and MariaDB a selector that excludes a whole kind also spares the
	// read the privilege that kind needs.
	//
	// Nil excludes nothing, and so does a list holding only blanks and commas.
	// Otherwise Runtime must implement [ptah.run/core/selectext.Runtime], as
	// *ptah.run/engine.Runtime does. [PlanMigration] refuses a Runtime that
	// does not with an error wrapping [ptah.run/core/selectext.ErrUnselected],
	// and a selector the grammar rejects, before it connects. A selector with
	// more parts than the connection's scope allows is refused once the
	// connection says which scope it reads, before any file is written. A
	// selector that matched nothing on either side is reported as one warning
	// line to Diagnostics.
	Exclude []string
	// ExcludeSources names, for a selector of Exclude, the source the caller
	// read it from, so the warning about a selector that matched nothing
	// points there: a flag written with its dashes, such as "--exclude", an
	// environment variable, or a file. The warning names a selector it does
	// not map as the --exclude flag's. A key is one selector, split on commas
	// and trimmed as Exclude is read. Nil maps nothing; it changes no plan.
	ExcludeSources map[string]string
	// Include keeps on both sides of the comparison only the objects these
	// selectors select, with the meaning `ptah schema apply --include` gives
	// them, so the migration neither creates nor drops anything else: an
	// object the database or a replayed directory holds and the desired
	// schema does not own stays as it is. It applies after Exclude, so a
	// selected table without an index Exclude names keeps its other
	// children, and it narrows the shadow verification's read-back too,
	// through [ptah.run/migration/shadow.MigrationVerifyOptions.Include].
	//
	// The selectors take the grammar `ptah schema diff --include` takes,
	// repeated or comma-separated. Nil selects everything, and so does a list
	// holding only blanks and commas. Otherwise Runtime must implement
	// [ptah.run/core/selectext.Runtime]; [PlanMigration] refuses a Runtime
	// that does not with an error wrapping
	// [ptah.run/core/selectext.ErrUnselected], and a selector the grammar
	// rejects, before it connects. Selectors that select nothing on either
	// side are refused before any file is written, because a migration
	// planned over nothing would read as synced.
	Include []string
	// EnvironmentExtensions names extensions the database held before the
	// current state was built and that the desired schema does not own: a dev
	// database's own, which the replay that built the current state kept. The
	// current state leaves out each one the desired schema does not declare,
	// so the plan does not drop it, and keeps one it declares, so the two
	// match. Nil compares every extension the database holds.
	EnvironmentExtensions []string
	// EnvironmentPublications names publications the database held before the
	// current state was built, as EnvironmentExtensions names extensions, and
	// is read the same way. Nil compares every publication the database
	// holds.
	EnvironmentPublications []string
	// CheckDestructive refuses to generate destructive up migrations unless
	// AllowDestructive is set. The refusal is a [*DestructiveStatementsError],
	// and no file is written.
	CheckDestructive bool
	// AllowDestructive permits destructive up migrations when CheckDestructive is set.
	AllowDestructive bool
	// ReportFormat optionally writes a safety report next to generated files.
	// Supported values: "", "html", "json".
	ReportFormat string
	// ShadowDatabaseURL enables pre-write verification on an ephemeral database
	// whose live database realm must be distinct from the target connection.
	// The verification runs in [ptah.run/migration/shadow]: it drops all
	// objects in this database, replays existing migrations from OutputDir,
	// applies the candidate migration, re-introspects the result, and aborts if
	// it differs from the Go schema.
	ShadowDatabaseURL string
	// ShadowTrust is the caller's trust in the SQL the shadow verification
	// replays, and the remedies a refusal ends with; see
	// [ptah.run/migration/shadow.ReplayTrust]. The zero value trusts nothing.
	ShadowTrust shadow.ReplayTrust
	// ShadowMigrationsEngine is the MigrationsEngine of the shadow
	// verification; see [shadow.MigrationVerifyOptions.MigrationsEngine].
	ShadowMigrationsEngine string
	// ShadowGenerated is the desired schema the shadow verification compares
	// with, for a target that binds a declared value to the database it names.
	// A value bound to the database the plan reads cannot be bound again, so a
	// shadow database that interprets values in another context, such as a
	// dev realm of the target, needs the sources bound for it. Nil compares
	// with the plan's own desired schema, which is right wherever the two
	// databases share a context.
	ShadowGenerated *schemamodel.Database
	// PriorMigrationsFS supplies the immutable, already-authorized migration
	// history used by shadow verification or another replay-based caller. When
	// set, publication also refuses if OutputDir no longer matches this snapshot,
	// so generating a fresh checksum cannot legitimize history that changed
	// after the caller's integrity decision.
	PriorMigrationsFS fs.FS
	// DiffPolicy controls which changes the planner emits: destructive change
	// kinds to skip and whether to create new indexes concurrently. The zero
	// value applies no policy. Skipping a destructive change omits it from the
	// plan (with a comment in its place), so it never trips the CheckDestructive
	// gate.
	DiffPolicy DiffPolicy
	// MigrationFormat names the native migration format the files are
	// written in, such as "docfix.json", for an engine whose provider
	// declares migration formats; see [migrator.MigrationFormatsOf]. Empty
	// writes the engine's format when it declares exactly one, and SQL when
	// it declares none. An engine that declares several needs one named, and
	// a format the engine does not declare is refused. A file of a native
	// format is written by the provider, byte for byte, from the units the
	// plan renders, so it carries no comment, directive, safety check or
	// qualifier: CheckDestructive, ReportFormat, ShadowDatabaseURL and
	// SchemaQualifier, and a column change whose check reads the rows, are
	// refused with it.
	MigrationFormat string
	// SchemaQualifier, when non-empty, rewrites every object named by the
	// generated up and down statements to this custom schema qualifier, so the
	// files can be applied to a schema other than the one they were planned
	// against. The plan must stay scoped to a single schema, and only dialects
	// with schema-qualified object names are supported.
	SchemaQualifier string
	// OnUndecided receives an independent snapshot of common-object and feature
	// knowledge limits, at most once per planning run, and the parts of an object
	// that neither side states ([schemadiff.Diagnostics.Unstated]), with or without
	// a limit. The caller must report them alongside any generated result. Without
	// a callback, incomplete evidence refuses generation with
	// schemadiff.ErrIncompleteComparison.
	// No generated files after a callback does not establish schema agreement.
	OnUndecided func(schemadiff.Diagnostics)
	// OnNotPlanned receives the differences the migration leaves as they are, one
	// line each that says how to ask for the change, at most once per planning
	// run. Diagnostics gets a warning for each as well. No generated files after
	// a callback does not establish schema agreement. Such a difference is an
	// enum whose values stand in another order; see
	// [ptah.run/config.CompareOptions].RebuildReorderedEnums.
	OnNotPlanned func([]string)
	// Diagnostics receives warnings that do not stop the plan, one line each.
	// With Schemas empty, a URL that pins no search_path on an engine that
	// selects schemas with one, such as PostgreSQL, has the read cover every
	// schema of the database, and the plan removes the tables of a schema the
	// desired schema declares nothing in.
	// One line names each such schema and how many of its tables the plan
	// removes, unless DiffPolicy skips table drops. The line names the `ptah`
	// command's remedies: a URL that pins search_path, and --schemas, which
	// is this Schemas. Nil discards the warnings.
	Diagnostics io.Writer
}

// reportUndecided hands undecided to [GenerateMigrationOptions.OnUndecided],
// when there is something to hand and somewhere to hand it.
func (opts GenerateMigrationOptions) reportUndecided(undecided schemadiff.Diagnostics) error {
	if opts.OnUndecided == nil {
		return undecided.Err()
	}
	if undecided.Empty() && len(undecided.Unstated) == 0 {
		return nil
	}
	opts.OnUndecided(undecided.Clone())
	return nil
}

// DiffPolicy is the generator-level view of the project diff policy.
type DiffPolicy struct {
	// SkipChangeKinds lists destructive change kinds to omit from generated
	// migrations, for every dialect. The migration names each omitted change
	// in a comment at its start.
	SkipChangeKinds []planext.ChangeKind
	// OnlineAlter asks the server to apply the generated migration without
	// blocking the writes already running against its tables, in whichever
	// grammar the target has. A target without one generates as if this were
	// off.
	OnlineAlter bool

	// NotNullLockSafe stages PostgreSQL SET NOT NULL through a validated
	// check. It can be requested independently of OnlineAlter.
	NotNullLockSafe bool

	// MaterializedLockSafe builds a replacement PostgreSQL materialized
	// view alongside the live one and swaps them in one transaction.
	MaterializedLockSafe bool

	// Clauses controls optional clauses in generated diff statements.
	Clauses planext.StatementClauses

	// ConcurrentIndex requests CREATE INDEX CONCURRENTLY for every newly added
	// index. A missing capability fails planning only for an actual addition.
	ConcurrentIndex bool

	// ConcurrentIndexCreateDisabled suppresses the populated-table heuristic
	// and concurrent builds declared in the desired schema. An explicit
	// ConcurrentIndex request takes priority.
	ConcurrentIndexCreateDisabled bool
	// ConcurrentIndexDrop requests DROP INDEX CONCURRENTLY for every standalone
	// index removal. Only those removals require the capability. An
	// index that is dropped and recreated under the same identity is a
	// redefinition, not a standalone removal, and keeps the blocking drop the
	// planner already pairs with the rebuild.
	//
	// It does NOT govern the down direction: the rollback of a concurrent index
	// build is always emitted concurrently where the target supports it,
	// because a blocking drop there would undo the whole point of having built
	// the index without a lock.
	ConcurrentIndexDrop bool
	// AllowTableRebuild plans a change the target cannot make in place as an
	// explicit table rebuild, in both directions of the migration. See
	// [planext.Options.AllowTableRebuild].
	AllowTableRebuild bool
	// RecreateMovedTables plans a table declared in another schema than the
	// one the database holds it in as a drop and a create, in both
	// directions. See [planext.Options.RecreateMovedTables].
	RecreateMovedTables bool
	// SkipCheckScan plans the added CHECK constraints of both directions
	// without the scans of the rows their tables hold. See
	// [planext.Options.SkipCheckScan].
	SkipCheckScan bool
	// AllowValueRounding plans a column type change that keeps fewer digits
	// after the point -- a decimal given a lower scale or put under an integer,
	// or a temporal column given a lower fractional-second precision --
	// without reading the rows, and writes each migration direction with a
	// note in place of its check.
	//
	// Without it, the plan reads the rows of each such column on the database
	// it was compared with and refuses while a row holds a value the change
	// would round or cut. The up migration then carries, for each column, a
	// `-- +ptah check` of kind [migrator.CheckKindRoundedValues], which reads
	// the rows again on the database the file runs on and refuses the
	// migration there while a row would change. The down migration carries the
	// same check for a reverse conversion that keeps fewer digits. An engine
	// whose descriptor states no condition for the
	// values, such as SQLite or Oracle, plans and writes as it would without
	// this.
	// Removing a time zone or offset is guarded in the same directions by
	// [migrator.CheckKindTimeZoneLoss]; this request permits that loss too.
	AllowValueRounding bool
	// ValueRoundingRequest is how the caller asks for AllowValueRounding,
	// which a refusal names. Empty names no way to ask.
	ValueRoundingRequest string
	// RotateSecrets names the secrets, by path as the operator wrote it, the up
	// migration gives the value their declared variable holds when it runs.
	// The down migration does not restore the earlier value, which was never
	// read. Each path is sent to the comparison as a written request with the
	// action [schemaext.RotateAction], which the owner of the engine's secrets
	// resolves.
	RotateSecrets []string
}

// MigrationFilePair represents one generated up/down migration file pair.
type MigrationFilePair struct {
	UpFile        string // Path to the up migration file
	DownFile      string // Path to the down migration file
	ReportFile    string // Path to the safety report file, when requested
	Version       int64  // Migration version (timestamp)
	NoTransaction bool   // Whether either direction requires +ptah no_transaction
}

// MigrationFiles represents the generated migration files. Files is the
// authoritative ordered list of migration pairs and their published paths.
type MigrationFiles struct {
	Files []MigrationFilePair // All generated migration file pairs, in apply order
}

// MigrationPlan is a fully validated migration that has not been written to
// disk yet. WriteFiles publishes the planned migration once.
type MigrationPlan struct {
	mu        sync.Mutex
	outputDir string
	// dir is the migration directory, bound while the plan was built and held
	// open until the plan's one publication attempt returns. It is what makes
	// the plan a claim on a filesystem object rather than on a pathname:
	// publication verifies and writes through this one handle, so a directory
	// replaced -- or removed and recreated -- between the two exported calls
	// cannot receive the batch (stokaro/ptah#1118).
	//
	// It is nil once the handles have been released, which is what marks the
	// plan spent. WriteFilesContext releases them on the way out whether the
	// publication succeeded or failed, so the window in which the plan holds
	// the directory ends at a point the caller controls rather than at the next
	// garbage collection. A plan that is never published at all is released by
	// Close, which is the same release point named explicitly; relying on
	// os.Root's finalizer instead leaves the directory held for as long as the
	// collector takes to get there.
	dir *migrationwrite.MigrationWriter
	// plannedContents is what dir held when the plan was built, and nothing
	// else. Identity lives in dir, which is a handle, rather than beside the
	// contents as a detached fs.FileInfo the operating system is free to
	// reissue to a replacement.
	plannedContents fsnapshot.Snapshot
	// authorizedPriorMigrations is the migration-only snapshot whose SQL was
	// authorized for replay. A zero value with the boolean false means the
	// caller did not supply a prior snapshot.
	authorizedPriorMigrations    fsnapshot.Snapshot
	hasAuthorizedPriorMigrations bool
	reportFormat                 string
	specs                        []generatedMigrationSpec
	written                      bool
	// closed records that the plan was released by Close rather than by a
	// publication attempt. Both leave dir nil, and a caller that publishes
	// afterwards deserves to be told which of the two happened.
	closed bool
}

// GenerateMigration generates both up and down migration files by comparing
// the desired schema (from Go entities) with the current database state. It is
// the convenience composition of [PlanMigration] and
// [MigrationPlan.WriteFilesContext]; when the schemas already match it returns
// nil files with a nil error rather than publishing anything. A plan with
// only comments returns a [NotesOnlyError] carrying those comments.
//
// Both files are planned in [planext.StatementStyleExact] on the planners that
// honor it: a file assumes the database it was planned against and stops at
// the first statement that does not fit another. No option selects another
// style; [PlanBidirectionalSchemaDiff] takes one from its policy.
//
// The context bounds connection, planning, lock acquisition, and publication.
func GenerateMigration(ctx context.Context, opts GenerateMigrationOptions) (*MigrationFiles, error) {
	plan, err := PlanMigration(ctx, opts)
	if err != nil || plan == nil {
		return nil, err
	}
	return plan.WriteFilesContext(ctx)
}

// selectionsOf is the selector vocabulary runtime serves, unselected for a
// runtime that serves none.
func selectionsOf(runtime Runtime) selectext.Set {
	if selector, ok := runtime.(selectext.Runtime); ok {
		return selector.Selections()
	}
	return selectext.Set{}
}

// PlanMigration performs schema loading, live introspection, diff planning,
// safety checks, and optional shadow verification without writing migration
// artifacts. Call WriteFiles only after any surrounding database cleanup or
// other pre-publication work succeeds.
//
// On PostgreSQL-family targets, modeled object names retain their schemas in
// both directions. Unqualified declarations are placed in the connection's
// current schema even when its URL pins search_path, so a reference cannot
// resolve to a same-named catalog object. SQL bodies remain as authored.
//
// A plan with comments alone returns a [NotesOnlyError]. A nil plan with a
// nil error leaves nothing to publish or release after applying the selected
// comparison policy. Otherwise the returned plan holds
// the migration directory open until it is published or closed, so a caller
// that may abandon it should defer plan.Close next to this call --
// [MigrationPlan.Close] is a no-op on a published plan.
//
// A shadow-verification failure is returned as a *shadow.VerificationError,
// inspectable with errors.As, carrying the stage and the deterministically
// ordered mismatch list. When the URL or connection selects SQLite, a
// malformed PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP value is refused up front
// rather than resolved to the documented default, so a typo cannot lie
// dormant until a run reaches the branch that would have read it; non-SQLite
// plans do not consult the variable at all.
func PlanMigration(ctx context.Context, opts GenerateMigrationOptions) (*MigrationPlan, error) {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return nil, err
	}
	prepared, err := preparePlan(opts)
	if err != nil {
		return nil, err
	}
	opts = prepared.opts

	// 1. Determine the desired schema: use a pre-merged one when provided (for a
	// composite desired-state assembled from several sources), otherwise parse the
	// Go entities directory.
	desired, err := resolveDesiredSchema(opts)
	if err != nil {
		return nil, err
	}

	// 2. Connect to database and read current schema
	conn, ownedConnection, err := resolvePlanDatabaseConnection(ctx, opts)
	if err != nil {
		return nil, err
	}
	if ownedConnection {
		defer dbschema.CloseAndWarn(conn)
	}
	opts.DiffPolicy = withDialectDiffPolicy(ctx, opts.DiffPolicy, conn.Info().Dialect)
	// `migrations plan` reads its states through the same call, so it prints
	// the statements this plan writes.
	states, err := migrationstate.Read(ctx, conn, desired, migrationstate.Request{
		Targets:              opts.Runtime,
		ServerObjects:        opts.Runtime.Codecs().ServerObjectKinds(),
		Selections:           selectionsOf(opts.Runtime),
		Schemas:              opts.Schemas,
		RevisionTables:       opts.RevisionTables,
		RevisionTableSchemas: opts.RevisionTableSchemas,
		Environment:          devclean.Environment{Extensions: opts.EnvironmentExtensions, Publications: opts.EnvironmentPublications},
		Exclusion:            prepared.exclusion,
		ExcludeSources:       opts.ExcludeSources,
		Inclusion:            prepared.inclusion,
		Diagnostics:          opts.Diagnostics,
	})
	if err != nil {
		return nil, err
	}
	desired, dbSchema := states.Desired, states.Current
	if err := recoverMigrationPublication(ctx, opts.AllowedOutputRoot, opts.OutputDir); err != nil {
		return nil, err
	}
	// Bind the migration directory here, at planning time, and hold it. Every
	// later step of this plan -- the version scan below, the pre-publication
	// verification, and the publication itself -- addresses that one handle.
	writer, err := bindPlannedMigrationDir(opts.AllowedOutputRoot, opts.OutputDir)
	if err != nil {
		return nil, err
	}
	// Planning can still fail, or find nothing to do, on any of the paths
	// below. Only a plan that is handed back keeps the handles.
	planned := false
	defer func() {
		if !planned {
			_ = writer.Close()
		}
	}()
	plannedContents, err := captureMigrationDirectoryContents(writer)
	if err != nil {
		return nil, fmt.Errorf("capture migration directory before planning: %w", err)
	}

	// 3. Calculate the diff between desired and current schema using live
	// dialect and catalog identifier metadata.
	info := conn.Info()
	diff, _, err := compareForPlan(ctx, conn, desired, dbSchema, opts)
	if err != nil {
		return nil, err
	}
	if err := reviewOtherDialectBlocks(ctx, opts, diff, info); err != nil {
		return nil, err
	}

	// Check if there are any changes
	if !diff.HasChanges() {
		// No changes detected - this is a successful no-op operation
		return nil, nil
	}

	// 4. Generate migration version (timestamp). The scan for a free version
	// reads the bound handle rather than the pathname, so the names this plan
	// avoids colliding with are the ones in the directory it will publish into.
	version := migrationfile.NextVersion()
	version, err = nextAvailableMigrationVersion(writer, version, opts.MigrationName)
	if err != nil {
		return nil, fmt.Errorf("error reading migration directory: %w", err)
	}
	slog.Debug("Generated migration version", "version", version)

	qualifier, err := migrationQualifier(opts, info)
	if err != nil {
		return nil, err
	}

	format, err := opts.nativeFormat(conn)
	if err != nil {
		return nil, err
	}
	var specs []generatedMigrationSpec
	if format != "" {
		specs, err = planNativeMigrationFiles(ctx, conn, diff, desired, dbSchema, version, opts, format)
	} else {
		specs, err = planSQLMigrationFiles(ctx, conn, diff, desired, dbSchema, version, opts, qualifier)
	}
	if err != nil || len(specs) == 0 {
		return nil, err
	}

	planned = true
	return &MigrationPlan{
		outputDir:                    opts.OutputDir,
		dir:                          writer,
		plannedContents:              plannedContents,
		authorizedPriorMigrations:    prepared.authorizedPriorMigrations,
		hasAuthorizedPriorMigrations: opts.PriorMigrationsFS != nil,
		reportFormat:                 opts.ReportFormat,
		specs:                        specs,
	}, nil
}

// planSQLMigrationFiles plans the SQL files of a migration, checks them
// against the destructive-statement policy and verifies them on the shadow
// database when the options name one.
func planSQLMigrationFiles(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	dbSchema *catalog.Database,
	version int64,
	opts GenerateMigrationOptions,
	qualifier migrationwrite.Qualifier,
) ([]generatedMigrationSpec, error) {
	specs, assessments, err := planMigrationFiles(ctx, conn, diff, desired, dbSchema, version, opts, qualifier)
	if err != nil || len(specs) == 0 {
		return nil, err
	}
	if err := checkDestructiveAllowed(opts, assessments); err != nil {
		return nil, err
	}
	if err := verifyPlannedShadowMigration(ctx, opts, conn, conn.Info(), diff, specs, desired); err != nil {
		return nil, err
	}
	return specs, nil
}

// compareForPlan compares desired with the database a migration is planned
// against, under the options' diff policy, with the secret rotations the
// caller asked for, which no comparison finds by itself. It reports what the
// comparison withheld, the schemas whose tables the plan removes only
// because the read reached them, and the feature objects the database holds
// that the desired state does not manage.
func compareForPlan(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	desired *schemamodel.Database,
	dbSchema *catalog.Database,
	opts GenerateMigrationOptions,
) (*difftypes.SchemaDiff, schemadiff.Diagnostics, error) {
	if err := schemascope.RefuseOutsideTargetDatabase(conn.Info(), desired); err != nil {
		return nil, schemadiff.Diagnostics{}, err
	}
	compareOpts := compareOptionsWithDiffPolicy(opts.CompareOptions, opts.DiffPolicy)
	compareOpts.FeatureRequests = append(compareOpts.FeatureRequests, schemaext.WrittenRequests(schemaext.RotateAction, opts.DiffPolicy.RotateSecrets)...)
	diff, undecided, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(
		ctx, conn, desired, dbSchema, compareOpts, opts.Runtime,
	)
	if err != nil {
		return nil, schemadiff.Diagnostics{}, fmt.Errorf("error comparing generated and database schemas: %w", err)
	}
	// A migration file is run later, so a drop the selection blocked is
	// refused here rather than left out of a file that would not converge. A
	// database the diff policy keeps has no drop to block.
	planned, _ := diffpolicy.ApplyForDialect(diff, diffpolicy.NewSkipSet(opts.DiffPolicy.SkipChangeKinds...), conn.Info().Dialect)
	if err := schemaremoval.RefuseBlocked(planned); err != nil {
		return nil, schemadiff.Diagnostics{}, fmt.Errorf("error comparing generated and database schemas: %w", err)
	}
	if err := refuseUndecidedDrops(ctx, planned, desired, opts); err != nil {
		return nil, schemadiff.Diagnostics{}, err
	}
	if err := opts.reportUndecided(undecided); err != nil {
		return nil, schemadiff.Diagnostics{}, err
	}
	if err := warnUndescribedSchemas(opts, conn.Info(), desired, diff); err != nil {
		return nil, schemadiff.Diagnostics{}, err
	}
	definer.WarnUnnamedViews(opts.Diagnostics, diff, conn.Info().Dialect)
	schemacompare.ReportUnmanagedFeatures(opts.Diagnostics, diff.UnmanagedFeatures)
	invalidindex.ReportReplaced(opts.Diagnostics, diff.InvalidIndexesReplaced)
	schemacompare.ReportUnvalidated(opts.Diagnostics, diff.UnvalidatedTarget)
	schemacompare.ReportUndecidedExpressions(opts.Diagnostics, diff.UndecidedExpressions)
	unreadtables.ReportDeclared(opts.Diagnostics, diff.KeptTablesDeclared)
	viewrename.Report(opts.Diagnostics, diff, conn.Info().Dialect)
	routineloss.Report(opts.Diagnostics, diff, conn.Info().Dialect)
	diff, kept := enumrebuild.KeepOrder(diff)
	enumrebuild.ReportKept(opts.Diagnostics, kept)
	if opts.OnNotPlanned != nil && len(kept) > 0 {
		opts.OnNotPlanned(kept)
	}
	return diff, undecided, nil
}

// warnUndescribedSchemas writes a warning to the options' diagnostics for
// each schema whose tables the plan removes only because the read reached a
// schema nobody named; see [schemascope.UndescribedRemovals]. A policy that
// skips table drops leaves them out of the migration, so it warns about none.
func warnUndescribedSchemas(
	opts GenerateMigrationOptions,
	info catalog.ServerInfo,
	desired *schemamodel.Database,
	diff *difftypes.SchemaDiff,
) error {
	if opts.Diagnostics == nil || slices.Contains(opts.DiffPolicy.SkipChangeKinds, planext.DropTable) {
		return nil
	}
	found, err := schemascope.UndescribedRemovals(info, opts.Schemas, desired, diff)
	if err != nil {
		return fmt.Errorf("error comparing generated and database schemas: %w", err)
	}
	schemascope.WarnUndescribed(opts.Diagnostics, found)
	return nil
}

func migrationQualifier(opts GenerateMigrationOptions, info catalog.ServerInfo) (migrationwrite.Qualifier, error) {
	qualifier, err := migrationwrite.ParseQualifier(opts.SchemaQualifier)
	if err != nil {
		return migrationwrite.Qualifier{}, err
	}
	qualifier = qualifier.WithErrorLabel("--qualifier")
	if err := qualifier.ValidateScope(info.Dialect, opts.Schemas); err != nil {
		return migrationwrite.Qualifier{}, err
	}
	return qualifier, nil
}
