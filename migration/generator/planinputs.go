package generator

// What a plan is built FROM: the connection, the desired schema, and the
// options normalized before either is touched.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/goschema"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/fsnapshot"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/rolepassword"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/migration/safety"
	"ptah.run/migration/shadow"
)

// placeMigrationNames binds declarations to the planning connection's current
// schema on a target that resolves bare names along a search path. Qualifying
// only a rendered DROP would leave ALTER, COMMENT, GRANT, foreign keys and
// user-type references free to resolve to another object. Placement before
// comparison preserves those identities throughout planning and rollback.
func placeMigrationNames(info catalog.ServerInfo, desired *schemamodel.Database) (*schemamodel.Database, error) {
	described, found := platform.Lookup(info.Dialect)
	if !found || described.Schemas.Selection != descriptor.SchemaSelectionSearchPath {
		return desired, nil
	}
	return schemaprep.PlaceUnqualified(desired, info.Schema, info.Dialect)
}

func verifyPlannedShadowMigration(
	ctx context.Context,
	opts GenerateMigrationOptions,
	conn *dbschema.DatabaseConnection,
	info catalog.ServerInfo,
	diff *difftypes.SchemaDiff,
	specs []generatedMigrationSpec,
	desired *schemamodel.Database,
) error {
	if opts.ShadowDatabaseURL == "" {
		return nil
	}
	if opts.ShadowGenerated != nil {
		desired = opts.ShadowGenerated
	}
	// The candidate names each declared password by its variable, and the
	// shadow applies it with the password the desired schema declares.
	passwords, err := rolepassword.Declared(desired)
	if err != nil {
		return err
	}
	ctx = rolepassword.With(ctx, passwords)
	return shadow.VerifyMigration(ctx, shadow.MigrationVerifyOptions{
		Runtime:           opts.Runtime,
		ShadowDatabaseURL: opts.ShadowDatabaseURL,
		TargetConnection:  conn,
		MigrationsDir:     opts.OutputDir,
		MigrationsFS:      opts.PriorMigrationsFS,
		Dialect:           info.Dialect,
		Capabilities:      info.Capabilities,
		IdentifierSemantics: cloneIdentifierSemanticsValue(
			diff.IdentifierSemantics,
		),
		Candidates:  shadowCandidatesFromSpecs(specs),
		Generated:   desired,
		CompareOpts: opts.CompareOptions,
		Schemas:     opts.Schemas,
		Exclude:     opts.Exclude,
		Include:     opts.Include,
		Trust:       opts.ShadowTrust,
	})
}

func resolvePlanDatabaseConnection(
	ctx context.Context,
	opts GenerateMigrationOptions,
) (*dbschema.DatabaseConnection, bool, error) {
	if opts.DBConn != nil {
		return opts.DBConn, false, nil
	}
	// The connect budget is spent here and released here. Deferring the cancel
	// in this function rather than in the caller is what keeps it off the rest
	// of the generation, which is the whole distinction the field exists to
	// draw.
	connectCtx, cancelConnect := connectContextFor(ctx, opts)
	defer cancelConnect()
	conn, err := dbschema.ConnectToDatabase(connectCtx, opts.DatabaseURL)
	if err != nil {
		return nil, false, fmt.Errorf("error connecting to database: %w", err)
	}
	return conn, true, nil
}

// connectContextFor derives the context the connect runs under.
//
// Split from its caller so the derivation can be checked without a server and
// without a clock: a test asks whether the returned context carries a deadline,
// which is decided when it is built. Asserting that a small budget *fires*
// would depend on timer granularity -- on Windows `time.Now()` can return the
// same instant either side of a nanosecond budget, so the deadline is scheduled
// rather than already past and a local connect finishes first
// (stokaro/ptah#1749).
func connectContextFor(
	ctx context.Context,
	opts GenerateMigrationOptions,
) (context.Context, context.CancelFunc) {
	return connectContext(ctx, opts.ConnectTimeout)
}

// connectContext bounds a connect attempt by the configured budget, and leaves
// the context unbounded when no budget was set. The cancel function is returned
// in both cases, so every caller releases the context the same way.
func connectContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, timeout)
}

// resolveDesiredSchema answers what the migration should bring the database to:
// a pre-merged schema when the caller assembled one from several sources, and
// otherwise the Go entities directory, parsed through a filesystem rooted at its
// parent so the scan cannot walk out of the directory the caller named.
func resolveDesiredSchema(opts GenerateMigrationOptions) (*schemamodel.Database, error) {
	if opts.Generated != nil {
		return opts.Generated, nil
	}
	entitiesFS := opts.GoEntitiesFS
	entitiesDir := opts.GoEntitiesDir
	if entitiesFS == nil {
		absPath, err := filepath.Abs(opts.GoEntitiesDir)
		if err != nil {
			return nil, fmt.Errorf("error resolving root directory path: %w", err)
		}
		entitiesFS = os.DirFS(filepath.Dir(absPath))
		entitiesDir = filepath.Base(absPath)
	}
	desired, err := goschema.ParseFS(opts.Runtime.Annotations(), entitiesFS, entitiesDir)
	if err != nil {
		return nil, fmt.Errorf("error parsing Go entities: %w", err)
	}
	return desired, nil
}

// planPreconditions are what PlanMigration settles before it parses the
// desired schema or connects: the normalized options, the prior migrations
// the plan is authorized against, and the exclusion and inclusion every
// compared state is read under.
type planPreconditions struct {
	opts                      GenerateMigrationOptions
	authorizedPriorMigrations fsnapshot.Snapshot
	exclusion                 atlasfilter.Exclusion
	inclusion                 atlasschema.Inclusion
}

// preparePlan normalizes opts, captures the prior migrations and resolves the
// exclude and include selectors, so a malformed option or selector is refused
// before anything is read.
func preparePlan(opts GenerateMigrationOptions) (planPreconditions, error) {
	opts, err := normalizeGenerateMigrationOptions(opts)
	if err != nil {
		return planPreconditions{}, err
	}
	authorized, err := captureAuthorizedPriorMigrations(opts.PriorMigrationsFS)
	if err != nil {
		return planPreconditions{}, err
	}
	exclusion, err := atlasfilter.NewExclusion(opts.Runtime, opts.Exclude)
	if err != nil {
		return planPreconditions{}, fmt.Errorf("invalid exclude selectors: %w", err)
	}
	inclusion, err := atlasschema.NewInclusion(opts.Runtime, opts.Include)
	if err != nil {
		return planPreconditions{}, fmt.Errorf("invalid include selectors: %w", err)
	}
	return planPreconditions{opts: opts, authorizedPriorMigrations: authorized, exclusion: exclusion, inclusion: inclusion}, nil
}

func normalizeGenerateMigrationOptions(opts GenerateMigrationOptions) (GenerateMigrationOptions, error) {
	if opts.MigrationName == "" {
		opts.MigrationName = "migration"
	}
	dialect := ""
	if opts.DBConn != nil {
		dialect = opts.DBConn.Info().Dialect
	} else if resolvedDialect, dialectErr := atlasurl.DialectFromURL(opts.DatabaseURL); dialectErr == nil {
		dialect = resolvedDialect
	}
	if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
		return opts, err
	}
	outputDir, err := pathguard.ResolveWithinRoot(opts.OutputDir, opts.AllowedOutputRoot)
	if err != nil {
		return opts, fmt.Errorf("error validating output directory: %w", err)
	}
	opts.OutputDir = outputDir
	return opts, nil
}

func checkDestructiveAllowed(opts GenerateMigrationOptions, assessments []safety.StatementAssessment) error {
	if !opts.CheckDestructive || opts.AllowDestructive {
		return nil
	}
	if destructive := safety.DestructiveAssessments(assessments); len(destructive) > 0 {
		return &DestructiveStatementsError{Destructive: destructive}
	}
	return nil
}

// compareOptionsWithDiffPolicy tells the comparison what
// [planGeneratedMigrationSpecs] will do to its answer.
//
// The SQLite virtual-table guard runs inside the comparison and refuses on the
// statements it predicts, while the skip filter that deletes those statements
// runs afterwards, here. Without this the comparison refused a plan the policy
// had already emptied (stokaro/ptah#1028). The caller's options are copied
// rather than written through: GenerateMigrationOptions is a value the caller
// may reuse for another run.
//
// Every skip kind the guard can read is forwarded, not only the table drop.
// `drop_column` empties a table diff's ColumnsRemoved, which is one of the
// fields the rebuild predicate reads, and `drop_index` empties the standalone
// index removals the guard counts the owning table for; forwarding one of the
// three left the other two refusing plans this function had already emptied.
// planext.DropEnum is the one kind deliberately not forwarded: SQLite has no
// enum type and the guard reads no enum field, and the census in
// internal/sqlitevirtual fails if a new kind appears unclassified.
func compareOptionsWithDiffPolicy(
	opts *config.CompareOptions,
	policy DiffPolicy,
) *config.CompareOptions {
	merged := config.DefaultCompareOptions()
	if opts != nil {
		*merged = *opts
		merged.IgnoredExtensions = slices.Clone(opts.IgnoredExtensions)
	}
	merged.SkipTableDrops = slices.Contains(policy.SkipChangeKinds, planext.DropTable)
	merged.SkipColumnDrops = slices.Contains(policy.SkipChangeKinds, planext.DropColumn)
	merged.SkipIndexDrops = slices.Contains(policy.SkipChangeKinds, planext.DropIndex)
	return merged
}
