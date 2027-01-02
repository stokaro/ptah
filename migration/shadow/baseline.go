package shadow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"time"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/undecidednote"
	"ptah.run/internal/unmodelednote"
	"ptah.run/migration/internal/shadowdb"
	"ptah.run/migration/migrator"
	"ptah.run/migration/schemadiff"
)

// BaselineVerifyOptions configures shadow verification before metadata
// baselining.
type BaselineVerifyOptions struct {
	// MetadataTables lists the target's revision table and the tables beside
	// it, as [migrator.Migrator.MetadataTables] returns them. An empty slice
	// excludes only the reader's built-in bookkeeping names and the Atlas
	// revision table.
	MetadataTables []string
	// MetadataSchema names the schema MetadataTables are in, and empty is the
	// target connection's own. A table with one of their names in another schema
	// is the user's, and the verification compares it.
	MetadataSchema string
	// RevisionTableFormat is the revision table layout of the target. The Atlas
	// layout keeps its table in a schema of its own where MetadataSchema is
	// empty and the connection names none. Empty is Ptah's own layout.
	RevisionTableFormat migrator.RevisionTableFormat

	// Runtime selects feature services and codecs for verification. It is required.
	Runtime schemadiff.DatabaseRuntime
	// ShadowDatabaseURL is an ephemeral database the verification replays the
	// history into. It must hold nothing the reset would drop when the
	// verification starts, it is empty again when the verification returns,
	// and its live realm must be distinct from TargetConnection's.
	ShadowDatabaseURL string
	// TargetConnection is the already-open database whose metadata would be
	// baselined. It is introspected and compared against, never written, and
	// it is required.
	TargetConnection *dbschema.DatabaseConnection
	// MigrationsDir names the migration directory in messages and is opened
	// as the history when MigrationsFS is nil.
	MigrationsDir string
	// MigrationsFS is the immutable migration history to replay. When nil,
	// MigrationsDir is opened for compatibility with existing embedders.
	MigrationsFS fs.FS
	// Version is the version being baselined: every migration at or below it
	// is replayed, and a Version the history holds no migration at or below is
	// refused rather than verified as an empty baseline.
	Version int64
	// Dialect is the target dialect the shadow database must match. The two
	// spellings are compared normalized, so an alias matches its canonical
	// name.
	Dialect string
	// Capabilities, when non-nil, must equal the shadow connection's resolved
	// capabilities exactly; a difference fails the verification. Nil skips the
	// check, which is how a caller accepts whatever the shadow server offers.
	Capabilities capability.Capabilities
	// CompareOptions tunes the schema comparison; nil selects
	// config.DefaultCompareOptions.
	CompareOptions *config.CompareOptions
	// OnNotPlanned receives a line for each enum of the target whose values
	// stand in another order than the migrations give them, where
	// CompareOptions do not ask for the order, at most once. Such an order does
	// not fail the verification, because no plan changes it.
	OnNotPlanned func([]string)
	// Schemas scopes both introspections to the named schemas; empty reads
	// the connection's default scope. On PostgreSQL the named non-public
	// schemas are also dropped from the shadow database before the replay, so
	// a migration that creates one starts from nothing.
	Schemas []string
	// Diagnostics receives a warning for each object of the target that the
	// verification compares in part, or not at all, because Ptah does not model
	// what it states, such as a system-versioned table. Nil writes none.
	Diagnostics io.Writer
	// ProviderOptions are passed to the migration provider (e.g. dir format).
	ProviderOptions []migrator.FSProviderOption
	// ConnectTimeout bounds the shadow database connection attempt; zero or
	// negative means no bound beyond the caller's context.
	ConnectTimeout time.Duration
	// Trust is the caller's trust in the SQL the verification replays on the
	// shadow database, and the remedies a refusal ends with; see
	// [ReplayTrust]. The zero value trusts nothing.
	Trust ReplayTrust
	// MigrationsEngine names the storage engine of the revision table the
	// replay writes on the shadow database and drops afterwards, as
	// [migrator.Migrator.WithMigrationsEngine] names it for a target; empty
	// leaves the dialect's default. Only ClickHouse reads it, where a shadow
	// database of the Replicated engine refuses a revision table of any other
	// engine family. An engine whose storage reaches past the shadow database is
	// refused as a replayed statement with that engine is.
	MigrationsEngine string
}

// withoutHistory returns the target without the tables the migrator keeps its
// records in. A table the replayed migrations create is compared.
func (o BaselineVerifyOptions) withoutHistory(target *catalog.Database, desired *schemamodel.Database) (*catalog.Database, error) {
	var selections selectext.Set
	if runtime, ok := o.Runtime.(interface{ Selections() selectext.Set }); ok {
		selections = runtime.Selections()
	}
	history := atlasfilter.NewHistoryTables(selections, o.TargetConnection.Info(),
		revisiontable.NamedIn(string(o.RevisionTableFormat), o.MetadataSchema, o.MetadataTables))
	selectors, err := history.In(target, desired)
	if err != nil {
		return nil, err
	}
	return history.Observed(target, selectors)
}

// VerifyBaseline replays migrations up to Version on the shadow database
// and compares the resulting schema with the target database. Failures support
// errors.As with [VerificationError], including the complete structured
// mismatch list for schema drift. For SQLite, malformed
// PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP configuration is refused before target
// validation, shadow connection, or replay.
//
// A shadow database that holds anything the reset would drop is refused at
// the claim stage, before anything resets it, and the shadow database is
// emptied again on every return. A failure to empty it is joined to the result.
func VerifyBaseline(ctx context.Context, opts BaselineVerifyOptions) (resultErr error) {
	// The verification writes no SQL from what it reads.
	ctx = readscope.Report(ctx)
	if err := validateBaselineOptions(ctx, opts); err != nil {
		return err
	}
	forgetTrust := shadowdb.RecordTrust(opts.ShadowDatabaseURL, opts.Trust.guardTrust())
	defer forgetTrust()
	connectCtx, cancelConnect := connectContext(ctx, opts.ConnectTimeout)
	shadowConn, err := dbschema.ConnectToDatabase(connectCtx, opts.ShadowDatabaseURL)
	cancelConnect()
	if err != nil {
		return baselineError("connect", "connect_error", "connect to shadow database", err)
	}
	defer dbschema.CloseAndWarn(shadowConn)

	if err := validateConnection(
		ctx,
		opts.TargetConnection,
		shadowConn,
		opts.Dialect,
		opts.Capabilities,
		"target database connection is required",
	); err != nil {
		return wrapBaselineError(err)
	}

	targetSchema, err := validateBaselineTargetIdentifierSemantics(
		ctx,
		shadowConn,
		opts,
	)
	if err != nil {
		return err
	}
	lease, err := shadowdb.Claim(ctx, shadowConn, opts.Trust.guardTrust())
	if err != nil {
		return baselineErrorWithDisplayMessage("claim", "not_clean", err.Error(), err)
	}
	defer func() {
		resultErr = errors.Join(resultErr, lease.Release(ctx))
	}()
	if err := shadowConn.SchemaWriter().DropAllTables(ctx); err != nil {
		return baselineError("drop-all", "drop_all_error", "drop all objects", err)
	}
	if err := shadowdb.ResetSchemas(ctx, shadowConn, opts.Schemas); err != nil {
		return baselineErrorWithDisplayMessage("reset-schemas", "schema_reset_error", err.Error(), err)
	}

	source, err := shadowdb.LoadProvider(opts.MigrationsFS, opts.MigrationsDir, opts.ProviderOptions...)
	if err != nil {
		return baselineError("load-prior", "load_prior_error", "load migrations", err)
	}
	migrations := migrationsAtOrBelow(source.Migrations(), opts.Version)
	if len(migrations) == 0 {
		return baselineError(
			"load-prior",
			"no_migrations",
			fmt.Sprintf("no migrations found at or below version %d", opts.Version),
			nil,
		)
	}

	mig := shadowdb.ReplayMigrator(lease, migrator.NewMigrator(shadowConn, source.ReplayVersions(migrations)).
		WithMigrationsEngine(opts.MigrationsEngine).WithAppliedHistoryReplay())
	lease.DropsMetadata(mig.MigrationsTableIdentifier(), mig.MigrationLogTableIdentifier(), mig.RepeatableTableIdentifier())
	if err := mig.MigrateUp(ctx); err != nil {
		return baselineError("replay", "replay_error", "replay migrations", err)
	}
	if err := shadowdb.DropMigrationMetadata(
		ctx, shadowConn, mig.MigrationsTableIdentifier(), mig.MigrationLogTableIdentifier(), mig.RepeatableTableIdentifier(),
	); err != nil {
		return baselineErrorWithDisplayMessage("drop-metadata", "drop_metadata_error", err.Error(), err)
	}

	shadowSchema, err := readReplayed(ctx, opts.Runtime, shadowConn, opts.Schemas, migrations, nil)
	if err != nil {
		return baselineError("re-introspect", "re_introspect_error", "read shadow schema", err)
	}
	shadowSchema = schemacompare.RebindDatabase(shadowSchema, shadowConn.Info(), opts.TargetConnection.Info())
	desired, err := dbschematogo.ConvertDBSchemaToGoSchema(ctx, shadowSchema, opts.TargetConnection.Info().Dialect, opts.Runtime)
	if err != nil {
		return baselineError("schema-match", "conversion_error", "convert shadow schema", err)
	}
	if targetSchema, err = opts.withoutHistory(targetSchema, desired); err != nil {
		return baselineError("schema-match", "history_tables_error", "leave the history tables out of the target", err)
	}
	diff, undecided, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(
		ctx,
		opts.TargetConnection,
		desired,
		targetSchema,
		compareReplayedPatterns(opts.CompareOptions, replayedGrantPatterns(targetSchema, shadowSchema)),
		opts.Runtime,
	)
	if err != nil {
		return baselineError(
			"schema-match",
			"identifier_resolution_error",
			"resolve target identifier semantics",
			err,
		)
	}
	identifierSemanticsMatch, err := identifierSemanticsAgree(
		ctx,
		shadowConn,
		opts.Dialect,
		*diff.IdentifierSemantics,
	)
	if err != nil {
		return baselineError(
			"identifier-semantics-check",
			"identifier_semantics_resolution_error",
			"resolve replayed shadow identifier semantics",
			err,
		)
	}
	if !identifierSemanticsMatch {
		return baselineError(
			"identifier-semantics-check",
			"identifier_semantics_mismatch",
			fmt.Sprintf("replayed shadow identifier semantics do not match target %s catalog semantics", opts.Dialect),
			nil,
		)
	}
	if kept := enumrebuild.KeptOrders(diff); opts.OnNotPlanned != nil && len(kept) > 0 {
		opts.OnNotPlanned(kept)
	}
	// The error names what could not be decided, and these parts are in none.
	undecidednote.Report(ctx, opts.Diagnostics, schemadiff.Diagnostics{Unstated: undecided.Unstated}, "the database", "the replayed migrations")
	return baselineMatchError(diff, undecided)
}

// baselineMatchError is nil when the target matches the replay, and the
// mismatch otherwise.
//
// An object the replay created that the target read could not check is not
// shown to be in the target, and a baseline says the target already holds
// everything the replayed migrations create. So it is a mismatch, as a missing
// object is.
func baselineMatchError(diff *difftypes.SchemaDiff, undecided schemadiff.Diagnostics) error {
	if !diff.HasChanges() && undecided.Empty() {
		return nil
	}
	return wrapBaselineError(newBaselineMismatchError(diff, undecided))
}

func baselineError(stage, kind, message string, err error) error {
	return wrapBaselineError(newVerificationError(stage, kind, message, err))
}

func baselineErrorWithDisplayMessage(stage, kind, message string, err error) error {
	return wrapBaselineError(newVerificationErrorWithDisplayMessage(stage, kind, message, err))
}

func wrapBaselineError(err *VerificationError) error {
	return fmt.Errorf("baseline %w", err)
}

func validateBaselineTargetIdentifierSemantics(
	ctx context.Context,
	shadowConn *dbschema.DatabaseConnection,
	opts BaselineVerifyOptions,
) (*catalog.Database, error) {
	agrees := func(ctx context.Context, semantics identifier.Semantics) (bool, error) {
		return identifierSemanticsAgree(ctx, shadowConn, opts.Dialect, semantics)
	}
	targetSchema, err := readTargetSchema(ctx, agrees, targetRead{
		conn: opts.TargetConnection, runtime: opts.Runtime, dialect: opts.Dialect, schemas: opts.Schemas,
	})
	if err != nil {
		return nil, wrapBaselineError(err)
	}
	unmodelednote.Report(ctx, opts.Diagnostics, "the database", targetSchema)
	return targetSchema, nil
}

// targetRead is what [readTargetSchema] reads the target with.
type targetRead struct {
	conn    *dbschema.DatabaseConnection
	runtime schemadiff.DatabaseRuntime
	dialect string
	schemas []string
}

// readTargetSchema reads the target and refuses a shadow database whose
// identifier semantics differ from the target's catalog, as agrees reports: a
// comparison between the two would then report names that only fold differently.
//
// It asks the target only how it compares the names the target holds. What the
// read could not describe is no obstacle to that question: the comparison with
// the replay reports it, for the objects the replay created.
func readTargetSchema(
	ctx context.Context,
	agrees func(ctx context.Context, semantics identifier.Semantics) (bool, error),
	target targetRead,
) (*catalog.Database, *VerificationError) {
	targetSchema, err := dbschema.ReadSchemaWithSchemasContext(ctx, target.conn, target.schemas)
	if err != nil {
		return nil, newVerificationError("target-introspect", "target_introspection_error", "read target schema", err)
	}
	targetGenerated, err := dbschematogo.ConvertDBSchemaToGoSchema(ctx, targetSchema, target.conn.Info().Dialect, target.runtime)
	if err != nil {
		return nil, newVerificationError("target-introspect", "conversion_error", "convert target schema", err)
	}
	semantics, err := schemadiff.ResolveIdentifierSemantics(ctx, target.conn, targetGenerated, targetSchema, target.runtime)
	if err != nil {
		return nil, newVerificationError(
			"identifier-semantics-check",
			"target_identifier_semantics_resolution_error",
			"resolve target identifier semantics",
			err,
		)
	}
	identifierSemanticsMatch, err := agrees(ctx, semantics)
	if err != nil {
		return nil, newVerificationError(
			"identifier-semantics-check",
			"identifier_semantics_resolution_error",
			"resolve shadow identifier semantics",
			err,
		)
	}
	if !identifierSemanticsMatch {
		return nil, newVerificationError(
			"identifier-semantics-check",
			"identifier_semantics_mismatch",
			fmt.Sprintf(
				"shadow database identifier semantics do not match target %s catalog semantics",
				target.dialect,
			),
			nil,
		)
	}
	return targetSchema, nil
}

func connectContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, timeout)
}

func migrationsAtOrBelow(migrations []*migrator.Migration, version int64) []*migrator.Migration {
	out := make([]*migrator.Migration, 0, len(migrations))
	for _, migration := range migrations {
		if migration.Version <= version {
			out = append(out, migration)
		}
	}
	return out
}

func validateBaselineOptions(ctx context.Context, opts BaselineVerifyOptions) error {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return baselineError("configuration", "runtime_error", "select feature runtime", err)
	}
	dialect := opts.Dialect
	if opts.TargetConnection != nil {
		dialect = opts.TargetConnection.Info().Dialect
	}
	if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
		return baselineError(
			"configuration",
			"invalid_sqlite_virtual_table_drop_toggle",
			"validate SQLite virtual-table drop toggle",
			err,
		)
	}
	if err := targetConnectionRequiredError(opts.TargetConnection, "target database connection is required"); err != nil {
		return wrapBaselineError(err)
	}
	return nil
}
