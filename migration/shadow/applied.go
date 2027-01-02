package shadow

import (
	"context"
	"errors"
	"fmt"
	"time"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/mysqlgrants"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/serverwide"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/unmodelednote"
	"ptah.run/migration/internal/shadowdb"
	"ptah.run/migration/migrator"
	"ptah.run/migration/schemadiff"
)

// AppliedVerifyOptions configures [VerifyApplied].
type AppliedVerifyOptions struct {
	// Runtime selects feature services and codecs for verification. It is required.
	Runtime schemadiff.DatabaseRuntime
	// ShadowDatabaseURL is an ephemeral database the verification replays the
	// applied history into. It must hold nothing the reset would drop when the
	// verification starts, it is empty again when the verification returns,
	// and its live realm must be distinct from TargetConnection's.
	ShadowDatabaseURL string
	// TargetConnection is the already-open database whose applied history is
	// checked. It is introspected and compared against, never written, and it
	// is required.
	TargetConnection *dbschema.DatabaseConnection
	// Migrations are the migrations the target's history records as applied,
	// in replay order, as [migrator.AppliedHistory] holds them. Empty is a
	// history that applied nothing, and the target is then compared with an
	// empty database.
	Migrations []*migrator.Migration
	// Repeatables are the repeatable migrations the target's record holds as
	// applied, as [migrator.AppliedHistory] holds them. The replay runs them
	// after Migrations, in order, and drops the record it kept of them before
	// the comparison.
	Repeatables []migrator.AppliedRepeatable
	// Dialect is the target dialect the shadow database must match. The two
	// spellings are compared normalized, so an alias matches its canonical
	// name.
	Dialect string
	// Capabilities, when non-nil, must equal the shadow connection's resolved
	// capabilities exactly; a difference fails the verification. Nil skips the
	// check.
	Capabilities capability.Capabilities
	// CompareOptions tunes the schema comparison; nil selects
	// config.DefaultCompareOptions.
	CompareOptions *config.CompareOptions
	// Schemas scopes both introspections to the named schemas; empty reads
	// the connection's default scope. On PostgreSQL the named non-public
	// schemas are also dropped from the shadow database before the replay.
	Schemas []string
	// ReadURLScope resolves the scope from each connection URL when Schemas is empty.
	ReadURLScope bool
	// MetadataTables names the target's own revision table, as the migrator was
	// configured with it, and any other bookkeeping table no migration creates.
	// They are left out of the target read before the comparison, and so are the
	// tables the migrator keeps beside a revision table: its operation log, its
	// record of repeatable migrations and the migration tags. The readers
	// already leave out the default names.
	MetadataTables []string
	// Scope, when set, projects both sides of the comparison: the target read
	// and the schema the replay produced. A caller that excludes objects from
	// the check passes its selection here, and the projection must apply the
	// same selection to both sides.
	Scope func(ctx context.Context, target *catalog.Database, replayed *schemamodel.Database) (*catalog.Database, *schemamodel.Database, error)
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
	// Stored is the schema [ReplayHistories] read for the same Migrations and
	// Repeatables, which the caller has established. When it is set, the target
	// is compared with it and no shadow database is opened, so
	// ShadowDatabaseURL, Trust and MigrationsEngine are not read. A server whose
	// rules are not those of the target is an error; see [SameServerRules].
	Stored *ReplayedSchema
}

// AppliedResult is what [VerifyApplied] found when it could compare the target
// with its replayed history.
type AppliedResult struct {
	// Drift is every difference between the target and the schema its applied
	// history produces, in deterministic category and object order. A
	// missing_* kind is something the history created that the target lacks;
	// extra_* is something the target holds that no applied migration created.
	Drift []Mismatch `json:"drift,omitempty"`
	// Undecided is every object the replay created that the comparison could not
	// decide on: the target read could not describe it, or the target differs
	// in a setting that no statement changes in place. The message says which.
	Undecided []Mismatch `json:"undecided,omitempty"`
	// NotPlanned is a line for each enum of the target whose values stand in
	// another order than the history gives them, where CompareOptions do not ask
	// for the order. Such an order is not drift, because no plan changes it.
	NotPlanned []string `json:"not_planned,omitempty"`
	// NotCompared is a line for each part of an object the history creates that
	// its statements do not state, such as a value of a ClickHouse named
	// collection, for which they name an environment variable. Nothing shows
	// whether the target holds another, so it is neither drift nor undecided.
	NotCompared []string `json:"not_compared,omitempty"`
	// Diff is the change that brings the target to the schema its applied
	// history produces, which Drift itemizes. It is nil when Drift is empty.
	// It is not serialized: its owner changes encode only through the
	// runtime's feature codecs.
	Diff *difftypes.SchemaDiff `json:"-"`
}

// Clean reports whether the target matched its history over everything the
// comparison could decide, and the comparison decided everything.
func (r AppliedResult) Clean() bool {
	return len(r.Drift) == 0 && len(r.Undecided) == 0
}

// VerifyApplied replays the migrations a target records as applied on the
// shadow database and compares the schema they produce with the target. The
// result lists the differences; an error is a verification that could not
// compare, and it supports errors.As with [VerificationError], whose stage and
// kind say why. Neither is a clean result.
//
// The target is read and never written. Call it while holding the target's
// migration lock, so the history it was given is the history the target
// still has when the comparison reads the target.
//
// A shadow database that holds anything the reset would drop is refused at
// the claim stage, before anything resets it, and the shadow database is
// emptied again on every return. A failure to empty it is joined to the error.
func VerifyApplied(ctx context.Context, opts AppliedVerifyOptions) (result AppliedResult, resultErr error) {
	if err := validateAppliedOptions(ctx, opts); err != nil {
		return AppliedResult{}, err
	}
	if opts.Stored != nil {
		return verifyStored(ctx, opts)
	}
	replay, err := migrator.AppliedHistory{Migrations: opts.Migrations, Repeatables: opts.Repeatables}.ReplayProvider()
	if err != nil {
		return AppliedResult{}, appliedError("configuration", "replay_error", "assemble the applied migrations", err)
	}
	forgetTrust := shadowdb.RecordTrust(opts.ShadowDatabaseURL, opts.Trust.guardTrust())
	defer forgetTrust()
	connectCtx, cancelConnect := connectContext(ctx, opts.ConnectTimeout)
	shadowConn, err := dbschema.ConnectToDatabase(connectCtx, opts.ShadowDatabaseURL)
	cancelConnect()
	if err != nil {
		return AppliedResult{}, appliedError("connect", "connect_error", "connect to shadow database", err)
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
		return AppliedResult{}, wrapAppliedError(err)
	}
	side := replaySide{server: shadowConn.Info(), agrees: func(ctx context.Context, semantics identifier.Semantics) (bool, error) {
		return identifierSemanticsAgree(ctx, shadowConn, opts.Dialect, semantics)
	}}
	targetSchema, err := opts.readTarget(ctx, side)
	if err != nil {
		return AppliedResult{}, err
	}

	lease, err := shadowdb.Claim(ctx, shadowConn, opts.Trust.guardTrust())
	if err != nil {
		return AppliedResult{}, appliedErrorWithDisplayMessage("claim", "not_clean", err.Error(), err)
	}
	defer func() {
		if releaseErr := lease.Release(ctx); releaseErr != nil {
			result, resultErr = AppliedResult{}, errors.Join(resultErr, releaseErr)
		}
	}()
	if err := shadowConn.SchemaWriter().DropAllTables(ctx); err != nil {
		return AppliedResult{}, appliedError("drop-all", "drop_all_error", "drop all objects", err)
	}
	if err := shadowdb.ResetSchemas(ctx, shadowConn, opts.Schemas); err != nil {
		return AppliedResult{}, appliedErrorWithDisplayMessage("reset-schemas", "schema_reset_error", err.Error(), err)
	}

	if err := replayApplied(ctx, shadowConn, lease, replay, opts.MigrationsEngine); err != nil {
		return AppliedResult{}, err
	}

	produced, err := opts.readReplayedSchema(ctx, shadowConn)
	if err != nil {
		return AppliedResult{}, err
	}
	return opts.compare(ctx, side, targetSchema, produced)
}

// readTarget reads the target, and refuses a side that compares the names the
// target holds in another way.
func (o AppliedVerifyOptions) readTarget(ctx context.Context, side replaySide) (*catalog.Database, error) {
	schemas, err := o.readSchemas(ctx, o.TargetConnection)
	if err != nil {
		return nil, appliedError("target-introspect", "target_scope_error", "resolve target schemas", err)
	}
	target, verr := readTargetSchema(ctx, side.agrees, targetRead{
		conn: o.TargetConnection, runtime: o.Runtime, dialect: o.Dialect, schemas: schemas,
	})
	if verr != nil {
		return nil, wrapAppliedError(verr)
	}
	return target, nil
}

// compare compares the target with produced, the schema side holds.
func (o AppliedVerifyOptions) compare(
	ctx context.Context, side replaySide, targetSchema, produced *catalog.Database,
) (AppliedResult, error) {
	replayed, patterns, err := o.convertReplayed(ctx, side.server, targetSchema, produced)
	if err != nil {
		return AppliedResult{}, err
	}
	targetSchema = revisiontable.WithoutOn(targetSchema, revisiontable.WithCompanions(o.MetadataTables), o.TargetConnection.Info())
	if o.Scope != nil {
		targetSchema, replayed, err = o.Scope(ctx, targetSchema, replayed)
		if err != nil {
			return AppliedResult{}, appliedError("scope", "scope_error", "select the objects to compare", err)
		}
	}
	diff, undecided, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(
		ctx,
		o.TargetConnection,
		replayed,
		targetSchema,
		compareReplayedPatterns(o.CompareOptions, patterns),
		o.Runtime,
	)
	if err != nil {
		return AppliedResult{}, appliedError(
			"schema-match",
			"identifier_resolution_error",
			"resolve target identifier semantics",
			err,
		)
	}
	identifierSemanticsMatch, err := side.agrees(ctx, *diff.IdentifierSemantics)
	if err != nil {
		return AppliedResult{}, appliedError(
			"identifier-semantics-check",
			"identifier_semantics_resolution_error",
			"resolve replayed shadow identifier semantics",
			err,
		)
	}
	if !identifierSemanticsMatch {
		return AppliedResult{}, appliedError(
			"identifier-semantics-check",
			"identifier_semantics_mismatch",
			fmt.Sprintf("replayed shadow identifier semantics do not match target %s catalog semantics", o.Dialect),
			nil,
		)
	}
	var result AppliedResult
	if diff.HasChanges() {
		result.Drift, result.Diff = collectMismatches(diff), diff
	}
	result.NotPlanned = enumrebuild.KeptOrders(diff)
	result.Undecided = undecidedMismatches(undecided)
	for _, entry := range unmodelednote.Entries(unmodelednote.Unstated(replayed, targetSchema)) {
		result.NotCompared = append(result.NotCompared, entry.Subject+": "+entry.Reason)
	}
	return result, nil
}

func (o AppliedVerifyOptions) readReplayedSchema(ctx context.Context, shadowConn *dbschema.DatabaseConnection) (*catalog.Database, error) {
	schemas, err := o.readSchemas(ctx, shadowConn)
	if err != nil {
		return nil, appliedError("re-introspect", "shadow_scope_error", "resolve shadow schemas", err)
	}
	predicted, err := readReplayed(ctx, o.Runtime, shadowConn, schemas, o.Migrations, o.Repeatables)
	if err != nil {
		return nil, appliedError("re-introspect", "re_introspect_error", "read shadow schema", err)
	}
	return predicted, nil
}

func (o AppliedVerifyOptions) convertReplayed(
	ctx context.Context,
	source catalog.ServerInfo,
	targetSchema, predicted *catalog.Database,
) (*schemamodel.Database, []catalog.Grant, error) {
	// Where a schema is a database, the replay's grants name the shadow
	// database. They are the target's own grants, so they are compared under
	// the target's database.
	target := o.TargetConnection.Info()
	predicted = schemacompare.RebindDatabase(predicted, source, target)
	replayed, err := dbschematogo.ConvertDBSchemaToGoSchema(ctx, predicted, target.Dialect, o.Runtime)
	if err != nil {
		return nil, nil, appliedError("schema-match", "conversion_error", "convert shadow schema", err)
	}
	return replayed, replayedGrantPatterns(targetSchema, predicted), nil
}

// readReplayed reads the schema a replay of migrations and repeatables built on
// shadow. What the shadow server holds beside the objects the history writes is
// no part of it; see [serverwide].
func readReplayed(
	ctx context.Context,
	runtime schemaext.ModelRuntime,
	shadow *dbschema.DatabaseConnection,
	schemas []string,
	migrations []*migrator.Migration,
	repeatables []migrator.AppliedRepeatable,
) (*catalog.Database, error) {
	history := make([]string, 0, len(migrations)+len(repeatables))
	for _, migration := range migrations {
		history = append(history, migration.UpSQL)
	}
	for _, repeatable := range repeatables {
		if repeatable.Migration != nil {
			history = append(history, repeatable.Migration.UpSQL)
		}
	}
	run, kinds := serverwide.Of(shadow.Info().Dialect, history), runtime.Codecs().ServerObjectKinds()
	schema, err := dbschema.ReadSchemaWithSchemasContext(run.ReadContext(readscope.Authored(ctx), kinds), shadow, schemas)
	if err != nil {
		return nil, err
	}
	return schema, run.RefuseUnread(schema, kinds)
}

func (o AppliedVerifyOptions) readSchemas(ctx context.Context, conn *dbschema.DatabaseConnection) ([]string, error) {
	if !o.ReadURLScope {
		return o.Schemas, nil
	}
	return schemascope.ReadNames(ctx, conn.Info(), o.Schemas, conn)
}

// replayApplied runs the replay on the shadow database and drops the
// bookkeeping it wrote: the revision table, its log and the record of
// repeatable migrations. The lease drops them too if the replay stops
// halfway.
func replayApplied(
	ctx context.Context,
	shadowConn *dbschema.DatabaseConnection,
	lease *shadowdb.Lease,
	replay migrator.MigrationProvider,
	engine string,
) error {
	mig := replayMigrator(shadowConn, lease, replay, engine)
	metadata := replayMetadata(mig)
	lease.DropsMetadata(metadata...)
	if err := mig.MigrateUp(ctx); err != nil {
		return appliedError("replay", "replay_error", "replay the applied migrations", err)
	}
	if err := shadowdb.DropMigrationMetadata(ctx, shadowConn, metadata...); err != nil {
		return appliedErrorWithDisplayMessage("drop-metadata", "drop_metadata_error", err.Error(), err)
	}
	return nil
}

func replayMigrator(
	shadowConn *dbschema.DatabaseConnection, lease *shadowdb.Lease, replay migrator.MigrationProvider, engine string,
) *migrator.Migrator {
	return shadowdb.ReplayMigrator(lease, migrator.NewMigrator(shadowConn, replay).
		WithMigrationsEngine(engine).WithAppliedHistoryReplay())
}

func replayMetadata(mig *migrator.Migrator) []string {
	return []string{mig.MigrationsTableIdentifier(), mig.MigrationLogTableIdentifier(), mig.RepeatableTableIdentifier()}
}

func appliedError(stage, kind, message string, err error) error {
	return wrapAppliedError(newVerificationError(stage, kind, message, err))
}

func appliedErrorWithDisplayMessage(stage, kind, message string, err error) error {
	return wrapAppliedError(newVerificationErrorWithDisplayMessage(stage, kind, message, err))
}

func wrapAppliedError(err *VerificationError) error {
	return fmt.Errorf("applied history %w", err)
}

func validateAppliedOptions(ctx context.Context, opts AppliedVerifyOptions) error {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return appliedError("configuration", "runtime_error", "select feature runtime", err)
	}
	dialect := opts.Dialect
	if opts.TargetConnection != nil {
		dialect = opts.TargetConnection.Info().Dialect
	}
	if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
		return appliedError(
			"configuration",
			"invalid_sqlite_virtual_table_drop_toggle",
			"validate SQLite virtual-table drop toggle",
			err,
		)
	}
	if err := targetConnectionRequiredError(opts.TargetConnection, "target database connection is required"); err != nil {
		return wrapAppliedError(err)
	}
	return nil
}

// A plain shadow database name has no escapes to distinguish ON * from
// an explicit grant on that database. Treat the unescaped row as ON *
// when moving it to a target whose name contains a wildcard. An escaped
// row on a shadow with wildcards still represents one literal database.
func replayedGrantPatterns(target, replay *catalog.Database) []catalog.Grant {
	name := target.GrantDatabase
	if target.LiteralGrantDatabases || replay.LiteralGrantDatabases ||
		name == mysqlgrants.DatabasePattern(name) || replay.GrantDatabase == "" {
		return nil
	}
	plain := replay.GrantDatabase == mysqlgrants.DatabasePattern(replay.GrantDatabase)
	var patterns []catalog.Grant
	for _, grant := range replay.Grants {
		if grant.ObjectType == "SCHEMA" && grant.ObjectName == name && (plain || grant.DatabasePattern != "") {
			grant.DatabasePattern = name
			patterns = append(patterns, grant)
		}
	}
	return patterns
}

func compareReplayedPatterns(options *config.CompareOptions, patterns []catalog.Grant) *config.CompareOptions {
	if len(patterns) == 0 {
		return options
	}
	if options == nil {
		options = config.DefaultCompareOptions()
	}
	copied := *options
	copied.ReplayedGrantPatterns = patterns
	return &copied
}
