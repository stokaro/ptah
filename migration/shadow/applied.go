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
	// and its live realm must be distinct from TargetConn's.
	ShadowDatabaseURL string
	// TargetConn is the already-open database whose applied history is
	// checked. It is introspected and compared against, never written, and it
	// is required.
	TargetConn *dbschema.DatabaseConnection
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
	// MetadataTables are the target's own bookkeeping tables, which no
	// migration creates: the revision table and its log under the names the
	// migrator was configured with. They are left out of the target read
	// before the comparison. The readers already leave out the default names.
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
		opts.TargetConn,
		shadowConn,
		opts.Dialect,
		opts.Capabilities,
		"target database connection is required",
	); err != nil {
		return AppliedResult{}, wrapAppliedError(err)
	}
	targetSchemas, err := opts.readSchemas(ctx, opts.TargetConn)
	if err != nil {
		return AppliedResult{}, appliedError("target-introspect", "target_scope_error", "resolve target schemas", err)
	}
	targetSchema, verr := readTargetSchema(ctx, shadowConn, targetRead{
		conn: opts.TargetConn, runtime: opts.Runtime, dialect: opts.Dialect, schemas: targetSchemas,
	})
	if verr != nil {
		return AppliedResult{}, wrapAppliedError(verr)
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

	replayed, patterns, err := opts.readReplayedSchema(ctx, shadowConn, targetSchema)
	if err != nil {
		return AppliedResult{}, err
	}
	targetSchema = revisiontable.WithoutOn(targetSchema, opts.MetadataTables, opts.TargetConn.Info())
	if opts.Scope != nil {
		targetSchema, replayed, err = opts.Scope(ctx, targetSchema, replayed)
		if err != nil {
			return AppliedResult{}, appliedError("scope", "scope_error", "select the objects to compare", err)
		}
	}
	diff, undecided, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(
		ctx,
		opts.TargetConn,
		replayed,
		targetSchema,
		compareReplayedPatterns(opts.CompareOptions, patterns),
		opts.Runtime,
	)
	if err != nil {
		return AppliedResult{}, appliedError(
			"schema-match",
			"identifier_resolution_error",
			"resolve target identifier semantics",
			err,
		)
	}
	identifierSemanticsMatch, err := identifierSemanticsAgree(ctx, shadowConn, opts.Dialect, *diff.IdentifierSemantics)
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
			fmt.Sprintf("replayed shadow identifier semantics do not match target %s catalog semantics", opts.Dialect),
			nil,
		)
	}
	if diff.HasChanges() {
		result.Drift, result.Diff = collectMismatches(diff), diff
	}
	result.NotPlanned = enumrebuild.KeptOrders(diff)
	result.Undecided = undecidedMismatches(undecided)
	return result, nil
}

func (o AppliedVerifyOptions) readReplayedSchema(
	ctx context.Context,
	shadowConn *dbschema.DatabaseConnection,
	targetSchema *catalog.Database,
) (*schemamodel.Database, []catalog.Grant, error) {
	schemas, err := o.readSchemas(ctx, shadowConn)
	if err != nil {
		return nil, nil, appliedError("re-introspect", "shadow_scope_error", "resolve shadow schemas", err)
	}
	predicted, err := readReplayed(ctx, o.Runtime, shadowConn, schemas, o.Migrations, o.Repeatables)
	if err != nil {
		return nil, nil, appliedError("re-introspect", "re_introspect_error", "read shadow schema", err)
	}
	// Where a schema is a database, the replay's grants name the shadow
	// database. They are the target's own grants, so they are compared under
	// the target's database.
	target := o.TargetConn.Info()
	predicted = schemacompare.RebindDatabase(predicted, shadowConn.Info(), target)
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
	mig := shadowdb.ReplayMigrator(lease, migrator.NewMigrator(shadowConn, replay).
		WithMigrationsEngine(engine).WithAppliedHistoryReplay())
	metadata := []string{mig.MigrationsTableIdentifier(), mig.MigrationLogTableIdentifier(), mig.RepeatableTableIdentifier()}
	lease.DropsMetadata(metadata...)
	if err := mig.MigrateUp(ctx); err != nil {
		return appliedError("replay", "replay_error", "replay the applied migrations", err)
	}
	if err := shadowdb.DropMigrationMetadata(ctx, shadowConn, metadata...); err != nil {
		return appliedErrorWithDisplayMessage("drop-metadata", "drop_metadata_error", err.Error(), err)
	}
	return nil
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
	if opts.TargetConn != nil {
		dialect = opts.TargetConn.Info().Dialect
	}
	if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
		return appliedError(
			"configuration",
			"invalid_sqlite_virtual_table_drop_toggle",
			"validate SQLite virtual-table drop toggle",
			err,
		)
	}
	if err := targetConnectionRequiredError(opts.TargetConn, "target database connection is required"); err != nil {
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
