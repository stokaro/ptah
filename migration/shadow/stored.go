package shadow

import (
	"context"
	"errors"
	"fmt"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dbschema"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/schemascope"
	"ptah.run/migration/internal/shadowdb"
	"ptah.run/migration/migrator"
	"ptah.run/migration/schemadiff"
)

// ReplayedSchema is the schema a replay of an applied history left on a shadow
// database, with the server it was read from. [ReplayHistories] gives one for
// each step of a replay, and [AppliedVerifyOptions.Stored] compares a target
// with it later.
type ReplayedSchema struct {
	Server catalog.ServerInfo
	Schema *catalog.Database
}

// ReplayHistoriesOptions configures [ReplayHistories].
type ReplayHistoriesOptions struct {
	// Runtime selects feature services and codecs. It is required.
	Runtime schemadiff.DatabaseRuntime
	// ShadowDatabaseURL is a disposable database. It must hold nothing the
	// reset would drop, and it is empty again when the replay returns.
	ShadowDatabaseURL string
	// Histories returns the histories to replay. It gets the connection to the
	// shadow database, whose dialect decides how a directory is read.
	Histories func(conn *dbschema.DatabaseConnection) ([]migrator.AppliedHistory, error)
	// Schemas scopes the read of each step as [AppliedVerifyOptions.Schemas]
	// scopes the read of a replay. Empty reads what the URL selects.
	Schemas []string
	// ConnectTimeout bounds the connection attempt; zero or negative means no
	// bound beyond the caller's context.
	ConnectTimeout time.Duration
	// Trust is the caller's trust in the SQL the replay runs.
	Trust ReplayTrust
	// MigrationsEngine is as in [AppliedVerifyOptions.MigrationsEngine].
	MigrationsEngine string
}

// ReplayHistories replays each history on the shadow database one migration at
// a time, and calls visit with the history up to that step and the schema it
// produced. The first step of a history is the empty database, and its last one
// has the repeatable migrations. Each step runs and reads as
// [VerifyApplied] does, so the schema is the one a later check would replay.
//
// An error from visit ends the replay and is returned as it is.
func ReplayHistories(
	ctx context.Context, opts ReplayHistoriesOptions, visit func(migrator.AppliedHistory, ReplayedSchema) error,
) error {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return appliedError("configuration", "runtime_error", "select feature runtime", err)
	}
	forgetTrust := shadowdb.RecordTrust(opts.ShadowDatabaseURL, opts.Trust.guardTrust())
	defer forgetTrust()
	connectCtx, cancelConnect := connectContext(ctx, opts.ConnectTimeout)
	conn, err := dbschema.ConnectToDatabase(connectCtx, opts.ShadowDatabaseURL)
	cancelConnect()
	if err != nil {
		return appliedError("connect", "connect_error", "connect to shadow database", err)
	}
	defer dbschema.CloseAndWarn(conn)
	histories, err := opts.Histories(conn)
	if err != nil {
		return err
	}
	for _, history := range histories {
		if err := opts.replaySteps(ctx, conn, history, visit); err != nil {
			return err
		}
	}
	return nil
}

// replaySteps replays one history on the database as a claim finds and leaves
// it, so the next history starts from nothing too.
func (o ReplayHistoriesOptions) replaySteps(
	ctx context.Context, conn *dbschema.DatabaseConnection,
	history migrator.AppliedHistory, visit func(migrator.AppliedHistory, ReplayedSchema) error,
) (resultErr error) {
	lease, err := shadowdb.Claim(ctx, conn, o.Trust.guardTrust())
	if err != nil {
		return appliedErrorWithDisplayMessage("claim", "not_clean", err.Error(), err)
	}
	defer func() { resultErr = errors.Join(resultErr, lease.Release(ctx)) }()
	if err := conn.SchemaWriter().DropAllTables(ctx); err != nil {
		return appliedError("drop-all", "drop_all_error", "drop all objects", err)
	}
	if err := shadowdb.ResetSchemas(ctx, conn, o.Schemas); err != nil {
		return appliedErrorWithDisplayMessage("reset-schemas", "schema_reset_error", err.Error(), err)
	}
	provider, err := history.ReplayProvider()
	if err != nil {
		return appliedError("configuration", "replay_error", "assemble the applied migrations", err)
	}
	metadata := replayMetadata(replayMigrator(conn, lease, provider, o.MigrationsEngine))
	lease.DropsMetadata(metadata...)
	for applied := range len(history.Migrations) + 1 {
		step := migrator.AppliedHistory{Migrations: history.Migrations[:applied]}
		if applied == len(history.Migrations) {
			step.Repeatables = history.Repeatables
		}
		provider, err := step.ReplayProvider()
		if err != nil {
			return appliedError("configuration", "replay_error", "assemble the applied migrations", err)
		}
		// The provider of a step holds the migrations of the steps before it,
		// and the revision table on the shadow database says that they ran.
		if err := replayMigrator(conn, lease, provider, o.MigrationsEngine).MigrateUp(ctx); err != nil {
			return appliedError("replay", "replay_error", "replay the applied migrations", err)
		}
		schemas, err := schemascope.ReadNames(ctx, conn.Info(), o.Schemas, conn)
		if err != nil {
			return appliedError("re-introspect", "shadow_scope_error", "resolve shadow schemas", err)
		}
		produced, err := dbschema.ReadSchemaWithSchemasContext(readscope.Authored(ctx), conn, schemas)
		if err != nil {
			return appliedError("re-introspect", "re_introspect_error", "read shadow schema", err)
		}
		// The next step reads what ran from the revision table, so it stays on
		// the database and is left out of the schema here.
		produced = revisiontable.WithoutOn(produced, metadata, conn.Info())
		if err := visit(step, ReplayedSchema{Server: conn.Info(), Schema: produced}); err != nil {
			return err
		}
	}
	return nil
}

// SameServerRules returns an error when a schema read from source says less
// about target than a shadow database that [VerifyApplied] accepts would: for
// another dialect, other capabilities, or other rules for names. It compares
// what both connections resolved, so a caller checks for an engine whose
// catalog decides which names are equal before it stores a schema.
func SameServerRules(target, source catalog.ServerInfo) error {
	switch {
	case !shadowdb.SameDialect(target.Dialect, source.Dialect):
		return fmt.Errorf("it is %s %s and the target is %s", source.Dialect, source.Version, target.Dialect)
	case !target.Capabilities.Equal(source.Capabilities):
		return fmt.Errorf("the capabilities of version %s are not those of the target's version %s", source.Version, target.Version)
	case !semanticsAgree(target.Dialect, target.IdentifierSemantics, source.IdentifierSemantics):
		return errors.New("its rules for names are not those of the target")
	}
	return nil
}

// replaySide is where the comparison of [VerifyApplied] takes the schema the
// applied history produced from.
type replaySide struct {
	// server is where the schema was read.
	server catalog.ServerInfo
	// agrees reports whether that server compares names as the target does.
	agrees func(ctx context.Context, semantics identifier.Semantics) (bool, error)
}

// verifyStored is [VerifyApplied] with the schema of an earlier replay.
func verifyStored(ctx context.Context, opts AppliedVerifyOptions) (AppliedResult, error) {
	source := opts.Stored.Server
	if err := SameServerRules(opts.TargetConnection.Info(), source); err != nil {
		return AppliedResult{}, appliedError("stored-schema", "server_mismatch", "compare with the stored schema: "+err.Error(), err)
	}
	side := replaySide{server: source, agrees: func(_ context.Context, semantics identifier.Semantics) (bool, error) {
		return semantics.IsZero() || len(semantics.ResolvedNames) == 0 && semanticsAgree(opts.Dialect, semantics, source.IdentifierSemantics), nil
	}}
	target, err := opts.readTarget(ctx, side)
	if err != nil {
		return AppliedResult{}, err
	}
	return opts.compare(ctx, side, target, opts.Stored.Schema)
}
