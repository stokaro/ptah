package shadow

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"ptah.run/dbschema"
	"ptah.run/internal/devcollation"
	"ptah.run/internal/devlock"
	"ptah.run/migration/internal/shadowdb"
	"ptah.run/migration/migrator"
)

// RollbackVerifyOptions configures VerifyRollback.
type RollbackVerifyOptions struct {
	// TargetConnection is the already-open database the verified rollback
	// would eventually modify. Its live realm must be distinct from the shadow
	// database.
	TargetConnection *dbschema.DatabaseConnection
	// ShadowDatabaseURL is an ephemeral database the verification drops clean
	// and replays the migration directory into. Its contents are discarded.
	ShadowDatabaseURL string
	// FS is the migration filesystem whose rollback plan is verified.
	FS fs.FS
	// CurrentVersion is the target database's current migration version. The
	// shadow database is migrated up to it before the rollback is replayed.
	CurrentVersion int64
	// TargetVersion is the version the rollback plan lands on.
	TargetVersion int64
	// ProviderOptions are passed to the migration provider (e.g. dir format).
	ProviderOptions []migrator.FSProviderOption
	// RevisionTableFormat is the revision table layout the replay records the
	// shadow database's history in; see [migrator.Migrator.WithRevisionTableFormat].
	// Give it the layout the target run uses, so the replay keeps every version
	// the target keeps: Atlas's table keeps a version that is not a number, such
	// as the R an Atlas directory's R__view.sql carries, and Ptah's refuses it.
	// The zero value is Ptah's layout.
	RevisionTableFormat migrator.RevisionTableFormat
	// ConnectTimeout bounds the shadow database connection attempt.
	ConnectTimeout time.Duration
	// SkipChecks waives the pre-migration checks the migration bodies carry,
	// for the whole verification rather than for the rollback step alone.
	//
	// The operator asked for this rollback with its checks waived. The shadow
	// exercise exists only to rehearse that rollback, so a check left enabled
	// here blocks the operation the flag was supposed to unblock -- which is
	// what it did: `migrate down --skip-checks` reached the target with the
	// checks waived and the verification replay with them on, so the flag and
	// --dev-url could not be used together at all (stokaro/ptah#3114).
	SkipChecks bool
	// ValueRounding treats rounded-values checks alike during replay and
	// rollback, so verification exercises the target run's explicit choice.
	// The zero value evaluates every such check.
	ValueRounding migrator.ValueRounding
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

// VerifyRollback replays a rollback plan on a disposable shadow
// database before the target database is touched: the shadow database is
// dropped clean, migrated up to the target's current version, and then
// migrated down to the requested target version. Any failure aborts with the
// target untouched.
//
// A shadow database that holds anything the reset would drop is refused
// before anything resets it, and the shadow database is emptied again on every
// return. A failure to empty
// it is joined to the result.
//
// The replay assumes a linear history: every migration at or below
// CurrentVersion is applied during the up phase, so a target database with a
// non-linear applied set is approximated by its full linear prefix.
func VerifyRollback(ctx context.Context, opts RollbackVerifyOptions) (resultErr error) {
	if opts.ShadowDatabaseURL == "" {
		return fmt.Errorf("rollback verification failed: a shadow database URL is required")
	}
	if opts.TargetConnection == nil {
		return fmt.Errorf("rollback verification failed: a target database connection is required")
	}
	if opts.FS == nil {
		return fmt.Errorf("rollback verification failed: a migration filesystem is required")
	}
	sameDatabase, err := shadowdb.MayAddressSameDatabase(ctx, opts.TargetConnection, opts.ShadowDatabaseURL)
	if err != nil {
		return fmt.Errorf("rollback verification failed: compare target and shadow databases: %w", err)
	}
	if sameDatabase {
		return fmt.Errorf("rollback verification failed: shadow database must be distinct from target database")
	}

	forgetTrust := shadowdb.RecordTrust(opts.ShadowDatabaseURL, opts.Trust.guardTrust())
	defer forgetTrust()
	connectCtx, cancelConnect := connectContext(ctx, opts.ConnectTimeout)
	shadowConn, err := dbschema.ConnectToDatabase(connectCtx, opts.ShadowDatabaseURL)
	cancelConnect()
	if err != nil {
		return fmt.Errorf("rollback verification failed: connect to shadow database: %w", err)
	}
	defer dbschema.CloseAndWarn(shadowConn)

	if !shadowdb.SameDialect(opts.TargetConnection.Info().Dialect, shadowConn.Info().Dialect) {
		return fmt.Errorf(
			"rollback verification failed: shadow database dialect %q does not match target dialect %q",
			shadowConn.Info().Dialect,
			opts.TargetConnection.Info().Dialect,
		)
	}
	sameDatabase, err = devlock.SameRealm(ctx, opts.TargetConnection, shadowConn)
	if err != nil {
		return fmt.Errorf("rollback verification failed: compare live target and shadow database realms: %w", err)
	}
	if sameDatabase {
		return fmt.Errorf("rollback verification failed: shadow database must be distinct from target database")
	}
	// The rollback is planned under the target's collation and replayed on
	// the shadow database. One that reads two names otherwise replays the
	// directory into another state, so it is refused before it is claimed.
	if err := devcollation.Refuse(ctx, opts.TargetConnection, shadowConn, "the shadow database"); err != nil {
		return fmt.Errorf("rollback verification failed: %w", err)
	}

	lease, err := shadowdb.Claim(ctx, shadowConn, opts.Trust.guardTrust())
	if err != nil {
		return fmt.Errorf("rollback verification failed: %w", err)
	}
	defer func() {
		resultErr = errors.Join(resultErr, lease.Release(ctx))
	}()
	if err := shadowConn.SchemaWriter().DropAllTables(ctx); err != nil {
		return fmt.Errorf("rollback verification failed: drop all objects: %w", err)
	}

	mig, err := migrator.NewFSMigrator(shadowConn, opts.FS, opts.ProviderOptions...)
	if err != nil {
		return fmt.Errorf("rollback verification failed: register migrations: %w", err)
	}
	mig = shadowdb.ReplayMigrator(lease, withRevisionTableFormat(mig, opts.RevisionTableFormat).
		WithSkipChecks(opts.SkipChecks).WithValueRounding(opts.ValueRounding).
		WithMigrationsEngine(opts.MigrationsEngine).WithAppliedHistoryReplay())

	// DropAllTables leaves the revision table behind, because it is metadata
	// rather than part of the schema under test. Rows left in it name versions
	// the replay below then skips, so the rollback tries to revert a migration
	// whose objects were never created and fails on a missing table -- an error
	// about the schema, for a state the shadow database already held
	// (stokaro/ptah#3065). The claim refuses a revision table it can see, and
	// the release drops the one this run writes; this covers one kept outside
	// the claimed scope, such as in another schema.
	lease.DropsMetadata(mig.MigrationsTableIdentifier(), mig.MigrationLogTableIdentifier())
	if err := shadowdb.DropMigrationMetadata(
		ctx, shadowConn, mig.MigrationsTableIdentifier(), mig.MigrationLogTableIdentifier(),
	); err != nil {
		return fmt.Errorf("rollback verification failed: drop shadow revision metadata: %w", err)
	}

	if err := mig.MigrateTo(ctx, opts.CurrentVersion); err != nil {
		if description := shadowdb.DescribeReplayError(err); description != "" {
			return fmt.Errorf("rollback verification failed: replay migrations: %s", description)
		}
		return fmt.Errorf("rollback verification failed: replay migrations: %w", err)
	}
	if err := mig.MigrateDownTo(ctx, opts.TargetVersion); err != nil {
		return fmt.Errorf("rollback verification failed: roll back to version %d on shadow database: %w", opts.TargetVersion, err)
	}
	return nil
}

// withRevisionTableFormat returns mig recording its history in format, or mig
// as it is for the zero value, which leaves the migrator's own default.
func withRevisionTableFormat(mig *migrator.Migrator, format migrator.RevisionTableFormat) *migrator.Migrator {
	if format == "" {
		return mig
	}
	return mig.WithRevisionTableFormat(format)
}
