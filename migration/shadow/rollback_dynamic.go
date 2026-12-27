package shadow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/devcollation"
	"ptah.run/internal/devlock"
	"ptah.run/internal/objectowner"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/rollbacklimit"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/tableref"
	"ptah.run/migration/internal/shadowdb"
	"ptah.run/migration/migrator"
)

// ErrUnmatchedExclude is the refusal of an exclude selector that names no
// object in any state the comparison read. Such a selector protects nothing,
// so a plan that executes would change the object it was written to keep.
// Match it with errors.Is; the message names each selector and where
// [DynamicRollbackOptions.ExcludeSources] says it was written.
//
// [PlanDynamicRollback] returns it when
// [DynamicRollbackOptions.RefuseUnmatchedExclude] is set. The commands that
// execute a derived plan, `ptah schema apply` and `ptah migrations down
// --plan`, refuse with an error that matches it too.
var ErrUnmatchedExclude = atlasfilter.ErrUnmatchedExclude

// DynamicRollbackOptions configures PlanDynamicRollback.
type DynamicRollbackOptions struct {
	// Runtime selects feature services and codecs for planning. It is required.
	Runtime engine.SchemaRuntime
	// TargetConnection is the live database the plan would be applied to. It is
	// read, never written, by planning.
	TargetConnection *dbschema.DatabaseConnection
	// DevDatabaseURL is an ephemeral database the planner replays the
	// migration directory into, to materialize the target state. It must hold
	// no table when planning starts, and it is empty again when planning
	// returns.
	DevDatabaseURL string
	// FS is the migration filesystem the target state is replayed from.
	FS fs.FS
	// TargetVersion is the version the database is being rolled back to. The
	// dev database is migrated up to exactly this version, and the schema it
	// then holds is what the plan drives the live database towards.
	TargetVersion int64
	// ProviderOptions are passed to the migration provider (e.g. dir format).
	ProviderOptions []migrator.FSProviderOption
	// RevisionTableFormat is the revision table layout the replay records the
	// dev database's history in, as [RollbackVerifyOptions.RevisionTableFormat]
	// describes it. The zero value is Ptah's layout.
	RevisionTableFormat migrator.RevisionTableFormat
	// ConnectTimeout bounds the dev database connection attempt.
	ConnectTimeout time.Duration
	// RevisionsTable names the revision table this run was configured with. The
	// plan leaves it alone, with the tables Ptah keeps beside it and the ones
	// under the default names.
	RevisionsTable string
	// RevisionsSchema names the schema this run was configured to keep that
	// table in. Empty is the target connection's own schema. A table with the
	// same name in another schema is compared like any other.
	RevisionsSchema string
	// Exclude names objects the comparison leaves out of both the live
	// database and the replayed target state, in the selector grammar of
	// `ptah schema diff --exclude`, so the plan neither drops nor creates them.
	// A malformed selector fails the planning before the dev database is
	// opened.
	Exclude []string
	// ExcludeSources names where each Exclude selector was written, so the
	// error or the warning about one that matched nothing points there. The
	// key is the selector as written, and the value a file or variable name,
	// such as "ptah.yaml", or a flag spelled with its dashes. A selector it
	// does not name is named as --exclude's.
	ExcludeSources map[string]string
	// RefuseUnmatchedExclude fails the planning when an Exclude selector names
	// no object in the live database or in the replayed target state. Such a
	// selector protects nothing, so the plan would drop the object it was
	// written to keep. PlanDynamicRollback then returns no statement and an
	// error that matches [ErrUnmatchedExclude] and names each such selector.
	// Without it, each such selector is a warning on Diagnostics. The
	// selectors the planner adds for the revision tables are never reported;
	// one Exclude also lists is the caller's, and is reported like any other.
	RefuseUnmatchedExclude bool
	// Diagnostics receives the warning about an Exclude selector that matched
	// nothing, when RefuseUnmatchedExclude is off, and an UNMANAGED line for
	// each SQL Server DENY the live database holds that the target version
	// does not declare, which the plan leaves in place, whichever migration or
	// statement added it. Nil writes neither.
	Diagnostics io.Writer
	// Trust is the caller's trust in the SQL the planning replays on the dev
	// database, and the remedies a refusal ends with; see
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
	// ValueRounding is how the planning treats a column type change of the
	// rollback that rounds or cuts a value or removes a time zone: a
	// narrowing back over a widening, after which rows can hold values the
	// target version has no room for. The zero value reads the
	// rows of each such change on the live database and refuses while a row
	// holds a value the server would round, cut or strip of its zone, with an
	// error that names each column and [migrator.ValueRounding.Request].
	// Allowed reads no row and warns of each change instead.
	ValueRounding migrator.ValueRounding
}

// DynamicRollbackPlan is the rollback [PlanDynamicRollback] derived.
type DynamicRollbackPlan struct {
	// Statements take the live database to the schema of the target version,
	// in the order they run.
	Statements []string
	// roundings are the column type changes of Statements that round or cut
	// a value or remove a time zone, whose rows the planning
	// read and found no value they would change.
	roundings []roundingscan.Change
	// roundingRequest is how the caller asks for those changes without the
	// scan, which a refusal names.
	roundingRequest string
}

// Apply runs the plan's statements on conn in order, each on its own, and
// stops at the first that fails. They run on one session that refuses a
// statement that would change a value to fit its column
// ([dbschema.DatabaseConnection.WithStoredValuesKept]).
//
// The planning read the rows of each column type change of the plan that
// rounds or cuts a value or removes a time zone, and found no value it would
// change; a row written since can hold one. So right before the statement
// that converts such a column, Apply reads its rows again and refuses while one
// holds a value the change would round, cut or strip of its zone, with an error
// that names each such column. Where the engine has a table lock that keeps
// writers out, the read and the statement run under it, so no row the read did
// not see reaches the statement: on PostgreSQL and SQL Server in a transaction
// of the statement's own, on MySQL and MariaDB with LOCK TABLES around the
// statement. On an engine without one the read runs before the first statement
// and the run warns, naming each table and why. It reads nothing for the zero
// plan, for a plan without such a change, and for one derived with
// [DynamicRollbackOptions.ValueRounding] allowing the changes.
func (p DynamicRollbackPlan) Apply(ctx context.Context, conn *dbschema.DatabaseConnection) error {
	statements := p.Statements
	rescan := roundingscan.Rescan{
		Changes: p.roundings,
		Request: p.roundingRequest,
		Since:   "The rollback found no such value when it was derived; a row written since holds one",
	}
	run := func(ctx context.Context, exec catalog.SchemaExecutor, from, to int) error {
		for _, statement := range statements[from:to] {
			if err := exec.ExecuteSQL(ctx, statement); err != nil {
				return fmt.Errorf("apply derived rollback statement %q: %w", statement, err)
			}
		}
		return nil
	}
	return conn.WithStoredValuesKept(ctx, func(session *dbschema.DatabaseConnection) error {
		if err := session.PreflightStoredValues(statements); err != nil {
			return fmt.Errorf("apply derived rollback statements: %w", err)
		}
		if len(rescan.Changes) == 0 && !objectowner.ActsAsARole(statements) {
			return rescan.Run(ctx, session, nil, statements, len(statements), run)
		}
		return session.WithSessionOrCurrent(ctx, func(pinned *dbschema.DatabaseConnection) error {
			return rescan.Run(ctx, pinned, nil, statements, len(statements), run)
		})
	})
}

// PlanDynamicRollback computes the statements that take the live database back
// to the schema the migration directory describes at TargetVersion, without
// reading a single down file.
//
// # What "dynamic" means here
//
// The ordinary rollback path runs the down bodies the author wrote. This one
// derives the plan instead: the dev database is dropped clean and migrated up
// to TargetVersion, so it holds exactly the schema that version defines; the
// live database is read as it currently stands; and the difference between them
// is the plan. A migration with no down body, or one whose down body was never
// written, is therefore revertible -- which is the reason to want this -- and a
// down body that disagrees with its up body is bypassed rather than trusted.
//
// # What it costs
//
// The plan is derived from schema structure, so it carries no knowledge of what
// the author meant. A down body can preserve data that a derived DROP will not,
// and it can order operations in a way a structural diff has no reason to
// choose. This is why it is opt-in and why the ordinary path stays the default:
// a reviewed down file is a statement of intent, and a derived plan is an
// inference about structure (stokaro/ptah#1621).
//
// # Why a dev database is required
//
// The target state exists nowhere else. It is not the live database, which is
// what is being changed, and it is not any file in the directory, since a
// version's schema is the accumulation of every migration up to it. The only
// way to see it is to build it, and the only safe place to build it is a
// database whose contents can be destroyed. A dev database that holds anything
// the reset would drop is refused before anything resets it, and it is emptied again before
// planning returns; a failure to empty it fails the planning.
//
// # Rounded values
//
// A rollback that narrows a column back over a widening runs over rows
// written since the widening, which can hold digits the target version has no
// room for, and most servers convert them without an error. Unless
// [DynamicRollbackOptions.ValueRounding] allows it, the planning reads the
// rows of each such change and refuses while one would change; the plan
// reads them again with [DynamicRollbackPlan.Apply], right before the
// statement that converts the column and under the engine's table lock.
//
// # Errors
//
// When [DynamicRollbackOptions.RefuseUnmatchedExclude] asks for it, an
// exclude selector that names nothing in either state fails the planning with
// no statement and an error matching [ErrUnmatchedExclude]. Other failures are
// ordinary wrapped errors.
//
// A TargetVersion no migration carries is planned as the newest migration
// below it, which is where [migrator.Migrator.MigrateDownDerived] moves the
// revisions.
func PlanDynamicRollback(ctx context.Context, opts DynamicRollbackOptions) (plan DynamicRollbackPlan, resultErr error) {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return DynamicRollbackPlan{}, err
	}
	if opts.TargetConnection == nil {
		return DynamicRollbackPlan{}, fmt.Errorf("dynamic rollback planning failed: a target database connection is required")
	}
	if opts.DevDatabaseURL == "" {
		return DynamicRollbackPlan{}, fmt.Errorf(
			"dynamic rollback planning failed: a dev database URL is required to materialize the target schema")
	}
	if opts.FS == nil {
		return DynamicRollbackPlan{}, fmt.Errorf("dynamic rollback planning failed: a migration filesystem is required")
	}
	// A selector that can never be honored is refused before the dev database
	// is reset and the directory replayed into it, since the comparison that
	// would refuse it runs last.
	if _, err := atlasfilter.NewExclusion(opts.Runtime, opts.Exclude); err != nil {
		return DynamicRollbackPlan{}, fmt.Errorf("dynamic rollback planning failed: invalid exclude: %w", err)
	}
	devConn, err := openDistinctDevDatabase(ctx, opts)
	if err != nil {
		return DynamicRollbackPlan{}, err
	}
	defer dbschema.CloseAndWarn(devConn)

	// Build the target state: a clean database carrying exactly what the
	// directory defines at TargetVersion. A dev database holding anything the
	// reset would drop is refused first, and the database is emptied again
	// once the plan is read, on every return.
	lease, err := shadowdb.Claim(ctx, devConn, opts.Trust.guardTrust())
	if err != nil {
		return DynamicRollbackPlan{}, fmt.Errorf("dynamic rollback planning failed: %w", err)
	}
	defer func() {
		if releaseErr := lease.Release(ctx); releaseErr != nil {
			plan = DynamicRollbackPlan{}
			resultErr = errors.Join(resultErr, fmt.Errorf("dynamic rollback planning failed: %w", releaseErr))
		}
	}()
	if err := devConn.SchemaWriter().DropAllTables(ctx); err != nil {
		return DynamicRollbackPlan{}, fmt.Errorf("dynamic rollback planning failed: drop all objects: %w", err)
	}
	mig, err := migrator.NewFSMigrator(devConn, opts.FS, opts.ProviderOptions...)
	if err != nil {
		return DynamicRollbackPlan{}, fmt.Errorf("dynamic rollback planning failed: register migrations: %w", err)
	}
	mig = shadowdb.ReplayMigrator(lease, withRevisionTableFormat(mig, opts.RevisionTableFormat).
		WithMigrationsEngine(opts.MigrationsEngine).WithAppliedHistoryReplay())
	lease.DropsMetadata(mig.MigrationsTableIdentifier(), mig.MigrationLogTableIdentifier())
	if err := mig.MigrateTo(ctx, replayBoundary(mig, opts.TargetVersion)); err != nil {
		if description := shadowdb.DescribeReplayError(err); description != "" {
			return DynamicRollbackPlan{}, fmt.Errorf("dynamic rollback planning failed: replay migrations: %s", description)
		}
		return DynamicRollbackPlan{}, fmt.Errorf("dynamic rollback planning failed: replay migrations: %w", err)
	}

	// The comparison goes through the same path `schema diff` uses, with both
	// sides as live databases: the target one as it stands, and the dev one now
	// holding exactly the target version's schema.
	//
	// Comparing them by hand was tried and was wrong. Converting the dev
	// database to a declaration and diffing that against the live catalog
	// reported every table as changed -- the round trip does not reproduce what
	// the comparator expects of an authored side, so a rollback of one table
	// planned a rebuild of all of them. Two database sources avoid the
	// conversion entirely, and this path already knows how to compare them.
	//
	// Each side is read on the connection it is held on: the dev side on the
	// one the replay ran on, the target on the caller's. A database that lives
	// in its connection's one session, an in-memory SQLite database, is empty
	// on any other connection. Opened again by its URL, a dev database holds
	// none of the replayed tables, and the plan drops every table the target
	// holds; a target holds none of its tables, and the plan creates every
	// table the target version declares. The connections are bound to their
	// sides, since a private in-memory target and dev database may share a
	// URL.
	project, _ := atlasschema.ProjectDiffPolicyFrom(ctx)
	readCtx, noted := readscope.Noting(ctx)
	diff, structural, err := atlasschema.DiffReportingChanges(readCtx, atlasschema.DiffOptions{
		Runtime:  opts.Runtime,
		FromURLs: []string{opts.TargetConnection.Info().URL},
		ToURLs:   []string{devConn.Info().URL},
		FromHeld: opts.TargetConnection,
		ToHeld:   devConn,
		// Both sides are databases, so no third database is needed to
		// materialize either one.
		Exclude: opts.Exclude,
		// The two sides record migrations in different tables: the target in
		// the ones this run configured, the dev database in the default ones.
		// Compared, the target's tables read as tables the rollback drops, and
		// the record of every applied migration goes with them.
		HistoryTables:          revisiontable.ConfiguredIn(string(opts.RevisionTableFormat), opts.RevisionsSchema, opts.RevisionsTable),
		ExcludeSources:         opts.ExcludeSources,
		RefuseUnmatchedExclude: opts.RefuseUnmatchedExclude,
		Diagnostics:            opts.Diagnostics,
		ConnectTimeout:         opts.ConnectTimeout,
		// The dev database holds what the directory makes at TargetVersion,
		// not the target's environment: a grant the target holds and the
		// replay does not make is left alone unless the replay manages its
		// role. Without this the rollback revokes every such grant, a YDB
		// database root's grants to its built-in groups among them.
		ToReplaysMigrations: true,
		// What a command leaves alone, such as an extension a bootstrap step
		// creates and no migration declares; see
		// [atlasschema.WithIgnoredExtensions]. A drop of an object the
		// project's schema.mode block leaves undecided is refused here as in
		// `schema apply`: a target version of roles alone would drop every
		// table of the database.
		Policy: atlasschema.DiffPolicy{
			IgnoredExtensions:      atlasschema.IgnoredExtensions(ctx),
			UndecidedSchemaObjects: project.UndecidedSchemaObjects,
		},
	})
	if err != nil {
		return DynamicRollbackPlan{}, fmt.Errorf("dynamic rollback planning failed: compare the schemas: %w", err)
	}
	if err := refuseUnwritableRollback(ctx, structural, noted.Partials()); err != nil {
		return DynamicRollbackPlan{}, fmt.Errorf("dynamic rollback planning failed: %w", err)
	}
	// A SQL Server DENY on a role the replay does not manage stays, and the
	// plan says so. Neither side holds what the DENY took the place of: the
	// replay does not create the role, and the live database holds the DENY.
	// So a DENY a migration added on such a role outlives the rollback, and
	// without the line a plan with no statement reads as a complete one. The
	// replay does not run the migrations above the target either, and could
	// not run such a DENY without the role, so the line cannot single out the
	// ones they added.
	if structural != nil {
		atlasschema.ReportRollbackUnmanagedDenies(opts.Diagnostics, structural.UnmanagedDenies)
	}
	// A narrowing back over a widening runs over the rows written since the
	// widening, and the comparison marks each one that keeps less of a value.
	// Without this read the derived ALTER rounds them, and the rollback
	// reports success.
	rounding := roundingscan.Policy{Allowed: opts.ValueRounding.Allowed, Request: opts.ValueRounding.Request}
	roundings, err := rounding.Review(ctx, opts.TargetConnection,
		roundingscan.Changes(structural, opts.TargetConnection.Info().Dialect))
	if err != nil {
		return DynamicRollbackPlan{}, fmt.Errorf("dynamic rollback planning failed: %w", err)
	}
	statements := make([]string, 0, len(diff.Changes))
	for _, change := range diff.Changes {
		statements = append(statements, change.Cmd)
	}
	return DynamicRollbackPlan{Statements: statements, roundings: roundings, roundingRequest: opts.ValueRounding.Request}, nil
}

// refuseUnwritableRollback refuses a plan that writes one of noted, the objects
// the two reads describe without something they state. The plan leaves the others
// alone and the reads name them, so they stop no rollback. Written, a trigger WITH
// EXECUTE AS loses the clause, and SQL Server refuses the drop of a
// system-versioned table in the middle of the plan.
func refuseUnwritableRollback(ctx context.Context, diff *difftypes.SchemaDiff, noted []readscope.Partial) error {
	if diff == nil {
		return nil
	}
	var triggers []readscope.Object
	for _, added := range diff.TriggersAdded {
		triggers = append(triggers, readscope.Object{Table: added.TableName, Name: added.TriggerName})
	}
	for _, modified := range diff.TriggersModified {
		triggers = append(triggers, readscope.Object{Table: modified.TableName, Name: modified.TriggerName})
	}
	tables := slices.Concat(diff.TablesAdded.Names(), diff.TablesRemoved.Names())
	for _, modified := range diff.TablesModified {
		tables = append(tables, modified.TableName)
	}
	for _, partial := range noted {
		written := slices.ContainsFunc(tables, func(name string) bool {
			return partial.Object.Kind == readscope.Tables && namesTable(name, partial.Object.Schema, partial.Object.Name)
		}) || slices.ContainsFunc(triggers, func(trigger readscope.Object) bool {
			return partial.Object.Kind == readscope.Triggers && strings.EqualFold(trigger.Name, partial.Object.Name) &&
				namesTable(trigger.Table, partial.Object.Schema, partial.Object.Table)
		})
		if written {
			return partial.Unwritable(ctx)
		}
	}
	return nil
}

// namesTable reports whether name, as a diff spells it, is the table of schema. A
// name without a schema is taken for it: refusing one plan too many costs less
// than writing the object.
func namesTable(name, schema, table string) bool {
	parsed, ok := tableref.Parse(name)
	return ok && strings.EqualFold(parsed.Name, table) && (!parsed.Qualified || strings.EqualFold(parsed.Schema, schema))
}

// openDistinctDevDatabase connects to the dev database and refuses one that
// could be the target.
//
// The checks are the same ones VerifyRollback makes, and for a
// stronger reason: that path replays into the dev database, while this one then
// applies a DROP-heavy plan to whatever the target turns out to be. A dev URL
// that resolves to the live database would compute a plan against itself and
// then destroy it.
func openDistinctDevDatabase(
	ctx context.Context,
	opts DynamicRollbackOptions,
) (*dbschema.DatabaseConnection, error) {
	sameDatabase, err := shadowdb.MayAddressSameDatabase(ctx, opts.TargetConnection, opts.DevDatabaseURL)
	if err != nil {
		return nil, fmt.Errorf(
			"dynamic rollback planning failed: compare target and dev databases: %w", err)
	}
	if sameDatabase {
		return nil, fmt.Errorf(
			"dynamic rollback planning failed: dev database must be distinct from target database")
	}
	forgetTrust := shadowdb.RecordTrust(opts.DevDatabaseURL, opts.Trust.guardTrust())
	defer forgetTrust()
	connectCtx, cancelConnect := connectContext(ctx, opts.ConnectTimeout)
	devConn, err := dbschema.ConnectToDatabase(connectCtx, opts.DevDatabaseURL)
	cancelConnect()
	if err != nil {
		return nil, fmt.Errorf("dynamic rollback planning failed: connect to dev database: %w", err)
	}
	if !shadowdb.SameDialect(opts.TargetConnection.Info().Dialect, devConn.Info().Dialect) {
		dialect := devConn.Info().Dialect
		dbschema.CloseAndWarn(devConn)
		return nil, fmt.Errorf(
			"dynamic rollback planning failed: dev database dialect %q does not match target dialect %q",
			dialect, opts.TargetConnection.Info().Dialect)
	}
	sameDatabase, err = devlock.SameRealm(ctx, opts.TargetConnection, devConn)
	if err != nil {
		dbschema.CloseAndWarn(devConn)
		return nil, fmt.Errorf(
			"dynamic rollback planning failed: compare live target and dev database realms: %w", err)
	}
	if sameDatabase {
		dbschema.CloseAndWarn(devConn)
		return nil, fmt.Errorf(
			"dynamic rollback planning failed: dev database must be distinct from target database")
	}
	if err := devcollation.Refuse(ctx, opts.TargetConnection, devConn, "the dev database"); err != nil {
		dbschema.CloseAndWarn(devConn)
		return nil, fmt.Errorf("dynamic rollback planning failed: %w", err)
	}
	return devConn, nil
}

// replayBoundary returns the version to replay the directory of mig up to for
// a rollback to target: [migrator.Migrator.MigrateTo] takes only a version a
// migration carries.
func replayBoundary(mig *migrator.Migrator, target int64) int64 {
	migrations := mig.MigrationProvider().Migrations()
	versions := make([]int64, 0, len(migrations))
	for _, migration := range migrations {
		versions = append(versions, migration.Version)
	}
	return rollbacklimit.Boundary(versions, target)
}
