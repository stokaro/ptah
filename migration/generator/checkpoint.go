package generator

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
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/checkpointtag"
	"ptah.run/internal/chreplayprofile"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/devclean"
	"ptah.run/internal/logingrants"
	"ptah.run/internal/migrationwrite"
	"ptah.run/internal/planstyle"
	"ptah.run/internal/portablegrants"
	"ptah.run/internal/preexisting"
	"ptah.run/internal/readscope"
	"ptah.run/internal/serverwide"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/unmodelednote"
	"ptah.run/internal/unreadkinds"
	"ptah.run/migration/internal/shadowdb"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
	"ptah.run/migration/schemadiff"
	"ptah.run/migration/shadow"
)

// generateCheckpoint renders a full cumulative schema as a checkpoint migration
// body pair. The up body creates every object in dependency order; the down
// body drops them in reverse.
//
// It diffs the schema against an empty database, so it is deterministic and
// needs no live database connection. Callers obtain the schema either by
// introspecting a database that has the whole migration directory applied (and
// converting the result with atlascompat.DBSchemaToGoSchema) or from Go
// entities / schema files. An empty schema yields empty up and down bodies.
func generateCheckpoint(ctx context.Context, runtime Runtime, schema *schemamodel.Database, dialect string) (upSQL, downSQL string, err error) {
	return generateCheckpointWithDatabaseInfo(ctx, runtime, schema, catalog.ServerInfo{
		Dialect:      dialect,
		Capabilities: capability.ForDialect(dialect),
	})
}

// generateCheckpointWithDatabaseInfo renders a full cumulative schema using
// caller-supplied dialect, capability, and identifier metadata. It resolves
// identifiers only from what info carries; checkpoints rendered from a live
// database go through generateCheckpointWithDatabaseQualified instead, which
// resolves the complete candidate identifier set under the live catalog
// collation — the distinction that matters on SQL Server.
func generateCheckpointWithDatabaseInfo(
	ctx context.Context,
	runtime Runtime,
	schema *schemamodel.Database,
	info catalog.ServerInfo,
) (upSQL, downSQL string, err error) {
	if schema == nil {
		return "", "", fmt.Errorf("checkpoint schema is required")
	}

	empty, err := checkpointEmptyDatabase(ctx, runtime, info.DatabaseContext.Database)
	if err != nil {
		return "", "", fmt.Errorf("generate checkpoint: %w", err)
	}
	diff, err := schemadiff.CompareWithDatabaseInfo(ctx, schema, empty, info, nil, runtime)
	if err != nil {
		return "", "", fmt.Errorf("generate checkpoint: %w", err)
	}
	bodies, err := generateCheckpointFromDiff(ctx, runtime, schema, empty, info, diff, "", false)
	return bodies.up, bodies.down, err
}

// generateCheckpointWithDatabaseQualified renders a checkpoint after resolving
// the schema's finite identifier set against the connected catalog, under the
// schema qualifier the shadow-replay entry point carries (empty for none).
// triggersLast puts the triggers at the end of the up body; see
// [checkpointBodies].
func generateCheckpointWithDatabaseQualified(
	ctx context.Context,
	runtime Runtime,
	conn *dbschema.DatabaseConnection,
	schema *schemamodel.Database,
	initialGrants []catalog.Grant,
	qualifier string,
	triggersLast bool,
) (checkpointBodies, error) {
	if schema == nil {
		return checkpointBodies{}, fmt.Errorf("checkpoint schema is required")
	}
	empty, err := checkpointEmptyDatabase(ctx, runtime, conn.Info().DatabaseContext.Database)
	if err != nil {
		return checkpointBodies{}, fmt.Errorf("generate checkpoint: %w", err)
	}
	empty.Grants = initialGrants
	diff, err := schemadiff.CompareWithDatabase(ctx, conn, schema, empty, nil, runtime)
	if err != nil {
		return checkpointBodies{}, fmt.Errorf("generate checkpoint: %w", err)
	}
	return generateCheckpointFromDiff(ctx, runtime, schema, empty, conn.Info(), diff, qualifier, triggersLast)
}

// checkpointBodies is the SQL of a checkpoint pair. triggers is the end of up
// that creates the triggers, written there when the caller asked for them last
// and empty otherwise: a checkpoint that carries rows puts them before it, as
// a dump writes a table's rows before its triggers, since a trigger created
// first fires on every carried row.
type checkpointBodies struct {
	up, down, triggers string
}

// A checkpoint targets an explicitly empty baseline, not an uninspected live
// catalog. Every observed model in the selected runtime therefore has known
// absence here. This grants no knowledge about the replayed source schema and
// does not select providers or capabilities. Both checkpoint entry points must
// use this baseline so new owned feature families do not become unknown state.
// Its path is the connected target's path: native model owners remain bound to
// that database even when the baseline holds no objects.
func checkpointEmptyDatabase(ctx context.Context, runtime Runtime, databasePath string) (*catalog.Database, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return nil, err
	}
	var kinds []schemaext.KindCoverage
	for _, definition := range runtime.Codecs().Definitions() {
		if definition.Representation == schemaext.Observed {
			kinds = append(kinds, schemaext.KindCoverage{Model: definition, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete})})
		}
	}
	features, err := schemaext.NewCoverage(schemaext.Observed, kinds, nil)
	if err != nil {
		return nil, err
	}
	return &catalog.Database{FeatureCoverage: features, DatabasePath: databasePath}, nil
}

func generateCheckpointFromDiff(
	ctx context.Context,
	runtime Runtime,
	schema *schemamodel.Database,
	empty *catalog.Database,
	info catalog.ServerInfo,
	diff *difftypes.SchemaDiff,
	qualifierValue string,
	triggersLast bool,
) (checkpointBodies, error) {
	capabilities := info.Capabilities
	if capabilities.Len() == 0 {
		capabilities = capability.ForDialect(info.Dialect)
	}
	qualifier, err := migrationwrite.ParseQualifier(qualifierValue)
	if err != nil {
		return checkpointBodies{}, err
	}
	plan, err := PlanBidirectionalSchemaDiff(ctx, BidirectionalSchemaPlanOptions{
		Runtime:       runtime,
		Diff:          diff,
		DesiredSchema: schema,
		CurrentSchema: empty,
		Dialect:       info.Dialect,
		Capabilities:  capabilities,
		Policy: BidirectionalPlanPolicy{
			Create:     ConcurrentIndexAutomatic,
			Drop:       ConcurrentIndexDisabled,
			Statements: planstyle.Statements,
		},
	})
	if err != nil {
		return checkpointBodies{}, fmt.Errorf("generate checkpoint: %w", err)
	}
	spec, _, err := buildGeneratedMigrationSpec(ctx, runtime, generatedMigrationSpecOptions{
		Plan:         plan,
		Qualifier:    qualifier,
		TriggersLast: triggersLast,
	})
	if err != nil {
		return checkpointBodies{}, fmt.Errorf("generate checkpoint: %w", err)
	}
	return checkpointBodies{up: spec.UpSQL, down: spec.DownSQL, triggers: spec.UpTriggers}, nil
}

// writeCheckpointFiles writes a checkpoint migration pair
// (NNNNNNNNNN_description.checkpoint.up.sql and .checkpoint.down.sql) into
// outputDir at the given version and rewrites the directory's ptah.sum so the
// new files are integrity-protected. It refuses to overwrite existing files —
// the caller resolves a version above the existing history — and returns the
// two written paths.
func writeCheckpointFiles(outputDir string, version int64, description, upSQL, downSQL string) (upPath, downPath string, err error) {
	return WriteCheckpointFilesWithOptions(outputDir, version, description, upSQL, downSQL, CheckpointWriteOptions{})
}

// CheckpointWriteOptions supplies the state a checkpoint writer must preserve
// while it adds the checkpoint and refreshes the directory integrity file.
type CheckpointWriteOptions struct {
	// AuthorizedMigrationsFS is the immutable migration history that produced
	// the checkpoint body. When non-nil, the writer refuses if the bound output
	// directory no longer contains exactly that history before publication.
	AuthorizedMigrationsFS fs.FS
	// Tag names an Atlas-format checkpoint. It is stored after the key of the
	// checkpoint directive, and the file name does not carry it. A tag is one
	// word of letters, digits and the characters . _ + / -, and it begins and
	// ends with a letter or a digit. The reversible pair has no place for a
	// tag, so [WriteCheckpointFilesWithOptions] refuses one.
	Tag string
}

// WriteCheckpointFilesWithOptions writes a reversible checkpoint migration
// pair (NNNNNNNNNN_description.checkpoint.up.sql and .checkpoint.down.sql)
// into outputDir at the given version and rewrites the directory's ptah.sum so
// the new pair is integrity-protected. It refuses to overwrite existing files
// -- the caller resolves a version above the existing history -- and returns
// the two written paths. A down half that cannot be created withdraws the up
// half, so a failure never leaves a migration with no rollback.
//
// When opts.AuthorizedMigrationsFS is set, publication is bound to the history
// that produced the checkpoint body: an output directory that does not match
// the authorized state fails with [ErrMigrationDirectoryChanged] (errors.Is)
// and leaves no half-published checkpoint behind. The refreshed ptah.sum
// describes the authorized state plus the new pair, so a concurrent edit
// cannot be legitimized by the new checksum.
//
// The whole transaction -- verification, both files, and the sum -- runs
// through one rooted binding of outputDir (stokaro/ptah#1118).
func WriteCheckpointFilesWithOptions(
	outputDir string,
	version int64,
	description, upSQL, downSQL string,
	opts CheckpointWriteOptions,
) (upPath, downPath string, err error) {
	if opts.Tag != "" {
		return "", "", fmt.Errorf("checkpoint tag %q: the reversible checkpoint pair stores no tag", opts.Tag)
	}
	return writeMigrationPairAuthorized(
		outputDir,
		version,
		description,
		upSQL,
		downSQL,
		"checkpoint",
		migrationfile.CheckpointFileName,
		opts.AuthorizedMigrationsFS,
	)
}

// atlasCheckpointDirective is the file directive that marks an Atlas-format
// migration as a checkpoint.
//
// Measured against Atlas: the directive is honored only as the file's FIRST
// line — the same text further down is ordinary comment content. The reader
// enforces that (see migration/migrator/atlas_checkpoint.go), so the writer
// must place it first and must not prepend a provenance header before it.
const atlasCheckpointDirective = "-- atlas:checkpoint"

// ResolveAtlasCheckpointVersion returns the version an Atlas-format checkpoint
// written into outputDir should carry: the current UTC timestamp in Atlas's
// 20060102150405 layout, bumped past the newest migration at the TOP LEVEL of
// outputDir.
//
// The timestamp is the version policy Atlas itself was measured to use. The
// bump on top of it is this function's own, and is what separates a checkpoint
// from an ordinary migration: `migrate new --dir-format atlas` deliberately
// does NOT bump (stokaro/ptah#938), because a new migration may sort below a
// future-dated neighbor, while a checkpoint may not sort below the history it
// squashes.
//
// It returns 0 when no version outranks the directory -- a directory whose
// newest migration already sits at the largest value an Atlas file name can
// carry. Callers take the maximum of this and their own bound anyway, so
// 0 loses that comparison and the caller reports the exhaustion.
//
// The scan reads the top level alone, as a run of an Atlas directory does: a
// .sql file in a subdirectory is no migration there.
func ResolveAtlasCheckpointVersion(outputDir string) int64 {
	return nextAvailableAtlasMigrationVersion(outputDir, nextAtlasMigrationVersion())
}

// writeAtlasCheckpointFile writes an Atlas-format checkpoint migration
// (<version>_<description>.sql whose first line is [atlasCheckpointDirective])
// into outputDir and rewrites the directory's atlas.sum so the new file is
// integrity-protected. It returns the written path.
//
// Unlike the ptah two-file convention there is no down body: the Atlas format
// is up-only, and measured Atlas checkpoints are a single file. Callers that
// need a reversible checkpoint must use [WriteCheckpointFilesWithOptions].
//
// The file is created exclusively. A collision means the resolved version is
// not above the existing history after all, which would produce a checkpoint
// that does not cover it, so the write fails rather than silently choosing a
// different version.
//
// atlas.sum is committed conditionally on the checksum state this call
// observed, so a concurrent writer that replaced it is reported rather than
// overwritten. This does not check whether outputDir also carries a ptah.sum; a
// directory holding both integrity files is ambiguous to `--dir-format auto`, so
// callers that accept a user-chosen directory should reject that combination
// first, as `ptah migrations checkpoint` does.
//
// The whole transaction runs through one binding of outputDir, so the file and
// the checksum are committed to the same filesystem object even if the pathname
// is replaced mid-call (stokaro/ptah#1118).
func writeAtlasCheckpointFile(outputDir string, version int64, description, upSQL string) (path string, err error) {
	return WriteAtlasCheckpointFileWithOptions(outputDir, version, description, upSQL, CheckpointWriteOptions{})
}

// WriteAtlasCheckpointFileWithOptions writes an Atlas-format checkpoint --
// the exact file name and contents [RenderAtlasCheckpoint] returns, so a
// preview cannot drift from what is written -- into outputDir and rewrites the
// directory's atlas.sum so the new file is integrity-protected. The Atlas
// convention is up-only; a caller that needs a reversible checkpoint uses
// [WriteCheckpointFilesWithOptions]. A version of zero or less is refused, and
// the file is created exclusively, so a name collision fails rather than
// silently choosing a different version.
//
// When opts.AuthorizedMigrationsFS is set, publication is bound to the history
// that produced the checkpoint body: an output directory that does not match
// the authorized state fails with [ErrMigrationDirectoryChanged] (errors.Is)
// and leaves neither a checkpoint nor a refreshed atlas.sum behind. The whole
// transaction runs through one rooted binding of outputDir
// (stokaro/ptah#1118).
func WriteAtlasCheckpointFileWithOptions(
	outputDir string,
	version int64,
	description, upSQL string,
	opts CheckpointWriteOptions,
) (path string, err error) {
	if version <= 0 {
		return "", fmt.Errorf("checkpoint version must be greater than zero, got %d", version)
	}
	return writeRootedAtlasCheckpoint(outputDir, version, description, upSQL, opts)
}

// RenderAtlasCheckpoint returns the file name and contents that
// [WriteAtlasCheckpointFileWithOptions] writes with the same arguments, without
// touching the filesystem. Dry runs render it, and the writer uses it too, so
// the previewed artifact is the written one. It refuses a tag the migration
// reader would not take for one.
func RenderAtlasCheckpoint(version int64, description, upSQL string, opts CheckpointWriteOptions) (name, contents string, err error) {
	name, contents = AtlasCheckpointArtifact(version, description, upSQL)
	if opts.Tag == "" {
		return name, contents, nil
	}
	if !checkpointtag.Valid(opts.Tag) {
		return "", "", fmt.Errorf("invalid checkpoint tag %q: a tag is one word of letters, digits and . _ + / -, "+
			"and begins and ends with a letter or a digit", opts.Tag)
	}
	return name, atlasCheckpointDirective + " " + opts.Tag + strings.TrimPrefix(contents, atlasCheckpointDirective), nil
}

// AtlasCheckpointArtifact is [RenderAtlasCheckpoint] for a checkpoint without a
// tag.
//
// The name is <version>_<description>.sql; Atlas was measured to write
// <version>_checkpoint.sql for an unnamed checkpoint, so an empty description
// falls back to "checkpoint" rather than to the bare <version>.sql that
// `migrate new` uses. The contents are the measured Atlas layout: the
// directive on the first line, a blank separator line, then the SQL.
//
// An up body that begins with `-- +ptah no_transaction`, as
// [GenerateCheckpointFromShadow] marks one the migrator would refuse in
// transaction mode file, is written with `-- atlas:txmode none` on the line
// after the checkpoint directive instead: the same mode, spelled the way this
// layout spells it.
func AtlasCheckpointArtifact(version int64, description, upSQL string) (name, contents string) {
	stem := atlasCheckpointNameStem(description)
	if stem == "" {
		stem = "checkpoint"
	}
	name = fmt.Sprintf("%d_%s.sql", version, stem)

	header := atlasCheckpointDirective
	body := strings.Trim(upSQL, "\n")
	if unmarked, marked := strings.CutPrefix(body, noTransactionDirectiveLine+"\n"); marked {
		header += "\n" + migrationwrite.AtlasTxModeNoneDirective
		body = strings.Trim(unmarked, "\n")
	}
	if body == "" {
		return name, header + "\n"
	}
	return name, header + "\n\n" + body + "\n"
}

// CheckpointFromShadowOptions configures GenerateCheckpointFromShadow.
type CheckpointFromShadowOptions struct {
	// Runtime is required and selects comparison, conversion, and reversal services.
	Runtime Runtime
	// ShadowDatabaseURL is an ephemeral database the generator drops clean and
	// replays the migration directory into. Its contents are discarded.
	ShadowDatabaseURL string
	// MigrationsDir is the directory whose entire history is replayed.
	MigrationsDir string
	// MigrationsFS is the immutable migration history to replay. When nil,
	// MigrationsDir is opened for compatibility with existing embedders.
	MigrationsFS fs.FS
	// Dialect, when set, must match the shadow database dialect. When empty the
	// shadow database's dialect is used.
	Dialect string
	// Schemas restricts introspection to the listed schemas where supported.
	Schemas []string
	// ProviderOptions are passed to the migration provider (e.g. dir format).
	ProviderOptions []migrator.FSProviderOption
	// ConnectTimeout bounds the shadow database connection attempt.
	ConnectTimeout time.Duration
	// MigrationLockTimeout bounds how long the replay waits for the shadow
	// database's migration advisory lock. Zero waits indefinitely, which is the
	// migrator's own default. It only has an effect on dialects that implement
	// advisory locking.
	MigrationLockTimeout time.Duration
	// DataTables names the reference tables whose rows the checkpoint carries,
	// spelled "table" or "schema.table".
	//
	// The rows are read from the shadow database after the replay, so they are
	// the rows this history produces at the checkpoint's own version. A
	// checkpoint that bootstrapped today's declarations instead would hand a
	// fresh database values that no migration after the checkpoint was written
	// against.
	DataTables []string
	// SchemaQualifier, when non-empty, prefixes every object the checkpoint
	// creates with a schema qualifier, exactly as the same-named option does on
	// a generated migration. It applies to a single-schema checkpoint only, and
	// an unqualifiable statement kind is refused rather than emitted unqualified.
	SchemaQualifier string
	// Trust is the caller's trust in the SQL the replay runs on the shadow
	// database, and the remedies a refusal ends with; see
	// [ptah.run/migration/shadow.ReplayTrust]. The zero value trusts nothing.
	Trust shadow.ReplayTrust
	// RetainClickHouseProfileSettings names effective settings that the shadow
	// session may keep from its ClickHouse profile; "auto" names every setting
	// the session changes. A setting the session leaves at the server's default
	// needs no name and is not refused for having one. A setting the session
	// changes and the replay cannot run under, and a name the server has no
	// setting for, are refused once the session is read. No name may be set in
	// the shadow URL's query string. Diagnostics reports the values kept. This
	// option requires an untrusted replay.
	RetainClickHouseProfileSettings []string
	// MigrationsEngine names the storage engine of the revision table the
	// replay writes on the shadow database and drops afterwards, as
	// [migrator.Migrator.WithMigrationsEngine] names it for a target; empty
	// leaves the dialect's default. Only ClickHouse reads it, where a shadow
	// database of the Replicated engine refuses a revision table of any other
	// engine family. An engine whose storage reaches past the shadow database is
	// refused as a replayed statement with that engine is.
	MigrationsEngine string
	// Exclude names objects of the replayed schema the checkpoint leaves out, in
	// the selector grammar of `ptah schema diff --exclude`, counted from the
	// shadow connection's schema. A database built from the checkpoint then lacks
	// them, though the history creates them. A malformed selector fails the
	// generation before the shadow database is opened, and one that names nothing
	// is a warning on Diagnostics.
	Exclude []string
	// Diagnostics receives the notes about what the checkpoint leaves out of
	// the replayed schema, such as the grants the history gives to MySQL and
	// MariaDB logins, which no checkpoint statement creates, and each object of a
	// kind Ptah does not model. Nil writes none.
	Diagnostics io.Writer
}

// GenerateCheckpointFromShadow replays the entire migration directory on a fresh
// shadow database, introspects the resulting cumulative schema, and renders it
// as a checkpoint migration body pair (up creates everything, down drops it).
// The migration directory is the source of truth, so no target database is
// needed. A shadow database that holds anything the reset would drop is
// refused before anything resets it. Otherwise it is dropped clean before the replay, its migration
// metadata is removed before introspection, and it is emptied again on every
// return; a failure to empty it fails the generation. For a SQLite shadow,
// malformed PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP configuration is refused
// before the shadow connection or replay.
//
// The checkpoint is rendered through the shadow connection, so the complete
// candidate identifier set is resolved under the shadow catalog's collation
// rather than under conservative offline rules — on SQL Server that is what
// lets case-variant identifiers coexist in one checkpoint.
//
// Both bodies begin with `-- +ptah no_transaction` where the migrator would
// refuse the up body in transaction mode file, the default of
// `migrations up`: on MySQL and MariaDB, a body holding a view, trigger,
// routine or event definition.
func GenerateCheckpointFromShadow(ctx context.Context, opts CheckpointFromShadowOptions) (upSQL, downSQL string, err error) {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return "", "", err
	}
	if _, err := atlasfilter.NewExclusion(opts.Runtime, opts.Exclude); err != nil {
		return "", "", fmt.Errorf("checkpoint generation failed: invalid exclude: %w", err)
	}
	if len(opts.RetainClickHouseProfileSettings) != 0 {
		ctx, err = chreplayprofile.With(ctx, opts.RetainClickHouseProfileSettings, opts.Diagnostics)
		if err != nil {
			return "", "", fmt.Errorf("checkpoint generation failed: %w", err)
		}
	}
	if err := chreplayprofile.CheckURL(ctx, opts.ShadowDatabaseURL); err != nil {
		return "", "", fmt.Errorf("checkpoint generation failed: %w", err)
	}
	dialect := opts.Dialect
	if resolvedDialect, dialectErr := atlasurl.DialectFromURL(opts.ShadowDatabaseURL); dialectErr == nil {
		dialect = resolvedDialect
	}
	if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
		return "", "", fmt.Errorf(
			"checkpoint generation failed: validate SQLite virtual-table drop toggle: %w",
			err,
		)
	}
	forgetTrust := shadowdb.RecordTrust(opts.ShadowDatabaseURL, checkpointTrust(opts.Trust))
	defer forgetTrust()
	connectCtx, cancelConnect := connectContext(ctx, opts.ConnectTimeout)
	shadowConn, err := dbschema.ConnectToDatabase(connectCtx, opts.ShadowDatabaseURL)
	cancelConnect()
	if err != nil {
		return "", "", fmt.Errorf("checkpoint generation failed: connect to shadow database: %w", err)
	}
	defer dbschema.CloseAndWarn(shadowConn)

	return generateCheckpointFromConn(ctx, shadowConn, opts)
}

// checkpointTrust is the caller's trust in the form the shadow claim takes.
func checkpointTrust(trust shadow.ReplayTrust) devclean.ShadowTrust {
	return shadowdb.Trust(trust.Trusted, trust.Remedy, trust.ServerRemedy)
}

// generateCheckpointFromConn holds the database-facing core of checkpoint
// generation so it can be exercised against any connection, including an
// in-memory one, without a live server.
func generateCheckpointFromConn(ctx context.Context, shadowConn *dbschema.DatabaseConnection, opts CheckpointFromShadowOptions) (upSQL, downSQL string, err error) {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return "", "", err
	}
	if opts.Dialect != "" && !shadowdb.SameDialect(opts.Dialect, shadowConn.Info().Dialect) {
		return "", "", fmt.Errorf(
			"checkpoint generation failed: shadow database dialect %q does not match target dialect %q",
			shadowConn.Info().Dialect,
			opts.Dialect,
		)
	}

	lease, err := shadowdb.Claim(ctx, shadowConn, checkpointTrust(opts.Trust))
	if err != nil {
		return "", "", fmt.Errorf("checkpoint generation failed: %w", err)
	}
	defer func() {
		if releaseErr := lease.Release(ctx); releaseErr != nil {
			upSQL, downSQL = "", ""
			err = errors.Join(err, fmt.Errorf("checkpoint generation failed: %w", releaseErr))
		}
	}()
	if err := shadowConn.SchemaWriter().DropAllTables(ctx); err != nil {
		return "", "", fmt.Errorf("checkpoint generation failed: drop all objects: %w", err)
	}
	if err := shadowdb.ResetSchemas(ctx, shadowConn, opts.Schemas); err != nil {
		return "", "", fmt.Errorf("checkpoint generation failed: %w", err)
	}

	migrations, err := shadowdb.LoadMigrations(opts.MigrationsFS, opts.MigrationsDir, opts.ProviderOptions...)
	if err != nil {
		return "", "", fmt.Errorf("checkpoint generation failed: load migrations: %w", err)
	}
	if len(migrations) == 0 {
		return "", "", fmt.Errorf("checkpoint generation failed: no migrations found in %s", opts.MigrationsDir)
	}

	// The reset empties the database, not the server: an object that belongs
	// to the server, such as a ClickHouse workload entity or a role, is still
	// there, and the read after the replay returns it beside what the replay
	// built.
	held, err := dbschema.ReadSchemaWithSchemasContext(readscope.Authored(ctx), shadowConn, opts.Schemas)
	if err != nil {
		return "", "", fmt.Errorf("checkpoint generation failed: read the shadow database before the replay: %w", err)
	}

	mig := shadowdb.GuardedMigrator(lease, migrator.NewMigrator(shadowConn, migrator.NewRegisteredMigrationProvider(migrations...)).
		WithMigrationLockTimeout(opts.MigrationLockTimeout).
		WithMigrationsEngine(opts.MigrationsEngine).
		WithAppliedHistoryReplay())
	lease.DropsMetadata(mig.MigrationsTableIdentifier(), mig.MigrationLogTableIdentifier())
	if err := mig.MigrateUp(ctx); err != nil {
		return "", "", fmt.Errorf("checkpoint generation failed: replay migrations: %w", err)
	}
	if err := shadowdb.DropMigrationMetadata(ctx, shadowConn, mig.MigrationsTableIdentifier()); err != nil {
		return "", "", fmt.Errorf("checkpoint generation failed: %w", err)
	}

	history := historyText(migrations)
	shadowRead, err := readCheckpointShadow(ctx, shadowConn, opts, held, serverwide.Of(shadowConn.Info().Dialect, history))
	if err != nil {
		return "", "", err
	}
	heldRoles := preexisting.LeaveOutRoles(shadowConn.Info().Dialect, history, held, shadowRead.schema)
	logingrants.Report(opts.Diagnostics, shadowRead.schema)
	preexisting.Report(opts.Diagnostics, slices.Concat(shadowRead.leftOut.LeftOut(), heldRoles))
	return renderCheckpointShadow(ctx, shadowConn, opts, shadowRead)
}

type checkpointShadowRead struct {
	initialGrants []catalog.Grant
	schema        *catalog.Database
	leftOut       *readscope.HeldObjects
	withheld      coverage.Set
}

func readCheckpointShadow(
	ctx context.Context, conn *dbschema.DatabaseConnection, opts CheckpointFromShadowOptions, held *catalog.Database, history serverwide.Run,
) (checkpointShadowRead, error) {
	// A snapshot describes the objects the replay built. The reader records
	// pre-existing server objects separately from unread access catalog kinds.
	kinds := opts.Runtime.Codecs().ServerObjectKinds()
	subjects := heldSubjects(held)
	readCtx := readscope.RunCreated(readscope.Snapshot(readscope.Authored(ctx)), func(subject objectidentity.ID) bool {
		return !slices.ContainsFunc(subjects, func(other objectidentity.ID) bool { return other.Key() == subject.Key() })
	})
	readCtx, leftOut := readscope.Held(readCtx, slices.DeleteFunc(slices.Clone(subjects), func(subject objectidentity.ID) bool { return writes(history, kinds, subject) }))
	var withheld *readscope.WithheldAccessCatalog
	if !opts.Trust.Trusted && devclean.DevReplayRealm(conn.Info()) == devclean.ReplayRealmDatabase {
		readCtx, withheld = readscope.AllowWithheldAccessCatalog(readCtx)
	}
	exclusion, err := atlasfilter.NewExclusion(opts.Runtime, opts.Exclude)
	if err != nil {
		return checkpointShadowRead{}, fmt.Errorf("checkpoint generation failed: invalid exclude: %w", err)
	}
	schema, err := dbschema.ReadSchemaWithSchemasContext(exclusion.ReadContext(readCtx), conn, opts.Schemas)
	if err != nil {
		return checkpointShadowRead{}, fmt.Errorf("checkpoint generation failed: read shadow schema: %w", err)
	}
	if err := history.RefuseUnread(schema, kinds); err != nil {
		return checkpointShadowRead{}, fmt.Errorf("checkpoint generation failed: read shadow schema: %w", err)
	}
	schema, report, err := exclusion.Observed(schema, atlasfilter.NativeNaming(conn.Info()))
	if err != nil {
		return checkpointShadowRead{}, fmt.Errorf("checkpoint generation failed: apply exclude: %w", err)
	}
	atlasfilter.ReportUnmatched(opts.Diagnostics, nil, report)
	reportUnmodeled(ctx, opts.Diagnostics, schema, held)
	access := withheld.Coverage()
	if len(opts.DataTables) > 0 && !access.Describes(coverage.Policy) {
		return checkpointShadowRead{}, fmt.Errorf("checkpoint generation failed: cannot carry reference rows when the shadow account cannot inspect row policies")
	}
	read := checkpointShadowRead{schema: schema, leftOut: leftOut, withheld: access}
	// Missing catalog access gives no evidence that a grant was revoked.
	if !access.Describes(coverage.Grant) {
		return read, nil
	}
	initial, _, err := exclusion.Observed(held, atlasfilter.NativeNaming(conn.Info()))
	if err != nil {
		return checkpointShadowRead{}, fmt.Errorf("checkpoint generation failed: filter the shadow schema before replay: %w", err)
	}
	read.initialGrants = initialPublicGrants(initial)
	return read, nil
}

// reportUnmodeled names the objects of schema, the replayed schema, that no
// checkpoint statement creates because Ptah does not model their kind. One that
// held, the read before the replay, has too belongs to the server and not to the
// history.
func reportUnmodeled(ctx context.Context, diagnostics io.Writer, schema, held *catalog.Database) {
	made := *schema
	made.UnmodeledObjects = slices.DeleteFunc(slices.Clone(schema.UnmodeledObjects), func(object catalog.UnmodeledObject) bool {
		return held != nil && slices.Contains(held.UnmodeledObjects, object)
	})
	unmodelednote.Report(ctx, diagnostics, "the replayed schema", &made)
}

func renderCheckpointShadow(
	ctx context.Context, shadowConn *dbschema.DatabaseConnection, opts CheckpointFromShadowOptions,
	read checkpointShadowRead,
) (upSQL, downSQL string, err error) {
	shadowSchema, withheld := read.schema, read.withheld
	// The snapshot keeps a record of a kind the provider cannot read on this
	// engine at all, so the file leaves out every object of the kind the
	// history creates; the note and the header say so (unreadkinds).
	unread := unreadkinds.Of(shadowSchema.NotDescribed)
	unreadkinds.Report(opts.Diagnostics, unread)
	unreadkinds.ReportWithheldAccess(opts.Diagnostics, withheld)
	shadowSchema = resolveCheckpointReferences(shadowSchema, shadowConn.Info().Schema)
	// The grants name the shadow database, which is never the database the
	// checkpoint is replayed into; without the rewrite a replay elsewhere
	// grants on objects that do not exist there.
	goSchema, err := dbschematogo.ConvertDBSchemaToGoSchema(ctx, portablegrants.Relative(shadowSchema), shadowConn.Info().Dialect, opts.Runtime)
	if err != nil {
		return "", "", fmt.Errorf("capture checkpoint schema: %w", err)
	}
	recordPublicRevokes(goSchema, read.initialGrants)
	bodies, err := generateCheckpointWithDatabaseQualified(
		ctx, opts.Runtime,
		shadowConn,
		goSchema,
		read.initialGrants,
		opts.SchemaQualifier,
		len(opts.DataTables) > 0,
	)
	if err != nil {
		return "", "", err
	}
	// The rows go after the schema they belong in, in the same file: a
	// checkpoint that created the tables and left the rows to a second
	// mechanism would have a state in which the first ran and the second did
	// not. The triggers go after the rows, as a dump writes them: created
	// first, an AFTER INSERT trigger fires on each carried row and writes a
	// row the checkpoint carries too, which fails on its key or doubles it.
	bootstrap, err := renderBootstrapData(ctx, shadowConn, opts.Runtime, shadowSchema, goSchema, opts.DataTables)
	if err != nil {
		return "", "", err
	}
	return markCheckpointFileMode(ctx, shadowConn, unreadkinds.Header(unread.With(withheld.Objects...))+withCarriedRows(bodies, bootstrap), bodies.down)
}

// historyText returns the up SQL of each migration a replay runs, which
// [preexisting.LeaveOutRoles] reads for the roles the history names.
func historyText(migrations []*migrator.Migration) []string {
	texts := make([]string, 0, len(migrations))
	for _, migration := range migrations {
		texts = append(texts, migration.UpSQL)
	}
	return texts
}

// heldSubjects names the feature objects schema holds and the subjects its
// coverage records, which a read describes without an object, such as a
// ClickHouse workload entity of a form Ptah does not model.
func heldSubjects(schema *catalog.Database) []objectidentity.ID {
	subjects := schema.FeatureObjects.Refs()
	for _, record := range schema.FeatureCoverage.SubjectRecords() {
		subjects = append(subjects, record.Subject)
	}
	return subjects
}

// writes reports an object of the whole server that history writes. The snapshot
// has it even where the server held it: a statement with IF NOT EXISTS leaves
// that one, and the schema the history builds has it.
func writes(history serverwide.Run, kinds []schemaext.ServerObjectKind, subject objectidentity.ID) bool {
	index := slices.IndexFunc(kinds, func(kind schemaext.ServerObjectKind) bool { return kind.Model == schemaext.Kind(subject.Kind) })
	return index >= 0 && history.Writes(kinds[index], subject)
}

// withCarriedRows is the up body of a checkpoint carrying rows: the schema,
// the rows, then the triggers. Without rows it is the up body as rendered.
func withCarriedRows(bodies checkpointBodies, rows string) string {
	if rows == "" {
		return bodies.up
	}
	schema := strings.TrimSuffix(bodies.up, bodies.triggers)
	up := strings.TrimRight(schema, "\n") + "\n\n" + rows
	if bodies.triggers == "" {
		return up
	}
	return strings.TrimRight(up, "\n") + "\n\n" + bodies.triggers + "\n"
}

// markCheckpointFileMode marks both bodies of a checkpoint no_transaction
// where the migrator would refuse the up body in transaction mode file, as
// [markFileModeRefusals] marks a generated migration. On MySQL and MariaDB
// that mode refuses a view, trigger, routine or event definition, so without
// the mark the checkpoint of a history holding one is refused by every
// `migrations up` that reaches it.
//
// The migrator answers against conn, the shadow database holding the replayed
// history, which is the schema the up body creates. The down body runs against
// the database the up body left, so a refused up body marks it as well.
func markCheckpointFileMode(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	upSQL, downSQL string,
) (markedUp, markedDown string, err error) {
	refused, err := fileModeRefuses(ctx, conn, upSQL)
	if err != nil {
		return "", "", err
	}
	if !refused {
		return upSQL, downSQL, nil
	}
	return withNoTransactionDirective(upSQL), withNoTransactionDirective(downSQL), nil
}

// initialPublicGrants keeps the schema privileges PUBLIC already held on
// the shadow database. A checkpoint that adds them unconditionally would
// restore access a target administrator chose to remove.
func initialPublicGrants(initial *catalog.Database) []catalog.Grant {
	var result []catalog.Grant
	for _, grant := range initial.Grants {
		if grant.ObjectType == "SCHEMA" && grant.Role == "PUBLIC" && !grant.Implicit && !grant.Denied && !grant.IsPartialRevoke && !grant.UndescribedObject {
			result = append(result, grant)
		}
	}
	return result
}

// PUBLIC has no role declaration to manage all its privileges. Declare
// the missing ones as explicit revokes so the down file restores them.
func recordPublicRevokes(schema *schemamodel.Database, initial []catalog.Grant) {
	type right struct{ schema, privilege string }
	held := make(map[right]bool)
	for _, grant := range schema.Grants {
		if grant.Role == "PUBLIC" && grant.OnSchema != "" {
			for _, privilege := range grant.Privileges {
				held[right{grant.OnSchema, privilege}] = true
			}
		}
	}
	for _, grant := range initial {
		if !held[right{grant.ObjectName, grant.Privilege}] {
			schema.RevokedGrants = append(schema.RevokedGrants, schemamodel.Grant{Role: grant.Role, OnSchema: grant.ObjectName, Privileges: []string{grant.Privilege}})
		}
	}
}
