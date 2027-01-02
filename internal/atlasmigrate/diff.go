package atlasmigrate

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/concurrentindex"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/definer"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devlock"
	"ptah.run/internal/devqualifier"
	"ptah.run/internal/fsnapshot"
	"ptah.run/internal/migrationreplay"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/migrationwrite"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/planstyle"
	"ptah.run/internal/readscope"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/schemaremoval"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/schemaselection"
	"ptah.run/internal/schemastate"
	"ptah.run/internal/schemavalidate"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/tablelookup"
	"ptah.run/internal/undecidednote"
	"ptah.run/internal/urlname"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

type DiffOptions struct {
	// AtlasEnv selects the SQL template branch when replaying the directory.
	AtlasEnv string
	// Runtime selects conversion, comparison, planning, and rendering for the diff.
	Runtime engine.SchemaRuntime
	Dir     string
	// ReplaySource overrides the migration filesystem this run verifies and
	// replays while Dir remains the publication destination. It is used by
	// rendered project sources such as data.template_dir: planning reads the
	// immutable rendered migrations, while new files and atlas.sum are written
	// back to the sandboxed template source. Nil reads and writes Dir.
	ReplaySource fs.FS
	// Root, when set, is the opened project root the migration directory must
	// stay inside. The writer binds Dir through it once and runs every later
	// step -- staging, publication, checksum commit, rollback and recovery --
	// through that handle, so replacing the directory or one of its ancestors
	// after Dir was resolved cannot redirect a write out of the root
	// (stokaro/ptah#1118). The caller retains ownership of the handle.
	//
	// Leave it nil for direct CLI semantics, where an explicit absolute --dir is
	// the operator's own choice of destination and is bound as its own root.
	Root                 *pathguard.OpenedDirectory
	Desired              atlassource.Set
	SourceConnectTimeout time.Duration
	// Name goes into the names of the new files; see
	// [migrationwrite.ComposeMigrationArtifacts], also for an empty one.
	Name   string
	Format string
	// DirFormat names the directory convention this run reads the existing
	// migrations in and writes the new ones in. The empty value is the native
	// Atlas layout, which is what every caller outside the Atlas-compatible
	// `migrate diff` wants.
	//
	// A foreign layout changes four steps and only four: the existing
	// directory is converted before it is replayed, the next version is chosen
	// from that converted view, the files are named and composed in that
	// layout, and atlas.sum is computed over that layout's covered set.
	DirFormat atlasmigrateimport.Format
	// PlanBidirectional plans the forward diff and the rollback that restores
	// its pre-change state through one shared semantic capability.
	//
	// It is a hook rather than a call because of an import edge:
	// [ptah.run/migration/generator] owns bidirectional planning but
	// imports this package for migration-directory and qualifier primitives, so
	// this package cannot import it back. The compatibility surface imports both
	// and adapts the exported result into BidirectionalPlan.
	//
	// Leaving it nil preserves the native Atlas behavior: this package plans the
	// forward direction directly and no rollback half, because that layout's
	// migration files do not carry one.
	PlanBidirectional func(context.Context, BidirectionalPlanInput) (BidirectionalPlan, error)
	Schemas           []string
	// Exclude subtracts objects from both comparison sides. The complete
	// migration history still replays before its resulting catalog is scoped.
	Exclude []string
	// Include positively selects what both comparison sides keep, with the
	// meaning `schema apply --include` gives it; see [atlasschema.Inclusion].
	// An object it does not select is neither created nor dropped, so an
	// object the history built and the desired state does not own stays as
	// the history left it. Exclude applies first, so a selected table without
	// an index it names keeps the rest of its children. Selectors that select
	// nothing on either side are refused.
	Include []string
	// IncludeSource names where Include was written, such as an environment
	// variable on a command that registers no --include flag, for the refusal
	// of a malformed selector and of a selection that selects nothing. Empty
	// names --include in the second and nothing in the first.
	IncludeSource string
	// LockTimeout bounds the wait for the migration directory lock and the
	// dev database lock. Zero waits indefinitely; a negative value does not
	// wait, and a lock another run holds is refused at once.
	LockTimeout time.Duration
	Policy      atlasschema.DiffPolicy
	Qualifier   migrationwrite.Qualifier
	// DryRun returns the planned SQL and changes nothing on disk. A directory
	// that does not exist is an empty history and stays missing, and a run that
	// may not create the migration directory lock goes on without it.
	DryRun bool
	// PreviewFiles composes the names and contents of artifacts in a dry run.
	PreviewFiles bool
	// Diagnostics receives notices about desired objects whose creation cannot
	// be planned safely. Incomplete comparison also returns an error and
	// prevents migration publication.
	Diagnostics io.Writer
	// Vars supplies values for HCL schema-file `variable` blocks, as `--var`
	// spells them; see [ptah.run/internal/schemafile.Options].
	Vars []string
	// IgnoreUnknownHCLNames selects the desired-state HCL unknown-name policy;
	// see [ptah.run/internal/atlassource.ResolveOptions].
	IgnoreUnknownHCLNames bool
	// SQLTypeNames is what the column types of a SQL schema file mean on
	// an engine whose renderer maps portable type names; see
	// [ptah.run/internal/schemafile.Options.SQLTypeNames].
	SQLTypeNames sqlschema.TypeNames
	// UnrequestedSchemas is what an HCL desired state's `schema` block outside
	// Schemas does; see [ptah.run/internal/schemafile.UnrequestedSchemaPolicy].
	UnrequestedSchemas schemafile.UnrequestedSchemaPolicy
	// OmitNullBackfill plans SET NOT NULL without filling the column's NULL
	// rows from its declared default first; see
	// [ptah.run/core/planext.Options]. The caller selects it from its
	// compatibility policy.
	OmitNullBackfill bool
	// MarkFileModeRefusals tags `-- atlas:txmode none` on each Atlas-layout
	// file the migrator would refuse to run in transaction mode file, the
	// default of `migrate apply`; see [markFileModeRefusals]. The caller
	// selects it from its compatibility policy, because the community binary
	// writes no such tag.
	MarkFileModeRefusals bool
	// WriteRoundingChecks writes, in each file that converts a column to a
	// type that rounds or cuts its values, in every layout, the
	// `-- +ptah check` that refuses the file while a row would change; see
	// [writeRoundingChecks]. The caller selects it from its compatibility
	// policy, because the community binary writes no such check.
	WriteRoundingChecks bool
	// ValidateDesiredSchema applies a caller-selected policy after the desired
	// source is resolved and before migration-directory planning. Nil accepts
	// every modeled object.
	ValidateDesiredSchema func(*schemamodel.Database) error
	// ValidateInspectedSchema replaces ValidateDesiredSchema for live database
	// and replayed migration-directory desired states.
	ValidateInspectedSchema func(*schemamodel.Database) error
	// ValidateLiveObject applies a caller-selected policy to supplemental
	// catalog objects in live desired sources and both replayed database states.
	// Nil performs no supplemental catalog reads.
	ValidateLiveObject func(atlasschema.LiveSchemaObject) error
	// ValidateMigrationSource applies a caller-selected policy to the stable,
	// converted migration-directory snapshot before dev-database replay. The
	// callback also revalidates the locked snapshot before publication planning.
	ValidateMigrationSource func(fs.FS) error
	// ValidateLocalSchemaSource applies a caller-selected policy to each local
	// desired-schema path before parsing or dev-database work.
	ValidateLocalSchemaSource func(string) error
	// PreparePublication may edit the staged migration files before they are
	// durably published and included in atlas.sum. The callback runs while the
	// migration-directory lock is held.
	PreparePublication func([]string) error
	// VerifyDir re-checks the replay directory's integrity file against its
	// stable snapshot, after the publication-directory lock is held and before
	// anything is planned. When ReplaySource is nil, that is the same directory
	// as Dir. Leave VerifyDir nil for [migrationwrite.VerifyDirSum], which accepts a directory
	// carrying no atlas.sum at all.
	//
	// The caller supplies it so that ONE definition of "is this directory
	// verified" answers both the preflight refusal and this recheck. The
	// compatibility surface runs the shared atlas.sum gate before calling in --
	// that is what makes a refusal precede the write (stokaro/ptah#1086) -- and
	// passes the same predicate here so that a directory edited between the two
	// is refused with the same bytes rather than with a second verifier's
	// wording.
	VerifyDir func(fs.FS) error
	// VerifyName checks Name just before migration files are written, and only
	// then. Leave it nil to accept whatever the file naming produces.
	//
	// The position is the point: the community binary composes its file name
	// from the migration name verbatim and fails at the open, so a name it
	// cannot write refuses a run that HAS changes and passes a run that has
	// none (measured on the pinned v1.3.0: `migrate diff sub/name` exits 0 on a
	// synced directory and 1 on one with changes). Checking earlier would refuse
	// where it accepts, which is the direction compatibility forbids in both
	// senses.
	VerifyName func(string) error
}

// BidirectionalPlanInput is the primitive planning state passed through the
// injected compatibility adapter. It deliberately contains no generator type,
// preserving the dependency direction between the packages.
type BidirectionalPlanInput struct {
	Diff                  *difftypes.SchemaDiff
	DesiredSchema         *schemamodel.Database
	CurrentSchema         *catalog.Database
	Dialect               string
	Capabilities          capability.Capabilities
	ConcurrentIndexCreate bool
	ConcurrentIndexDrop   bool
	// OmitNullBackfill is [DiffOptions.OmitNullBackfill], carried to the
	// injected planner.
	OmitNullBackfill bool
	// AllowTableRebuild and TableRebuildRequest are the diff policy's, carried
	// to the injected planner.
	AllowTableRebuild   bool
	TableRebuildRequest string
	// RecreateMovedTables and MovedTablesRequest are the diff policy's,
	// carried to the injected planner.
	RecreateMovedTables bool
	MovedTablesRequest  string
	// SkipCheckScan is the diff policy's, carried to the injected planner.
	SkipCheckScan bool

	// NotNullLockSafe stages PostgreSQL SET NOT NULL through a validated
	// check. It can be requested independently of OnlineAlter.
	NotNullLockSafe bool

	// MaterializedLockSafe builds a replacement PostgreSQL materialized
	// view alongside the live one and swaps them in one transaction.
	MaterializedLockSafe bool

	// Clauses controls optional clauses in generated diff statements.
	Clauses planext.StatementClauses

	// Statements is the statement style both directions are planned in; see
	// [planstyle.Statements].
	Statements planext.StatementStyle
	// Shape is the statement shape both directions are planned in.
	Shape planext.StatementShape
}

// BidirectionalPlan is the primitive output internal migrate-diff rendering
// consumes from the injected shared planner.
type BidirectionalPlan struct {
	ForwardNodes                 []ast.Node
	ReverseNodes                 []ast.Node
	ReverseRequiresNoTransaction bool
	// Parts contains the independently reversible migrations when the
	// planner split the schema changes into multiple files.
	Parts []BidirectionalPart
}

type BidirectionalPart struct {
	NameSuffix string
	Plan       BidirectionalPlan
}

// devSchemaReader reads the replayed dev database at an ALREADY RESOLVED read
// scope. The names come from [schemascope.ComparisonReadNames] at the call site, not
// from here, so this verb reads the same schemas `schema diff` and `schema apply` read
// (stokaro/ptah#1276).
type devSchemaReader func(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	readNames []string,
	defaultSchema string,
) (*catalog.Database, error)

type replaySnapshotConsumer func(
	context.Context,
	*dbschema.DatabaseConnection,
	fs.FS,
	migrationfile.DirFormat,
	migrationreplay.Consumer,
	...migrationreplay.SnapshotOption,
) error

type diffRuntime struct {
	readDevSchema        devSchemaReader
	withReplayedSnapshot replaySnapshotConsumer
}

type preparedDiff struct {
	opts    DiffOptions
	schemas []string
	format  string
	// exclusion and inclusion are the ones native `migrations generate`
	// applies, so both surfaces plan a migration that names the same objects.
	exclusion atlasfilter.Exclusion
	inclusion atlasschema.Inclusion
}

func GenerateDiff(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts DiffOptions,
) (migrationwrite.DiffResult, error) {
	return generateDiff(ctx, conn, opts, diffRuntime{
		readDevSchema:        readReplayedSchema,
		withReplayedSnapshot: migrationreplay.WithReplayedSnapshotLocked,
	})
}

func generateDiff(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts DiffOptions,
	runtime diffRuntime,
) (result migrationwrite.DiffResult, err error) {
	ctx = opts.Policy.PlanningContext(ctx, opts.Diagnostics)
	// The replayed directory is read with the schema of every object when the
	// dev URL is realm-scoped, so the file names it; see [readscope.Qualified].
	ctx = readscope.Qualified(ctx)
	prepared, err := prepareDiff(ctx, conn, opts)
	if err != nil {
		return migrationwrite.DiffResult{}, err
	}
	opts = prepared.opts
	schemas := prepared.schemas
	format := prepared.format
	exclusion := prepared.exclusion
	ctx = prepared.inclusion.ReadContext(exclusion.ReadContext(ctx))

	releaseDir, err := lockMigrationDir(ctx, opts)
	if err != nil {
		return migrationwrite.DiffResult{}, err
	}
	defer func() {
		err = errors.Join(err, releaseDir())
	}()
	devLock, err := acquireDevDatabaseLock(ctx, conn, opts.LockTimeout)
	if err != nil {
		return migrationwrite.DiffResult{}, err
	}
	defer func() {
		err = errors.Join(err, devLock.release())
	}()
	// Everything after this runs on the dev database the lock serializes, so
	// it stops when the lock is lost, and the loss is the run's error. It is
	// settled before the release above runs, which is not a loss.
	ctx, settle := devLock.guard(ctx)
	defer func() {
		err = settle(err)
	}()
	desiredState, shared, err := resolveDesiredState(ctx, conn, opts)
	if err != nil {
		return migrationwrite.DiffResult{}, err
	}
	// From here on the migration directory is a rooted capability, not a
	// pathname. Everything that reads or writes it -- the capture, the checksum
	// recheck, staging, publication, the atlas.sum commit, rollback and recovery
	// -- goes through this handle, so a directory or ancestor replaced after this
	// point cannot redirect the transaction (stokaro/ptah#1118).
	openedDir, err := openVerifiedMigrationDir(opts)
	if err != nil {
		return migrationwrite.DiffResult{}, err
	}
	defer func() {
		err = errors.Join(err, openedDir.writer.Close())
	}()

	info := conn.Info()
	// The dev URL decides how an exclude pattern is counted, on both sides:
	// one naming schema.object.child where the URL names no schema, the same
	// count `schema apply` takes from it. The replay connection is not asked,
	// because a confined replay runs in a database or schema of its own, and
	// the desired side keeps the count and changes only its default schema.
	devNaming := atlasfilter.ConnectionNaming(info)
	desiredNaming := devNaming
	desiredNaming.DefaultSchema = cmp.Or(desiredState.DefaultSchema, devNaming.DefaultSchema)
	schemas = shared.requested(schemas)
	desiredState.Schema, err = schemaprep.PrepareTableReferences(desiredState.Schema, tablelookup.ConnectionScopeOf(info).In(desiredNaming.DefaultSchema))
	if err != nil {
		return migrationwrite.DiffResult{}, err
	}
	// The directory is replayed as native Atlas in every case, but a foreign
	// layout is CONVERTED into that shape first rather than parsed as if it
	// already were one. The conversion is the same one every reading verb runs
	// (`migrate apply`, `hash`, `validate`, `lint`), so the state this run
	// diffs against is the state those verbs report.
	replaySource, err := validatedDiffReplaySource(openedDir.snapshots.replay, opts)
	if err != nil {
		return migrationwrite.DiffResult{}, err
	}
	selection := comparisonSelection{
		exclusion: exclusion, inclusion: prepared.inclusion, info: info,
		declared: desiredState.Schema, desiredNaming: desiredNaming, shared: shared, placedIn: desiredState.PlacedIn,
	}
	desired, err := selection.filterDesired(ctx, desiredState.Schema, opts.Runtime.Selections(), schemas)
	if err != nil {
		return migrationwrite.DiffResult{}, err
	}
	planned, err := replayedDiffPlanner{
		conn:      conn,
		runtime:   runtime,
		source:    replaySource,
		opts:      opts,
		schemas:   schemas,
		naming:    devNaming,
		desired:   desired,
		selection: selection,
		format:    format,
		// A desired state read from a server, or replayed there from a
		// directory, holds the server's CHECK spelling already.
		probeChecks: desiredState.Kind != atlassource.KindDatabase && desiredState.Kind != atlassource.KindMigrationDir,
		sourceNames: desiredState.NamesThere,
	}.planWithDevCheckSpellings(ctx)
	if err != nil {
		return migrationwrite.DiffResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return migrationwrite.DiffResult{}, err
	}
	if planned.synced {
		return migrationwrite.DiffResult{Synced: true}, nil
	}
	if planned.notPlanned > 0 {
		return migrationwrite.DiffResult{NotPlanned: planned.notPlanned}, nil
	}
	contents := planned.contents
	if err := openedDir.verifyUnchanged(); err != nil {
		return migrationwrite.DiffResult{}, err
	}
	if opts.DryRun {
		return previewDiffArtifacts(opts, openedDir.snapshots.publication, contents)
	}
	if opts.VerifyName != nil {
		if err := opts.VerifyName(opts.Name); err != nil {
			return migrationwrite.DiffResult{}, err
		}
	}
	return migrationwrite.WriteDiffArtifacts(
		ctx,
		openedDir.writer,
		opts.Name,
		contents,
		openedDir.snapshots.publication,
		opts.PreparePublication,
		migrationwrite.Layout{Format: opts.dirFormat()},
	)
}

// lockMigrationDir takes the lock file beside the migration directory, for
// which a run that writes first creates the parents of the directory.
//
// A dry run waits for the lock too, so it does not plan against a directory
// another run is writing. It needs no write access of its own, though: a
// missing directory has nothing to lock, and where the account may not create
// the lock file the run goes on without it and still refuses a directory that
// changes while it plans.
func lockMigrationDir(ctx context.Context, opts DiffOptions) (release func() error, err error) {
	unlocked := func() error { return nil }
	if !opts.DryRun {
		if err := migrationwrite.EnsureMigrationDirParent(opts.Root, opts.Dir); err != nil {
			return nil, err
		}
	} else if _, err := os.Stat(opts.Dir); errors.Is(err, fs.ErrNotExist) {
		return unlocked, nil
	}
	lock, err := migrationwrite.AcquireDirLock(ctx, opts.Dir, opts.LockTimeout)
	switch {
	case err == nil:
		return lock.Release, nil
	case opts.DryRun && (errors.Is(err, fs.ErrPermission) || errors.Is(err, syscall.EROFS)):
		return unlocked, nil
	default:
		return nil, err
	}
}

func previewDiffArtifacts(opts DiffOptions, publication fsnapshot.Snapshot, contents []migrationwrite.MigrationFileContent) (migrationwrite.DiffResult, error) {
	result := migrationwrite.DiffResult{SQL: joinFileContentSQL(contents)}
	if !opts.PreviewFiles {
		return result, nil
	}
	if opts.VerifyName != nil {
		if err := opts.VerifyName(opts.Name); err != nil {
			return migrationwrite.DiffResult{}, err
		}
	}
	layout := migrationwrite.Layout{Format: opts.dirFormat()}
	versions, err := layout.NextVersions(publication, len(contents))
	if err != nil {
		return migrationwrite.DiffResult{}, err
	}
	result.PreviewFiles, err = migrationwrite.ComposeMigrationArtifacts(opts.dirFormat(), opts.Name, versions, contents)
	if err != nil {
		return migrationwrite.DiffResult{}, err
	}
	return result, nil
}

func validatedDiffReplaySource(snapshot fsnapshot.Snapshot, opts DiffOptions) (fs.FS, error) {
	replaySource, err := diffReplaySource(snapshot, opts)
	if err != nil {
		return nil, err
	}
	if opts.ValidateMigrationSource != nil {
		if err := opts.ValidateMigrationSource(replaySource); err != nil {
			return nil, fmt.Errorf("validate current migration directory: %w", err)
		}
	}
	return replaySource, nil
}

// dirFormat is the layout this run reads and writes, with the zero value
// resolved to the native Atlas one.
func (o DiffOptions) dirFormat() atlasmigrateimport.Format {
	if o.DirFormat == "" {
		return atlasmigrateimport.FormatAtlas
	}
	return o.DirFormat
}

// diffReplaySource returns the Atlas-shaped view of the migration directory
// this run replays and picks its next version from.
//
// A native Atlas directory is already that view. A foreign one is converted
// through the shared reader, which is deliberately the same conversion
// `migrate apply` and `migrate lint` run: a directory whose replayed state
// differed between "what apply would do" and "what diff planned against" would
// generate a migration for changes that are not there.
//
// Integrity is NOT re-checked here. The compatibility surface gates the
// directory over the selected layout's covered set before this package is
// entered, and [DiffOptions.VerifyDir] re-checks the locked snapshot with that
// same predicate; converting first and gating after is the ordering
// stokaro/ptah#973 forbids.
func diffReplaySource(snapshot fsnapshot.Snapshot, opts DiffOptions) (fs.FS, error) {
	format := opts.dirFormat()
	if migrationwrite.ReadsNativeAtlasDir(format) {
		return snapshot, RefuseForeignRollbacks(snapshot, nil, format)
	}
	loaded, err := atlasmigrateimport.LoadFS(snapshot, opts.Dir, format)
	if err != nil {
		return nil, fmt.Errorf("read migration directory as %s: %w", format, err)
	}
	migrations := loaded.FS()
	return migrations, RefuseForeignRollbacks(migrations, loaded.RenamedSources(), format)
}

// openedMigrationDir is the migration directory a run writes to, with the
// snapshots it is planned against.
type openedMigrationDir struct {
	writer    *migrationwrite.WriterDir
	snapshots migrationDirSnapshots
}

// verifyUnchanged refuses a directory that differs from the snapshot the run
// planned against. A dry run has no directory to check where none existed.
func (d openedMigrationDir) verifyUnchanged() error {
	if d.writer == nil || !d.writer.Exists() {
		return nil
	}
	return migrationwrite.VerifyMigrationDirUnchanged(d.writer, d.snapshots.publication)
}

type migrationDirSnapshots struct {
	publication fsnapshot.Snapshot
	replay      fsnapshot.Snapshot
}

// openVerifiedMigrationDir binds the migration directory once and returns it
// together with the snapshot the rest of the run is planned against. Both come
// from the same handle deliberately: verifying one filesystem object and
// planning against another is the defect this ordering closes.
func openVerifiedMigrationDir(opts DiffOptions) (openedMigrationDir, error) {
	if opts.DryRun {
		return openMigrationDirForPreview(opts)
	}
	writer, err := migrationwrite.CreateMigrationWriterDir(opts.Root, opts.Dir)
	if err != nil {
		return openedMigrationDir{}, err
	}
	snapshots, err := captureVerifiedMigrationDir(writer, opts)
	if err != nil {
		return openedMigrationDir{}, errors.Join(err, writer.Close())
	}
	return openedMigrationDir{writer: writer, snapshots: snapshots}, nil
}

// refuseLinkToNothing refuses dir, a path that leads to no directory, where it
// is a symbolic link or goes through one, and so is not merely missing.
func refuseLinkToNothing(dir string) error {
	path := filepath.Clean(dir)
	_, err := os.Lstat(path)
	for errors.Is(err, fs.ErrNotExist) && filepath.Dir(path) != path {
		path = filepath.Dir(path)
		_, err = os.Lstat(path)
	}
	if err != nil {
		return fmt.Errorf("open migration directory: %w", err)
	}
	if _, err := os.Stat(path); err != nil {
		return fmt.Errorf("open migration directory: follow the symbolic link: %w", err)
	}
	return nil
}

// openMigrationDirForPreview binds the migration directory for a dry run, which
// creates and recovers nothing. A missing directory, or one with a missing
// parent, is an empty history, as it is for the run that would create it. A
// link to nothing is refused, since that run cannot create a directory there.
func openMigrationDirForPreview(opts DiffOptions) (openedMigrationDir, error) {
	writer, err := migrationwrite.OpenMigrationWriterDir(opts.Root, opts.Dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return openedMigrationDir{}, err
	}
	var history fs.FS = fsnapshot.Snapshot{}
	if writer != nil && writer.Exists() {
		history, err = writer.FS()
	} else {
		err = refuseLinkToNothing(opts.Dir)
	}
	if err != nil {
		return openedMigrationDir{}, errors.Join(err, writer.Close())
	}
	snapshots, err := captureVerifiedSnapshots(history, opts)
	if err != nil {
		return openedMigrationDir{}, errors.Join(err, writer.Close())
	}
	return openedMigrationDir{writer: writer, snapshots: snapshots}, nil
}

func captureVerifiedMigrationDir(
	w *migrationwrite.WriterDir,
	opts DiffOptions,
) (migrationDirSnapshots, error) {
	if err := migrationwrite.RecoverBoundPublication(w); err != nil {
		return migrationDirSnapshots{}, fmt.Errorf(
			"recover migration artifact publication: %w",
			err,
		)
	}
	fsys, err := w.FS()
	if err != nil {
		return migrationDirSnapshots{}, err
	}
	return captureVerifiedSnapshots(fsys, opts)
}

func captureVerifiedSnapshots(fsys fs.FS, opts DiffOptions) (migrationDirSnapshots, error) {
	publication, err := migrationsnapshot.CaptureStable(fsys)
	if err != nil {
		return migrationDirSnapshots{}, fmt.Errorf("capture migration directory: %w", err)
	}
	replay := publication
	if opts.ReplaySource != nil {
		replay, err = migrationsnapshot.CaptureStable(opts.ReplaySource)
		if err != nil {
			return migrationDirSnapshots{}, fmt.Errorf(
				"capture rendered migration directory: %w",
				err,
			)
		}
	}
	if err := opts.verifyDir(replay); err != nil {
		return migrationDirSnapshots{}, err
	}
	return migrationDirSnapshots{publication: publication, replay: replay}, nil
}

func prepareDiff(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts DiffOptions,
) (preparedDiff, error) {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return preparedDiff{}, err
	}
	if conn == nil {
		return preparedDiff{}, errors.New("migrate diff requires dev database connection")
	}
	if strings.TrimSpace(opts.Dir) == "" {
		return preparedDiff{}, errors.New("migrate diff requires migration directory")
	}
	if len(opts.Desired.Sources) == 0 {
		return preparedDiff{}, errors.New("migrate diff requires desired state")
	}
	if err := sqlitevirtual.ValidateToggle(conn.Info().Dialect); err != nil {
		return preparedDiff{}, err
	}
	schemas := schemascope.UniqueNames(opts.Schemas)
	format := atlasreport.NormalizeMigrateDiffFormat(opts.Format)
	if err := atlasreport.ValidateMigrateDiffTemplate(format); err != nil {
		return preparedDiff{}, err
	}
	if err := opts.Qualifier.ValidateScope(conn.Info().Dialect, schemas); err != nil {
		return preparedDiff{}, err
	}
	exclusion, err := atlasfilter.NewExclusion(opts.Runtime, opts.Exclude)
	if err != nil {
		return preparedDiff{}, err
	}
	inclusion, err := schemacompare.NewInclusion(opts.Runtime, opts.Include)
	if err != nil {
		if opts.IncludeSource != "" {
			return preparedDiff{}, fmt.Errorf("invalid %s: %w", opts.IncludeSource, err)
		}
		return preparedDiff{}, err
	}
	inclusion = inclusion.WrittenAs(opts.IncludeSource)
	if err := ctx.Err(); err != nil {
		return preparedDiff{}, err
	}
	return preparedDiff{opts: opts, schemas: schemas, format: format, exclusion: exclusion, inclusion: inclusion}, nil
}

func resolveDesiredState(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts DiffOptions,
) (atlassource.State, sharedSchema, error) {
	devURL := conn.Info().URL
	if err := opts.Desired.EnsureDevDatabase(devURL); err != nil {
		return atlassource.State{}, sharedSchema{}, err
	}
	if err := opts.Desired.EnsureDevIsolation(ctx, devURL); err != nil {
		return atlassource.State{}, sharedSchema{}, err
	}
	// `migrate diff` has no target URL, so --dev-url is the only URL that can
	// limit the run to one schema.
	schemaScope, schemaScopeFlag := schemafile.ScopeFromURLs(devURL, "", "")
	state, err := opts.Desired.Resolve(ctx, atlassource.ResolveOptions{
		Runtime:           opts.Runtime,
		DatabaseURL:       conn.Info().URL,
		Dialect:           conn.Info().Dialect,
		DialectSource:     urlname.Flag("--dev-url"),
		DialectFromServer: true,
		// A --to database naming no database is read as the whole server, to
		// match a dev server; against a dev database it is refused below.
		ServerScope:        true,
		DevURL:             devURL,
		SchemaScope:        schemaScope,
		SchemaScopeFlag:    schemaScopeFlag,
		RequestedSchemas:   opts.Schemas,
		UnrequestedSchemas: opts.UnrequestedSchemas,
		// The directory is read at the named schemas alone. An object of another
		// schema in the desired state would be created again.
		RequestedSchemasOnly: true,
		CurrentSchema:        atlasschema.OneCurrentSchema(conn.Info()),
		CurrentServer:        new(conn.Info()),
		CurrentPath: func(ctx context.Context) ([]string, error) {
			return schemastate.SearchedPath(ctx, conn)
		},
		// A --to database, or a source replayed on the dev database, refuses
		// the views its read holds no definition of as it becomes the desired
		// schema; one the run leaves out is not the run's to refuse.
		Include:                   opts.Include,
		Exclude:                   opts.Exclude,
		ConnectTimeout:            opts.SourceConnectTimeout,
		DevLockHeld:               true,
		IgnoreUnknownHCLNames:     opts.IgnoreUnknownHCLNames,
		SQLTypeNames:              opts.SQLTypeNames,
		ReportIgnored:             opts.Diagnostics,
		Vars:                      opts.Vars,
		ValidateSchema:            opts.ValidateDesiredSchema,
		ValidateInspectedSchema:   opts.ValidateInspectedSchema,
		ValidateInspectedDatabase: atlasschema.LiveDatabaseValidator(opts.ValidateLiveObject),
		ValidateMigrationSource:   opts.ValidateMigrationSource,
		ValidateLocalSchemaSource: opts.ValidateLocalSchemaSource,
	})
	if err != nil {
		return atlassource.State{}, sharedSchema{}, fmt.Errorf("load --to schema: %w", err)
	}
	// The directory replays on the dev database as it is: a whole server on a
	// dev server and one database on a dev database. A --to database of the
	// other scope would be compared with the replay as if the scopes were one.
	if err := schemacompare.RefuseServerScopeMismatch(conn.Info(), state); err != nil {
		return atlassource.State{}, sharedSchema{}, err
	}
	// The replay records its history in a table the replayed state leaves out,
	// so a --to database has to leave out its own.
	state, err = state.WithoutHistoryTables(opts.Runtime.Selections(), conn.Info().Dialect)
	if err != nil {
		return atlassource.State{}, sharedSchema{}, err
	}
	// The directory replays in the one schema a dev URL selects, and the
	// migration is written for that schema's contents alone.
	state, err = atlasschema.PlaceInCurrentScope(conn.Info(), state)
	if err != nil {
		return atlassource.State{}, sharedSchema{}, fmt.Errorf("load --to schema: %w", err)
	}
	// A database, and a source replayed on one, was checked by its server.
	if state.DB == nil {
		if err := schemavalidate.RefuseColumnReferences(opts.Runtime, state.Schema, conn.Info().Dialect); err != nil {
			return atlassource.State{}, sharedSchema{}, fmt.Errorf("load --to schema: %w", err)
		}
	}
	// generateDiff replays the migration directory on this connection next,
	// and the replay resets it first. A --to database the URL comparison above
	// could not match is compared live now, after it was read and before the
	// reset.
	if err := devlock.EnsureDistinct(ctx, conn, opts.Desired.DevProtected()...); err != nil {
		return atlassource.State{}, sharedSchema{}, err
	}
	return withoutDevSchema(state, schemaScope, conn.Info().Dialect)
}

// planDiffFileContents plans the migration AST, applies the typed qualifier,
// and renders the migration file contents for one diff run — both directions.
func planDiffFileContents(
	ctx context.Context,
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	current *catalog.Database,
	info catalog.ServerInfo,
	format string,
	opts DiffOptions,
) ([]migrationwrite.MigrationFileContent, error) {
	// info describes the dev database's session, and the file runs later, on
	// a session nobody knows yet, so it is planned and written for the default
	// sql_mode; see [backslashmode.ForLater].
	info.Capabilities = backslashmode.ForLater(info.Capabilities)
	concurrency := concurrentindex.Policy{Create: opts.Policy.ConcurrentIndexCreate, Drop: opts.Policy.ConcurrentIndexDrop}
	drops, policyErr := concurrency.Resolve(diff, desired, current, info.Dialect)
	if policyErr != nil {
		return nil, policyErr
	}
	var planned BidirectionalPlan
	if opts.PlanBidirectional == nil {
		upNodes, err := planner.GenerateSchemaDiffASTWithOptions(
			ctx, opts.Runtime,
			diff, info.Dialect, planext.Options{
				Capabilities:            info.Capabilities,
				ConcurrentIndexes:       opts.Policy.ConcurrentIndexCreate,
				OnlineAlter:             opts.Policy.OnlineAlter,
				ConcurrentIndexDropRefs: drops,
				OmitNullBackfill:        opts.OmitNullBackfill,
				AllowTableRebuild:       opts.Policy.AllowsTableRebuild(info.Dialect),
				RecreateMovedTables:     opts.Policy.RecreateMovedTables,
				MovedTablesRequest:      opts.Policy.MovedTablesRequest,
				TableRebuildRequest:     opts.Policy.TableRebuildRequest,
				SkipCheckScan:           opts.Policy.SkipCheckScan,
				NotNullLockSafe:         opts.Policy.NotNullLockSafe,
				MaterializedLockSafe:    opts.Policy.MaterializedLockSafe,
				Clauses:                 opts.Policy.Clauses,

				Statements: planstyle.Statements,
				Shape:      planext.StatementShapeCatalog,
			},
		)

		if err != nil {
			return nil, fmt.Errorf("generate migration SQL: %w", err)
		}
		planned.ForwardNodes = upNodes
	} else {
		var err error
		planned, err = opts.PlanBidirectional(ctx, BidirectionalPlanInput{
			Diff:                  diff,
			DesiredSchema:         desired,
			CurrentSchema:         current,
			Dialect:               info.Dialect,
			Capabilities:          info.Capabilities,
			ConcurrentIndexCreate: opts.Policy.ConcurrentIndexCreate,
			ConcurrentIndexDrop:   opts.Policy.ConcurrentIndexDrop,
			OmitNullBackfill:      opts.OmitNullBackfill,
			AllowTableRebuild:     opts.Policy.AllowsTableRebuild(info.Dialect),
			TableRebuildRequest:   opts.Policy.TableRebuildRequest,
			RecreateMovedTables:   opts.Policy.RecreateMovedTables,
			MovedTablesRequest:    opts.Policy.MovedTablesRequest,
			SkipCheckScan:         opts.Policy.SkipCheckScan,
			NotNullLockSafe:       opts.Policy.NotNullLockSafe,
			MaterializedLockSafe:  opts.Policy.MaterializedLockSafe,
			Clauses:               opts.Policy.Clauses,

			Statements: planstyle.Statements,
			Shape:      planext.StatementShapeCatalog,
		})
		if err != nil {
			return nil, fmt.Errorf("generate migration plan: %w", err)
		}
	}
	parts := planned.Parts
	if len(parts) == 0 {
		parts = []BidirectionalPart{{Plan: planned}}
	}
	fileFormat := migrationwrite.FileFormat{Template: format, Foreign: !migrationwrite.ReadsNativeAtlasDir(opts.dirFormat())}
	var contents []migrationwrite.MigrationFileContent
	for _, part := range parts {
		rendered, err := renderBidirectionalPart(ctx, part, desired, current, info, fileFormat, opts)
		if err != nil {
			return nil, err
		}
		contents = append(contents, rendered...)
	}
	if err := migrationwrite.ValidateMigrationFileContentsTransactionModes(opts.dirFormat(), contents); err != nil {
		return nil, err
	}
	return contents, nil
}

func renderBidirectionalPart(
	ctx context.Context,
	part BidirectionalPart,
	desired *schemamodel.Database,
	current *catalog.Database,
	info catalog.ServerInfo,
	format migrationwrite.FileFormat,
	opts DiffOptions,
) ([]migrationwrite.MigrationFileContent, error) {
	planned := part.Plan
	if err := opts.Qualifier.ApplyToPlan(info.Dialect, desired, planned.ForwardNodes); err != nil {
		return nil, err
	}
	contents, err := migrationwrite.BuildMigrationFileContents(ctx, opts.Runtime, info.Dialect, info.Capabilities, format, planned.ForwardNodes)
	if err != nil {
		return nil, err
	}
	for i := range contents {
		contents[i].NameSuffix = part.NameSuffix + contents[i].NameSuffix
	}
	if opts.dirFormat() == atlasmigrateimport.FormatGolangMigrate {
		contents, err = migrationwrite.SplitNoTransactionStatements(contents, info.Dialect, format)
		if err != nil {
			return nil, err
		}
	}
	if len(planned.ReverseNodes) == 0 {
		return contents, nil
	}
	if len(contents) != 1 {
		return nil, fmt.Errorf("migration directory format %q requires a separate rollback for each migration file; no migration files or atlas.sum were written", opts.dirFormat())
	}
	priorSchema, err := dbschematogo.ConvertDBSchemaToGoSchema(ctx, current, info.Dialect, opts.Runtime)
	if err != nil {
		return nil, fmt.Errorf("convert rollback schema: %w", err)
	}
	if err := opts.Qualifier.ApplyToPlan(info.Dialect, priorSchema, planned.ReverseNodes); err != nil {
		return nil, err
	}
	reverse, err := migrationwrite.RenderMigrationStatements(ctx, opts.Runtime, info.Dialect, info.Capabilities, planned.ReverseNodes, migrationwrite.ReverseChange(info.Dialect, planned.ForwardNodes, planned.ReverseNodes))
	if err != nil {
		return nil, fmt.Errorf("generate rollback SQL: %w", err)
	}
	down, err := migrationwrite.RenderMigrationDiffSQL(info.Dialect, reverse, format)
	if err != nil {
		return nil, err
	}
	contents[0].DownSQL = down
	contents[0].ReverseStatements = reverse
	contents[0].ReverseNoTransaction = planned.ReverseRequiresNoTransaction
	return contents, nil
}

func joinFileContentSQL(contents []migrationwrite.MigrationFileContent) string {
	sqls := make([]string, 0, len(contents))
	for _, content := range contents {
		sqls = append(sqls, content.SQL)
	}
	return strings.Join(sqls, "\n")
}

// replayedComparison is the answer of [compareReplayedState]: the replayed
// state and the desired schema, each narrowed by the selection, and the
// difference between them.
type replayedComparison struct {
	current *catalog.Database
	desired *schemamodel.Database
	diff    *difftypes.SchemaDiff
}

// readNamesTheDevDatabase reports whether a read of the replayed dev database
// on dialect names an object's schema with the dev database's name, which
// [devqualifier.Remove] takes off. That holds where a schema is a database of
// the server, and for an engine this process does not describe. On a
// search-path engine a schema is a namespace the target holds under the same
// name: a realm-scoped read names the current schema on every object (see
// [readscope.Qualified]), and taking it off a view, a function or a sequence
// alone writes DROP VIEW "v" beside ALTER TABLE "public"."t".
func readNamesTheDevDatabase(dialect string) bool {
	described, _ := platform.Lookup(dialect)
	return described.Schemas.Selection != descriptor.SchemaSelectionSearchPath
}

// compareReplayedState reads the state the migration directory just replayed
// on the dev database and compares the desired state against it.
//
// Which schemas that read covers is resolved here, by the one owner every other
// read consumes. A directory that creates `extra.b`, replayed and then read at
// the dev connection's own schema, reported the replay as having created
// nothing there, and `migrate diff` re-emitted `CREATE TABLE "extra"."b"` into a
// new migration file on every run: two runs, two files, and applying the
// directory failed at SQLSTATE 42P07. Measured on PostgreSQL 17.10
// (stokaro/ptah#1276).
// policy is what [schemacompare.ApplyDiffPolicy] will do to the answer once this
// returns. The comparison needs it because the SQLite virtual-table guard runs
// inside it and refuses on the statements it predicts: a migration directory
// that creates an fts5 index has no way to be declared by --to, so the drop
// this guard refuses is planned -- unless the project skips that drop, in
// which case it is deleted again and the refusal is for nothing
// (stokaro/ptah#1028).
func compareReplayedState(
	ctx context.Context,
	replayConn *dbschema.DatabaseConnection,
	runtime diffRuntime,
	schemas []string,
	naming atlasfilter.Naming,
	desired *schemamodel.Database,
	baseline devclean.Baseline,
	selection comparisonSelection,
	diagnostics io.Writer,
	validateLiveObject func(atlasschema.LiveSchemaObject) error,
	policy atlasschema.DiffPolicy,
	selected interface {
		schemadiff.DatabaseRuntime
		goschematodb.Runtime
		selectext.Runtime
	},
) (replayedComparison, error) {
	defaultSchema := naming.DefaultSchema
	readNames, err := schemascope.ComparisonReadNames(ctx, replayConn.Info(), schemas, replayConn, desired)
	if err != nil {
		return replayedComparison{}, fmt.Errorf("read dev database schema: %w", err)
	}
	replayed, err := runtime.readDevSchema(baseline.ReadContext(ctx, selected.Codecs().ServerObjectKinds()), replayConn, readNames, defaultSchema)
	if err != nil {
		return replayedComparison{}, err
	}
	if err := baseline.RestorePreview(replayed); err != nil {
		return replayedComparison{}, err
	}
	desired, err = selection.desiredAgainst(ctx, replayConn, schemas, replayed, desired, selected.Selections())
	if err != nil {
		return replayedComparison{}, fmt.Errorf("apply the selection: %w", err)
	}
	replayed, err = schemascope.FilterDatabaseWithDefaultSchema(ctx, selected.Selections(), replayed, readNames, defaultSchema)
	if err != nil {
		return replayedComparison{}, err
	}
	if readNamesTheDevDatabase(replayConn.Info().Dialect) {
		devqualifier.Remove(replayed, replayConn.Info().Dialect, defaultSchema, readNames)
	}
	replayed, err = selection.shared.excludeObserved(selection.exclusion, replayed, naming)
	if err != nil {
		return replayedComparison{}, err
	}
	// The extensions and publications the dev database held before the
	// replay are its environment, not something the directory built; see
	// [devclean.Baseline.WithoutEnvironment].
	replayed = baseline.WithoutEnvironment(replayed, devclean.DeclaredEnvironment(desired))
	desired, err = schemacompare.WithCurrentPlacement(desired, replayed, selection.placedIn, replayConn.Info().Dialect)
	if err != nil {
		return replayedComparison{}, err
	}
	// A dev database a docker block provisioned holds its starting point too,
	// which the directory did not create either.
	desiredCatalog, err := goschematodb.ToDBSchema(ctx, desired, replayConn.Info().Dialect, selected)
	if err != nil {
		return replayedComparison{}, fmt.Errorf("convert desired schema: %w", err)
	}
	replayed, err = baseline.WithoutStartingPoint(ctx, replayed,
		desiredCatalog,
		cmp.Or(defaultSchema, schemaselection.DialectDefault(replayConn.Info().Dialect)), selected.Selections(),
	)
	if err != nil {
		return replayedComparison{}, err
	}
	// An include pattern counts as an exclude one does; see
	// [comparisonSelection].
	replayed, desired, err = selection.shared.include(ctx, selection.inclusion, schemascope.Target{Info: replayConn.Info(), Names: replayConn}, naming, replayed, desired)
	if err != nil {
		return replayedComparison{}, err
	}
	if err := atlasschema.ValidateLiveObjects(replayConn, readNames, validateLiveObject); err != nil {
		return replayedComparison{}, err
	}
	compareOpts := policy.CompareOptions()
	compareOpts.ReplayedCurrent = true
	if err := policy.RequestReorder(compareOpts); err != nil {
		return replayedComparison{}, err
	}
	diff, undecided, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(
		ctx, replayConn, desired, replayed, compareOpts, selected,
	)
	if err != nil {
		return replayedComparison{}, fmt.Errorf("compare dev database schema: %w", err)
	}
	// A database the diff policy keeps has no drop for the selection to block.
	kept, _ := schemacompare.ApplyDiffPolicy(diff, policy, replayConn.Info().Dialect)
	if err := schemaremoval.RefuseBlocked(kept); err != nil {
		return replayedComparison{}, fmt.Errorf("compare dev database schema: %w", err)
	}
	undecidednote.Report(
		ctx,
		diagnostics,
		undecided,
		"the replayed migration directory",
		"--to",
	)
	definer.WarnUnnamedViews(diagnostics, diff, replayConn.Info().Dialect)
	if err := undecidednote.Err(diagnostics, undecided); err != nil {
		return replayedComparison{}, err
	}
	return replayedComparison{current: replayed, desired: desired, diff: diff}, nil
}

// comparisonSelection is what narrows both sides of the comparison
// `migrate diff` makes: the exclusion, then the inclusion, each counting a
// pattern as the dev connection names it, and info is that connection's. The
// replay connection is not asked, because a confined replay runs in a
// database or schema of its own.
//
// declared is the desired state before --schema and the exclusion narrowed
// it, and desiredNaming the count they narrowed it by; see
// [comparisonSelection.desiredAgainst]. shared is the schema that has a second
// name, which a selector may use.
type comparisonSelection struct {
	exclusion     atlasfilter.Exclusion
	inclusion     atlasschema.Inclusion
	info          catalog.ServerInfo
	declared      *schemamodel.Database
	desiredNaming atlasfilter.Naming
	shared        sharedSchema
	// placedIn is [atlassource.State.PlacedIn] of the desired state.
	placedIn string
}

// desiredAgainst is the desired state the comparison with replayed selects
// from. Where the run selects by --schema, --exclude or --include and the dev
// database reads two spellings of a name as one, it is the declaration
// narrowed again once each name it declares is spelled as the replay holds
// it, and placed as the caller placed desired; see [schemascope.Pairing].
// Otherwise it is desired as it came.
//
// The declaration is narrowed before the replay, because the schemas the
// replay is read at are resolved from it, and a selector then meets the name
// as the declaration spells it on one side and as the replay holds it on the
// other. Without the respelling, on a dev server started with
// lower_case_table_names=1, `migrate diff --schema sales` for a declaration of
// Sales.t against a directory that creates sales.t leaves the declared table
// out, keeps the replayed one, and writes DROP TABLE and DROP DATABASE into the
// new file (stokaro/ptah#6785).
//
// An exclusion narrows the declaration again too, with what only the replay
// says: the name of each primary key, and the schema of each extension.
func (s comparisonSelection) desiredAgainst(
	ctx context.Context,
	replayConn *dbschema.DatabaseConnection,
	schemas []string,
	replayed *catalog.Database,
	desired *schemamodel.Database,
	selections selectext.Set,
) (*schemamodel.Database, error) {
	if s.declared == nil || len(schemas) == 0 && !s.exclusion.Excludes() && !s.inclusion.Includes() {
		return desired, nil
	}
	pairing, err := schemascope.Target{Info: replayConn.Info(), Names: replayConn}.Pairing(ctx, schemas, s.declared, replayed)
	if err != nil {
		return nil, err
	}
	if pairing.Exact() && !s.exclusion.Excludes() {
		return desired, nil
	}
	s.desiredNaming.LiveKeys = atlasfilter.KeysOf(replayed)
	scope, declared, err := pairing.Selection(schemas, s.declared, replayed)
	if err != nil {
		return nil, err
	}
	selected, err := s.filterDesired(ctx, declared, selections, scope)
	if err != nil {
		return nil, err
	}
	return schemacompare.PlaceUnqualifiedNames(replayConn.Info(), selected)
}

// filterDesired scopes the desired state to schemas and leaves out what the
// exclusion names, counting its patterns as desiredNaming says. Its
// DefaultSchema owns the objects the state leaves unqualified.
func (s comparisonSelection) filterDesired(
	ctx context.Context,
	desired *schemamodel.Database,
	selections selectext.Set,
	schemas []string,
) (*schemamodel.Database, error) {
	filtered, err := schemascope.FilterGeneratedWithDefaultSchema(ctx, selections, desired, schemas, s.desiredNaming.DefaultSchema)
	if err != nil {
		return nil, err
	}
	return s.shared.excludeDesired(s.exclusion, filtered, s.desiredNaming)
}

// readReplayedSchema reads the state the migration directory replayed, which
// is the CURRENT side of `migrate diff`.
//
// readNames is the resolved read scope, and it is also what the result is
// filtered by in compareReplayedState. The two were separate when the filter carried an explicit
// `--schema` selection and the read carried nothing, and that gap is the
// defect: filtering by the names actually read is a no-op for every object the
// read could have returned, and it is exactly the selection when one was made
// (stokaro/ptah#1276).
func readReplayedSchema(ctx context.Context,
	conn *dbschema.DatabaseConnection,
	readNames []string,
	_ string,
) (*catalog.Database, error) {
	current, err := dbschema.ReadSchemaWithSchemasContext(readscope.Authored(ctx), conn, readNames)
	if err != nil {
		return nil, fmt.Errorf("read dev database schema: %w", err)
	}
	return schemastate.WithoutRevisionTable(current, conn.Info()), nil
}

// verifyDir returns the integrity predicate this run re-checks the locked
// snapshot with: the caller's when it supplied one, otherwise [migrationwrite.VerifyDirSum].
func (o DiffOptions) verifyDir(fsys fs.FS) error {
	if o.VerifyDir != nil {
		return o.VerifyDir(fsys)
	}
	return migrationwrite.VerifyDirSum(fsys)
}
