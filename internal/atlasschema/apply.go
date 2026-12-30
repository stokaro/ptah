package atlasschema

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"

	"ptah.run/internal/schemastate"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/concurrentindex"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/dbexprprobe"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devlock"
	"ptah.run/internal/dispatchwitness"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/errorkind"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/invalidindex"
	"ptah.run/internal/omissionnote"
	"ptah.run/internal/pgsystemschema"
	"ptah.run/internal/planeffect"
	"ptah.run/internal/planrefusal"
	"ptah.run/internal/planstyle"
	"ptah.run/internal/protectedtable"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/readscope"
	"ptah.run/internal/rebuildrating"
	"ptah.run/internal/renderdiag"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/rolepassword"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/routineloss"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemamode"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/schemaremoval"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/schemaselection"
	"ptah.run/internal/schemavalidate"
	"ptah.run/internal/sqliteforeignkeys"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/sqlscript"
	"ptah.run/internal/tablelookup"
	"ptah.run/internal/undecidednote"
	"ptah.run/internal/unmodelednote"
	"ptah.run/internal/unreadtables"
	"ptah.run/internal/urlname"
	"ptah.run/internal/valuecontext"
	"ptah.run/internal/viewrename"
	"ptah.run/migration/diffpolicy"
	"ptah.run/migration/migrator"
	"ptah.run/migration/planner"
	"ptah.run/migration/safety"
	"ptah.run/migration/schemadiff"
)

type ApplyOptions struct {
	// Runtime selects feature services and codecs for this operation. It is required.
	Runtime engine.SchemaRuntime
	// Shape is the statement shape of the plan; see [planext.Options.Shape].
	Shape   planext.StatementShape
	ToURLs  []string
	Exclude []string
	// ExcludeSources names where the run read each Exclude selector, for the
	// diagnostic about one that matched nothing; see
	// [atlasfilter.ExcludeSources]. Nil names every selector as --exclude's.
	ExcludeSources atlasfilter.ExcludeSources
	// HistoryTables names the migration history tables the run knows of beside
	// the Atlas one, as [revisiontable.ConfiguredIn] lists them. A plan
	// neither creates nor drops one the desired state does not declare; see
	// [atlasfilter.HistoryTables].
	HistoryTables revisiontable.Tables
	// ProjectRoots bounds the files a desired state may make this process read.
	//
	// A declaration names the file that carries its rows, and a schema is not
	// always one the reader wrote, so the path it names is confined to the
	// project the caller is operating in rather than followed anywhere. That is
	// the boundary `file()` in atlas.hcl already has. With no value a declaration
	// that still has to read its file is refused.
	ProjectRoots []string
	// Schemas restricts both comparison sides to the named schema scopes.
	Schemas []string
	// Include restricts both comparison sides to resources matched by
	// Atlas-style include selectors.
	Include []string
	// IncludeSource names where Include was written; see
	// [atlasfilter.Scope.IncludeSource].
	IncludeSource string
	Policy        DiffPolicy
	// ProtectedTables fences declared row sets off from this plan: a plan that
	// would change one is refused rather than rated, and there is no override
	// on this path. See [protectedtable] for which entry fences which table,
	// and managedDataStatements for why the refusal has no yes.
	ProtectedTables []string

	// UnmatchedProtectedTables receives entries that name no declared row set.
	UnmatchedProtectedTables func(entries []string)
	// DevURL is the dev database used to replay migration-directory
	// desired-state sources.
	DevURL string
	// Names says how an error names the target and dev database URLs, the
	// way the operator gave them. The zero value names them --url and
	// --dev-url; see [urlname.Names].
	Names urlname.Names
	// baseline is what the database held before a rehearsal claimed it: its
	// extensions, and the whole starting point of a dev database an atlas.hcl
	// docker block provisioned. The comparison leaves what the desired schema
	// does not declare out of the current state. Only the rehearsal's
	// end-state check sets it, on the dev database it rehearsed on.
	baseline devclean.Baseline
	// DevServerDisposable is the operator's declaration that the server
	// DevURL names is the run's own; see
	// [ptah.run/internal/migrationreplay.Options.DevServerDisposable].
	DevServerDisposable bool
	// ProjectEnv expands env:// desired-state references.
	ProjectEnv atlassource.ProjectEnv
	// PreparedTo carries a classified desired source whose migration-directory
	// bytes were captured and policy-checked before the target was opened.
	PreparedTo *atlassource.Set
	// LocalFilesOnly restricts ToURLs to local schema files, preserving the
	// pre-resolver loading behavior. `schema plan` sets it because a saved
	// plan fingerprints local desired-state files only.
	LocalFilesOnly bool
	// ToSources carries the same desired-state sources as ToURLs, each with the
	// variable scope its atlas.hcl `data "hcl_schema"` block put around it. It
	// is read only on the LocalFilesOnly path, which does not classify and so
	// cannot pick the scope up on its own; empty means "no source carries one"
	// and ToURLs is loaded as written.
	ToSources []schemafile.Source
	// Desired supplies a pre-loaded desired schema model. When set, ToURLs are
	// not resolved: the native command tree uses it to plan from Go-annotation
	// roots and native schema files loaded through the shared desired-source
	// loader. The Atlas-compatible callers never set it.
	Desired *schemamodel.Database
	// Vars supplies values for HCL schema-file `variable` blocks, as `--var`
	// spells them; see [ptah.run/internal/schemafile.Options].
	Vars []string
	// IgnoreUnknownHCLNames is the Atlas-compatible surface's unknown-name
	// policy; see [ptah.run/internal/atlassource.ResolveOptions].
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
	// Diagnostics receives out-of-band notices, such as an --exclude selector
	// that named no object. Nil discards them.
	Diagnostics io.Writer
	// WarnUndescribedSchemas writes a warning to Diagnostics for each schema
	// whose tables the plan removes only because the read reached a schema
	// nobody named; see [schemascope.UndescribedRemovals]. The native surface
	// sets it. The compatibility surface leaves it off: the pinned Atlas
	// community binary plans the same removal without a warning, and the
	// warning names native remedies, such as --schemas, that its flags spell
	// differently.
	WarnUndescribedSchemas bool
	// RefuseUnmatchedExclude makes an --exclude selector that named nothing in
	// either state an error rather than a notice. Only the verb that executes
	// the plan sets it: `schema apply` refuses because a selector that
	// protected nothing means the plan is free to change the object the user
	// wrote it for.
	RefuseUnmatchedExclude bool
	// UnmatchedExclude, when set, receives the Exclude selectors that named
	// nothing in either state, in the order the notice or the refusal names
	// them ([atlasfilter.ExcludeSources.Ordered]), once the selection is
	// applied and before the refusal RefuseUnmatchedExclude asks for. A run
	// that stops before it applies the selection never calls it. The notice and
	// the refusal are unchanged.
	UnmatchedExclude func(selectors []string)
	// ValidateDesiredSchema applies a caller-selected desired-schema policy
	// after loading and before planning. Nil accepts every modeled object.
	ValidateDesiredSchema func(*schemamodel.Database) error
	// ValidateCurrentSchema applies a caller-selected policy to the fully
	// introspected target before planning. Nil accepts every modeled object.
	// The views the read holds no definition of are not shown to it: the
	// comparison refuses those after the run's selection.
	ValidateCurrentSchema func(*schemamodel.Database) error
	// ValidateLiveObject applies a caller-selected policy to supplemental
	// catalog objects in the current target and in database-backed or replayed
	// desired sources. Nil performs no supplemental catalog reads.
	ValidateLiveObject func(LiveSchemaObject) error
	// ValidateMigrationSource applies a caller-selected policy to a stable
	// migration-directory desired-state snapshot before dev-database replay.
	ValidateMigrationSource func(fs.FS) error
	// ValidateLocalSchemaSource applies a caller-selected policy to each local
	// desired-schema path before parsing or dev-database work.
	ValidateLocalSchemaSource func(string) error
	// withoutData leaves the declared rows out of the plan. A rehearsal plans
	// the schema again on its dev database, which holds none of the target's
	// rows, and runs the target plan's data statements instead.
	withoutData bool
	// forLater spells the plan's literals for the default sql_mode rather than
	// for the session it was planned on: a saved plan runs later, on a session
	// the plan cannot name. See [backslashmode.ForLater].
	forLater bool
	// A verified drop can leave both sides of the recorded scope empty.
	empty    emptyRule
	snapshot *planSnapshot
	// roundingsOnly skips the managed-row stage after reading and rendering
	// schema changes. A saved plan whose format records no rounding metadata
	// needs the rendered target types for its scans; see [ReviewPlanRoundings].
	roundingsOnly bool
	// naming is where a desired name written without a schema is placed; see
	// [namingFor]. Unresolved, it is decided from the connection and DevURL.
	// A comparison on the dev database carries the target's, so both place a
	// name in the same schema.
	naming desiredNaming
}

type ApplyPlan struct {
	// Keyed by exact rendered SQL so inserting data operations cannot move a
	// known default to another statement.
	nonEnumDefaults map[string]bool
	target          string
	capabilities    capability.Capabilities
	provider        *PlanProviderBinding
	units           []renderer.Fragment
	annotations     []renderer.Annotation
	transactions    [][]plangraph.Transaction
	owned           []safety.StatementAssessment
	// columns holds, position for position with the planned statements, what a column
	// modification establishes that a statement's words cannot say; see
	// [safety.ColumnVerdicts]. It stays apart from owned because a plan marks a
	// statement an owner judged, and an edit to such a plan fails closed.
	columns []safety.StatementAssessment
	// restores holds, position for position with the planned statements,
	// whether a view node that gives the view back to its owner rendered the
	// statement; see [safety.OwnerRestores]. Like columns, it is read where
	// the plan's statements are judged.
	restores []bool
	// texts is, for each unit, the text its owner writes the operation as,
	// where the unit is native and the owner has a text form for it, and
	// "" otherwise. It is a display projection, as a migration file holds the
	// operation: execution dispatches the captured unit, never this text.
	texts []string
	// changes names the change of each unit, in the words the Atlas CLI writes
	// above a statement, and is empty for a unit nothing names. It is a display
	// projection like texts, and only the compatibility surface reads it.
	changes []string
	// explaining holds, position for position with changes, how many of the
	// comment lines a unit opens with explain its statement, which go below
	// the unit's change; see [atlasreport.NameStatement]. Like changes, it is
	// a display projection.
	explaining []int
	// effects holds, position for position with units, what each unit does to
	// the objects it changes; see [planeffect.Describe]. It is nil when no unit
	// is described.
	effects [][]planeffect.Effect
	// roundings are the column type changes keeping fewer digits after the
	// point whose rows the planning read and found no value to change.
	// [ApplyPlan.Execute] reads them again before the first statement, since a
	// row can be written between the planning and the approval.
	roundings []roundingscan.Change
	// roundingRequest is how the caller asks for those changes without the
	// scan, which a refusal names.
	roundingRequest string
	// roundingAllowed reports that the caller asked for those changes, so
	// none was read.
	roundingAllowed bool
}

// ApplyRuntimeOptions configures Atlas schema apply planning and execution.
type ApplyRuntimeOptions struct {
	// RecheckTarget captures the starting state for a check after confirmation.
	RecheckTarget bool
	// Shape is the statement shape of the plan; see [planext.Options.Shape].
	Shape planext.StatementShape
	// Runtime selects feature services and codecs for this operation. It is required.
	Runtime engine.SchemaRuntime
	DevURL  string
	// Names says how an error names the target and dev database URLs, the
	// way the operator gave them. The zero value names them --url and
	// --dev-url; see [urlname.Names].
	Names   urlname.Names
	ToURLs  []string
	Exclude []string
	// ExcludeSources names where the run read each Exclude selector, for the
	// diagnostic about one that matched nothing; see
	// [atlasfilter.ExcludeSources]. Nil names every selector as --exclude's.
	ExcludeSources atlasfilter.ExcludeSources
	// HistoryTables is [ApplyOptions.HistoryTables].
	HistoryTables revisiontable.Tables
	// DevServerDisposable is the operator's declaration that the server
	// DevURL names is the run's own; see
	// [ptah.run/internal/migrationreplay.Options.DevServerDisposable].
	DevServerDisposable bool
	// ProjectRoots bounds the files a desired state may make this process read;
	// see [ApplyOptions.ProjectRoots].
	ProjectRoots []string
	// Schemas restricts both comparison sides to the named schema scopes.
	Schemas []string
	// Include restricts both comparison sides to resources matched by
	// Atlas-style include selectors.
	Include []string
	// IncludeSource names where Include was written; see
	// [atlasfilter.Scope.IncludeSource].
	IncludeSource string
	Policy        DiffPolicy
	// ProtectedTables fences declared row sets off from this apply; see
	// [ApplyOptions.ProtectedTables].
	ProtectedTables []string

	// UnmatchedProtectedTables receives entries that name no declared row set.
	UnmatchedProtectedTables func(entries []string)
	TxMode                   migrator.MigrationTxMode
	DryRun                   bool
	// ProjectEnv expands env:// desired-state references in ToURLs.
	ProjectEnv atlassource.ProjectEnv
	// PreparedTo is the command-bound desired source prepared before target
	// connection and lock acquisition; see [ApplyOptions.PreparedTo].
	PreparedTo *atlassource.Set
	// Desired supplies a pre-loaded desired schema model; see
	// [ApplyOptions.Desired].
	Desired *schemamodel.Database
	// Diagnostics receives out-of-band notices; see [ApplyOptions.Diagnostics].
	Diagnostics io.Writer
	// WarnUndescribedSchemas is [ApplyOptions.WarnUndescribedSchemas].
	WarnUndescribedSchemas bool
	// Vars supplies values for HCL schema-file `variable` blocks, as `--var`
	// spells them; see [ptah.run/internal/schemafile.Options].
	Vars []string
	// IgnoreUnknownHCLNames is the Atlas-compatible surface's unknown-name
	// policy; see [ApplyOptions.IgnoreUnknownHCLNames].
	IgnoreUnknownHCLNames bool
	// SQLTypeNames is what the column types of a SQL schema file mean on
	// an engine whose renderer maps portable type names; see
	// [ptah.run/internal/schemafile.Options.SQLTypeNames].
	SQLTypeNames sqlschema.TypeNames
	// UnrequestedSchemas is [ApplyOptions.UnrequestedSchemas].
	UnrequestedSchemas schemafile.UnrequestedSchemaPolicy
	// OmitNullBackfill is [ApplyOptions.OmitNullBackfill].
	OmitNullBackfill bool
	// ValidateDesiredSchema applies a caller-selected desired-schema policy;
	// see [ApplyOptions.ValidateDesiredSchema].
	ValidateDesiredSchema func(*schemamodel.Database) error
	// ValidateCurrentSchema applies a caller-selected current-schema policy;
	// see [ApplyOptions.ValidateCurrentSchema].
	ValidateCurrentSchema func(*schemamodel.Database) error
	// ValidateLiveObject applies a caller-selected supplemental catalog policy;
	// see [ApplyOptions.ValidateLiveObject].
	ValidateLiveObject func(LiveSchemaObject) error
	// ValidateMigrationSource applies a caller-selected migration-source policy;
	// see [ApplyOptions.ValidateMigrationSource].
	ValidateMigrationSource func(fs.FS) error
	// ValidateLocalSchemaSource applies a caller-selected local-source policy;
	// see [ApplyOptions.ValidateLocalSchemaSource].
	ValidateLocalSchemaSource func(string) error
	// DesiredFor loads the sources Desired was loaded from again, bound to the
	// database databaseURL names. A rehearsal of a plan that holds a native
	// operation plans the change again on its dev database, because a native
	// operation is bound to the database it was planned for, and the desired
	// state it plans from has to be bound to the dev database. Nil plans from
	// Desired as it is, which binds to the dev database when Desired was loaded
	// without an address and is refused when it is bound to the target.
	DesiredFor func(ctx context.Context, databaseURL string) (*schemamodel.Database, error)
}

// ApplyRuntimePlan is a prepared Atlas schema apply operation for one open
// database connection.
type ApplyRuntimePlan struct {
	snapshot *planSnapshot
	runtime  engine.SchemaRuntime
	plan     ApplyPlan
	dryRun   bool
	conn     *dbschema.DatabaseConnection
	txMode   migrator.MigrationTxMode
	// current is the filtered (schema/include scope and exclude) introspected
	// target state the plan was computed against, as the comparison read it
	// (see [rehearsedState]); the dev database simulation recreates it before
	// rehearsing the plan.
	current *catalog.Database
	// placed is the schema the comparison placed a desired name written
	// without a schema in, empty for none; an edited statement's unqualified
	// table is read there.
	placed string
	// undecided is what [ApplyRuntimePlan.Undecided] returns, and notPlanned
	// what [ApplyRuntimePlan.NotPlanned] does.
	undecided  schemadiff.Diagnostics
	notPlanned []string
	// seed reads what the target holds outside current, which the dev
	// database simulation adds where the rehearsed statements need it.
	seed rehearsalSeed
	// rehearsal is what a rehearsal of a plan that holds a native operation
	// plans again on its dev database; see [ApplyRuntimePlan.SimulateOnDev].
	rehearsal nativeRehearsal
	// passwords are the passwords the desired schema declares, by the
	// variables the plan's statements name in their place. The plan's
	// executions read them before the environment; no output holds them.
	// See [ptah.run/internal/rolepassword].
	passwords map[string]string
}

func (p ApplyPlan) HasChanges() bool {
	return len(p.units) > 0
}

// SQL projects the complete plan to SQL. Native operations refuse the whole
// projection; no executable prefix is returned.
func (p ApplyPlan) SQL() (string, error) {
	statements, err := p.Statements()
	if err != nil {
		return "", err
	}
	return annotatedSQL(p.target, statements, p.annotations), nil
}

// NamedSQL is [ApplyPlan.SQL] with the comment that names each statement's change
// above it, as the Atlas CLI writes a plan.
func (p ApplyPlan) NamedSQL() (string, error) {
	statements, err := p.Statements()
	if err != nil {
		return "", err
	}
	named := make([]string, len(statements))
	explaining := p.ExplainingLines()
	for i, statement := range statements {
		named[i] = statement
		if i < len(p.changes) {
			named[i] = atlasreport.NameStatement(p.changes[i], statement, explaining[i])
		}
	}
	return annotatedSQL(p.target, named, p.annotations), nil
}

// Comments names the change of each statement of [ApplyPlan.Statements], at the
// same index. Empty names no change.
func (p ApplyPlan) Comments() []string {
	return slices.Clone(p.changes)
}

// ExplainingLines holds, at the index of each statement of [ApplyPlan.Comments],
// how many of the comment lines the statement opens with explain it; see
// [atlasreport.NameStatement].
func (p ApplyPlan) ExplainingLines() []int {
	explaining := make([]int, len(p.changes))
	copy(explaining, p.explaining)
	return explaining
}

// Statements returns an independent SQL projection with execution boundaries.
// A plan containing a native operation returns renderer.ErrNativeSQL.
func (p ApplyPlan) Statements() ([]string, error) {
	return (renderer.Result{Complete: true, ExecutableUnits: true, Fragments: p.units}).SQLFragments()
}

// Units returns independent captured operations in execution order.
func (p ApplyPlan) Units() ([]renderer.Fragment, error) {
	units, _, err := cloneApplyUnits(p.units)
	return units, err
}

func PlanApply(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts ApplyOptions,
) (ApplyPlan, error) {
	computation, err := computeApplyPlan(ctx, conn, opts)
	if err != nil {
		return ApplyPlan{}, err
	}
	if err := computation.undecided.Err(); err != nil {
		return ApplyPlan{}, err
	}
	return computation.executionPlan(), nil
}

// executionUnits is the DDL followed by the data. A row belongs in a
// table the same plan may be creating or altering, so the schema moves first;
// within the data, datadiff already orders inserts, updates and deletes.
func (c applyComputation) executionUnits() []renderer.Fragment {
	data := make([]renderer.Fragment, 0, len(c.dataStatements))
	for _, declared := range c.dataStatements {
		data = append(data, renderer.Fragment{SQL: declared.sql})
	}
	return slices.Insert(slices.Clone(c.units), c.dataIndex(), data...)
}

// dataIndex is where the data goes among the DDL statements: after all of
// them, except inside a SQLite rebuild's foreign-key bracket, where it goes
// ahead of the pragma that closes the bracket.
//
// After that pragma, the plan no longer ends with it, the apply opens an
// ordinary transaction in which the disabling pragma is silently ignored, and
// the rebuild's DROP either fails against a referencing row or cascades into it
// (stokaro/ptah#3282). Inside the bracket the rows run with enforcement
// suspended too, and the foreign-key check the apply runs before it commits
// still refuses a row whose reference does not resolve.
func (c applyComputation) dataIndex() int {
	statements := make([]string, 0, len(c.units))
	for _, unit := range c.units {
		if unit.Native != nil {
			return len(c.units)
		}
		statements = append(statements, unit.SQL)
	}
	return sqliteforeignkeys.AppendIndex(statements)
}

// applyComputation carries a computed schema apply plan together with the
// exclude-filtered current and desired states it was derived from, so plan
// packaging (fingerprints) reuses the exact planning inputs instead of
// re-reading the database.
type applyComputation struct {
	ApplyPlan
	// undecided are the declared objects the comparison withheld because the
	// read did not describe their kind; see [ApplyRuntimePlan.Undecided].
	undecided schemadiff.Diagnostics
	// notPlanned is [ApplyRuntimePlan.NotPlanned].
	notPlanned []string
	// dataStatements reconcile declared rows. They are kept apart from the DDL
	// so a plan can record the severity this package assigns them: a SQL
	// analyzer reads a DELETE of a reference row as safe, which is true about
	// the schema and false about the row.
	dataStatements []dataStatement
	current        *catalog.Database
	// rehearsed is current as the comparison read it, the state a dev
	// database rehearsal recreates; see [rehearsedState].
	rehearsed *catalog.Database
	desired   *schemamodel.Database
	snapshot  *planSnapshot
	// historyLeftOut are the exclude selectors that took the migration history
	// tables out of current, none when it held none.
	historyLeftOut []string
	// roundings are the column type changes keeping fewer digits after the
	// point whose rows the planning read and found no value to change. A
	// saved plan records them, and [VerifyPlanTarget] reads the rows again.
	roundings []roundingscan.Change
	// roundingRequest is how the caller asks for the changes in roundings
	// without the scan; see [DiffPolicy.ValueRoundingRequest].
	roundingRequest string
	// roundingAllowed reports that the caller asked for those changes
	// ([DiffPolicy.AllowValueRounding]), so a statement edited before it runs
	// is warned of rather than read.
	roundingAllowed bool
	// naming is where the comparison placed a desired name written without a
	// schema. A saved plan records its schema.
	naming desiredNaming
	// omissions are the declarations the plan's statements leave out. A saved
	// plan records them, so the approver and the apply read what the planner
	// warned about.
	omissions []renderer.Omission
}

// PreflightApplyTarget validates the target state before an apply lock is
// acquired or a desired migration directory is replayed. An explicit --schema
// remains authoritative. Without one, PostgreSQL-family targets inventory the
// user realm because desired-state replay may add schemas beyond a URL-pinned
// search_path; other dialects retain their normal URL-derived read scope. Nil
// validators return without reading the database, preserving the full/default
// compatibility path exactly.
//
// Apply planning validates the target again while the lock is held. The second
// check is deliberate: this preflight establishes before-work error ordering,
// while the locked check prevents a catalog change between preflight and plan
// construction from bypassing the caller's policy.
func PreflightApplyTarget(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	schemas []string,
	validateSchema func(*schemamodel.Database) error,
	validateLiveObject func(LiveSchemaObject) error,
	runtime dbschematogo.Runtime,
) error {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return err
	}
	if validateSchema == nil && validateLiveObject == nil {
		return nil
	}
	if conn == nil {
		return errors.New("schema apply target preflight requires database connection")
	}
	readScope, err := preflightApplyReadScope(ctx, conn, schemas)
	if err != nil {
		return fmt.Errorf("read database schema: %w", err)
	}
	current, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, readScope)
	if err != nil {
		return fmt.Errorf("read database schema: %w", err)
	}
	if err := validateCurrentApplySchema(ctx, current, conn.Info().Dialect, validateSchema, runtime); err != nil {
		return err
	}
	return ValidateLiveObjects(conn, readScope, validateLiveObject)
}

func preflightApplyReadScope(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	schemas []string,
) ([]string, error) {
	if requested := schemascope.UniqueNames(schemas); len(requested) > 0 {
		return requested, nil
	}
	// A search-path engine's realm is every schema of the database, which
	// its catalog lists; another engine reads the schemas its URL scope names.
	if described(conn.Info().Dialect).Schemas.Selection == descriptor.SchemaSelectionSearchPath {
		return schemaselection.RealmSchemas(ctx, conn.Info().Dialect, conn.Info().Capabilities, conn)
	}
	return schemascope.ReadNames(ctx, conn.Info(), nil, conn)
}

// placedDesired is the desired schema of an apply with each name it writes
// without a schema placed where the run reads it; see [namingFor].
type placedDesired struct {
	database *schemamodel.Database
	// read is what the desired schema was converted from where the source is a
	// database, and nil for a source that declares its objects.
	read *catalog.Database
	// placedIn is [atlassource.State.PlacedIn].
	placedIn string
	// naming is what the names were placed by.
	naming desiredNaming
	// unqualified holds the tables and sequences the source named without a
	// schema, which [refuseUnqualifiedMoves] reads.
	unqualified unqualifiedNames
}

// loadPlacedDesiredApplySchema loads the desired schema of an apply and places
// its names; see [placedDesired].
func loadPlacedDesiredApplySchema(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts ApplyOptions,
) (placedDesired, error) {
	naming := opts.naming
	if !naming.resolved {
		var err error
		naming, err = resolveDesiredNaming(ctx, conn.Info(), opts.Names.DevSource().String(), opts.DevURL)
		if err != nil {
			return placedDesired{}, err
		}
	}
	loaded, err := loadAndValidateDesiredApplySchema(ctx, conn, opts)
	if err != nil {
		return placedDesired{}, err
	}
	unqualified := unqualifiedNamesOf(loaded.schema)
	desired, err := naming.place(loaded.schema, conn.Info().Dialect)
	if err != nil {
		return placedDesired{}, err
	}
	desired, err = schemaprep.PrepareTableReferences(desired, tablelookup.ConnectionScopeOf(conn.Info()))
	if err != nil {
		return placedDesired{}, &planrefusal.DeclarationError{Err: err}
	}
	// Checked on the placed schema, so a fault names its table as the plan
	// writes it, and ahead of the selection, as every comparing command checks
	// it; see [schemavalidate.CollectTargetColumnReferenceProblems].
	problems, err := schemavalidate.CollectTargetColumnReferenceProblems(opts.Runtime, desired, conn.Info().Dialect)
	if err != nil {
		return placedDesired{}, err
	}
	if len(problems) != 0 {
		return placedDesired{}, &planrefusal.DeclarationError{Err: errors.New(problems[0].String())}
	}
	return placedDesired{database: desired, read: loaded.read, placedIn: loaded.placedIn, naming: naming, unqualified: unqualified}, nil
}

// baselineCurrentState is the read state with what a rehearsal baseline left
// in it taken out: the environment the declaration names, and the starting
// point a rehearsal returns to.
//
// Only a database a rehearsal returns to a starting point reads the
// declaration as a database. An engine whose provider converts observed
// values to desired ones only refuses that conversion, so a plan against any
// other database must not ask for it.
func baselineCurrentState(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts ApplyOptions,
	read *catalog.Database,
	desired *schemamodel.Database,
) (*catalog.Database, error) {
	if err := opts.baseline.RestorePreview(read); err != nil {
		return nil, err
	}
	current := opts.baseline.WithoutEnvironment(read, devclean.DeclaredEnvironment(desired))
	if opts.baseline.StartingPoint() == nil {
		return current, nil
	}
	declared, err := goschematodb.ToDBSchema(ctx, desired, conn.Info().Dialect, opts.Runtime)
	if err != nil {
		return nil, err
	}
	return opts.baseline.WithoutStartingPoint(ctx, current, declared, defaultSchemaOf(conn.Info()), opts.Runtime.Selections())
}

func computeApplyPlan(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts ApplyOptions,
) (applyComputation, error) {
	ctx = opts.Policy.PlanningContext(ctx, opts.Diagnostics)
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return applyComputation{}, err
	}
	if err := validateApplyPlanningInputs(conn, opts); err != nil {
		return applyComputation{}, err
	}
	// Every statement of a realm-scoped plan names its schema, a drop or an
	// alter of an object read from the target as well as a creation the
	// desired schema places; see [namingFor].
	ctx = readscope.Qualified(atlasfilter.ReadScope(ctx, opts.Runtime.Selections(), opts.Exclude, opts.Include))
	allowUnmatched, err := resolveApplyAllowUnmatched(opts)
	if err != nil {
		return applyComputation{}, err
	}

	scope := atlasfilter.Scope{
		Schemas:               opts.Schemas,
		Include:               opts.Include,
		IncludeSource:         opts.IncludeSource,
		Exclude:               opts.Exclude,
		ExcludeSources:        opts.ExcludeSources,
		DefaultSchema:         conn.Info().Schema,
		RealmRelativePatterns: ConnectionIsRealmScoped(conn.Info()),
		Selections:            opts.Runtime.Selections(),
		Dialect:               conn.Info().Dialect,
		NameFolding:           conn.Info().NameFolding,
	}
	placed, err := loadPlacedDesiredApplySchema(ctx, conn, opts)
	if err != nil {
		return applyComputation{}, err
	}
	if opts.forLater {
		opts.snapshot = &planSnapshot{include: opts.Include, exclude: opts.Exclude}
	}
	read, err := applyCurrentState(ctx, conn, opts.Schemas, placed.database, opts.snapshot, opts.Runtime)
	if err != nil {
		return applyComputation{}, err
	}
	placed.database, err = WithCurrentPlacement(placed.database, read.current, placed.placedIn, conn.Info().Dialect)
	if err != nil {
		return applyComputation{}, err
	}
	current, err := baselineCurrentState(ctx, conn, opts, read.current, placed.database)
	if err != nil {
		return applyComputation{}, err
	}
	if err := validateCurrentApplyState(ctx, conn, current, read.readScope, opts); err != nil {
		return applyComputation{}, err
	}
	selectionOpts := opts
	selectionOpts.RefuseUnmatchedExclude = opts.RefuseUnmatchedExclude && !allowUnmatched
	selected, err := selectWithoutHistory(ctx, conn, current, placed, scope, selectionOpts)
	if err != nil {
		return applyComputation{}, err
	}
	current, desired := selected.current, selected.desired
	if opts.snapshot != nil {
		opts.snapshot.keepSelectedSchemas(desired)
	}

	basePlan, err := captureApplyTarget(conn.Info())
	if err != nil {
		return applyComputation{}, err
	}
	computation := applyComputation{
		ApplyPlan:      basePlan,
		current:        current,
		desired:        desired,
		snapshot:       opts.snapshot,
		historyLeftOut: selected.historyLeftOut,
		naming:         placed.naming,
	}
	info := conn.Info()
	info.Capabilities = opts.renderCapabilities(info)
	opts.Policy = opts.Policy.ForDialect(info.Dialect)
	compareOpts, err := applyCompareOptions(ctx, opts, info.Dialect, desired, current)
	if err != nil {
		return applyComputation{}, err
	}
	compared, undecided, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(ctx, conn, desired, current, compareOpts, opts.Runtime)
	if err != nil {
		return applyComputation{}, fmt.Errorf("compare database schema: %w", comparisonRefusal(err))
	}
	// A plan without a drop the selection blocked would not converge, and one
	// with it would remove what the selection keeps; native `schema apply`,
	// `schema plan` and the compatibility `schema apply` all plan here.
	// A database the diff policy keeps has no drop for the selection to block.
	planned, _ := ApplyDiffPolicy(compared, opts.Policy, info.Dialect)
	if err := schemaremoval.RefuseBlocked(planned); err != nil {
		return applyComputation{}, fmt.Errorf("compare database schema: %w", err)
	}
	computation.rehearsed = rehearsedState(current, compared)
	// No statement is planned for a withheld object, so a plan that says
	// nothing about it quietly does less than the desired schema asks for. The
	// wording names neither surface's flags: native `schema apply` and the
	// compatibility one both come through here.
	undecidednote.Report(ctx, opts.Diagnostics, undecided, "the database", "the desired schema")
	// The plan leaves an object of a kind Ptah does not model where it is, so an
	// empty plan says nothing about it.
	unmodelednote.Report(ctx, opts.Diagnostics, "the database", current)
	computation.undecided = undecided
	computation.notPlanned = UndecidedExpressionReasons(compared.UndecidedExpressions)
	if err := opts.Policy.ReviewOtherDialects(opts.Diagnostics, compared, info.Dialect, info.Capabilities); err != nil {
		return applyComputation{}, err
	}
	diff, roundings, err := reviewedApplyDiff(ctx, conn, info, desired, compared, opts, placed)
	if err != nil {
		return applyComputation{}, err
	}
	computation.roundings, computation.roundingRequest = roundings, opts.Policy.ValueRoundingRequest
	computation.roundingAllowed = opts.Policy.AllowValueRounding
	if err := computation.planExecution(ctx, conn, opts, info, compared, diff); err != nil {
		return applyComputation{}, err
	}
	return computation, nil
}

// planExecution renders and checks the schema changes before planning the
// reference rows that will be applied with them.
func (c *applyComputation) planExecution(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts ApplyOptions,
	info catalog.ServerInfo,
	compared, diff *difftypes.SchemaDiff,
) error {
	if err := c.planStatements(ctx, opts, info, compared, diff, c.desired, c.current); err != nil {
		return err
	}
	if opts.forLater && len(diff.Renames) > 0 {
		// Saved plans verify the rendered conversions against the live names
		// before applying any statement. Perform that check before saving a plan
		// that would need to read a name the plan itself establishes.
		if _, err := roundingscan.FromStatements(info.Dialect, c.executedSQL(),
			heldColumns(c.current, info, c.naming.schema), heldDomains(c.current, info)); err != nil {
			return fmt.Errorf("renamed_from: this plan cannot verify the rendered conversions before applying the rename; save the rename and conversion in separate plans: %w", err)
		}
	}
	if opts.roundingsOnly {
		return nil
	}
	// The data stage runs whether or not the schema changed. A release that
	// only edits a reference row changes no DDL, and a planner that returned
	// here would report an empty plan for a change its author made.
	statements, read, err := plannedData(ctx, conn, opts, c.desired, c.current)
	if err != nil {
		return err
	}
	c.dataStatements = statements
	if c.snapshot != nil {
		for _, set := range read {
			c.snapshot.rowSets = append(c.snapshot.rowSets, set.PlanRowSet)
		}
		c.snapshot.rowsFingerprint, err = fingerprintRowReads(read)
	}
	return err
}

// applyCompareOptions is what the comparison of an apply is asked beside the two
// schemas. opts.Policy is the one of dialect.
func applyCompareOptions(
	ctx context.Context,
	opts ApplyOptions,
	dialect string,
	desired *schemamodel.Database,
	current *catalog.Database,
) (*config.CompareOptions, error) {
	// The comparison is told what the diff policy will do to its answer; see
	// [DiffPolicy.CompareOptions].
	compareOpts := opts.Policy.CompareOptions()
	// A plan applied now is written for this server, and a saved plan for a
	// server nobody knows yet, as its statements are; see
	// [config.CompareOptions.PlansForConnectedServer].
	compareOpts.PlansForConnectedServer = !opts.forLater
	withSecretRotation(compareOpts, opts.Policy)
	if err := opts.Policy.RequestReorder(compareOpts); err != nil {
		return nil, err
	}
	if opts.forLater && devdocker.IsURL(opts.DevURL) {
		// A saved plan starts no containers. Leave expression spelling
		// to the target, as for a plan without a dev URL.
		return compareOpts, nil
	}
	return compareOpts, spellGeneratedColumnsOnDev(ctx, opts, dialect, compareOpts, desired, current)
}

// planStatements renders the statements of diff, the comparison after the diff
// policy, into c. A diff with nothing for a plan to say plans none; see
// [enumrebuild.Plans].
func (c *applyComputation) planStatements(
	ctx context.Context,
	opts ApplyOptions,
	info catalog.ServerInfo,
	compared, diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	current *catalog.Database,
) error {
	diagnostics := opts.Diagnostics
	if diagnostics == nil {
		diagnostics = rundiag.Stream(ctx)
	}
	for _, index := range desired.Indexes {
		if omitted, ok := renderdiag.OmittedIndexPredicate(info.Dialect, index.Name, index.Condition); ok {
			c.omissions = append(c.omissions, omitted.ForTarget(info.Dialect))
		}
	}
	if !enumrebuild.Plans(diff) || opts.roundingsOnly && len(c.roundings) == 0 {
		omissionnote.Report(ctx, diagnostics, c.omissions)
		return nil
	}
	// The planner is handed the comparison as it came back, with the
	// kinds the policy skips: it removes the same changes the diff policy
	// removed from diff, and the plan opens with a comment for each of
	// them, as a generated migration does. Every review before this one
	// decided on diff.
	concurrency := concurrentindex.Policy{Create: opts.Policy.ConcurrentIndexCreate, Drop: opts.Policy.ConcurrentIndexDrop}
	drops, policyErr := concurrency.ResolveForTarget(diff, desired, current, info.Dialect, info.Capabilities)
	if policyErr != nil {
		return policyErr
	}
	planOptions := planext.Options{
		Capabilities:         info.Capabilities,
		ConcurrentIndexes:    opts.Policy.ConcurrentIndexCreate,
		OnlineAlter:          opts.Policy.OnlineAlter,
		NotNullLockSafe:      opts.Policy.NotNullLockSafe,
		MaterializedLockSafe: opts.Policy.MaterializedLockSafe,
		Clauses:              opts.Policy.Clauses,

		ConcurrentIndexDropRefs: drops,
		ConcurrentIndexRefs: declaredConcurrentIndexRefs(
			opts.Policy, diff, desired, current, info.Dialect, info.Capabilities,
		),
		OmitNullBackfill:    opts.OmitNullBackfill,
		AllowTableRebuild:   opts.Policy.AllowsTableRebuild(info.Dialect),
		TableRebuildRequest: opts.Policy.TableRebuildRequest,
		RecreateMovedTables: opts.Policy.RecreateMovedTables,
		MovedTablesRequest:  opts.Policy.MovedTablesRequest,
		SkipCheckScan:       opts.Policy.SkipCheckScan,
		SkipChangeKinds:     opts.Policy.SkipChangeKinds,
		Statements:          planstyle.Statements,
		Shape:               opts.Shape,
	}
	plan, err := planner.GenerateSchemaDiffRenderedPlan(
		ctx, opts.Runtime,
		compared, info.Dialect, planOptions,
	)
	if err != nil {
		return fmt.Errorf("generate schema apply operations: %w", err)
	}
	for _, omission := range plan.Result.Omissions {
		if !slices.Contains(c.omissions, omission) {
			c.omissions = append(c.omissions, omission)
		}
	}
	omissionnote.Report(ctx, diagnostics, c.omissions)
	effects := planeffect.Target{
		Current:       current,
		DefaultSchema: defaultSchemaOf(info),
		Semantics:     compared.EffectiveIdentifierSemantics(info.Dialect),
		ViewOptions:   info.Capabilities.Has(capability.ViewOptions),
		// The descriptor says whether a view runs with its definer's or
		// its invoker's privileges, which the comparison reads too.
		ViewSQLSecurity: described(info.Dialect).Comparison.ViewSQLSecurity,
	}
	return c.captureRenderedUnits(ctx, opts.Runtime, info, plan, effects)
}

// reviewedApplyDiff is the comparison after the diff policy, once every review
// that refuses or reports what it holds has read it, and the type changes whose
// stored values the rounding review read.
func reviewedApplyDiff(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	info catalog.ServerInfo,
	desired *schemamodel.Database,
	compared *difftypes.SchemaDiff,
	opts ApplyOptions,
	placed placedDesired,
) (*difftypes.SchemaDiff, []roundingscan.Change, error) {
	diff, omitted := ApplyDiffPolicy(compared, opts.Policy, info.Dialect)
	if err := schemamode.RefuseDrops(opts.Runtime, opts.Policy.UndecidedSchemaObjects, diff, desired); err != nil {
		return nil, nil, err
	}
	if err := reviewApplyDiff(info, desired, diff, omitted, opts, placed); err != nil {
		return nil, nil, err
	}
	roundings, err := reviewRoundedValues(ctx, conn, info.Dialect, diff, opts.Policy)
	if err != nil {
		return nil, nil, err
	}
	return diff, roundings, nil
}

// reviewApplyDiff refuses or reports what diff, the comparison after the diff
// policy, holds before anything is planned from it.
func reviewApplyDiff(
	info catalog.ServerInfo,
	desired *schemamodel.Database,
	diff *difftypes.SchemaDiff,
	omitted []diffpolicy.SkippedChange,
	opts ApplyOptions,
	placed placedDesired,
) error {
	// After the policy, as the warning below: a drop the plan will not run
	// loses no rows.
	if err := refuseUnqualifiedMoves(info, placed.naming, placed.unqualified, diff); err != nil {
		return err
	}
	// After the policy, which deletes the table drops a configuration skips:
	// a drop the plan will not run is not one to warn about.
	if opts.WarnUndescribedSchemas {
		undescribed, err := schemascope.UndescribedRemovals(info, opts.Schemas, desired, diff)
		if err != nil {
			return fmt.Errorf("compare database schema: %w", err)
		}
		schemascope.WarnUndescribed(opts.Diagnostics, undescribed)
	}
	// A skipped object is not a change, so a plan with nothing else to run
	// has no statement to carry its comment; the line goes beside the
	// result instead, so "synced" never stands alone over it. A change the
	// diff policy left out is reported the same way.
	if !diff.HasChanges() {
		ReportOmitted(opts.Diagnostics, omitted)
		reportSkipped(opts.Diagnostics, diff.SkippedFeatures)
	}
	ReportUnmanaged(opts.Diagnostics, diff)
	invalidindex.ReportReplaced(opts.Diagnostics, diff.InvalidIndexesReplaced)
	ReportUnvalidated(opts.Diagnostics, diff.UnvalidatedTarget)
	ReportUndecidedExpressions(opts.Diagnostics, diff.UndecidedExpressions)
	unreadtables.ReportDeclared(opts.Diagnostics, diff.KeptTablesDeclared)
	viewrename.Report(opts.Diagnostics, diff, info.Dialect)
	routineloss.Report(opts.Diagnostics, diff, info.Dialect)
	return nil
}

// reviewRoundedValues refuses a plan that converts a column to a type keeping
// fewer digits after the point while the table holds a value the conversion
// would change, or, where the policy asks for the conversion anyway, warns of
// each such column. It reads diff after the policy, so a change the plan will
// not make reads no row.
//
// It returns the changes it read the rows of, which a saved plan records so
// that applying it reads them again; see [PlanFile.Roundings].
func reviewRoundedValues(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	dialect string,
	diff *difftypes.SchemaDiff,
	policy DiffPolicy,
) ([]roundingscan.Change, error) {
	return roundingscan.Policy{Allowed: policy.AllowValueRounding, Request: policy.ValueRoundingRequest}.
		Review(ctx, conn, roundingscan.Changes(diff, dialect))
}

// renderCapabilities is the capability set the plan's statements are spelled
// for: the session's own, or for a saved plan the default sql_mode's; see
// [ApplyOptions.forLater].
func (opts ApplyOptions) renderCapabilities(info catalog.ServerInfo) capability.Capabilities {
	if opts.forLater {
		return backslashmode.ForLater(info.Capabilities)
	}
	return info.Capabilities
}

// plannedData is the data stage of a plan: the statements that reconcile the
// declared rows, and the row sets they read, or none for a plan computed
// [ApplyOptions.withoutData].
func plannedData(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts ApplyOptions,
	desired *schemamodel.Database,
	current *catalog.Database,
) ([]dataStatement, []planRowRead, error) {
	if opts.withoutData {
		return nil, nil, nil
	}
	missing := protectedtable.WarnUnmatched(opts.Diagnostics, opts.ProtectedTables, desired)
	if opts.UnmatchedProtectedTables != nil {
		opts.UnmatchedProtectedTables(missing)
	}
	return managedDataStatements(ctx, conn, opts.renderCapabilities(conn.Info()), opts.Runtime, desired, current, opts.ProjectRoots,
		protectedtable.New(opts.ProtectedTables))
}

// selectApplyStates checks selectors against both sides before planning. One
// empty side is a create or removal; two empty selections cannot prove agreement.
// A standalone feature object is kept or left out whole by the tables it binds
// on either side, and a selection that would split one is refused.
func selectApplyStates(
	ctx context.Context,
	target schemascope.Target,
	current *catalog.Database,
	desired *schemamodel.Database,
	scope atlasfilter.Scope,
	opts ApplyOptions,
) (*catalog.Database, *schemamodel.Database, error) {
	scoped, err := projectLiveStates(ctx, opts.Runtime, target.Info.Dialect, target, current, desired, scope)
	if err != nil {
		return nil, nil, err
	}
	current, currentReports, currentErr := scoped.current, scoped.currentReports, scoped.currentErr
	desired, desiredReports, desiredErr := scoped.desired, scoped.desiredReports, scoped.desiredErr
	// An --exclude selector that named nothing in the database and nothing in
	// the desired state protected nothing, and apply is the verb that carries
	// the plan out. Refusing is the safe answer there; the opt-in named in the
	// message restores the permissive one. Callers that only compute a plan
	// say so instead.
	unmatched := opts.ExcludeSources.Written(atlasfilter.UnmatchedAcrossStates(currentReports.Exclude, desiredReports.Exclude))
	stored := atlasfilter.StoredSpellings(currentReports.Exclude, desiredReports.Exclude)
	if opts.UnmatchedExclude != nil {
		opts.UnmatchedExclude(opts.ExcludeSources.Ordered(unmatched))
	}
	if opts.RefuseUnmatchedExclude {
		if err := refuseUnmatchedExclude(unmatched, opts.ExcludeSources, stored); err != nil {
			return nil, nil, err
		}
	} else {
		reportUnmatchedExclude(opts.Diagnostics, unmatched, opts.ExcludeSources, stored)
	}
	// An --include selection that matched neither the database nor the desired
	// state leaves nothing to apply. Reported as a synced schema it is a verb
	// claiming success for work it did not do, with the target untouched, so
	// schema apply refuses instead. One empty side is left alone: that is what
	// a pure create or a pure drop looks like.
	if opts.empty == refuseEmpty && emptySelection(currentErr) && emptySelection(desiredErr) {
		return nil, nil, fmt.Errorf(
			"%w; schema apply would change nothing",
			currentErr,
		)
	}
	applyExtensionSupportCoverage(desired, currentReports.Selection, desiredReports.Selection)

	return current, desired, nil
}

func validateApplyPlanningInputs(conn *dbschema.DatabaseConnection, opts ApplyOptions) error {
	if conn == nil {
		return errors.New("schema apply planning requires database connection")
	}
	if len(opts.ToURLs) == 0 && opts.Desired == nil {
		return errors.New("schema apply planning requires desired schema URLs")
	}
	// Resolve this before the desired state is loaded and before the target is
	// read. A malformed value therefore runs nothing and writes nothing.
	return sqlitevirtual.ValidateToggle(conn.Info().Dialect)
}

type scopedApplyStates struct {
	current        *catalog.Database
	desired        *schemamodel.Database
	currentReports atlasfilter.ScopeReports
	desiredReports atlasfilter.ScopeReports
	currentErr     error
	desiredErr     error
}

// projectLiveStates captures the bindings of both sides of a comparison with a
// live read and projects both through scope, once the names scope and desired
// spell are paired with current on target; see [pairedSelection]. An empty
// selection is not an error here: it stays in the result, for the caller that
// can see both sides.
func projectLiveStates(
	ctx context.Context,
	runtime any,
	dialect string,
	target schemascope.Target,
	current *catalog.Database,
	desired *schemamodel.Database,
	scope atlasfilter.Scope,
) (scopedApplyStates, error) {
	selection, err := pairedSelection(ctx, target, scope, current, desired)
	if err != nil {
		return scopedApplyStates{}, err
	}
	scope, desired = selection.scope, selection.desired
	if target.Info.WholeServer {
		if err := requireServerDatabases(desired, scope); err != nil {
			return scopedApplyStates{}, err
		}
	}
	scope.LiveKeys = atlasfilter.KeysOf(current)
	scope.Bindings, err = scopeBindings(ctx, runtime, dialect, selection.identifiers, scope, databaseSide(current), generatedSide(desired))
	if err != nil {
		return scopedApplyStates{}, err
	}
	if scope.ForeignKeyIndexes, err = scopeForeignKeyIndexes(runtime, dialect); err != nil {
		return scopedApplyStates{}, err
	}
	scoped := scopeApplyStates(current, desired, scope)
	if scoped.currentErr != nil && !emptySelection(scoped.currentErr) {
		return scopedApplyStates{}, scoped.currentErr
	}
	if scoped.desiredErr != nil && !emptySelection(scoped.desiredErr) {
		return scopedApplyStates{}, scoped.desiredErr
	}
	return scoped, nil
}

// requireServerDatabases is [schemaprep.RequireServerDatabases] for the desired
// state of a whole server that a positive selection is about to narrow. A
// selection keeps the objects of the databases it names and drops one that
// names no database without a word, so the refusal the comparison gives comes
// too late: with --schemas app, a file that forgets the database of table t is
// planned as the drop of app.t. An object the exclusion leaves out is not asked
// about.
func requireServerDatabases(desired *schemamodel.Database, scope atlasfilter.Scope) error {
	kept, _, err := atlasfilter.ExcludeGeneratedScopeReport(desired, scope)
	if err != nil {
		return err
	}
	return schemaprep.RequireServerDatabases(kept, scope.Dialect)
}

func scopeApplyStates(
	current *catalog.Database,
	desired *schemamodel.Database,
	scope atlasfilter.Scope,
) scopedApplyStates {
	project := func(scope atlasfilter.Scope) scopedApplyStates {
		projectedCurrent, currentReports, currentErr := scopeDatabaseSide(current, scope, "current schema")
		projectedDesired, desiredReports, desiredErr := scopeGeneratedSide(desired, scope, "desired schema")
		pairApplySchemas(current, desired, projectedCurrent, projectedDesired)
		return scopedApplyStates{
			current:        projectedCurrent,
			desired:        projectedDesired,
			currentReports: currentReports,
			desiredReports: desiredReports,
			currentErr:     currentErr,
			desiredErr:     desiredErr,
		}
	}

	result := project(scope)
	if result.currentErr != nil && !emptySelection(result.currentErr) ||
		result.desiredErr != nil && !emptySelection(result.desiredErr) {
		return result
	}
	supportScope, supportChanged := extensionSupportScope(
		scope,
		result.currentReports.Selection,
		result.desiredReports.Selection,
	)
	pairScope, requirementsChanged := requirementScope(supportScope, result.desiredReports.Selection, result.currentReports.Selection)
	if !supportChanged && !requirementsChanged {
		return result
	}
	return project(pairScope)
}

// keepSelectedSchemas records the desired side of pairApplySchemas for
// later reads that have only the target and the plan.
func (s *planSnapshot) keepSelectedSchemas(desired *schemamodel.Database) {
	if len(s.include) > 0 {
		s.scope.supportSchemas = modelSchemaNames(schemaprep.ServerDatabases(desired))
	}
}

// pairApplySchemas keeps a schema on both projected sides of a comparison
// wherever one side's projection kept it and the other side has it; see
// [atlasfilter.PairSchemas].
func pairApplySchemas(
	current *catalog.Database,
	desired *schemamodel.Database,
	projectedCurrent *catalog.Database,
	projectedDesired *schemamodel.Database,
) {
	if current == nil || desired == nil || projectedCurrent == nil || projectedDesired == nil {
		return
	}
	// A desired schema declares a database through an object in it as well as
	// through a schema block, as the comparison reads it.
	currentKept, desiredKept := catalogSchemaNames(projectedCurrent), modelSchemaNames(schemaprep.ServerDatabases(projectedDesired))
	projectedCurrent.Schemas = atlasfilter.PairSchemas(current.Schemas, projectedCurrent.Schemas, desiredKept, catalogSchemaName)
	projectedDesired.Schemas = atlasfilter.PairSchemas(schemaprep.ServerDatabases(desired), projectedDesired.Schemas, currentKept, modelSchemaName)
}

func catalogSchemaName(schema catalog.Schema) string { return schema.Name }

func modelSchemaName(schema schemamodel.Schema) string { return schema.Name }

func modelSchemaNames(schemas []schemamodel.Schema) []string {
	names := make([]string, 0, len(schemas))
	for _, schema := range schemas {
		names = append(names, schema.Name)
	}
	return names
}

func validateCurrentApplyState(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	current *catalog.Database,
	readScope []string,
	opts ApplyOptions,
) error {
	if err := validateCurrentApplySchema(ctx, current, conn.Info().Dialect, opts.ValidateCurrentSchema, opts.Runtime); err != nil {
		return err
	}
	return ValidateLiveObjects(conn, readScope, opts.ValidateLiveObject)
}

func resolveApplyAllowUnmatched(opts ApplyOptions) (bool, error) {
	if !opts.RefuseUnmatchedExclude {
		return false, nil
	}
	return atlasfilter.AllowUnmatchedExclude()
}

func validateCurrentApplySchema(
	ctx context.Context,
	current *catalog.Database,
	dialect string,
	validate func(*schemamodel.Database) error,
	runtime dbschematogo.Runtime,
) error {
	if validate == nil {
		return nil
	}
	// The policy judges the kinds of object the database holds, on the read
	// before the run's selection. A view the read holds no definition of is
	// not the policy's to refuse: the comparison refuses it on the selected
	// read (see [schemadiff.CompareWithDatabase]), where an exclusion that
	// leaves it out is honored. Converted with the views, the read refuses
	// here and an excluded view still fails the run.
	judged := current
	if current != nil && len(current.UnreadViews) > 0 {
		withoutUnread := *current
		withoutUnread.UnreadViews = nil
		judged = &withoutUnread
	}
	desired, err := dbschematogo.ConvertDBSchemaToGoSchema(ctx, judged, dialect, runtime)
	if err != nil {
		return err
	}
	return validate(desired)
}

// applyRead holds the database state and scope used for comparison.
type applyRead struct {
	current   *catalog.Database
	readScope []string
}

func applyCurrentState(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	requested []string,
	desired *schemamodel.Database,
	snapshot *planSnapshot,
	runtime PlanTargetRuntime,
) (applyRead, error) {
	urlScope, err := schemascope.ReadNames(ctx, conn.Info(), nil, conn)
	if err != nil {
		return applyRead{}, fmt.Errorf("read database schema: %w", err)
	}
	// A --schemas name is read as the target holds the schema it names, as
	// [schemascope.ReadNames] reads it.
	requested, err = schemascope.Target{Info: conn.Info(), Names: conn}.SpellAsHeld(ctx, schemascope.UniqueNames(requested), urlScope)
	if err != nil {
		return applyRead{}, fmt.Errorf("read database schema: %w", err)
	}
	readScope, err := schemascope.ComparisonScope(conn.Info(), requested, urlScope, desired)
	if err != nil {
		return applyRead{}, fmt.Errorf("read database schema: %w", err)
	}
	// Capture the verification scope before the comparison read. A plan
	// can also name schemas outside the connection's default scope.
	if snapshot != nil {
		beyond := schemascope.BeyondURL(conn.Info(), urlScope, readScope)
		if err := snapshot.capture(ctx, conn, requested, beyond, runtime); err != nil {
			return applyRead{}, err
		}
	}
	current, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, readScope)
	if err != nil {
		return applyRead{}, fmt.Errorf("read database schema: %w", errorkind.TargetRead(err))
	}
	return applyRead{
		current:   current,
		readScope: readScope,
	}, nil
}

// comparisonRefusal marks a refusal the comparison completed as a refused
// declaration, and returns any other error as it came.
//
// The mark belongs here because this comparison runs after the target was read,
// which is what a refusal code promises. Both types below are raised elsewhere,
// and `schema diff` raises them over two documents with no target at all, so a
// report that read them directly could break that promise. An error the
// comparison could not complete, such as a provider that failed to answer, is
// neither type.
func comparisonRefusal(err error) error {
	_, declaration := errors.AsType[*schemadiff.RefusalError](err)
	_, validation := errors.AsType[*schemavalidation.RefusalError](err)
	if declaration || validation {
		return &planrefusal.DeclarationError{Err: err}
	}
	return err
}

// loadedDesired is a desired schema as its source gave it.
type loadedDesired struct {
	schema *schemamodel.Database
	// read is [placedDesired.read].
	read *catalog.Database
	// placedIn is [placedDesired.placedIn].
	placedIn string
}

// declaredDesired is the result of a source that declares its objects.
func declaredDesired(schema *schemamodel.Database, err error) (loadedDesired, error) {
	return loadedDesired{schema: schema}, err
}

// loadDesiredApplySchema materializes the desired schema for apply planning.
// The resolver accepts local schema files (unchanged pre-resolver behavior),
// database URLs, migration directories replayed on the dev database, and
// env:// references; LocalFilesOnly pins the legacy local-file-only path.
func loadDesiredApplySchema(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts ApplyOptions,
) (loadedDesired, error) {
	if opts.Desired != nil {
		bound, err := valuecontext.Source(ctx, opts.Runtime, conn.Info().Dialect, conn.Info().URL, opts.Desired)
		if err != nil {
			return loadedDesired{}, err
		}
		return declaredDesired(validateDesiredApplySchema(bound, opts.ValidateDesiredSchema))
	}
	// Both the dev database and the target can limit an apply to one schema, and
	// the target's URL is the one this connection was opened from.
	schemaScope, schemaScopeFlag := schemafile.ScopeFromURLs(opts.DevURL, conn.Info().URL, "url")
	if opts.LocalFilesOnly {
		desired, err := schemafile.LoadSources(ctx, localApplySources(opts), schemafile.Options{
			Contexts:              opts.Runtime,
			YAML:                  opts.Runtime.YAML(),
			SQL:                   opts.Runtime.SQL(),
			HCL:                   opts.Runtime.HCL(),
			CoverageVocabulary:    opts.Runtime.CoverageVocabulary(),
			Relations:             featureselect.RelationsOf(opts.Runtime),
			DatabaseURL:           conn.Info().URL,
			Dialect:               conn.Info().Dialect,
			NameFolding:           conn.Info().NameFolding,
			IgnoreUnknownHCLNames: opts.IgnoreUnknownHCLNames,
			SQLTypeNames:          opts.SQLTypeNames,
			ReportIgnored:         opts.Diagnostics,
			SchemaScope:           schemaScope,
			SchemaScopeFlag:       schemaScopeFlag,
			RequestedSchemas:      opts.Schemas,
			UnrequestedSchemas:    opts.UnrequestedSchemas,
			Vars:                  opts.Vars,
		})
		if err != nil {
			return loadedDesired{}, err
		}
		return declaredDesired(validateDesiredApplySchema(desired, opts.ValidateDesiredSchema))
	}
	var set atlassource.Set
	if opts.PreparedTo != nil {
		set = *opts.PreparedTo
	} else {
		var err error
		set, err = atlassource.ClassifySet("--to", opts.ToURLs, opts.ProjectEnv, dbschema.NativeSources(ctx))
		if err != nil {
			return loadedDesired{}, err
		}
	}
	// Before the set is resolved, because a migration directory replays on the
	// dev server as it resolves.
	if err := refuseSQLBesideOneDatabaseOnDevServer(conn.Info(), opts.DevURL, set); err != nil {
		return loadedDesired{}, err
	}
	state, err := set.Resolve(ctx, atlassource.ResolveOptions{
		Runtime:           opts.Runtime,
		DatabaseURL:       conn.Info().URL,
		Dialect:           conn.Info().Dialect,
		NameFolding:       conn.Info().NameFolding,
		DialectSource:     urlname.Flag("--url"),
		DialectFromServer: true,
		// A --to database naming no database is read as the whole server, so
		// that a server applies to a server; against one database it is
		// refused below.
		ServerScope: true,
		DevURL:      opts.DevURL,
		// A --to migration directory replays on the dev database, and the
		// replay resets it first: the dev database must not be the target, or
		// a database --to also names.
		Protected: append(
			[]devlock.Protected{{Conn: conn, Refusal: devURLIsTargetError(opts.Names, replayedMigrationDir)}},
			set.DevProtected()...,
		),
		DevServerDisposable: opts.DevServerDisposable,
		SchemaScope:         schemaScope,
		SchemaScopeFlag:     schemaScopeFlag,
		RequestedSchemas:    opts.Schemas,
		UnrequestedSchemas:  opts.UnrequestedSchemas,
		CurrentSchema:       OneCurrentSchema(conn.Info()),
		CurrentServer:       new(conn.Info()),
		CurrentPath: func(ctx context.Context) ([]string, error) {
			return schemastate.SearchedPath(ctx, conn)
		},
		// A --to database, or a directory replayed on the dev database,
		// refuses the views its read holds no definition of as it becomes the
		// desired schema; one the run leaves out is not the run's to refuse.
		Include:                   opts.Include,
		Exclude:                   opts.Exclude,
		IgnoreUnknownHCLNames:     opts.IgnoreUnknownHCLNames,
		SQLTypeNames:              opts.SQLTypeNames,
		ReportIgnored:             opts.Diagnostics,
		Vars:                      opts.Vars,
		ValidateSchema:            opts.ValidateDesiredSchema,
		ValidateInspectedSchema:   opts.ValidateCurrentSchema,
		ValidateInspectedDatabase: LiveDatabaseValidator(opts.ValidateLiveObject),
		ValidateMigrationSource:   opts.ValidateMigrationSource,
		ValidateLocalSchemaSource: opts.ValidateLocalSchemaSource,
	})
	if err != nil {
		return loadedDesired{}, err
	}
	if err := refuseServerScopeMismatch(connectionSide(conn.Info()), stateSide(state)); err != nil {
		return loadedDesired{}, err
	}
	if state.NamesThere != nil {
		held, err := schemastate.NamesSearchedBy(ctx, conn)
		if err != nil {
			return loadedDesired{}, err
		}
		if err := schemastate.RefuseHiddenNames(state.NamesThere, held); err != nil {
			return loadedDesired{}, err
		}
	}
	state, err = PlaceInCurrentScope(conn.Info(), state)
	if err != nil {
		return loadedDesired{}, err
	}
	if !state.Environment.IsZero() {
		held, err := targetEnvironment(ctx, conn)
		if err != nil {
			return loadedDesired{}, err
		}
		// A directory replayed on the dev database reads back that
		// database's own extensions and publications too. One the target
		// lacks is not the directory's to create there.
		state = state.WithoutEnvironment(held)
	}
	if state.EnvironmentState != nil {
		// So is a docker block's starting point: what the target holds of it
		// matches, and the rest is not the directory's to create there.
		target, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, catalogSchemaNames(state.EnvironmentState))
		if err != nil {
			return loadedDesired{}, fmt.Errorf("read target schema: %w", err)
		}
		state, err = state.WithoutStartingPoint(ctx, atlassource.State{DB: target}, conn.Info().Dialect, opts.Runtime)
		if err != nil {
			return loadedDesired{}, err
		}
	}
	loaded := loadedDesired{schema: state.Schema, placedIn: state.PlacedIn}
	if state.Kind == atlassource.KindDatabase {
		loaded.read = state.DB
	}
	return loaded, nil
}

// catalogSchemaNames returns the names of the schemas database holds.
func catalogSchemaNames(database *catalog.Database) []string {
	names := make([]string, 0, len(database.Schemas))
	for _, schema := range database.Schemas {
		names = append(names, schema.Name)
	}
	return names
}

// extensionInstaller is the writer that names the extensions its database
// holds.
type extensionInstaller interface {
	InstalledExtensions(context.Context) ([]string, error)
}

// installedExtensionNames is the set of extensions conn's database holds, or
// none on a dialect without extensions.
func targetEnvironment(ctx context.Context, conn *dbschema.DatabaseConnection) (devclean.Environment, error) {
	var held devclean.Environment
	if lister, ok := conn.SchemaWriter().(extensionInstaller); ok {
		installed, err := lister.InstalledExtensions(ctx)
		if err != nil {
			return devclean.Environment{}, fmt.Errorf("read the target's extensions: %w", err)
		}
		held.Extensions = installed
	}
	if lister, ok := conn.SchemaWriter().(artifactLister); ok {
		artifacts, err := lister.DatabaseScopedArtifacts(ctx)
		if err != nil {
			return devclean.Environment{}, fmt.Errorf("read the target's publications: %w", err)
		}
		for _, artifact := range artifacts {
			if artifact.Kind == "publication" {
				held.Publications = append(held.Publications, artifact.Name)
			}
		}
	}
	return held, nil
}

// artifactLister is a writer that lists the database-scoped objects its
// database holds, publications among them.
type artifactLister interface {
	DatabaseScopedArtifacts(context.Context) ([]dbreset.Object, error)
}

// localApplySources is the desired state of the LocalFilesOnly path, as
// sources rather than URLs.
//
// ToSources wins when the caller supplied it, because it is the same list with
// each source's atlas.hcl variable scope attached; ToURLs is the fallback for
// every caller that never had a project file. The two are never merged: a
// caller that knows about scopes hands over the whole list.
func localApplySources(opts ApplyOptions) []schemafile.Source {
	if len(opts.ToSources) > 0 {
		return opts.ToSources
	}
	sources := make([]schemafile.Source, 0, len(opts.ToURLs))
	for _, rawURL := range opts.ToURLs {
		sources = append(sources, schemafile.Source{URL: rawURL})
	}
	return sources
}

func loadAndValidateDesiredApplySchema(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts ApplyOptions,
) (loadedDesired, error) {
	loaded, err := loadDesiredApplySchema(ctx, conn, opts)
	if _, mismatch := errors.AsType[*ServerScopeMismatchError](err); mismatch {
		return loadedDesired{}, err
	}
	if err != nil {
		return loadedDesired{}, fmt.Errorf("load --to schema: %w", err)
	}
	if err := schemascope.RefuseOutsideTargetDatabase(conn.Info(), loaded.schema); err != nil {
		return loadedDesired{}, err
	}
	if err := pgsystemschema.ValidateDeclaredPostgresSystemSchemas(
		conn.Info().Dialect,
		loaded.schema.Schemas,
	); err != nil {
		return loadedDesired{}, fmt.Errorf("validate --to schema: %w", err)
	}
	return loaded, nil
}

// desiredApplySet classifies the --to sources the way the load will, for a
// refusal that has to be decided before anything is contacted. A source the
// load would refuse classifies as nothing, and the load reports it.
func desiredApplySet(ctx context.Context, opts ApplyRuntimeOptions) atlassource.Set {
	if opts.PreparedTo != nil {
		return *opts.PreparedTo
	}
	if opts.Desired != nil {
		return atlassource.Set{}
	}
	set, err := atlassource.ClassifySet("--to", opts.ToURLs, opts.ProjectEnv, dbschema.NativeSources(ctx))
	if err != nil {
		return atlassource.Set{}
	}
	return set
}

// PrepareApply validates Atlas schema apply runtime inputs and builds the
// executable apply plan for the already-open target database connection.
func PrepareApply(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts ApplyRuntimeOptions,
) (ApplyRuntimePlan, error) {
	if conn == nil {
		return ApplyRuntimePlan{}, errors.New("schema apply requires database connection")
	}
	if err := providerurl.ValidateDialectMatch(ctx, opts.DevURL, conn.Info().Dialect, opts.Names); err != nil {
		return ApplyRuntimePlan{}, err
	}
	if err := RefuseServerDevDatabase(ctx, conn.Info(), opts.DevURL, desiredApplySet(ctx, opts), opts.Runtime.HCL()); err != nil {
		return ApplyRuntimePlan{}, err
	}

	planning := ApplyOptions{
		Runtime:                   opts.Runtime,
		Shape:                     opts.Shape,
		ProjectRoots:              opts.ProjectRoots,
		ToURLs:                    opts.ToURLs,
		Exclude:                   opts.Exclude,
		ExcludeSources:            opts.ExcludeSources,
		HistoryTables:             opts.HistoryTables,
		Schemas:                   opts.Schemas,
		Include:                   opts.Include,
		IncludeSource:             opts.IncludeSource,
		Policy:                    opts.Policy,
		ProtectedTables:           opts.ProtectedTables,
		UnmatchedProtectedTables:  opts.UnmatchedProtectedTables,
		DevURL:                    opts.DevURL,
		Names:                     opts.Names,
		DevServerDisposable:       opts.DevServerDisposable,
		ProjectEnv:                opts.ProjectEnv,
		PreparedTo:                opts.PreparedTo,
		Desired:                   opts.Desired,
		ValidateDesiredSchema:     opts.ValidateDesiredSchema,
		ValidateCurrentSchema:     opts.ValidateCurrentSchema,
		ValidateLiveObject:        opts.ValidateLiveObject,
		ValidateMigrationSource:   opts.ValidateMigrationSource,
		ValidateLocalSchemaSource: opts.ValidateLocalSchemaSource,
		OmitNullBackfill:          opts.OmitNullBackfill,

		Diagnostics:            opts.Diagnostics,
		WarnUndescribedSchemas: opts.WarnUndescribedSchemas,
		RefuseUnmatchedExclude: true,
		IgnoreUnknownHCLNames:  opts.IgnoreUnknownHCLNames,
		SQLTypeNames:           opts.SQLTypeNames,
		UnrequestedSchemas:     opts.UnrequestedSchemas,
		Vars:                   opts.Vars,
	}
	naming, err := resolveDesiredNaming(ctx, conn.Info(), opts.Names.DevSource().String(), opts.DevURL)
	if err != nil {
		return ApplyRuntimePlan{}, err
	}
	planning.naming = naming
	if opts.RecheckTarget {
		planning.snapshot = &planSnapshot{include: opts.Include, exclude: opts.Exclude}
	}
	computation, err := computeApplyPlan(ctx, conn, planning)
	if err != nil {
		return ApplyRuntimePlan{}, err
	}
	if err := refuseOnlineAlterInOneTransaction(opts.Policy, opts.TxMode, conn.Info().Dialect); err != nil {
		return ApplyRuntimePlan{}, err
	}
	passwords, err := rolepassword.Declared(computation.desired)
	if err != nil {
		return ApplyRuntimePlan{}, err
	}
	// A rehearsal plans against its own database. It cannot replace the
	// state the operator is about to confirm on this connection.
	planning.snapshot = nil
	return ApplyRuntimePlan{
		snapshot:  computation.snapshot,
		passwords: passwords,
		runtime:   opts.Runtime,
		plan:      computation.executionPlan(),
		dryRun:    opts.DryRun,
		conn:      conn,
		txMode:    opts.TxMode,
		current:   computation.rehearsed,
		placed:    computation.naming.schema,
		seed:      newRehearsalSeed(conn.Info(), opts.Runtime.Selections(), planning.Schemas, planning.Include, slices.Concat(planning.Exclude, computation.historyLeftOut)),
		undecided: computation.undecided, notPlanned: computation.notPlanned,
		rehearsal: nativeRehearsal{
			planning:   planning,
			desiredFor: opts.DesiredFor,
			schema:     computation.ApplyPlan,
			data:       computation.dataStatements,
		},
	}, nil
}

// refuseOnlineAlterInOneTransaction refuses an online apply whose statements
// would share a transaction on the PostgreSQL family.
//
// The pair this policy generates -- ADD CONSTRAINT ... NOT VALID and the
// VALIDATE CONSTRAINT that completes it -- buys its weaker lock only when the
// two statements commit separately. In one transaction the ACCESS EXCLUSIVE
// lock the addition takes is held to commit, so the validation's scan runs
// behind it and writers wait for the whole scan: the apply would do more work
// than the plain statement and block for just as long.
//
// Refused rather than silently downgraded, because the policy is a promise
// about what the apply does to a live database and an apply that quietly did
// not keep it is the outcome the policy exists to prevent.
func refuseOnlineAlterInOneTransaction(
	policy DiffPolicy,
	txMode migrator.MigrationTxMode,
	dialect string,
) error {
	online := policy.OnlineAlter || policy.ForDialect(dialect).NotNullLockSafe
	if !online || described(dialect).OnlineAlter != descriptor.OnlineAlterNotValid {
		return nil
	}
	if txMode == migrator.MigrationTxModeNone {
		return nil
	}
	return fmt.Errorf(
		"online alter needs each statement to commit on its own on %s: a constraint added NOT VALID "+
			"and validated in the same transaction holds the addition's ACCESS EXCLUSIVE lock through "+
			"the validation scan. Apply with --tx-mode none, or turn diff.online_alter off",
		dialect,
	)
}

func validateDesiredApplySchema(
	desired *schemamodel.Database,
	validator func(*schemamodel.Database) error,
) (*schemamodel.Database, error) {
	if validator != nil {
		if err := validator(desired); err != nil {
			return nil, err
		}
	}
	return desired, nil
}

// RecheckTarget checks the state captured for an interactive apply.
// Pass the statements the operator reviewed, including any edits. A nil
// slice uses the plan's own SQL alongside any native operations.
func (p ApplyRuntimePlan) RecheckTarget(ctx context.Context, reviewed []string) error {
	if p.snapshot == nil {
		return errors.New("schema apply did not capture the starting state for confirmation")
	}
	if reviewed == nil {
		reviewed = p.plan.executedSQL()
	}
	statements := make([]PlanStatement, len(reviewed))
	for i, statement := range reviewed {
		statements[i].SQL = statement
	}
	_, err := p.snapshot.verify(ctx, p.conn, statements, p.runtime)
	return err
}

func (p ApplyRuntimePlan) HasChanges() bool {
	return p.plan.HasChanges()
}

func (p ApplyRuntimePlan) SQL() (string, error) {
	return p.plan.SQL()
}

// NamedSQL is [ApplyPlan.NamedSQL].
func (p ApplyRuntimePlan) NamedSQL() (string, error) {
	return p.plan.NamedSQL()
}

// Comments is [ApplyPlan.Comments].
func (p ApplyRuntimePlan) Comments() []string {
	return p.plan.Comments()
}

// ExplainingLines is [ApplyPlan.ExplainingLines].
func (p ApplyRuntimePlan) ExplainingLines() []int {
	return p.plan.ExplainingLines()
}

func (p ApplyRuntimePlan) Statements() ([]string, error) {
	return p.plan.Statements()
}

// Undecided returns the declared objects the comparison withheld: the read of
// the target did not describe their kind, so nothing checked whether they
// exist, and no statement in the plan creates them. They are sorted by kind and
// then name. A plan with no statements and a non-empty Undecided has not shown
// that the target matches the desired schema.
func (p ApplyRuntimePlan) Undecided() schemadiff.Diagnostics {
	return p.undecided.Clone()
}

// NotPlanned says of each index and generated column whose expression the
// comparison could not decide why the plan holds no statement for it
// ([UndecidedExpressionReasons]).
func (p ApplyRuntimePlan) NotPlanned() []string {
	return slices.Clone(p.notPlanned)
}

// Units returns the complete prepared batch with independent native payloads.
func (p ApplyRuntimePlan) Units() ([]renderer.Fragment, error) { return p.plan.Units() }

// Assessments judges the captured execution units without another rendering
// pass. Owner facts remain aligned with managed-data operations and SQL.
func (p ApplyRuntimePlan) Assessments(ctx context.Context, runtime safety.Runtime) ([]safety.StatementAssessment, error) {
	if p.conn == nil {
		return nil, errors.New("schema apply assessment requires database connection")
	}
	assessments, err := safety.AssessUnits(ctx, runtime, p.conn.Info().Dialect, p.plan.units, p.plan.owned)
	if err == nil {
		rebuildrating.Refine(p.conn.Info().Dialect, p.current, assessments)
	}
	return assessments, err
}

// HasNativeUnits reports whether SQL projection would discard an operation.
func (p ApplyRuntimePlan) HasNativeUnits() bool {
	return slices.ContainsFunc(p.plan.units, func(unit renderer.Fragment) bool { return unit.Native != nil })
}

// HasInputReferences reports whether the captured plan approves inputs whose
// references must remain attached to their execution units.
func (p ApplyRuntimePlan) HasInputReferences() bool {
	return slices.ContainsFunc(p.plan.units, func(unit renderer.Fragment) bool { return len(unit.Inputs) != 0 })
}

// Preflight checks the complete captured batch and its transaction requirements
// without opening a transaction or writing to the database.
func (p ApplyRuntimePlan) Preflight(ctx context.Context) error {
	return p.plan.Preflight(ctx, p.conn, p.txMode)
}

// Execute applies the prepared operations under the captured transaction mode.
// Dry runs validate the whole batch without changing the database.
func (p ApplyRuntimePlan) Execute(ctx context.Context) error {
	ctx = rolepassword.With(ctx, p.passwords)
	if err := p.Preflight(ctx); err != nil {
		return err
	}
	if !p.HasChanges() || p.dryRun {
		return nil
	}
	p.conn.SchemaWriter().SetDryRun(false)
	return p.plan.Execute(ctx, p.conn, p.txMode)
}

func ApplySQL(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	txMode migrator.MigrationTxMode,
	sqlText string,
) error {
	if conn == nil {
		return errors.New("schema apply execution requires database connection")
	}

	return applyStatements(ctx, conn, txMode, SplitApplyStatements(sqlText, conn.Info()))
}

// ApplyStatements executes an already-split ordered statement list under
// txMode. Callers that verified a specific statement list must execute that
// same list instead of re-splitting SQL text, so what was checked is what
// runs.
func ApplyStatements(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	txMode migrator.MigrationTxMode,
	statements []string,
) error {
	if conn == nil {
		return errors.New("schema apply execution requires database connection")
	}

	return applyStatements(ctx, conn, txMode, statements)
}

// applyStatements executes the ordered statements on conn under txMode. It is
// shared by the target apply and the dev database simulation, so both run the
// exact same ordered plan through the same execution path.
func applyStatements(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	txMode migrator.MigrationTxMode,
	statements []string,
) error {
	return applyStatementsRescanned(ctx, conn, txMode, statements, roundingscan.Rescan{})
}

// applyStatementsRescanned is [applyStatements] with the last read of the rows
// of the statements' value-changing column type changes; see [applyUnits].
func applyStatementsRescanned(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	txMode migrator.MigrationTxMode,
	statements []string,
	rescan roundingscan.Rescan,
) error {
	executable, positions := executableStatements(statements, conn.Info().Dialect)
	if err := applyUnits(ctx, conn, txMode, renderer.SQLFragments(executable), rescan); err != nil {
		return &listedStatementsError{err: err, positions: positions, total: len(statements)}
	}
	return nil
}

// executableStatements returns the statements that hold something to send, and
// the 1-based position of each among the statements it was given. A plan file
// written by hand can list a statement that holds only comments.
func executableStatements(statements []string, dialect string) ([]string, []int) {
	filtered := make([]string, 0, len(statements))
	positions := make([]int, 0, len(statements))
	for i, statement := range statements {
		if strings.TrimSpace(sqlutil.StripCommentsForDialect(statement, dialect)) != "" {
			filtered = append(filtered, statement)
			positions = append(positions, i+1)
		}
	}
	return filtered, positions
}

// listedStatementsError is a failure of a run over the list of statements it was
// given, some of which it may have left out because they hold only comments. The
// report lists every statement, so a position it gives has to count them. It adds
// nothing to the message.
type listedStatementsError struct {
	err       error
	positions []int
	total     int
}

func (e *listedStatementsError) Error() string { return e.err.Error() }

func (e *listedStatementsError) Unwrap() error { return e.err }

// position is the position among the listed statements of the statement at the
// 1-based position executed among the ones that ran. Zero names no statement.
func (e *listedStatementsError) position(executed int) int {
	if executed < 1 || executed > len(e.positions) {
		return 0
	}
	return e.positions[executed-1]
}

// SplitApplyStatements cuts SQL text a session runs, such as the plan an
// --edit returned, into the statements that session receives, without their
// comments. info is the session: one whose sql_mode names NO_BACKSLASH_ESCAPES
// reads a backslash in a string as the character, so the text is cut and its
// comments found as that session reads them. Read with the default rule,
// `'a\'; DROP TABLE t; -- '` would be one statement holding a string, and the
// DROP would reach the server without passing a gate that reads statements.
func SplitApplyStatements(sqlText string, info catalog.ServerInfo) []string {
	statements := sqlutil.SplitSQLStatementsForSession(sqlText, info.Dialect, info.Capabilities)
	filtered := statements[:0]
	for _, stmt := range statements {
		stmt = strings.TrimSpace(sqlutil.StripCommentsForSession(stmt, info.Dialect, info.Capabilities))
		if stmt != "" {
			filtered = append(filtered, stmt)
		}
	}
	return filtered
}

// FormatMigrationSQL writes statements as one script of dialect, which
// [SplitApplyStatements] cuts back into the same statements. For SQL Server a
// GO line ends the batch of each statement: without it a procedure whose body
// is not one BEGIN ... END block would take the statement after it into its
// body ([sqlutil.VerifyRoutineBodiesEnd]).
func FormatMigrationSQL(dialect string, statements []string) string {
	var out strings.Builder
	for _, stmt := range statements {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		stmt = strings.TrimSuffix(stmt, ";")
		out.WriteString(stmt)
		out.WriteString(sqlscript.Terminator(stmt))
		out.WriteString(sqlscript.BatchEnd(dialect, stmt))
		out.WriteString("\n")
	}
	return out.String()
}

func executeApplyStatements(ctx context.Context, executor catalog.SchemaExecutor, statements []string) error {
	for i, stmt := range statements {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		err := checkStatement(ctx, executor, stmt)
		if err == nil {
			dispatchwitness.Sending(ctx)
			err = executor.ExecuteSQL(ctx, stmt)
		}
		if err != nil {
			return statementFailure(stmt, i, len(statements), err)
		}
	}
	return nil
}

// statementChecker is an executor that can refuse a statement without sending
// it, the way its ExecuteSQL would before anything reached the server.
type statementChecker interface {
	CheckStatement(ctx context.Context, statement string) error
}

// CheckApplyStatements answers whether a run of the statements would stop at one of
// them before sending it, in the words the run would use, and sends nothing. A dry
// run asks it because it never reaches the executor that asks for itself. ctx carries
// what the statements read, as the run's own does.
func CheckApplyStatements(ctx context.Context, conn *dbschema.DatabaseConnection, statements []string) error {
	if conn == nil {
		return errors.New("schema apply execution requires database connection")
	}
	for i, stmt := range statements {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		if err := checkStatement(ctx, conn.Writer(), stmt); err != nil {
			return statementFailure(stmt, i, len(statements), err)
		}
	}
	return refuseMissingOwners(ctx, conn, statements)
}

// statementFailure is the error of the statement at index i of total.
func statementFailure(stmt string, i, total int, err error) error {
	return &migrator.MigrationExecutionError{
		Err:            fmt.Errorf("failed to execute SQL statement: %w", err),
		Statement:      stmt,
		StatementIndex: i + 1,
		Total:          total,
	}
}

// checkStatement asks an executor that can answer whether it would refuse stmt
// before sending it, so a refusal of the first statement does not read as a run
// that reached the database.
func checkStatement(ctx context.Context, executor catalog.SchemaExecutor, stmt string) error {
	if checked, ok := executor.(statementChecker); ok {
		return checked.CheckStatement(ctx, stmt)
	}
	return nil
}

// reportSkipped writes one line for each object the comparison left out
// because the target does not serve its model and its owner skips it there,
// as a plan writes it.
// spellGeneratedColumnsOnDev asks the dev database devURL names how it stores
// each declared generated column the current state also holds, and puts the
// answers it resolved in opts. The comparison then asks the target only about
// the columns the dev server refused, so a target role without the TEMP
// privilege needs it only for those. The dev server is asked first because it
// is the database a run may create objects in; the probe there carries the
// current table's column types, so a type only the target has, such as an
// enum, is refused on the dev server and asked of the target.
//
// Nothing is asked without a dev URL, on a dialect whose server is not asked
// how it stores a generated expression, or when the desired state declares no
// generated column.
func spellGeneratedColumnsOnDev(
	ctx context.Context,
	apply ApplyOptions,
	dialect string,
	opts *config.CompareOptions,
	desired *schemamodel.Database,
	current *catalog.Database,
) error {
	if strings.TrimSpace(apply.DevURL) == "" || !dbexprprobe.SpellsGeneratedColumns(dialect) || desired == nil ||
		!slices.ContainsFunc(desired.Fields, func(field schemamodel.Field) bool { return strings.TrimSpace(field.GeneratedExpression) != "" }) {
		return nil
	}
	devURL, release, err := devdocker.Resolve(ctx, apply.DevURL, devdocker.Options{
		DeclaredDisposable: apply.DevServerDisposable,
	})
	if err != nil {
		return fmt.Errorf("resolve %s: %w", apply.Names.DevSource(), err)
	}
	defer release()
	dev, err := dbschema.ConnectToDatabase(ctx, devURL)
	if err != nil {
		return fmt.Errorf("connect to %s: %w", apply.Names.DevSource(), err)
	}
	defer dbschema.CloseAndWarn(dev)
	// A column the dev database refused is left out of the options, so the
	// comparison asks the target about it and warns if the target refuses too.
	answers, _, err := schemadiff.ResolveGeneratedExpressions(ctx, dev, desired, current)
	if err != nil {
		return err
	}
	for key, answer := range answers {
		if !answer.Resolved {
			continue
		}
		if opts.GeneratedExpressions == nil {
			opts.GeneratedExpressions = make(map[string]config.GeneratedExpression, len(answers))
		}
		if _, held := opts.GeneratedExpressions[key]; !held {
			opts.GeneratedExpressions[key] = answer
		}
	}
	return nil
}

// ReportUnmanagedOwnerPrivileges writes one line for each declared object whose
// owner lacks privileges PostgreSQL gives an owner by default, which the desired
// state does not manage. Ptah plans nothing for them, and the line keeps a
// synced result from reading as if the owner held them (stokaro/ptah#5765).
func ReportUnmanagedOwnerPrivileges(diagnostics io.Writer, deviations []difftypes.OwnerPrivilegeDeviation) {
	if diagnostics == nil {
		return
	}
	for _, deviation := range deviations {
		_, _ = fmt.Fprintln(diagnostics, "UNMANAGED: "+deviation.Note())
	}
}

// ReportUnmanagedFeatures writes one line for each feature object the database
// holds that the desired state does not manage. Ptah plans nothing for them,
// and the line keeps a synced result from reading as if the schema described
// them.
func ReportUnmanagedFeatures(diagnostics io.Writer, objects []schemaext.UnmanagedObject) {
	if diagnostics == nil {
		return
	}
	for _, object := range objects {
		_, _ = fmt.Fprintln(diagnostics, "UNMANAGED: "+object.Note())
	}
}

// ReportUnvalidated writes one line when a comparison took the desired state
// without its engine's check of the declaration as a whole, because the
// engine of target offers no schema validation service; see
// [difftypes.SchemaDiff.UnvalidatedTarget]. An empty target writes nothing.
// The line keeps a plan from reading as checked by the engine when only each
// declared value was.
func ReportUnvalidated(diagnostics io.Writer, target string) {
	if diagnostics == nil || target == "" {
		return
	}
	_, _ = fmt.Fprintf(diagnostics, "warning: the %s engine offers no schema validation, so nothing checked the declaration "+
		"as a whole before planning; the engine refuses an object it cannot hold only when the plan runs\n", target)
}

// UndecidedExpressionReasons says of each of objects, in order, why nothing is
// planned for it, as a report lists it under not_planned.
func UndecidedExpressionReasons(objects []difftypes.UndecidedExpression) []string {
	var reasons []string
	for _, object := range objects {
		reasons = append(reasons, object.String()+" has an expression that could not be compared: the server stores its own spelling of it, "+
			"and the declared text does not say whether it is another expression")
	}
	return reasons
}

// ReportUndecidedExpressions writes one line that names the generated columns
// and the indexes whose expression a comparison could not decide
// ([difftypes.SchemaDiff.UndecidedExpressions]), so that a synced result does
// not read as if the expressions agreed. Without one it writes nothing.
func ReportUndecidedExpressions(diagnostics io.Writer, objects []difftypes.UndecidedExpression) {
	if diagnostics == nil || len(objects) == 0 {
		return
	}
	names := make([]string, 0, len(objects))
	for _, object := range objects {
		names = append(names, object.String())
	}
	_, _ = fmt.Fprintf(diagnostics, "warning: expression not compared: %s; the server stores its own spelling of an expression, so the declared one "+
		"may differ from the one it holds; declare the expression as `ptah schema inspect` prints it, or, for a generated column, "+
		"give `ptah schema compare` a dev database to ask\n", strings.Join(names, ", "))
}

// ReportUnmanagedRoleMemberships writes one line for each membership between
// two declared roles whose member states no membership. Ptah plans nothing for
// them, so a role whose member_of was deleted keeps every membership it held,
// and the line says so beside a result that would otherwise read as synced.
//
// The line names both ways to state a membership, member_of and a SQL schema
// file's `GRANT role TO member`, because the comparison does not know which
// source declared the role. Only member_of can state that a role belongs to
// no role, and the line says that a SQL schema file has no statement for it.
func ReportUnmanagedRoleMemberships(diagnostics io.Writer, memberships []difftypes.RoleMembershipRef) {
	if diagnostics == nil {
		return
	}
	for _, membership := range memberships {
		_, _ = fmt.Fprintf(diagnostics,
			"UNMANAGED: role %q is a member of the declared role %q, and its declaration states no membership, "+
				"so the plan keeps the membership; to manage its memberships, state member_of on %q, "+
				"or in a SQL schema file GRANT %s TO %s; an empty member_of list revokes them all, "+
				"which a SQL schema file cannot state\n",
			membership.Member, membership.Role, membership.Member, membership.Role, membership.Member)
	}
}

// ReportUnmanagedDenies writes one line for each SQL Server DENY the database
// holds and the desired state does not declare. A comparison with a schema
// revokes no DENY, and the line says so beside a result that would otherwise
// read as synced to someone who took the DENY out of a schema file. It says
// the plan does not revoke the DENY rather than that the row stays: a DENY
// the plan adds on the whole object takes the row of a column DENY of the same
// permission, and the column stays denied through it.
func ReportUnmanagedDenies(diagnostics io.Writer, denies []difftypes.GrantRef) {
	if diagnostics == nil {
		return
	}
	for _, denied := range denies {
		_, _ = fmt.Fprintf(diagnostics,
			"UNMANAGED: the database denies %s on %s to %q, and the schema does not declare the DENY, "+
				"so the plan does not revoke it; declare it to manage it, or revoke it by hand\n",
			denied.Privilege, deniedTarget(denied), denied.Role)
	}
}

// ReportRollbackUnmanagedDenies writes one line for each SQL Server DENY the
// database holds that a rollback derived from the schema difference leaves in
// place: one the target version does not declare. The replay that builds the
// target version cannot tell which of them a rolled-back migration added, so
// the lines name every such DENY, whoever added it, and say so. The rollback
// cannot give back a grant such a DENY took the place of either, since neither
// side of the comparison holds it.
func ReportRollbackUnmanagedDenies(diagnostics io.Writer, denies []difftypes.GrantRef) {
	if diagnostics == nil {
		return
	}
	for _, denied := range denies {
		_, _ = fmt.Fprintf(diagnostics,
			"UNMANAGED: the database denies %s on %s to %q, and the target version does not declare the DENY, "+
				"so the derived rollback leaves it and cannot give back a grant it replaced; this lists every such DENY, "+
				"not only the ones the rolled-back migrations added, so revoke it by hand if one of them added it\n",
			denied.Privilege, deniedTarget(denied), denied.Role)
	}
}

// deniedTarget names the securable of a DENY in a diagnostic line: its object
// type and name, and the column in parentheses for a DENY on one.
func deniedTarget(denied difftypes.GrantRef) string {
	target := denied.ObjectType + " " + denied.ObjectName
	if denied.Column != "" {
		target += " (" + denied.Column + ")"
	}
	return target
}

func reportSkipped(diagnostics io.Writer, skipped []schemaext.SkippedObject) {
	if diagnostics == nil {
		return
	}
	for _, object := range skipped {
		_, _ = fmt.Fprintln(diagnostics, strings.ToUpper(object.Target)+": "+object.Note())
	}
}

func (c applyComputation) executionPlan() ApplyPlan {
	plan := c.ApplyPlan
	plan.units, plan.transactions, plan.owned = c.executionUnits(), c.executionTransactions(), c.executionAssessments()
	plan.annotations = c.executionAnnotations()
	plan.texts = c.executionTexts()
	plan.changes, plan.explaining = c.executionChanges()
	plan.effects = c.executionEffects()
	plan.roundings, plan.roundingRequest, plan.roundingAllowed = c.roundings, c.roundingRequest, c.roundingAllowed
	return plan
}

// executionEffects aligns the effects with executionUnits: a data statement
// writes rows and is not described.
func (c applyComputation) executionEffects() [][]planeffect.Effect {
	if len(c.effects) == 0 {
		return nil
	}
	return slices.Insert(slices.Clone(c.effects), c.dataIndex(), make([][]planeffect.Effect, len(c.dataStatements))...)
}

// executionChanges aligns the change names, and the explaining comment lines
// of each, with executionUnits: a data statement names no change and opens with
// no explanation.
func (c applyComputation) executionChanges() ([]string, []int) {
	if len(c.changes) == 0 {
		return nil, nil
	}
	explaining := c.ExplainingLines()
	return slices.Insert(slices.Clone(c.changes), c.dataIndex(), make([]string, len(c.dataStatements))...),
		slices.Insert(explaining, c.dataIndex(), make([]int, len(c.dataStatements))...)
}

// executionTexts aligns the native units' texts with executionUnits: the
// data statements are SQL and have none.
func (c applyComputation) executionTexts() []string {
	if len(c.texts) == 0 {
		return nil
	}
	return slices.Insert(slices.Clone(c.texts), c.dataIndex(), make([]string, len(c.dataStatements))...)
}

// ReportUnmanaged names every retained object or privilege for which the
// comparison intentionally produces no change.
func ReportUnmanaged(out io.Writer, diff *difftypes.SchemaDiff) {
	reportUnmanaged(out, diff, ReportUnmanagedDenies)
}

func reportUnmanaged(out io.Writer, diff *difftypes.SchemaDiff, reportDenies func(io.Writer, []difftypes.GrantRef)) {
	if reportDenies == nil {
		reportDenies = ReportUnmanagedDenies
	}
	ReportUnmanagedOwnerPrivileges(out, diff.UnmanagedOwnerPrivileges)
	ReportUnmanagedRoleMemberships(out, diff.UnmanagedRoleMemberships)
	reportDenies(out, diff.UnmanagedDenies)
	ReportUnmanagedFeatures(out, diff.UnmanagedFeatures)
}
