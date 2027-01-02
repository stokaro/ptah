package atlasschema

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	digest "github.com/opencontainers/go-digest"

	"ptah.run/catalog"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/devreach"
	"ptah.run/internal/errorkind"
	"ptah.run/internal/objectowner"
	"ptah.run/internal/planeffect"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/readscope"
	"ptah.run/internal/reservedstorage"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/rolegraph"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemafingerprint"
	"ptah.run/internal/schemaremoval"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/serverwide"
	"ptah.run/internal/sqlsafety"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/txrequire"
	"ptah.run/internal/typechange"
	"ptah.run/internal/undecidednote"
	"ptah.run/internal/urlname"
	"ptah.run/migration/risk"
	"ptah.run/migration/safety"
	"ptah.run/migration/schemadiff"
)

const (
	// PlanFormatVersion identifies the local plan-file JSON contract produced
	// by `atlas schema plan` and consumed by `atlas schema apply --plan`.
	PlanFormatVersion = 1

	// PlanFileSuffix is the conventional local plan-file name suffix,
	// mirroring Atlas's `<name>.plan.hcl` with a JSON payload.
	PlanFileSuffix = ".plan.json"

	// planNameHashLength is the number of fingerprint-hash hex characters used
	// in a derived default plan name.
	planNameHashLength = 12
)

// PlanStatement is one ordered SQL statement of a saved declarative plan,
// together with the risk classification recorded when the plan was computed.
//
// A statement an owner operation renders carries that owner's verdict as well
// as what its text says: Owned marks it, Severity is the higher of the two,
// and Access records the owner's access assessment when the operation makes
// one (see [ptah.run/migration/safety.StatementAssessment]). A statement read
// back from SQL alone, as the Atlas plan format stores it, has only the text
// verdict, no owner mark and no access assessment.
type PlanStatement struct {
	// Inputs are the value-free references approved with this exact statement.
	Inputs []renderer.InputReference `json:"inputs,omitempty"`
	// Transactions preserves the requirements of every owner operation that
	// rendered this statement. Empty means no owner assessment is recorded.
	Transactions []plangraph.Transaction `json:"transactions,omitempty"`
	// SQL is the statement text, empty when the statement is a native operation.
	SQL string `json:"sql,omitempty"`
	// Change names the change the statement makes, in the words the Atlas CLI
	// writes above it. It is a display projection for the Atlas `.plan.hcl` shape:
	// a plan rebuilt from SQL has none, and the JSON document does not carry it.
	Change string `json:"-"`
	// ExplainingLines is how many of the comment lines SQL opens with explain
	// the statement, which go below Change; see [atlasreport.NameStatement].
	// Like Change, it is a display projection the JSON document does not carry.
	ExplainingLines int `json:"-"`
	// Native is a provider-native operation recorded in place of SQL. Only a
	// plan bound to a provider holds one; see [PlanNative].
	Native       *PlanNative      `json:"native,omitempty"`
	Severity     risk.Severity    `json:"severity"`
	Reason       string           `json:"reason"`
	Owned        bool             `json:"owned,omitempty"`
	Access       schemaext.Access `json:"access,omitempty"`
	AccessReason string           `json:"access_reason,omitempty"`
	// Effects says what the statement does to the objects it changes, as the
	// plan computed it from the database it read; see [planeffect.Effect]. It
	// is empty for a statement the plan does not describe, which says nothing
	// about what the statement changes, and for every statement of a plan whose
	// statements were edited or read back from SQL.
	Effects []planeffect.Effect `json:"effects,omitempty"`
}

// PlanFile is the local pre-approved declarative migration plan document.
// It binds the ordered SQL statements to the fingerprint of the database
// state they were computed against, so a stale plan is detectable before
// execution.
type PlanFile struct {
	// HCLMigration keeps the exact SQL until the target session determines
	// which quotes a backslash escapes. Joining a provisional split loses
	// semicolons and whitespace inside quoted values.
	HCLMigration string `json:"-"`
	// Provider records the provider release and the target facts the plan
	// binds to. It is required when a plan targets an executable provider.
	Provider        *PlanProviderBinding `json:"provider,omitempty"`
	FormatVersion   int                  `json:"format_version"`
	Name            string               `json:"name"`
	Dialect         string               `json:"dialect"`
	FromFingerprint string               `json:"from_fingerprint"`
	ToFingerprint   string               `json:"to_fingerprint"`
	Exclude         []string             `json:"exclude,omitempty"`
	// Include selects the objects covered by both fingerprints.
	Include []string `json:"include,omitempty"`
	// SupportSchemas names the schemas needed by selected desired objects.
	// Even an empty schema can decide whether the plan needs CREATE SCHEMA.
	SupportSchemas []string `json:"support_schemas,omitempty"`
	// Schemas is the explicit schema selection the plan was computed at,
	// sorted, as [PlanFileOptions.Schemas] named it. When it is set, the source
	// fingerprint describes these schemas and no other, [VerifyPlanTarget]
	// reads the same set rather than the connection URL's scope, and
	// SchemasBeyondURL is empty. Read at the scope of a URL that pins no
	// search_path, a plan computed for one schema would cover every other
	// schema too, and a change in any of them would make the plan stale for
	// nothing it writes.
	Schemas []string `json:"schemas,omitempty"`
	// SchemasBeyondURL names the schemas the source fingerprint covers that the
	// connection URL's own scope does not: a desired state naming a schema other
	// than the one a schema-limited URL connects to. The fingerprint describes
	// those schemas together with the URL's scope, and [VerifyPlanTarget] reads
	// the same set, so a change in any schema the plan writes makes it stale.
	SchemasBeyondURL []string `json:"schemas_beyond_url,omitempty"`
	// Scope is what the connection URL covered when the plan was computed. A
	// stale plan whose target URL covers something else is refused with both
	// named, since the source fingerprint then differs because the read does,
	// not because the database changed; see [PlanScope].
	Scope *PlanScope `json:"scope,omitempty"`
	// PlacedSchema is the schema the plan placed every name the desired schema
	// writes without a schema in, empty when it placed none; see [schemacompare.NamingFor].
	// The rehearsal and the end-state verification of the plan place the
	// desired schema's names there too, rather than deciding again from the dev
	// database the apply names: a plan computed against one dev database and
	// applied with another, or with none, otherwise compares its own result
	// with names placed elsewhere and reports it as drift.
	PlacedSchema string `json:"placed_schema,omitempty"`
	// ManagedRows names the declared row sets the plan read, and RowsFingerprint
	// is the digest of the rows they held. FromFingerprint describes structure
	// alone, and a row that moved after planning left it unchanged, so a plan
	// computed against one value was applied over another (stokaro/ptah#3378).
	// [VerifyPlanTarget] reads the same projection again and refuses a plan
	// whose rows moved. A plan that declares no rows carries neither, and reads
	// exactly as it did before.
	ManagedRows     []PlanRowSet `json:"managed_rows,omitempty"`
	RowsFingerprint string       `json:"rows_fingerprint,omitempty"`
	// Roundings are the column type changes that lose fractional digits or
	// remove a time zone or offset, whose rows planning read and found no value
	// the change would affect. [VerifyPlanTarget] reads them again, and
	// refuses the plan while a row has come to hold such a value. A plan
	// computed with the request to round values records none. That read runs
	// before the plan is approved, so [ReadPlanFile] refuses a record the
	// plan's comparison could not have written; see validatePlanRoundings.
	//
	// The records are not the whole scan. [VerifyPlanTarget] also reads the
	// plan's statements with the dialect's parser and adds each column type
	// change they make that would alter a value the column holds, so a plan
	// whose records were removed is read as it will run.
	Roundings []PlanRounding `json:"roundings,omitempty"`
	// ValueRoundingAllowed records that the plan was computed with the request
	// to round stored values. Applying it reads no row for its column type
	// changes, and warns of each one its statements make.
	ValueRoundingAllowed bool            `json:"value_rounding_allowed,omitempty"`
	Destructive          bool            `json:"destructive"`
	Statements           []PlanStatement `json:"statements"`
	// Annotations are ordered display notes. They are not statements and do
	// not contribute to schema fingerprints or execution requirements.
	Annotations []renderer.Annotation `json:"annotations,omitempty"`
	// Omissions are the declarations the statements leave out, as the render
	// that produced them recorded them. They sit in the document, which an
	// approval signs, so an approver reads what the target will not carry and
	// `schema apply --plan` warns about the same declarations the plan step did.
	Omissions []renderer.Omission `json:"omissions,omitempty"`
}

// PlanRowSet is one declared row set a plan read: the table, the key columns a
// row is matched on, and the live columns that were read. The row values are
// not recorded; RowsFingerprint stands for them, which keeps them out of a file
// people review and store.
type PlanRowSet struct {
	Schema  string   `json:"schema,omitempty"`
	Table   string   `json:"table"`
	Keys    []string `json:"keys"`
	Columns []string `json:"columns"`
}

// PlanRuntime is what preparing a plan asks of the engine runtime: the
// services the plan is computed with, and the owners' judgment of the
// statements it holds.
type PlanRuntime interface {
	engine.SchemaRuntime
	safety.Runtime
}

// PlanFileOptions configures PreparePlanFile.
type PlanFileOptions struct {
	// Runtime selects feature services and codecs for this operation. It is required.
	Runtime PlanRuntime
	// Name is the plan name recorded in the file. When empty, a deterministic
	// name is derived from the source and target fingerprints.
	Name string
	// DevURL, when set, must match the target connection's dialect. It is also
	// read for a schema scope, the same way `schema apply` reads it: a dev URL
	// naming a schema says which one an unqualified HCL file is loaded into.
	//
	// It provisions nothing. A saved plan fingerprints local desired-state
	// files (LocalFilesOnly below), so no source here needs replaying onto a
	// dev database, and a `docker://` value is answered with a diagnostic
	// rather than a container (stokaro/ptah#1635).
	DevURL string
	// SkipUnusedDevURL leaves DevURL unopened. By default it is opened, though
	// the plan reads nothing from it, and one nothing answers on fails the run,
	// as on the Atlas CLI; see [ptah.run/internal/devreach]. A native command
	// sets it for a URL taken from the project file rather than given for the
	// run.
	SkipUnusedDevURL bool
	// Names says how an error names the target and dev database URLs, the
	// way the operator gave them. The zero value names them --url and
	// --dev-url; see [urlname.Names].
	Names urlname.Names
	// ConnectTimeout bounds opening DevURL. Zero leaves the caller's context
	// deadline unchanged.
	ConnectTimeout time.Duration
	ToURLs         []string
	// ProtectedTables fences declared row sets off from this plan; see
	// [ApplyOptions.ProtectedTables]. A plan is refused rather than saved,
	// because a saved plan is applied later by whoever holds it.
	ProtectedTables []string

	// UnmatchedProtectedTables receives entries that name no declared row set.
	UnmatchedProtectedTables func(entries []string)
	// ProjectRoots bounds the files a desired state may make this process read;
	// see [ApplyOptions.ProjectRoots].
	ProjectRoots []string
	// ToSources carries the same sources as ToURLs with their atlas.hcl
	// variable scopes; see [ApplyOptions.ToSources].
	ToSources []schemafile.Source
	Exclude   []string
	// Include and IncludeSource have the same meaning as in ApplyOptions.
	Include       []string
	IncludeSource string
	// ExcludeSources names where the run read each Exclude selector, for the
	// diagnostic about one that matched nothing; see
	// [atlasfilter.ExcludeSources]. Nil names every selector as --exclude's.
	ExcludeSources atlasfilter.ExcludeSources
	// HistoryTables is [ApplyOptions.HistoryTables].
	HistoryTables revisiontable.Tables
	// UnmatchedExclude receives the Exclude selectors that matched nothing on
	// either side; see [ApplyOptions.UnmatchedExclude]. A plan that refuses
	// after the selection has called it already.
	UnmatchedExclude func(selectors []string)
	// Schemas restricts both comparison sides to the named schemas, as
	// [ApplyOptions.Schemas] does, and outranks the connection URL's scope.
	// The plan records the selection in [PlanFile.Schemas].
	Schemas []string
	Policy  DiffPolicy
	// Desired supplies a pre-loaded desired schema model; see
	// [ApplyOptions.Desired]. When set, ToURLs are ignored.
	Desired *schemamodel.Database
	// Vars supplies values for HCL schema-file `variable` blocks, as `--var`
	// spells them; see [ptah.run/internal/schemafile.Options].
	Vars []string

	// Diagnostics receives out-of-band notices; see [ApplyOptions.Diagnostics].
	Diagnostics io.Writer
	// WarnUndescribedSchemas is [ApplyOptions.WarnUndescribedSchemas].
	WarnUndescribedSchemas bool
	// IgnoreUnknownHCLNames is the Atlas-compatible surface's unknown-name
	// policy; see [ApplyOptions.IgnoreUnknownHCLNames].
	IgnoreUnknownHCLNames bool
	// SQLTypeNames is what the column types of a SQL schema file mean on
	// an engine whose renderer maps portable type names; see
	// [ptah.run/internal/schemafile.Options.SQLTypeNames].
	SQLTypeNames sqlschema.TypeNames
}

// StalePlanError reports that the target database no longer matches the
// fingerprint the plan was computed against.
type StalePlanError struct {
	PlanFingerprint     string
	DatabaseFingerprint string
	// Rows reports that the structure still matches and the declared rows the
	// plan read do not. The fingerprints are then the rows fingerprints.
	Rows bool
	// PlanScope and DatabaseScope name what the plan's URL covered and what
	// the target URL covers, as [PlanScope] describes them. When both are set
	// and differ, the error says so instead of reporting a changed database:
	// the two reads cover different schemas, so their fingerprints differ
	// whatever the database holds. PlanScope is empty for a plan that records
	// no scope.
	PlanScope     string
	DatabaseScope string
	// ConnectedRole is the role this connection runs as, set when that role
	// has a membership the fingerprint can cover. The memberships it covers
	// include those of the role that computed the plan, so a plan applied as
	// another role can differ here with nothing in the database changed.
	ConnectedRole string
}

func (e *StalePlanError) Error() string {
	if !e.Rows && e.PlanScope != "" && e.DatabaseScope != "" && e.PlanScope != e.DatabaseScope {
		return fmt.Sprintf(
			"pre-planned migration is stale: the plan was computed for %s, and the target URL reaches %s "+
				"(plan %s, database %s); apply the plan through a URL that reaches %s, or re-run `schema plan` "+
				"through this one and review the fresh plan",
			e.PlanScope, e.DatabaseScope, e.PlanFingerprint, e.DatabaseFingerprint, e.PlanScope)
	}
	if e.Rows {
		return fmt.Sprintf(
			"pre-planned migration is stale: the declared rows it reads no longer hold what the plan was computed "+
				"against (plan %s, database %s); a row changed since the plan was computed, so re-run `schema plan` "+
				"against the current database and review the fresh plan",
			e.PlanFingerprint, e.DatabaseFingerprint)
	}
	if e.ConnectedRole != "" {
		return fmt.Sprintf(
			"pre-planned migration is stale: the target database schema does not match the plan's source fingerprint "+
				"(plan %s, database %s); the database changed since the plan was computed, or the plan was computed "+
				"as a role other than %[3]q and the fingerprint covers the memberships of the role that runs it, so "+
				"re-run `schema plan` as %[3]q against the current database and review the fresh plan",
			e.PlanFingerprint, e.DatabaseFingerprint, e.ConnectedRole)
	}
	return fmt.Sprintf(
		"pre-planned migration is stale: the target database schema does not match the plan's source fingerprint "+
			"(plan %s, database %s); the database changed since the plan was computed, so re-run `schema plan` "+
			"against the current database and review the fresh plan",
		e.PlanFingerprint, e.DatabaseFingerprint)
}

// PreparePlanFile computes the declarative migration plan from the connected
// database (the plan source and later apply target) to the desired schema
// files, and packages it as a fingerprinted local plan document. A plan with
// no statements means no executable work. An annotation-only plan can still
// be saved for review.
func PreparePlanFile(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts PlanFileOptions,
) (PlanFile, error) {
	plan, diagnostics, err := PreparePlanFileReportingUndecided(ctx, conn, opts)
	if err != nil {
		return PlanFile{}, err
	}
	if err := undecidednote.Err(opts.Diagnostics, diagnostics); err != nil {
		return PlanFile{}, err
	}
	return plan, nil
}

// PreparePlanFileReportingUndecided is [PreparePlanFile], and it also returns
// the declared objects the comparison withheld: the read of the database did
// not describe their kind, so nothing checked whether they exist, and the plan
// creates none of them. They are sorted by kind and then name, and not recorded
// in the plan file. A plan with no statements and a non-empty list has not
// shown that the database matches the desired schema.
func PreparePlanFileReportingUndecided(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts PlanFileOptions,
) (PlanFile, schemadiff.Diagnostics, error) {
	if conn == nil {
		return PlanFile{}, schemadiff.Diagnostics{}, errors.New("schema plan requires database connection")
	}
	binding, err := planProviderBinding(conn.Info())
	if err != nil {
		return PlanFile{}, schemadiff.Diagnostics{}, err
	}
	if err := providerurl.ValidateDialectMatch(ctx, opts.DevURL, conn.Info().Dialect, opts.Names); err != nil {
		return PlanFile{}, schemadiff.Diagnostics{}, err
	}
	// A saved plan reads the dev URL for its schema and nothing else, and the
	// URL is still opened unless the caller says otherwise, so one nothing
	// answers on fails the run here rather than the run that applies the plan;
	// see [devreach].
	if !opts.SkipUnusedDevURL {
		if _, err := devreach.Server(ctx, conn.Info().Dialect, opts.Names, opts.DevURL, opts.ConnectTimeout); err != nil {
			return PlanFile{}, schemadiff.Diagnostics{}, err
		}
	}
	// The pair `schema apply` refuses with the same arguments, refused here
	// too, so no plan is saved for a whole server beside a dev database. The
	// dev URL is read for the schema an unqualified file is loaded into, and
	// beside a server it would name one database of a plan for all of them.
	desired := desiredApplySet(ctx, ApplyRuntimeOptions{Desired: opts.Desired, ToURLs: opts.ToURLs})
	if err := RefuseServerDevDatabase(ctx, conn.Info(), opts.DevURL, desired, opts.Runtime.HCL()); err != nil {
		return PlanFile{}, schemadiff.Diagnostics{}, err
	}
	reportPlanDevURLProvisionsNothing(opts.Diagnostics, opts.DevURL)

	computation, err := computeApplyPlan(ctx, conn, ApplyOptions{
		Runtime:                  opts.Runtime,
		ToURLs:                   opts.ToURLs,
		ToSources:                opts.ToSources,
		Exclude:                  opts.Exclude,
		Include:                  opts.Include,
		ExcludeSources:           opts.ExcludeSources,
		IncludeSource:            opts.IncludeSource,
		HistoryTables:            opts.HistoryTables,
		UnmatchedExclude:         opts.UnmatchedExclude,
		Schemas:                  opts.Schemas,
		Policy:                   opts.Policy,
		ProtectedTables:          opts.ProtectedTables,
		UnmatchedProtectedTables: opts.UnmatchedProtectedTables,
		// Carried so the dev URL's schema decides which schema an unqualified
		// desired-state file is loaded into, which is what `schema apply` does
		// with the same value. A literal that drops it leaves the flag accepted,
		// dialect-checked and then read by nothing.
		DevURL: opts.DevURL,
		// A saved plan runs later, on a session it cannot name, so its literals
		// are spelled for the default sql_mode, and applying it refuses a
		// session that reads them differently; see [VerifyPlanTarget].
		forLater: true,
		// A saved plan fingerprints local desired-state files; URL sources
		// stay a `schema plan` follow-up gap.
		LocalFilesOnly: true,
		// A saved plan records each statement's risk, and the risk of an owned
		// operation is the owner's verdict rather than what its SQL text says.
		Desired:      opts.Desired,
		ProjectRoots: opts.ProjectRoots,

		IgnoreUnknownHCLNames:  opts.IgnoreUnknownHCLNames,
		SQLTypeNames:           opts.SQLTypeNames,
		Vars:                   opts.Vars,
		Diagnostics:            opts.Diagnostics,
		WarnUndescribedSchemas: opts.WarnUndescribedSchemas,
	})
	if err != nil {
		return PlanFile{}, schemadiff.Diagnostics{}, err
	}

	scope := computation.snapshot.scope
	toFingerprint, err := schemafingerprint.Desired(ctx, opts.Runtime, computation.desired)
	if err != nil {
		return PlanFile{}, schemadiff.Diagnostics{}, fmt.Errorf("fingerprint desired schema: %w", err)
	}
	rowsFingerprint := computation.snapshot.rowsFingerprint

	statements, destructive, err := classifyComputedUnits(ctx, opts.Runtime, computation, conn.Info().Dialect)
	if err != nil {
		return PlanFile{}, schemadiff.Diagnostics{}, err
	}
	explaining := computation.ExplainingLines()
	for i := range statements {
		statements[i].Transactions = slices.Clone(computation.transactions[i])
		statements[i].Inputs = slices.Clone(computation.units[i].Inputs)
		statements[i].Change = computation.changes[i]
		statements[i].ExplainingLines = explaining[i]
		if i < len(computation.effects) {
			statements[i].Effects = slices.Clone(computation.effects[i])
		}
	}
	statements = insertDataStatements(statements, computation)
	destructive = destructive || slices.ContainsFunc(computation.dataStatements, func(declared dataStatement) bool {
		return declared.severity == safety.Destructive
	})

	fromFingerprint, err := computation.snapshot.verify(ctx, conn, statements, opts.Runtime)
	if err != nil {
		return PlanFile{}, schemadiff.Diagnostics{}, fmt.Errorf("fingerprint current schema: %w", err)
	}
	name := strings.TrimSpace(opts.Name)
	if name == "" {
		name = defaultPlanName(fromFingerprint, toFingerprint, rowsFingerprint)
	}
	roundings, err := planRoundings(computation.roundings, conn.Info().Dialect, computation.executedSQL(),
		heldDomains(computation.current, conn.Info()))
	if err != nil {
		return PlanFile{}, schemadiff.Diagnostics{}, err
	}

	return PlanFile{
		Provider:         binding,
		FormatVersion:    PlanFormatVersion,
		Name:             name,
		Dialect:          conn.Info().Dialect,
		FromFingerprint:  fromFingerprint,
		ToFingerprint:    toFingerprint,
		Exclude:          opts.Exclude,
		Include:          opts.Include,
		Schemas:          scope.schemas,
		SchemasBeyondURL: scope.schemasBeyondURL,
		SupportSchemas:   scope.supportSchemas,
		Scope:            new(planScopeOf(conn.Info())),
		PlacedSchema:     computation.naming.Schema,
		ManagedRows:      computation.snapshot.rowSets,
		RowsFingerprint:  rowsFingerprint,
		Roundings:        roundings,
		// A plan computed with the request records no rounding, so the request
		// itself is recorded: without it the plan reads its statements' type
		// changes as unscanned and refuses them while a row would change.
		ValueRoundingAllowed: opts.Policy.AllowValueRounding,
		Destructive:          destructive,
		Statements:           statements,
		Annotations:          computation.executionAnnotations(),
		Omissions:            slices.Clone(computation.omissions),
	}, computation.undecided, nil
}

// insertDataStatements places the declared rows among statements, the plan's
// statement list for its schema units. A saved plan is applied as these statements,
// so the rows sit where an apply puts them: inside a SQLite rebuild's foreign-key
// bracket.
//
// The data statements carry their own severity rather than the analyzer's. A DELETE
// of a reference row removes no table and tightens no constraint, so the analyzer
// calls it safe; the row it removes is gone all the same.
func insertDataStatements(statements []PlanStatement, computation applyComputation) []PlanStatement {
	data := make([]PlanStatement, 0, len(computation.dataStatements))
	for _, declared := range computation.dataStatements {
		data = append(data, PlanStatement{
			SQL:      declared.sql,
			Severity: declared.severity,
			Reason:   declared.reason,
		})
	}
	return slices.Insert(statements, computation.dataIndex(), data...)
}

// classifyComputedUnits is the statement list of the computed batch. A batch
// of SQL only is judged from its text; one holding native operations records
// each operation in the owner's encoding beside its captured verdict.
func classifyComputedUnits(
	ctx context.Context,
	runtime PlanRuntime,
	computation applyComputation,
	dialect string,
) ([]PlanStatement, bool, error) {
	if slices.ContainsFunc(computation.units, func(unit renderer.Fragment) bool { return unit.Native != nil }) {
		statements, destructive, err := classifyPlanUnits(ctx, runtime, computation.units, dialect, computation.owned, computation.columns, computation.restores)
		if err != nil {
			return nil, false, fmt.Errorf("assess plan safety: %w", err)
		}
		return statements, destructive, nil
	}
	sqlStatements, err := (ApplyPlan{units: computation.units}).Statements()
	if err != nil {
		return nil, false, err
	}
	statements, destructive, err := classifyPlanStatements(ctx, runtime, sqlStatements, dialect, computation.owned, computation.columns, computation.restores)
	if err != nil {
		return nil, false, fmt.Errorf("assess plan safety: %w", err)
	}
	return statements, destructive, nil
}

// planSnapshot brackets comparison with the same reads as verification.
// The comparison itself can use a wider scope or omit history tables. Using
// its filtered catalog as a saved fingerprint would disagree with apply.
type planSnapshot struct {
	scope           planReadScope
	exclude         []string
	include         []string
	before          *catalog.Database
	rowSets         []PlanRowSet
	rowsFingerprint string
}

func (s *planSnapshot) capture(
	ctx context.Context, conn *dbschema.DatabaseConnection, schemas, beyond []string,
	runtime selectext.Runtime,
) error {
	s.scope.schemas = schemascope.Union(schemascope.UniqueNames(schemas), nil)
	if len(s.scope.schemas) == 0 {
		s.scope.schemasBeyondURL = beyond
	}
	var err error
	// The desired selection determines the schemas to retain. Capture the
	// full read now and project it once the comparison has made that choice.
	s.before, err = readPlanTarget(ctx, conn, s.scope, s.include, s.exclude, runtime)
	return err
}

func (s *planSnapshot) verify(
	ctx context.Context, conn *dbschema.DatabaseConnection, statements []PlanStatement,
	runtime PlanTargetRuntime,
) (string, error) {
	selected, err := selectPlanCurrent(ctx, s.before, s.include, s.exclude, conn.Info(), runtime, s.scope.supportSchemas...)
	if err != nil {
		return "", fmt.Errorf("apply plan selectors to starting schema: %w", err)
	}
	before, err := planSourceFingerprint(ctx, selected, conn.Info(), statements, runtime)
	if err != nil {
		return "", err
	}
	current, err := planTargetState(ctx, conn, s.scope, s.include, s.exclude, runtime)
	if err != nil {
		return "", err
	}
	plan := PlanFile{
		Statements: statements, FromFingerprint: before,
		ManagedRows: s.rowSets, RowsFingerprint: s.rowsFingerprint,
	}
	if err := verifyPlanFingerprints(ctx, conn, plan, current, runtime); err != nil {
		return "", err
	}
	return before, nil
}

// planReadScope records either the explicit selection or the additional
// schemas a read at the connection URL would miss.
type planReadScope struct {
	// schemas is the explicit selection, read as itself.
	schemas []string
	// schemasBeyondURL is read together with the URL's scope when there is
	// no selection.
	schemasBeyondURL []string
	supportSchemas   []string
}

// recordedReadScope is the scope plan recorded.
func recordedReadScope(plan PlanFile) planReadScope {
	return planReadScope{schemas: plan.Schemas, schemasBeyondURL: plan.SchemasBeyondURL, supportSchemas: plan.SupportSchemas}
}

// PlanTargetRuntime fingerprints a database state with its owners' models,
// and scopes it with their selections.
type PlanTargetRuntime interface {
	schemaext.ModelRuntime
	selectext.Runtime
}

// planTargetState reads the database state a saved plan's source fingerprint
// describes, with the plan's exclusion subtracted. A plan computed at an
// explicit selection reads the selected schemas, which outrank the URL's scope
// as they did when the plan was computed. Any other plan reads the schemas the
// connection URL covers now, together with the schemas it recorded beyond
// them.
//
// The URL's scope is resolved at the time of the read rather than recorded.
// On a realm-scoped URL that is what makes a schema created after planning part
// of the read, and so part of what makes the plan stale.
//
// The connection's default schema is the one computeApplyPlan gave the
// exclusion when the plan was recorded. Passing a different one would subtract a
// different set of objects and report a fresh plan as stale.
func planTargetState(ctx context.Context,
	conn *dbschema.DatabaseConnection,
	scope planReadScope,
	include, exclude []string,
	runtime selectext.Runtime,
) (*catalog.Database, error) {
	current, err := readPlanTarget(ctx, conn, scope, include, exclude, runtime)
	if err != nil {
		return nil, err
	}
	current, err = selectPlanCurrent(ctx, current, include, exclude, conn.Info(), runtime, scope.supportSchemas...)
	if err != nil {
		return nil, fmt.Errorf("apply plan selectors to current schema: %w", err)
	}
	return current, nil
}

func readPlanTarget(ctx context.Context,
	conn *dbschema.DatabaseConnection,
	scope planReadScope,
	include, exclude []string,
	runtime selectext.Runtime,
) (*catalog.Database, error) {
	// Read as computeApplyPlan read it, with every schema named, or the
	// fingerprint of an unchanged database would differ.
	ctx = readscope.Qualified(atlasfilter.ReadScope(ctx, runtime.Selections(), exclude, include))
	names := schemascope.Union(scope.schemas, nil)
	if len(names) == 0 {
		urlScope, err := schemascope.ReadNames(ctx, conn.Info(), nil, conn)
		if err != nil {
			return nil, fmt.Errorf("read database schema: %w", err)
		}
		names = schemascope.Union(urlScope, scope.schemasBeyondURL)
	}
	current, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, names)
	if err != nil {
		return nil, fmt.Errorf("read database schema: %w", errorkind.TargetRead(err))
	}
	return current, nil
}

// selectPlanCurrent applies a saved plan's object selectors to a
// fresh read the way the plan was computed: unqualified objects owned by the
// connection's default schema, patterns counted against the scope
// [schemacompare.ConnectionIsRealmScoped] answers, as computeApplyPlan counts them, and each
// standalone feature object kept or left out whole by the tables it binds.
// Counted against the default schema on a realm-scoped URL, a
// `schema.table.child` pattern the plan was computed with is refused here as
// too deep, and `ptah schema plan` refuses the plan it has just computed.
func selectPlanCurrent(ctx context.Context, current *catalog.Database, include, exclude []string, info catalog.ServerInfo,
	runtime selectext.Runtime, supportSchemas ...string,
) (*catalog.Database, error) {
	scope := atlasfilter.Scope{
		Include: include, Exclude: exclude, DefaultSchema: info.Schema, RealmRelativePatterns: schemacompare.ConnectionIsRealmScoped(info), Selections: runtime.Selections(),
		Dialect: info.Dialect, NameFolding: info.NameFolding,
	}
	var err error
	scope.Bindings, err = schemacompare.ScopeBindings(ctx, runtime, info.Dialect, identifier.ForDialect(info.Dialect), scope, schemacompare.DatabaseSide(current))
	if err != nil {
		return nil, err
	}
	if scope.ForeignKeyIndexes, err = schemacompare.ScopeForeignKeyIndexes(runtime, info.Dialect); err != nil {
		return nil, err
	}
	// The plan was computed with both states, which is where a selector
	// written for a constraint a rewrite would lose is refused.
	all := current
	current, _, err = schemacompare.ScopeDatabaseSide(current, scope, "plan target")
	if len(supportSchemas) > 0 && all != nil && current != nil {
		current.Schemas = atlasfilter.PairSchemas(all.Schemas, current.Schemas, supportSchemas, schemacompare.CatalogSchemaName)
	}
	// A plan may create the first selected object or drop the last one.
	// Only the paired comparison can reject a selection empty on both sides.
	if schemacompare.EmptySelection(err) {
		return current, nil
	}
	return current, err
}

// classifyPlanStatements records the safety assessment of each raw statement
// and reports whether any of them is destructive. It is the single classifier
// behind every plan statement list, so a plan read from the Atlas format and a
// plan re-derived from operator-edited SQL carry the same per-statement
// metadata a freshly planned one records.
//
// owned holds, position for position with raw, the verdict of the owned
// operation that rendered each statement (see [safety.OwnerVerdicts]); nil
// means no statement has one. The SQL text of an owned operation says little:
// CREATE POLICY reads as additive whether it widens or narrows access. A
// statement with an owner verdict takes its access assessment and, when
// higher, its severity.
//
// columns holds the same way what a column modification established (see
// [safety.ColumnVerdicts]), and raises a statement without marking it owned: ALTER
// COLUMN ... TYPE timestamp(0) reads as safe whatever type it replaces. restores
// holds the same way whether a view node gave the view back to its owner (see
// [safety.OwnerRestores]): the words of that ALTER ... OWNER TO read as a change of
// owner. A plan read back from SQL has none of them.
func classifyPlanStatements(
	ctx context.Context,
	runtime safety.Runtime,
	raw []string,
	dialect string,
	owned, columns []safety.StatementAssessment,
	restores []bool,
) (statements []PlanStatement, destructive bool, err error) {
	// Statements can carry comments and MySQL-family executable comments.
	// Classify the SQL the plan's dialect may execute, including guarded
	// executable-comment bodies regardless of server version.
	executable := make([]string, 0, len(raw))
	for _, statement := range raw {
		executable = append(executable, strings.TrimSpace(sqlsafety.SQLForAssessment(statement, dialect)))
	}
	assessments, err := safety.AssessSQL(ctx, runtime, dialect, executable)
	if err != nil {
		return nil, false, err
	}
	statements = make([]PlanStatement, 0, len(raw))
	for i, statement := range raw {
		assessment := assessments[i]
		ownerVerdict := i < len(owned) && owned[i].Severity != ""
		if ownerVerdict {
			safety.Fold(&assessment, owned[i])
		}
		if i < len(columns) {
			safety.Fold(&assessment, columns[i])
		}
		if i < len(restores) && restores[i] {
			assessment.Reason = safety.RestoredOwnerReason(assessment.Reason)
		}
		destructive = destructive || assessment.Severity == safety.Destructive
		statements = append(statements, PlanStatement{
			SQL:          statement,
			Severity:     assessment.Severity,
			Reason:       assessment.Reason,
			Owned:        ownerVerdict,
			Access:       assessment.Access,
			AccessReason: assessment.AccessReason,
		})
	}
	return statements, destructive, nil
}

// splitPlanStatements splits sqlText into plan statements, keeping each
// statement's text verbatim — leading comments included — and dropping only
// those with no executable body.
//
// Keeping the comments is what makes an edit round-trip lossless.
// [SplitApplyStatements] strips them, which is right for text about to be
// executed but wrong for text about to be *saved*: the statements
// [PreparePlanFile] records carry a planner's report of what it left out, and an
// operator who opened the editor and quit without typing anything must not lose
// it.
//
// caps is the session the text is cut for; see [SplitApplyStatements].
func splitPlanStatements(sqlText, dialect string, caps capability.Capabilities) []string {
	raw := sqlutil.SplitStatementsWithCommentsForSession(sqlText, dialect, caps)
	statements := make([]string, 0, len(raw))
	for _, statement := range raw {
		statement = strings.TrimSpace(statement)
		if strings.TrimSpace(sqlutil.StripCommentsForSession(statement, dialect, caps)) == "" {
			continue
		}
		statements = append(statements, statement)
	}
	return statements
}

// WithStatementsFromSQL returns a copy of the plan whose statement list,
// per-statement severity, and plan-level destructive marker are derived
// from sqlText, split with the plan's own dialect. It backs `schema plan
// --edit`, where the operator rewrites the planned SQL before it is saved.
//
// Reading the severity out of the text is right for a statement the edit
// produced: an edit that introduces a DROP must not be saved under the
// destructive=false marker the plan was built with.
//
// It is wrong for a statement the plan classified above what its text says.
// A DELETE of a row the declaration no longer holds reads as safe to the SQL
// analyzer, because nothing in the text says the row was declared; the data
// stage assigns that severity itself. An owner verdict cannot be read back out
// of text at all: CREATE POLICY reads as additive whether it widens or narrows
// access. So the recorded verdicts carry over, and they only raise what the
// text says:
//
//   - An edit that leaves the statement sequence as it was, comments and
//     whitespace aside, keeps every recorded verdict, position for position.
//   - Otherwise a statement whose text the plan recorded takes the strongest
//     verdict recorded for that text, so a copy of a destructive statement is
//     as destructive as the original.
//   - Otherwise, when the plan carried an owner verdict, every statement that
//     carries one and every statement the edit introduced is raised to
//     Destructive with an unknown access effect. An owner's verdict depends on
//     the statements beside it, which the edit changed, and deciding which
//     edits are harmless is not attempted: re-planning gives fresh verdicts.
//
// Statement text is preserved verbatim, so feeding back an unmodified
// [PlanFile.SQL] reproduces the same statements — an editor the operator quits
// without changing anything yields the same plan document as no edit at all.
//
// The fingerprints are deliberately NOT recomputed. `from` is the fingerprint
// of the live source database, which an edit cannot change, apart from which
// roles' memberships it covers: that needs a read of the database, and
// [RescopeEditedPlan] is the step a caller holding a connection takes. `to` is the
// fingerprint of the desired schema the plan was computed against, and edited
// SQL may no longer reach it — that claim is verified where it can be, at
// apply time: an Atlas-format plan is replayed on a dev database and required
// to converge on `--to` before the target is touched. A native JSON plan
// carries no such replay, so an edited JSON plan is only as good as the review
// it received. [MarshalPlanFileAs] callers that accept edits must say so.
//
// The runtime's owners judge the statements as they judge a planned one; an
// error judging them returns no plan.
//
// The text is cut as the default sql_mode reads it, which is the mode a saved
// plan is written for; see [ApplyOptions.forLater]. SQL Server text that leaves
// untold where a routine's body ends is refused
// ([sqlutil.VerifyRoutineBodiesEnd]): saved as cut, the routine would hold the
// statement after it.
func (p PlanFile) WithStatementsFromSQL(ctx context.Context, runtime safety.Runtime, sqlText string) (PlanFile, error) {
	return p.withStatementsFromSQL(ctx, runtime, sqlText, capability.Capabilities{})
}

// withStatementsFromSQL is [PlanFile.WithStatementsFromSQL] with the text cut
// for a session with caps, as the rating of edited text a session is about to
// run needs.
func (p PlanFile) withStatementsFromSQL(ctx context.Context, runtime safety.Runtime, sqlText string, caps capability.Capabilities) (PlanFile, error) {
	if p.HasInputReferences() {
		return PlanFile{}, fmt.Errorf("edited SQL with approved execution inputs needs a new provider plan")
	}
	if err := sqlutil.VerifyRoutineBodiesEnd(sqlText, p.Dialect); err != nil {
		return PlanFile{}, fmt.Errorf("edited SQL: %w", err)
	}
	// The editor's text is authoritative, including any notes it retained.
	// Keeping positional notes too would duplicate them or attach them to
	// a different statement after the edit.
	p.Annotations = nil
	p.HCLMigration = ""
	statements, destructive, err := classifyPlanStatements(ctx, runtime, splitPlanStatements(sqlText, p.Dialect, caps), p.Dialect, nil, nil, nil)
	if err != nil {
		return PlanFile{}, err
	}
	if sameStatementSequence(p.Statements, statements, p.Dialect) {
		for i := range statements {
			// A kept ALTER ... OWNER TO that gives a view back to its owner
			// keeps that reason: its words read as a change of owner, and
			// only the plan knew which it was.
			if p.Statements[i].Reason == safety.RestoredOwnerReason(statements[i].Reason) {
				statements[i].Reason = p.Statements[i].Reason
			}
			raisePlanStatement(&statements[i], p.Statements[i])
			// The statements run as they were planned, so each still does what
			// the plan recorded. After any other edit a statement may run
			// against a state the plan did not compute, and none carries one.
			statements[i].Effects = slices.Clone(p.Statements[i].Effects)
			destructive = destructive || statements[i].Severity == safety.Destructive
		}
		p.Statements, p.Destructive = statements, destructive
		return p, nil
	}
	if slices.ContainsFunc(p.Statements, func(statement PlanStatement) bool { return len(statement.Transactions) > 0 }) {
		return PlanFile{}, fmt.Errorf("edited SQL with owner transaction requirements needs a new owner assessment")
	}
	recorded := make(map[string]PlanStatement, len(p.Statements))
	carriesOwner := false
	for _, statement := range p.Statements {
		key := planStatementKey(statement.SQL, p.Dialect)
		strongest := recorded[key]
		raisePlanStatement(&strongest, statement)
		recorded[key] = strongest
		carriesOwner = carriesOwner || statement.Owned
	}
	for i := range statements {
		prior, kept := recorded[planStatementKey(statements[i].SQL, p.Dialect)]
		if kept {
			raisePlanStatement(&statements[i], prior)
		}
		if carriesOwner && (!kept || statements[i].Owned) {
			failEditedStatementClosed(&statements[i])
		}
		destructive = destructive || statements[i].Severity == safety.Destructive
	}
	p.Statements, p.Destructive = statements, destructive
	return p, nil
}

// RescopeEditedPlan gives an edited plan the source fingerprint its statements
// call for. A plan's fingerprint covers the memberships of the roles its
// statements name, so an edit that adds or removes such a name changes which
// memberships apply reads, and the fingerprint the planner recorded would then
// refuse a database nothing has changed in.
//
// planned is the plan before the edit and edited the plan after it. The
// fingerprint moves only when a fresh read still matches planned: a database
// that moved while the editor was open keeps the recorded fingerprint, and apply
// refuses the plan as it would have. Nothing else about edited changes, and an
// edit that names no new role leaves the fingerprint as it was.
func RescopeEditedPlan(ctx context.Context, conn *dbschema.DatabaseConnection, planned, edited PlanFile, runtime PlanTargetRuntime) (PlanFile, error) {
	current, err := planTargetState(ctx, conn, recordedReadScope(planned), planned.Include, planned.Exclude, runtime)
	if err != nil {
		return PlanFile{}, err
	}
	before, err := planSourceFingerprint(ctx, current, conn.Info(), planned.Statements, runtime)
	if err != nil {
		return PlanFile{}, fmt.Errorf("fingerprint current schema: %w", err)
	}
	if before != planned.FromFingerprint {
		return edited, nil
	}
	edited.FromFingerprint, err = planSourceFingerprint(ctx, current, conn.Info(), edited.Statements, runtime)
	if err != nil {
		return PlanFile{}, fmt.Errorf("fingerprint current schema: %w", err)
	}
	return edited, nil
}

// sameStatementSequence reports whether edited holds the recorded statements
// in their recorded order, comments and whitespace aside.
func sameStatementSequence(recorded, edited []PlanStatement, dialect string) bool {
	return slices.EqualFunc(recorded, edited, func(a, b PlanStatement) bool {
		return planStatementKey(a.SQL, dialect) == planStatementKey(b.SQL, dialect)
	})
}

// raisePlanStatement raises target's verdict to source's: the severity and its
// reason only rise, the strongest access assessment either carries is kept,
// and an owner verdict on either side is an owner verdict on target.
func raisePlanStatement(target *PlanStatement, source PlanStatement) {
	verdict := safety.StatementAssessment{
		Severity: target.Severity, Reason: target.Reason,
		Access: target.Access, AccessReason: target.AccessReason,
	}
	safety.Fold(&verdict, safety.StatementAssessment{
		Severity: source.Severity, Reason: source.Reason,
		Access: source.Access, AccessReason: source.AccessReason,
	})
	target.Severity, target.Reason = verdict.Severity, verdict.Reason
	target.Access, target.AccessReason = verdict.Access, verdict.AccessReason
	target.Owned = target.Owned || source.Owned
	for _, requirement := range source.Transactions {
		if !slices.Contains(target.Transactions, requirement) {
			target.Transactions = append(target.Transactions, requirement)
		}
	}
}

// editedOwnerReason is the verdict of an owned or introduced statement once an
// edit changed a plan that carried an owner verdict.
const editedOwnerReason = "the edit changed a plan that carried an owner verdict; " +
	"this statement's effect, access included, is unknown and manual review is required"

// failEditedStatementClosed raises a statement to Destructive with an unknown
// access effect. It only raises: the reason its text or its owner gave stays
// beside the new one, and a widening access assessment stays a widening.
func failEditedStatementClosed(statement *PlanStatement) {
	if !strings.HasSuffix(statement.Reason, editedOwnerReason) {
		if statement.Reason == "" {
			statement.Reason = editedOwnerReason
		} else {
			statement.Reason += "; " + editedOwnerReason
		}
	}
	statement.Severity = safety.Destructive
	raisePlanStatement(statement, PlanStatement{
		Owned: true, Access: schemaext.AccessUnknown, AccessReason: editedOwnerReason,
	})
}

// planStatementKey identifies a statement across an edit round trip, ignoring
// comments and whitespace.
func planStatementKey(statement, dialect string) string {
	body := sqlutil.StripCommentsForDialect(statement, dialect)
	return strings.Join(strings.Fields(strings.TrimSuffix(strings.TrimSpace(body), ";")), " ")
}

// HasChanges reports whether the plan contains any statement.
func (p PlanFile) HasChanges() bool {
	return len(p.Statements) > 0
}

// SQL returns the plan statements as one executable SQL script.
//
// Any directives the plan carries are inside it, in the header of the first
// statement, because that is where they were written and where every reader
// that honors one looks; see plandirective.go.
func (p PlanFile) SQL() string {
	if p.HCLMigration != "" {
		return p.HCLMigration
	}
	return annotatedSQL(p.Dialect, p.StatementSQL(), p.Annotations)
}

// NamedSQL is [PlanFile.SQL] with the comment that names each statement's change
// above it, as the Atlas CLI writes a plan.
func (p PlanFile) NamedSQL() string {
	named := make([]string, 0, len(p.Statements))
	for _, statement := range p.Statements {
		named = append(named, statement.namedSQL(statement.SQL))
	}
	return annotatedSQL(p.Dialect, named, p.Annotations)
}

// WithDirectiveHeader attaches the validated header to the first SQL unit.
// A directive adds no statement. Keep native units, assessments, transaction
// requirements and display comments in their original positions.
func (p PlanFile) WithDirectiveHeader(_ context.Context, _ safety.Runtime, directives []PlanDirective) (PlanFile, error) {
	header := PlanDirectiveHeader(directives)
	if header == "" {
		return p, nil
	}
	for i, unit := range p.Statements {
		if unit.Native == nil && strings.TrimSpace(unit.SQL) != "" {
			p.Statements = slices.Clone(p.Statements)
			p.Statements[i].SQL = header + unit.SQL
			if p.HCLMigration != "" {
				p.HCLMigration = header + p.HCLMigration
			}
			return p, nil
		}
	}
	return PlanFile{}, errors.New("schema plan --directive requires an SQL statement to carry the header")
}

// StatementSQL returns the ordered plan statement SQL texts, one per
// statement. A native operation has no SQL, so its entry is empty; use
// [PlanFile.UnitReports] to read them.
func (p PlanFile) StatementSQL() []string {
	statements := make([]string, 0, len(p.Statements))
	for _, statement := range p.Statements {
		statements = append(statements, statement.SQL)
	}
	return statements
}

// MarshalPlanFile renders the canonical plan document. The output is
// deterministic for identical plan contents.
func MarshalPlanFile(plan PlanFile) ([]byte, error) {
	if err := renderer.ValidateAnnotations(plan.Annotations, len(plan.Statements)); err != nil {
		return nil, err
	}
	if err := validatePlanProvider(plan.Provider); err != nil {
		return nil, err
	}
	document, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("render plan file: %w", err)
	}
	return append(document, '\n'), nil
}

// ReadPlanFile loads and validates a local JSON plan document. Unknown fields
// are rejected so a hand-edited or truncated plan fails loudly instead of
// being partially honored. The native plan format is JSON only: an Atlas
// `.plan.hcl` document is refused with a named error naming the command that
// does read it, rather than the raw JSON decoder complaint. The
// Atlas-compatible command tree reads both encodings through
// [ReadPlanDocument].
func ReadPlanFile(path string) (PlanFile, error) {
	contents, err := os.ReadFile(path)
	if err != nil {
		return PlanFile{}, fmt.Errorf("read plan file: %w", err)
	}
	plan, _, err := DecodePlanFile(contents, path)
	return plan, err
}

// DecodePlanFile decodes and validates a plan document the caller has already
// read, under the rules [ReadPlanFile] states, and returns the SHA-256 of
// contents in sha256:<hex> form. path names the document in errors and is
// never opened.
//
// The caller reads the file once and hands the bytes here, so the digest, the
// decoded plan and anything else the caller checks against those bytes -- an
// approval signature above all -- describe one read. A second read of the same
// path can return different bytes, and an identity taken from one read beside a
// plan decoded from another names a document that did not run. The digest is
// empty whenever the error is not nil.
func DecodePlanFile(contents []byte, path string) (PlanFile, string, error) {
	if DetectPlanFormat(contents) == PlanFormatHCL {
		return PlanFile{}, "", fmt.Errorf(
			"plan file %s is in the Atlas %s format, which the native `ptah schema apply --plan` does not read; "+
				"apply it with `ptah-compat schema apply --plan file://%s --to <desired state>`, "+
				"or produce a native plan with `ptah schema plan --output <name>%s`",
			path, PlanFileSuffixHCL, path, PlanFileSuffix)
	}
	plan, err := decodePlanJSON(contents, path)
	if err != nil {
		return PlanFile{}, "", err
	}
	return plan, digest.FromBytes(contents).String(), nil
}

// refusePlanAcrossBackslashModes refuses a plan the session reads differently
// from the session it was written for; see [backslashmode.ReadDifferently].
// A saved plan is written for the default sql_mode by construction (see
// [ApplyOptions.forLater]) and runs as written, so on a session whose sql_mode
// names NO_BACKSLASH_ESCAPES a statement that holds a backslash would store
// other characters than the plan declares. The plan records no mode: it could
// only ever record the default one.
func refusePlanAcrossBackslashModes(plan PlanFile, session catalog.ServerInfo) error {
	written := backslashmode.ForLater(session.Capabilities)
	if !backslashmode.ReadDifferently(written, session.Capabilities, plan.StatementSQL()) {
		return nil
	}
	return &BackslashModeError{Err: fmt.Errorf("%w: the plan is written for a session whose sql_mode %s, the session's sql_mode %s, "+
		"and a statement holds a backslash, which the two read differently; apply the desired schema without --plan, "+
		"or connect with a sql_mode without NO_BACKSLASH_ESCAPES", ptaherr.ErrUnsupportedFeature,
		backslashmode.Describe(written), backslashmode.Describe(session.Capabilities))}
}

// BackslashModeError refuses statements that hold a backslash on a session
// that reads them differently from the session they are written for, because
// one sql_mode names NO_BACKSLASH_ESCAPES and the other does not. It is raised
// before any statement is sent: for a saved plan on the target session, and
// for the --dev-url rehearsal on a dev session the target disagrees with. Err
// names both modes and what to do.
type BackslashModeError struct {
	Err error
}

// Error returns the refusal's sentence.
func (e *BackslashModeError) Error() string { return e.Err.Error() }

// Unwrap returns the refusal's sentence as an error, which wraps
// [ptaherr.ErrUnsupportedFeature].
func (e *BackslashModeError) Unwrap() error { return e.Err }

// decodePlanJSON parses and validates the native format_version-1 JSON plan
// document.
func decodePlanJSON(contents []byte, path string) (PlanFile, error) {
	contents = bytes.TrimPrefix(contents, utf8BOM)
	if err := validatePlanJSON(contents); err != nil {
		return PlanFile{}, fmt.Errorf("parse plan file %s: %w", path, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(contents))
	decoder.DisallowUnknownFields()
	var plan PlanFile
	if err := decoder.Decode(&plan); err != nil {
		return PlanFile{}, fmt.Errorf("parse plan file %s: %w", path, err)
	}
	if err := validatePlanFile(plan); err != nil {
		return PlanFile{}, fmt.Errorf("invalid plan file %s: %w", path, err)
	}
	return plan, nil
}

// VerifyPlanTarget checks that the connected database is the state the plan
// was computed against: the dialects must be compatible and the current
// schema, filtered with the plan's recorded selectors and with its role
// memberships narrowed as [rolegraph.ForPlan] says, must match the plan's source
// fingerprint. A plan that holds a backslash is refused on a session whose
// sql_mode names NO_BACKSLASH_ESCAPES, since it is written for the default
// sql_mode. The schema is read at the plan's
// [PlanFile.Schemas] when it records a selection, and otherwise at the
// connection URL's scope together with the plan's [PlanFile.SchemasBeyondURL].
// A drop of a database or a table now holding an object the plan's
// selection leaves out is refused even when the filtered fingerprint is
// unchanged.
// A fingerprint mismatch returns *StalePlanError.
//
// It returns plan with the column type changes its statements make added to
// [PlanFile.Roundings] (see [PlanFile.withStatementRoundings]), which the
// caller runs, so that execution reads the rows of each again.
func VerifyPlanTarget(ctx context.Context, conn *dbschema.DatabaseConnection, plan PlanFile, runtime PlanTargetRuntime) (PlanFile, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return PlanFile{}, err
	}
	if conn == nil {
		return PlanFile{}, errors.New("plan verification requires database connection")
	}
	if err := verifyPlanProvider(plan.Provider, conn.Info()); err != nil {
		return PlanFile{}, err
	}
	// Atlas-format plan files carry no dialect field; for those the rehearsal
	// and desired-state verification pin the semantics instead.
	if plan.Dialect != "" && !planDialectsCompatible(plan.Dialect, conn.Info().Dialect) {
		return PlanFile{}, fmt.Errorf("plan file targets dialect %q, but the --url database dialect is %q",
			plan.Dialect, conn.Info().Dialect)
	}
	if err := refusePlanAcrossBackslashModes(plan, conn.Info()); err != nil {
		return PlanFile{}, err
	}

	current, err := planTargetState(ctx, conn, recordedReadScope(plan), plan.Include, plan.Exclude, runtime)
	if err != nil {
		return PlanFile{}, err
	}
	if err := schemaremoval.RefuseStatements(plan.StatementSQL(), current, conn.Info()); err != nil {
		return PlanFile{}, err
	}
	if err := verifyPlanFingerprints(ctx, conn, plan, current, runtime); err != nil {
		return PlanFile{}, err
	}
	return plan.readStatementRoundings(ctx, conn, current)
}

func verifyPlanFingerprints(
	ctx context.Context, conn *dbschema.DatabaseConnection, plan PlanFile,
	current *catalog.Database, runtime PlanTargetRuntime,
) error {
	fingerprint, err := planSourceFingerprint(ctx, current, conn.Info(), plan.Statements, runtime)
	if err != nil {
		return fmt.Errorf("fingerprint current schema: %w", err)
	}
	if fingerprint != plan.FromFingerprint {
		stale := &StalePlanError{
			PlanFingerprint:     plan.FromFingerprint,
			DatabaseFingerprint: fingerprint,
		}
		if len(rolegraph.Related(current.RoleMemberships, []string{current.ConnectedRole})) > 0 {
			stale.ConnectedRole = current.ConnectedRole
		}
		if plan.Scope != nil {
			dialect := conn.Info().Dialect
			stale.PlanScope = plan.Scope.describe(dialect)
			stale.DatabaseScope = planScopeOf(conn.Info()).describe(dialect)
		}
		return stale
	}
	rows, err := managedRowsFingerprint(ctx, conn, plan.ManagedRows)
	if err != nil {
		return err
	}
	if rows != plan.RowsFingerprint {
		return &StalePlanError{
			PlanFingerprint:     plan.RowsFingerprint,
			DatabaseFingerprint: rows,
			Rows:                true,
		}
	}
	return nil
}

// ReadPlanStatements reads the column type changes the statements of plan
// make against the schema conn holds, and refuses the plan while a row holds a
// value one would change, as [VerifyPlanTarget] does once the plan's
// fingerprint matches. It is for a plan whose fingerprint cannot be computed
// again, as an Atlas .plan.hcl another tool wrote carries: its statements are
// what runs, whatever comparison the plan was computed from. It returns plan
// with the changes in [PlanFile.Roundings], which execution reads again.
func ReadPlanStatements(ctx context.Context, conn *dbschema.DatabaseConnection, plan PlanFile, runtime PlanTargetRuntime) (PlanFile, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return PlanFile{}, err
	}
	if conn == nil {
		return PlanFile{}, errors.New("reading the statements of a plan requires a database connection")
	}
	current, err := planTargetState(ctx, conn, recordedReadScope(plan), plan.Include, plan.Exclude, runtime)
	if err != nil {
		return PlanFile{}, err
	}
	return plan.readStatementRoundings(ctx, conn, current)
}

// readStatementRoundings puts the column type changes the plan's statements
// make in Roundings ([PlanFile.withStatementRoundings]) and reads their rows.
// A row written after planning can hold digits the plan's type change has no
// room for, which a fingerprint does not read.
func (p PlanFile) readStatementRoundings(ctx context.Context, conn *dbschema.DatabaseConnection, current *catalog.Database) (PlanFile, error) {
	p, err := p.withStatementRoundings(ctx, current, conn.Info())
	if err != nil {
		return PlanFile{}, err
	}
	if err := p.refuseRoundedValues(ctx, conn); err != nil {
		return PlanFile{}, err
	}
	return p, nil
}

// refuseRoundedValues reads the rows of the plan's Roundings again, and
// refuses the plan while one holds a value its type change would alter. A plan
// computed with the request to round values reads none. The changes are the
// ones the statements make ([PlanFile.withStatementRoundings]), so each is
// held to the type grammar the scan's SQL is built from ([roundingscan.Check])
// and not to the statements it was read from: a column converted twice, as a
// plan that widens it and then narrows it does, is read as it is narrowed.
func (p PlanFile) refuseRoundedValues(ctx context.Context, conn *dbschema.DatabaseConnection) error {
	if p.ValueRoundingAllowed {
		return nil
	}
	changes := roundingChanges(p.Roundings)
	for i, change := range changes {
		if err := roundingscan.Check(conn.Info().Dialect, change); err != nil {
			return fmt.Errorf("plan statements convert column %q of table %q in a form Ptah cannot read: %w",
				p.Roundings[i].Column, p.Roundings[i].Table, err)
		}
	}
	if err := roundingscan.Refuse(ctx, conn, changes, ""); err != nil {
		return fmt.Errorf("%w. The plan found no such value when it read the table; compute it again, with the request "+
			"to round them if they should change", err)
	}
	return nil
}

// SchemaFingerprint returns a deterministic SHA-256 digest of the catalog,
// including feature objects, facets, and source knowledge encoded by runtime.
// Codec owner, representation, version, and definition identities are part of
// the fingerprint. A missing codec or incompatible source definition refuses
// the fingerprint instead of omitting feature data.
func SchemaFingerprint(ctx context.Context, schema *catalog.Database, runtime schemaext.ModelRuntime) (string, error) {
	return schemafingerprint.Observed(ctx, runtime, schema)
}

// planSourceFingerprint is the fingerprint a saved plan records and
// [VerifyPlanTarget] recomputes: current with server-wide roles and role
// memberships narrowed to the ones this plan depends on (see
// [rolegraph.ForPlan] and [rolegraph.ForPlanRoles]), with the owners of the
// objects whose owning role an exclude selector took out
// ([objectowner.Held]), without the names a provider reserved for its own
// storage ([reservedstorage.Without]), and without the kinds of server-wide
// objects no statement writes: one is shared with every other database of the
// server, and the accounts that save and apply a plan may not both be allowed to
// list the kind ([serverwide.Run.WithWrittenKinds]).
//
// The owners are counted because a plan that drops a view and creates it again
// gives it back to the owner it read, whichever role that is, and nothing
// serializes the owners of an excluded role. Left out, a plan made while one
// role owned the view would give it to that role after another took it over.
//
// The rest of what such a plan puts back is counted for the same reason, where
// the plan drops a view or a routine: see [heldStateSource].
//
// The reserved names are left out because the apply creates one of them
// before it verifies the plan: an executable provider's lock holds an object
// of its own, such as YDB's coordination node, and the first apply on a
// database that never held the lock creates it. Counted, the reservation made
// that apply refuse its own plan as stale. No plan statement can read or
// change the storage, since the comparison refuses a declaration under a
// reserved name.
//
// The statements are an input because a plan can name a role nothing in the
// database refers to yet. Both halves read them from the plan itself, which is
// what lets a `.plan.hcl` document, which has no field to record the roles in,
// recompute the same answer. The bodies have their comments stripped, because
// the `.plan.hcl` writer adds one above each statement and the words in it name
// nothing.
func planSourceFingerprint(ctx context.Context,
	current *catalog.Database,
	info catalog.ServerInfo,
	statements []PlanStatement,
	runtime schemaext.ModelRuntime,
) (string, error) {
	bodies := make([]string, 0, len(statements))
	for _, statement := range statements {
		bodies = append(bodies, sqlutil.StripCommentsForDialect(statement.SQL, info.Dialect))
	}
	unreserved, err := reservedstorage.Without(current)
	if err != nil {
		return "", err
	}
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return "", err
	}
	unreserved = serverwide.Of(info.Dialect, bodies).WithWrittenKinds(unreserved, runtime.Codecs().ServerObjectKinds())
	scoped := *unreserved
	target := schemacompare.Descriptor(info.Dialect)
	roleScope := target.Roles.OutOfScope
	scoped.RoleMemberships = rolegraph.ForPlan(current, bodies, roleScope, info.Capabilities)
	scoped.Roles = rolegraph.ForPlanRoles(current, bodies, roleScope, info.Capabilities)
	scoped.ObjectOwners = objectowner.Held(unreserved)
	fingerprint, err := SchemaFingerprint(ctx, &scoped, runtime)
	if err != nil {
		return "", err
	}
	held, err := heldStateSource(unreserved, bodies, info.IdentifierSemantics)
	if err != nil {
		return "", err
	}
	if held != "" {
		fingerprint = digest.FromString(fingerprint + "\nheld on dropped objects\n" + held).String()
	}
	// A database default can change while every existing column retains its
	// stored collation. The plan still depends on that default when its DDL
	// lets the server choose a collation.
	if target.Columns.CollationNames.DatabaseDefault != "" && scoped.CurrentCollate != "" {
		return digest.FromString(fingerprint + "\ndatabase collation\n" + scoped.CurrentCollate).String(), nil
	}
	return fingerprint, nil
}

// defaultPlanName derives a plan's name from what it was computed between. The
// rows fingerprint joins only when there is one, so a plan that declares no
// rows keeps the name it always had.
func defaultPlanName(fromFingerprint, toFingerprint, rowsFingerprint string) string {
	source := fromFingerprint + "\n" + toFingerprint
	if rowsFingerprint != "" {
		source += "\n" + rowsFingerprint
	}
	sum := digest.FromString(source).Encoded()
	return "plan_" + sum[:planNameHashLength]
}

// managedRowsFingerprint reads every row set again and digests what it holds.
//
// It is the one function both halves call: `schema plan` to record the digest,
// and [VerifyPlanTarget] to recompute it. Each set reads exactly the columns
// the comparison read, the rows are put in key order, and the whole list is
// encoded as JSON, whose map keys are sorted, so two reads of unchanged rows
// through one build agree byte for byte. No sets means no rows fingerprint.
func managedRowsFingerprint(ctx context.Context, conn *dbschema.DatabaseConnection, sets []PlanRowSet) (string, error) {
	read := make([]planRowRead, 0, len(sets))
	for _, set := range sets {
		qualified := schemamodel.QualifyTableName(set.Schema, set.Table)
		rows, err := dbschema.ReadKeyedTableRows(ctx, conn, set.Schema, set.Table, set.Columns, set.Keys)
		if err != nil {
			return "", fmt.Errorf("fingerprint declared rows of %s: %w", qualified, err)
		}
		read = append(read, planRowRead{PlanRowSet: set, Rows: rows})
	}
	return fingerprintRowReads(read)
}

// planRowRead never leaves the planning process. Only the column selection
// and digest belong in a saved plan.
type planRowRead struct {
	PlanRowSet
	Rows []map[string]any `json:"rows"`
}

func fingerprintRowReads(read []planRowRead) (string, error) {
	if len(read) == 0 {
		return "", nil
	}
	read = slices.Clone(read)
	for index, set := range read {
		rows := slices.Clone(set.Rows)
		qualified := schemamodel.QualifyTableName(set.Schema, set.Table)
		keyed := make([]string, len(rows))
		for i, row := range rows {
			// The PostgreSQL driver scans timestamptz in the process location.
			// Normalize before sorting keys and encoding the rows.
			cloned := false
			for column, value := range row {
				if instant, ok := value.(time.Time); ok {
					if !cloned {
						row = maps.Clone(row)
						rows[i] = row
						cloned = true
					}
					row[column] = instant.UTC()
				}
			}
			values := make([]any, len(set.Keys))
			for position, key := range set.Keys {
				values[position] = row[key]
			}
			encoded, err := json.Marshal(values)
			if err != nil {
				return "", fmt.Errorf("fingerprint declared rows of %s: encode key: %w", qualified, err)
			}
			keyed[i] = string(encoded)
		}
		order := make([]int, len(rows))
		for i := range order {
			order[i] = i
		}
		slices.SortStableFunc(order, func(left, right int) int {
			return strings.Compare(keyed[left], keyed[right])
		})
		sorted := make([]map[string]any, len(rows))
		for i, index := range order {
			sorted[i] = rows[index]
		}
		read[index].Rows = sorted
	}
	payload, err := json.Marshal(read)
	if err != nil {
		return "", fmt.Errorf("fingerprint declared rows: %w", err)
	}
	return digest.FromBytes(payload).String(), nil
}

// PlanRounding is one column type change a saved plan reads the rows of again
// before it runs; see [PlanFile.Roundings].
type PlanRounding struct {
	// Table is the column's table, as the comparison names it.
	Table string `json:"table"`
	// Column is the column's name.
	Column string `json:"column"`
	// HeldType is the type the database held, as its catalog spells it, and
	// DeclaredType the type the plan converts the column to, as the plan's
	// statement spells it. A fractional scan converts each value to DeclaredType,
	// and a scan of another loss of digits or of the time of day reads the
	// converted value back in HeldType; a time-zone-loss scan counts non-NULL
	// values without converting them. The two types say which scan runs.
	HeldType     string `json:"held_type"`
	DeclaredType string `json:"declared_type"`
	// Collation is the SQL Server destination collation as written. Empty
	// uses the database default.
	Collation string `json:"collation,omitempty"`
	// CodePageConversion marks a SQL Server character set translation that
	// may discard characters even when the column keeps its SQL type.
	CodePageConversion bool `json:"code_page_conversion,omitempty"`
	// Temporal reports a temporal type; false reports a number.
	Temporal bool `json:"temporal,omitempty"`
	// Unread reports a conversion whose values Ptah cannot read, which the
	// scan refuses while the column holds a non-NULL value.
	Unread bool `json:"unread,omitempty"`
}

// planRoundings records only freshly rendered statements. A comparison may
// resolve a type alias through a session setting; the saved scan must instead
// use the spelling the ALTER applies, with a domain read as its base type: the
// one a CREATE DOMAIN of the plan declares, or else the one domains, the
// database's, holds. Decoding never repairs a saved record.
func planRoundings(changes []roundingscan.Change, dialect string, statements []string, domains typechange.Domains) ([]PlanRounding, error) {
	if len(changes) == 0 {
		return nil, nil
	}
	recorded := make([]PlanRounding, len(changes))
	for i, change := range changes {
		target, err := roundingscan.StatementType(dialect, statements, change, domains)
		if err != nil {
			return nil, fmt.Errorf("record plan rounding %d: %w", i+1, err)
		}
		change.DeclaredType = target
		if err := roundingscan.Check(dialect, change); err != nil {
			return nil, fmt.Errorf("record plan rounding %d: %w", i+1, err)
		}
		recorded[i] = PlanRounding{
			Table: change.Table, Column: change.Column, HeldType: change.HeldType, DeclaredType: change.DeclaredType,
			Temporal: change.Temporal, Unread: change.Unread, Collation: change.Collation, CodePageConversion: change.CodePageConversion,
		}
	}
	return recorded, nil
}

func roundingChanges(recorded []PlanRounding) []roundingscan.Change {
	changes := make([]roundingscan.Change, len(recorded))
	for i, rounding := range recorded {
		changes[i] = roundingscan.Change{
			Table: rounding.Table, Column: rounding.Column, HeldType: rounding.HeldType, DeclaredType: rounding.DeclaredType,
			Temporal: rounding.Temporal, Unread: rounding.Unread, Collation: rounding.Collation, CodePageConversion: rounding.CodePageConversion,
		}
	}
	return changes
}

// validatePlanRoundings refuses a rounding record the plan's own comparison
// could not have written. The scan builds SQL from each record and runs it
// before the plan is shown for approval, on --dry-run too, so a record is held
// to the type grammar, to a change that keeps fewer digits on the plan's
// dialect ([roundingscan.Check]), and to the type its ALTER TABLE applies.
// Anyone can edit a plan file; without this a record could carry SQL of its
// own into that scan, read a column the plan leaves alone, or check a type
// that preserves more digits than the statement does.
func validatePlanRoundings(plan PlanFile) error {
	for i, rounding := range plan.Roundings {
		change := roundingChanges([]PlanRounding{rounding})[0]
		if err := roundingscan.Check(plan.Dialect, change); err != nil {
			return fmt.Errorf("plan rounding %d is not a change the plan records: %w", i+1, err)
		}
		if err := roundingscan.CheckStatements(plan.Dialect, plan.StatementSQL(), change); err != nil {
			return fmt.Errorf("plan rounding %d is not a change the plan records: %w", i+1, err)
		}
	}
	return nil
}

// validateTargetPlanRoundings supplies the dialect an Atlas-format plan omits.
func validateTargetPlanRoundings(plan PlanFile, conn *dbschema.DatabaseConnection) error {
	if plan.Dialect == "" && conn != nil {
		plan.Dialect = conn.Info().Dialect
	}
	return validatePlanRoundings(plan)
}

func validatePlanFile(plan PlanFile) error {
	if err := validatePlanProvider(plan.Provider); err != nil {
		return err
	}
	if plan.FormatVersion != PlanFormatVersion {
		return fmt.Errorf("unsupported plan format_version %d (this Ptah build supports %d)",
			plan.FormatVersion, PlanFormatVersion)
	}
	if strings.TrimSpace(plan.Dialect) == "" {
		return errors.New("plan dialect is required")
	}
	if strings.TrimSpace(plan.FromFingerprint) == "" {
		return errors.New("plan from_fingerprint is required")
	}
	if err := validatePlanRowSets(plan); err != nil {
		return err
	}
	if err := validatePlanRoundings(plan); err != nil {
		return err
	}
	if err := renderer.ValidateAnnotations(plan.Annotations, len(plan.Statements)); err != nil {
		return err
	}
	if len(plan.Statements) == 0 && len(plan.Annotations) == 0 {
		return errors.New("plan contains no statements or annotations")
	}
	for i, statement := range plan.Statements {
		if err := validatePlanNative(plan, statement); err != nil {
			return fmt.Errorf("plan statement %d %w", i+1, err)
		}
		if err := txrequire.ValidateRequirements(statement.Transactions); err != nil {
			return fmt.Errorf("plan statement %d: %w", i+1, err)
		}
		if err := validatePlanStatementAccess(statement); err != nil {
			return fmt.Errorf("plan statement %d: %w", i+1, err)
		}
	}
	return nil
}

// validatePlanStatementAccess refuses an access assessment the planner could
// not have written: an unrecognized value, one without its reason, a reason
// without a value, one on a statement no owner operation rendered, or one
// recorded beside a severity lower than the assessment requires.
func validatePlanStatementAccess(statement PlanStatement) error {
	if statement.Access == "" {
		if statement.AccessReason != "" {
			return errors.New("access_reason is recorded without access")
		}
		return nil
	}
	if err := (schemaext.AccessEffect{Access: statement.Access, Reason: statement.AccessReason}).Validate(); err != nil {
		return err
	}
	if !statement.Owned {
		return fmt.Errorf("access %q is recorded on a statement no owner operation rendered", statement.Access)
	}
	if required := safety.AccessSeverity(statement.Access); risk.Rank(statement.Severity) < risk.Rank(required) {
		return fmt.Errorf("access %q requires severity %s or higher, and the statement records %s",
			statement.Access, required, statement.Severity)
	}
	return nil
}

// validatePlanRowSets refuses a plan whose rows fingerprint and row sets
// disagree about whether rows were read. One without the other is a plan that
// would verify nothing, or verify against a digest of nothing: an edited file,
// not something `schema plan` writes.
func validatePlanRowSets(plan PlanFile) error {
	if (len(plan.ManagedRows) == 0) != (plan.RowsFingerprint == "") {
		return errors.New("plan managed_rows and rows_fingerprint must be recorded together")
	}
	if plan.RowsFingerprint != "" {
		if _, err := digest.Parse(plan.RowsFingerprint); err != nil {
			return fmt.Errorf("plan rows_fingerprint is not a digest: %w", err)
		}
	}
	for i, set := range plan.ManagedRows {
		if strings.TrimSpace(set.Table) == "" {
			return fmt.Errorf("plan managed_rows entry %d names no table", i+1)
		}
		if len(set.Keys) == 0 {
			return fmt.Errorf("plan managed_rows entry %d names no key column", i+1)
		}
		if len(set.Columns) == 0 {
			return fmt.Errorf("plan managed_rows entry %d names no column", i+1)
		}
	}
	return nil
}

// planDialectsCompatible reports whether a plan file's dialect and the
// connection's name one engine: two spellings the process registry folds onto
// one dialect, such as postgresql and postgres, or two that fold onto none and
// are equal without regard to case.
func planDialectsCompatible(planDialect, connDialect string) bool {
	return normalizePlanDialect(planDialect) == normalizePlanDialect(connDialect)
}

func normalizePlanDialect(dialect string) string {
	if canonical := platform.NormalizeDialect(dialect); canonical != "" {
		return canonical
	}
	return strings.ToLower(strings.TrimSpace(dialect))
}

// reportPlanDevURLProvisionsNothing names the half of --dev-url that a saved
// plan cannot consume.
//
// `schema plan` loads local desired-state files only, so there is no migration
// directory to replay and nothing for a provisioned dev database to do. The
// value is still read for its schema scope and still checked against the
// target's dialect, so the flag is not inert -- but a `docker://` value asks
// for a container, and starting none without saying so is the shape
// stokaro/ptah#1635 objected to: accepted, checked, and then silently not
// acted on.
func reportPlanDevURLProvisionsNothing(diagnostics io.Writer, devURL string) {
	if diagnostics == nil || !atlasurl.IsDockerURL(devURL) {
		return
	}
	fmt.Fprintln(diagnostics,
		"Warning: --dev-url names a container, and schema plan starts none: a saved plan reads "+
			"local schema files, so it has nothing to replay on a dev database. The URL is still "+
			"read for its schema and checked against the target's dialect.")
}

// namedSQL keeps the directive block separate from the change name on
// both the printed plan and the SQL embedded in an Atlas plan file.
func (s PlanStatement) namedSQL(sql string) string {
	header := ""
	if strings.HasPrefix(sql, PlanDirectiveComment+planDirectiveNamespace) {
		if prefix, body, ok := strings.Cut(sql, "\n\n"); ok {
			header, sql = prefix+"\n\n", body
		}
	}
	return header + atlasreport.NameStatement(s.Change, sql, s.ExplainingLines)
}
