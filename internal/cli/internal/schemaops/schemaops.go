// Package schemaops contains shared command-line schema comparison helpers.
package schemaops

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/dataext"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/datamigrate"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/declaredenum"
	"ptah.run/internal/errorkind"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/schemavalidate"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/unmodelednote"
	"ptah.run/migration/schemadiff"
)

// Runtime selects the same feature owners for source loading and comparison.
type Runtime interface {
	dataext.Runtime
	schemadiff.DatabaseRuntime
	schemaload.Owners
	selectext.Runtime
}

// CompareOptions configures a live schema comparison.
type CompareOptions struct {
	// Runtime selects the model services used for the comparison.
	Runtime        Runtime
	Source         schemaload.Options
	DatabaseURL    string
	ConnectTimeout time.Duration
	IgnoredTables  []string
	// Schemas names the schemas the database is read at. Empty reads what
	// `schema apply` reads: the schemas the URL covers, every schema of the
	// database when it pins none, and every schema the desired schema names.
	Schemas []string
	// Include and Exclude select what both comparison sides keep, with the
	// selectors `schema diff` takes. See [atlasschema.LiveSelection], which says
	// how Schemas joins them.
	Include []string
	// IncludeSource names where Include was written; see
	// [atlasfilter.Scope.IncludeSource].
	IncludeSource string
	Exclude       []string
	// ExcludeSources names where the run read each Exclude selector, for the
	// warning about one that matched nothing; see
	// [atlasfilter.ExcludeSources]. Nil names every selector as --exclude's.
	ExcludeSources atlasfilter.ExcludeSources
	// HistoryTables is [atlasschema.LiveSelection.HistoryTables].
	HistoryTables revisiontable.Tables
	// Diagnostics receives the warning for an Exclude selector that matched
	// nothing. Nil writes no warning.
	Diagnostics io.Writer
	// ManagedData asks for the reference rows the desired schema declares to be
	// compared against the live table as well as its structure, filling
	// [CompareResult.DataDrift]. The comparison runs on the connection the
	// structural read already opened and costs one SELECT per declared table,
	// so a caller that does not report row drift leaves it off. That SELECT is
	// also a privilege the structural read alone does not need, which is why
	// the caller asks for it rather than getting it by default.
	ManagedData bool
	// IgnoredExtensions names database extensions the comparison leaves alone,
	// added to Ptah's own defaults rather than replacing them. Resolve it with
	// [ptah.run/internal/cli/internal/dbcli.CompareOptionsIgnoringExtensions],
	// which answers for both the flag and the project config; the zero value
	// keeps the defaults.
	IgnoredExtensions []string
	// DiffPolicy is the policy the plans of the project env follow, from
	// [atlasschema.ProjectDiffPolicy]. The comparison reports what it skips. A
	// comparison is refused where such a plan drops an object the env's
	// schema.mode block leaves undecided; see
	// [atlasschema.DiffPolicy.RefuseUndecidedDrops].
	DiffPolicy atlasschema.DiffPolicy
	// WholeServer reads a MySQL or MariaDB URL that names no database as the
	// whole server, as `schema apply` reads it, through
	// [dbschema.ConnectToServer]. Without it such a URL is refused, as a
	// command that reads one database refuses it. Every other URL connects the
	// same either way.
	WholeServer bool
}

// CompareResult is the output of a live schema comparison.
type CompareResult struct {
	Sources     string
	DatabaseURL string
	Dialect     string
	Generated   *schemamodel.Database
	Database    *catalog.Database
	Diff        *difftypes.SchemaDiff
	// Undecided are the declared objects the comparison withheld: the read of
	// the database did not describe their kind, so nothing checked whether they
	// exist, and Diff plans nothing for them. Sorted by kind and then name. An
	// empty Diff beside a non-empty Undecided has not shown that the database
	// matches.
	Undecided schemadiff.Diagnostics
	// Undescribed are the schemas Diff removes tables from only because the
	// read reached a schema nobody named; see
	// [schemascope.UndescribedRemovals]. A caller warns about each one with
	// [schemascope.WarnUndescribed].
	Undescribed []schemascope.Undescribed
	// DataDrift is the reference-row comparison, in counts, and is nil when
	// [CompareOptions.ManagedData] did not ask for one. A non-nil DataDrift
	// with no tables is a comparison that ran and found the declared rows in
	// place, which is a different answer from one that never ran.
	DataDrift *datamigrate.Summary
	// UnmatchedExclude are the Exclude selectors that matched nothing on
	// either side, in the order the warning on Diagnostics names them, and nil
	// when every selector matched.
	UnmatchedExclude []string
	// IgnoredTables are the tables [CompareOptions.IgnoredTables] left out, by
	// their qualified names, sorted, and UnmatchedIgnore the entries of it that
	// named no table on either side.
	IgnoredTables   []string
	UnmatchedIgnore []string
}

// NotCompared returns what the read recorded of a kind the comparison does not
// read: the objects a report of no differences says nothing about. A result with
// no read has none.
//
// The publications the read found are among them while the desired schema
// declares none; see [unmodelednote.NotCompared].
func (r *CompareResult) NotCompared() []catalog.UnmodeledObject {
	if r.Database == nil {
		return nil
	}
	return unmodelednote.NotCompared(r.Generated, r.Database)
}

// Native URL names come from the frozen connection selection. The connector
// still checks that selection before opening any target.
func comparisonDialect(ctx context.Context, address string) (string, error) {
	targets := dbschema.NativeTargets(ctx)
	if len(targets) == 0 {
		return providerurl.DialectFromFlag(ctx, address, "--db-url")
	}
	source, err := atlassource.Classify(address, targets)
	if err != nil {
		return "", err
	}
	if source.Kind != atlassource.KindDatabase {
		return "", fmt.Errorf("schema comparison requires a database URL")
	}
	return source.Dialect, nil
}

// Compare resolves the desired schema from Go entities, schema files, and/or an
// external command, reads the live database schema, applies command filters, and
// returns a dialect-aware schema diff.
//
//nolint:gocyclo // Both sides of the comparison share resolution and scope validation.
func Compare(ctx context.Context, opts CompareOptions) (*CompareResult, error) {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return nil, err
	}
	if opts.DatabaseURL == "" {
		return nil, fmt.Errorf("database URL is required")
	}
	selection := atlasschema.LiveSelection{
		Schemas:        opts.Schemas,
		Include:        opts.Include,
		IncludeSource:  opts.IncludeSource,
		Exclude:        opts.Exclude,
		ExcludeSources: opts.ExcludeSources,
		HistoryTables:  opts.HistoryTables,
		Diagnostics:    opts.Diagnostics,
	}
	if err := selection.Validate(opts.Runtime.Selections()); err != nil {
		return nil, err
	}
	ctx = selection.ReadContext(ctx, opts.Runtime.Selections())
	dialect, err := comparisonDialect(ctx, opts.DatabaseURL)
	if err != nil {
		return nil, err
	}
	if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
		return nil, err
	}

	// Connected first: the server names the dialect a SQL schema file is read
	// in, because a postgres:// URL reaches CockroachDB too (stokaro/ptah#3952).
	connectCtx, cancelConnect := dbcli.ConnectContext(ctx, opts.ConnectTimeout)
	connect := dbschema.ConnectToDatabase
	if opts.WholeServer {
		connect = dbschema.ConnectToServer
	}
	conn, err := connect(connectCtx, opts.DatabaseURL)
	cancelConnect()
	if err != nil {
		return nil, fmt.Errorf("error connecting to database: %w", errorkind.TargetConnection(err))
	}
	defer dbschema.CloseAndWarn(conn)

	loadOpts := opts.Source
	loadOpts.Owners = opts.Runtime
	desired, err := schemaload.LoadContext(ctx, loadOpts.ForServer(conn.Info()))
	if err != nil {
		return nil, err
	}
	// Placed and read as `schema apply` and `schema compare` place and read
	// them, so the comparison finds what apply plans and names each object by
	// its schema; see [schemacompare.PlaceUnqualifiedNames] and
	// [readscope.Qualified]. On a realm-scoped PostgreSQL URL without them, a
	// table of the current schema reads with no schema on both sides, and an
	// IgnoredTables entry such as public.audit_log matches neither.
	desired, err = schemacompare.PlaceUnqualifiedNames(conn.Info(), desired)
	if err != nil {
		return nil, err
	}
	// Checked on the placed schema and ahead of the selection and
	// IgnoredTables, as `schema apply` checks it; see
	// [schemavalidate.CollectTargetColumnReferenceProblems].
	problems, err := schemavalidate.CollectTargetColumnReferenceProblems(opts.Runtime, desired, conn.Info().Dialect)
	if err != nil {
		return nil, err
	}
	if len(problems) != 0 {
		return nil, errors.New(problems[0].String())
	}
	ctx = readscope.Qualified(ctx)

	schemas, err := schemascope.ComparisonReadNames(ctx, conn.Info(), opts.Schemas, conn, desired)
	if err != nil {
		return nil, fmt.Errorf("error reading database schema: %w", err)
	}
	dbSchema, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, schemas)
	if err != nil {
		return nil, fmt.Errorf("error reading database schema: %w", errorkind.TargetRead(err))
	}

	// Both selections are measured against what the read found, so a table that
	// both flags name counts for each of them.
	ignoredTables, unmatchedIgnore := matchIgnoredTables(desired, dbSchema, opts.IgnoredTables)
	if len(unmatchedIgnore) > 0 && opts.Diagnostics != nil {
		fmt.Fprintf(opts.Diagnostics, "Warning: the --ignore selection matched no tables: %s.\n", quotedList(unmatchedIgnore))
	}
	info := conn.Info()
	selection.Names = conn
	var unmatched []string
	selection.Unmatched = func(report atlasfilter.ExcludeReport) {
		unmatched = opts.ExcludeSources.Ordered(report.Unmatched)
	}
	dbSchema, desired, err = selection.Apply(ctx, opts.Runtime, info, dbSchema, desired)
	if err != nil {
		return nil, err
	}
	if len(opts.IgnoredTables) > 0 {
		desired, dbSchema = filterIgnoredTables(desired, dbSchema, opts.IgnoredTables)
	}

	if err := schemascope.RefuseOutsideTargetDatabase(info, desired); err != nil {
		return nil, err
	}
	compareOpts := config.DefaultCompareOptions()
	compareOpts.IgnoredExtensions = append(compareOpts.IgnoredExtensions, opts.IgnoredExtensions...)
	// Every caller reports on the connected server, so the comparison reads
	// what that server accepts, as `schema apply` does; see
	// [config.CompareOptions.PlansForConnectedServer].
	compareOpts.PlansForConnectedServer = true
	if err := opts.DiffPolicy.RequestReorder(compareOpts); err != nil {
		return nil, err
	}
	diff, undecided, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(
		ctx,
		conn,
		desired,
		dbSchema,
		compareOpts, opts.Runtime,
	)
	if err != nil {
		return nil, fmt.Errorf("error comparing schemas: %w", err)
	}
	if err := opts.DiffPolicy.RefuseUndecidedDrops(opts.Runtime, diff, desired, info.Dialect); err != nil {
		return nil, err
	}
	undescribed, err := schemascope.UndescribedRemovals(info, opts.Schemas, desired, diff)
	if err != nil {
		return nil, fmt.Errorf("error comparing schemas: %w", err)
	}

	// The row comparison runs here rather than in the calling command so it
	// reuses the connection the structural read opened, which the deferred
	// close above would already have returned by the time a command saw the
	// result.
	dataDrift, err := compareManagedData(ctx, conn, opts.Runtime, desired, dbSchema, opts)
	if err != nil {
		return nil, err
	}

	return &CompareResult{
		Sources:     loadOpts.Sources(),
		DatabaseURL: dburldisplay.Format(opts.DatabaseURL),
		Dialect:     info.Dialect,
		Generated:   desired,
		Database:    dbSchema,
		Diff:        diff,
		Undecided:   undecided,
		Undescribed: undescribed,
		DataDrift:   dataDrift,

		UnmatchedExclude: unmatched,
		IgnoredTables:    ignoredTables,
		UnmatchedIgnore:  unmatchedIgnore,
	}, nil
}

// compareManagedData compares the declared reference rows against the live
// table when the caller asked for it, and answers nil when it did not.
//
// It reads the filtered desired schema and the filtered live schema, so a table
// excluded with --ignore or --exclude is excluded from the row comparison the
// same way it is excluded from the structural one.
func compareManagedData(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	owners dataext.Runtime,
	desired *schemamodel.Database,
	live *catalog.Database,
	opts CompareOptions,
) (*datamigrate.Summary, error) {
	if !opts.ManagedData {
		return nil, nil
	}
	data, err := owners.DataServices(conn.Info().Dialect)
	if err != nil {
		return nil, fmt.Errorf("error comparing declared rows: %w", err)
	}
	summary, err := datamigrate.Inspect(ctx, conn, datamigrate.Options{
		Desired:  desired,
		RowRoots: opts.Source.ProjectEnv.RowFileRoots(opts.Source.RootDirs, opts.Source.SchemaFiles),
		Live:     live,
		Data:     data,
	})
	if err != nil {
		return nil, fmt.Errorf("error comparing declared rows: %w", err)
	}
	return summary, nil
}

// matchIgnoredTables returns the tables of either side that names leaves out, by
// qualified name and sorted, and the names no table has.
func matchIgnoredTables(desired *schemamodel.Database, live *catalog.Database, names []string) (tables, unmatched []string) {
	type candidate struct{ qualified, name string }
	candidates := make([]candidate, 0, len(desired.Tables)+len(live.Tables))
	for _, table := range desired.Tables {
		candidates = append(candidates, candidate{qualified: table.QualifiedName(), name: table.Name})
	}
	for _, table := range live.Tables {
		candidates = append(candidates, candidate{qualified: table.QualifiedName(), name: table.Name})
	}
	for _, name := range names {
		entry, matched := tableSet([]string{name}), false
		for _, table := range candidates {
			if isIgnoredTable(entry, table.qualified, table.name) {
				tables, matched = append(tables, table.qualified), true
			}
		}
		if !matched {
			unmatched = append(unmatched, name)
		}
	}
	slices.Sort(tables)
	return slices.Compact(tables), unmatched
}

func quotedList(names []string) string {
	quoted := make([]string, 0, len(names))
	for _, name := range names {
		quoted = append(quoted, strconv.Quote(name))
	}
	return strings.Join(quoted, ", ")
}

// Only drop a shared enum if both sides agree it belongs exclusively to
// ignored tables. A table present on one side alone cannot remove the
// enum from the other side of a comparison.
func filterIgnoredTables(desired *schemamodel.Database, live *catalog.Database, names []string) (*schemamodel.Database, *catalog.Database) {
	declared, read := FilterGeneratedTables(desired, names), FilterDatabaseTables(live, names)
	if len(declared.Enums) == len(desired.Enums) && len(read.Enums) == len(live.Enums) {
		return declared, read
	}
	kept := make(map[pgtypename.Declaration]bool)
	for _, e := range declared.Enums {
		kept[declaredenum.Declaration(e.Schema, e.Name)] = true
	}
	for _, e := range read.Enums {
		kept[declaredenum.Declaration(e.Schema, e.Name)] = true
	}
	declared.Enums = declaredenum.Keep(desired.Enums, func(i int) bool {
		e := desired.Enums[i]
		return kept[declaredenum.Declaration(e.Schema, e.Name)]
	})
	read.Enums = declaredenum.Keep(live.Enums, func(i int) bool {
		e := live.Enums[i]
		return kept[declaredenum.Declaration(e.Schema, e.Name)]
	})
	return declared, read
}

// FilterGeneratedTables returns a shallow copy of db without ignored tables and
// their table-scoped schema objects.
func FilterGeneratedTables(db *schemamodel.Database, ignoredTables []string) *schemamodel.Database {
	if db == nil {
		return nil
	}
	ignored := tableSet(ignoredTables)
	if len(ignored) == 0 {
		return db
	}

	filtered := *db
	ignoredStructs := make(map[string]struct{})
	filtered.Tables = keep(db.Tables, func(table schemamodel.Table) bool {
		if isIgnoredTable(ignored, table.QualifiedName(), table.Name) {
			ignoredStructs[table.StructName] = struct{}{}
			return false
		}
		return true
	})
	var ignoredFields schemamodel.Database
	filtered.Fields = keep(db.Fields, func(field schemamodel.Field) bool {
		_, ignore := ignoredStructs[field.StructName]
		if ignore {
			ignoredFields.Fields = append(ignoredFields.Fields, field)
		}
		return !ignore
	})
	filtered.Indexes = keep(db.Indexes, func(index schemamodel.Index) bool {
		if _, ignore := ignoredStructs[index.StructName]; ignore {
			return false
		}
		if index.TableName != "" {
			return !isIgnoredTable(ignored, index.TableName)
		}
		return true
	})
	filtered.Constraints = keep(db.Constraints, func(constraint schemamodel.Constraint) bool {
		if _, ignore := ignoredStructs[constraint.StructName]; ignore {
			return false
		}
		if constraint.Table != "" {
			return !isIgnoredTable(ignored, constraint.Table)
		}
		return true
	})
	filtered.EmbeddedFields = keep(db.EmbeddedFields, func(field schemamodel.EmbeddedField) bool {
		_, ignore := ignoredStructs[field.StructName]
		return !ignore
	})
	filtered.Triggers = keep(db.Triggers, func(trigger schemamodel.Trigger) bool {
		_, ignoredOwner := ignoredStructs[trigger.StructName]
		return !ignoredOwner && !isIgnoredTable(ignored, trigger.Table)
	})
	filtered.RLSPolicies = keep(db.RLSPolicies, func(policy schemamodel.RLSPolicy) bool {
		return !isIgnoredTable(ignored, policy.Table)
	})
	filtered.RLSEnabledTables = keep(db.RLSEnabledTables, func(table schemamodel.RLSEnabledTable) bool {
		return !isIgnoredTable(ignored, table.Table)
	})
	filtered.FeatureObjects = withoutIgnoredChildren(db.FeatureObjects, ignored)
	// A table nobody is checking has no rows to check either. Leaving the
	// declaration in place would make a row comparison read a table the
	// structural comparison had already dropped, and --ignore would exclude a
	// table from half the check.
	filtered.ManagedData = keep(db.ManagedData, func(md schemamodel.ManagedData) bool {
		return !isIgnoredTable(ignored, schemamodel.QualifyTableName(md.Schema, md.Table), md.Table)
	})
	filtered.Dependencies = filterDependencies(db.Dependencies, ignored)
	filtered.SelfReferencingForeignKeys = filterSelfReferencingForeignKeys(db.SelfReferencingForeignKeys, ignored)
	// An enum leaves with the ignored tables only where nothing that stays
	// names it.
	used, ignoredUse := declaredenum.Used(db.Enums, &filtered), declaredenum.Used(db.Enums, &ignoredFields)
	filtered.Enums = declaredenum.Keep(db.Enums, func(i int) bool { return used[i] || !ignoredUse[i] })

	return &filtered
}

// FilterDatabaseTables returns a shallow copy of db without ignored tables and
// their table-scoped schema objects.
func FilterDatabaseTables(db *catalog.Database, ignoredTables []string) *catalog.Database {
	if db == nil {
		return nil
	}
	ignored := tableSet(ignoredTables)
	if len(ignored) == 0 {
		return db
	}

	filtered := *db
	var ignoredTablesRead catalog.Database
	filtered.Tables = keep(db.Tables, func(table catalog.Table) bool {
		ignore := isIgnoredTable(ignored, table.QualifiedName(), table.Name)
		if ignore {
			ignoredTablesRead.Tables = append(ignoredTablesRead.Tables, table)
		}
		return !ignore
	})
	filtered.Indexes = keep(db.Indexes, func(index catalog.Index) bool {
		return !isIgnoredTable(ignored, index.QualifiedTableName(), index.TableName)
	})
	filtered.Constraints = keep(db.Constraints, func(constraint catalog.Constraint) bool {
		return !isIgnoredTable(ignored, constraint.QualifiedTableName(), constraint.TableName)
	})
	filtered.Triggers = keep(db.Triggers, func(trigger catalog.Trigger) bool {
		return !isIgnoredTable(ignored, catalog.QualifyTableName(trigger.Schema, trigger.Table), trigger.Table)
	})
	filtered.RLSPolicies = keep(db.RLSPolicies, func(policy catalog.RLSPolicy) bool {
		return !isIgnoredTable(ignored, policy.Table)
	})
	filtered.FeatureObjects = withoutIgnoredChildren(db.FeatureObjects, ignored)
	used, ignoredUse := declaredenum.UsedByCatalog(db.Enums, &filtered), declaredenum.UsedByCatalog(db.Enums, &ignoredTablesRead)
	filtered.Enums = declaredenum.Keep(db.Enums, func(i int) bool { return used[i] || !ignoredUse[i] })

	return &filtered
}

func tableSet(names []string) map[string]struct{} {
	set := make(map[string]struct{})
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name != "" {
			set[name] = struct{}{}
		}
	}
	return set
}

// withoutIgnoredChildren leaves out the feature objects an ignored table
// owns, such as its row-level security policies: a table nobody is checking
// has no children to check either, and a child left behind names a table the
// schema no longer holds.
func withoutIgnoredChildren(objects schemaext.Objects, ignored map[string]struct{}) schemaext.Objects {
	return objects.Select(func(ref objectidentity.ID) bool {
		return ref.Parent.Empty() || !isIgnoredTable(ignored, schemamodel.QualifyTableName(ref.Schema.Authored(), ref.Parent.Source), ref.Parent.Source)
	})
}

func isIgnoredTable(ignored map[string]struct{}, names ...string) bool {
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if _, ok := ignored[name]; ok {
			return true
		}
		if idx := strings.LastIndex(name, "."); idx >= 0 {
			if _, ok := ignored[name[idx+1:]]; ok {
				return true
			}
		}
	}
	return false
}

func keep[T any](items []T, shouldKeep func(T) bool) []T {
	out := make([]T, 0, len(items))
	for _, item := range items {
		if shouldKeep(item) {
			out = append(out, item)
		}
	}
	return out
}

func filterDependencies(in map[string][]string, ignored map[string]struct{}) map[string][]string {
	if in == nil {
		return nil
	}
	out := make(map[string][]string, len(in))
	for table, deps := range in {
		if isIgnoredTable(ignored, table) {
			continue
		}
		out[table] = keep(deps, func(dep string) bool {
			return !isIgnoredTable(ignored, dep)
		})
	}
	return out
}

func filterSelfReferencingForeignKeys(
	in map[string][]schemamodel.SelfReferencingFK,
	ignored map[string]struct{},
) map[string][]schemamodel.SelfReferencingFK {
	if in == nil {
		return nil
	}
	out := make(map[string][]schemamodel.SelfReferencingFK, len(in))
	for table, refs := range in {
		if isIgnoredTable(ignored, table) {
			continue
		}
		out[table] = refs
	}
	return out
}

// ConfirmApply asks a person to approve a schema apply, and reads the answer
// from in. Anything but YES cancels the apply, and a stream that ends is an
// error.
func ConfirmApply(prompt io.Writer, in io.Reader) (bool, error) {
	fmt.Fprint(prompt, "Apply these schema changes? Type 'YES' to confirm: ")
	var confirmation string
	if _, err := fmt.Fscan(in, &confirmation); err != nil {
		return false, fmt.Errorf("read schema apply confirmation: %w", err)
	}
	if confirmation != "YES" {
		fmt.Fprintln(prompt, "Schema apply canceled.")
		return false, nil
	}
	fmt.Fprintln(prompt)
	return true, nil
}
