package atlasschema

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/schemaselection"
)

// LiveSelection is the selection a verb takes that compares a desired state with
// a live database and changes neither: the selectors `schema diff` takes, with
// the same meaning and the same diagnostics. Its zero value selects nothing.
type LiveSelection struct {
	// Schemas names the schemas the run reads and keeps on both sides, as
	// --schemas does on `schema diff`. An object outside them leaves both sides,
	// and a selected object that depends on one is refused.
	Schemas []string
	// Include positively selects what both sides keep.
	Include []string
	// IncludeSource names where Include was written; see
	// [atlasfilter.Scope.IncludeSource].
	IncludeSource string
	// Exclude subtracts from what both sides keep.
	Exclude []string
	// ExcludeSources names where the run read each Exclude selector, for the
	// diagnostic about one that matched nothing; see
	// [atlasfilter.ExcludeSources]. Nil names every selector as --exclude's.
	ExcludeSources atlasfilter.ExcludeSources
	// HistoryTables names the migration history tables the run knows of beside
	// the Atlas one, as [revisiontable.Configured] lists them. The live side is
	// compared without the ones the desired state does not declare; see
	// [atlasfilter.HistoryTables].
	HistoryTables []string
	// Diagnostics receives the warning for an Exclude selector that matched
	// nothing on either side. Nil writes no warning.
	Diagnostics io.Writer
	// Unmatched, when set, receives the Exclude selectors that matched nothing
	// on either side, once the selection is applied, whether or not
	// Diagnostics is set. A command lists them in the document it prints, in
	// the order the warning names them ([atlasfilter.ExcludeSources.Ordered]).
	// A run over several targets leaves Diagnostics nil, collects one report
	// per target and warns once, for the selectors no target matched, since a
	// selector that matched on one target took effect
	// ([atlasfilter.UnmatchedAcrossStates]). A selection with no selector
	// never calls it.
	Unmatched func(atlasfilter.ExcludeReport)
	// Names is the connection to the target, which answers how its catalog
	// compares the names the selectors meet, on a target whose catalog
	// compares them: SQL Server. Nil answers nothing, and a selection there
	// refuses a name that differs from one on the other side only in case;
	// see [schemascope.Pairing].
	Names schemascope.Resolver
}

// Validate refuses a malformed selector, for a caller that has not contacted a
// database yet. A pattern's depth depends on the connection, so [LiveSelection.Apply]
// can still refuse one that passes here.
func (s LiveSelection) Validate(selections selectext.Set) error {
	if err := atlasfilter.ValidateExcludeSelectors(s.Exclude, selections); err != nil {
		return err
	}
	return atlasfilter.ValidateIncludeSelectors(s.Include, selections)
}

// ReadContext marks ctx with what the selectors leave out, as
// [atlasfilter.ReadScope] does: the object kinds left out whole, so a schema
// read does not have to answer for them, and each object left out, for which a
// reader sends no statement of its own. An account that cannot see a MySQL
// trigger reads the rest of the database under --exclude '*[type=trigger]'.
func (s LiveSelection) ReadContext(ctx context.Context, selections selectext.Set) context.Context {
	return atlasfilter.ReadScope(ctx, selections, s.Exclude, s.Include)
}

// Apply resolves and checks the desired constraint owners before projecting
// the live read and the desired state through the selection.
//
// An Exclude selector that matched nothing on either side is a warning, because
// the verbs that take this selection only report. Include selectors that matched
// nothing on either side return the [atlasfilter.EmptySelectionError], because a
// comparison of nothing would report a synced database. A selected object that
// depends on an unselected one returns the [atlasfilter.CrossScopeError].
//
// The migration history tables of the live side leave after the selection; see
// [LiveSelection.HistoryTables].
func (s LiveSelection) Apply(
	ctx context.Context,
	runtime selectext.Runtime,
	info catalog.ServerInfo,
	current *catalog.Database,
	desired *schemamodel.Database,
) (*catalog.Database, *schemamodel.Database, error) {
	desired, err := schemaprep.PrepareConstraintTables(desired, defaultSchemaOf(info))
	if err != nil {
		return nil, nil, err
	}
	history := atlasfilter.NewHistoryTables(runtime.Selections(), info, s.HistoryTables)
	historyTables, err := history.In(current, desired)
	if err != nil {
		return nil, nil, err
	}
	current, desired, err = s.applyCounted(ctx, runtime, countedOn{
		dialect: info.Dialect,
		naming:  atlasfilter.ConnectionNaming(info),
		target:  schemascope.Target{Info: info, Names: s.Names},
	}, current, desired)
	if err != nil {
		return nil, nil, err
	}
	current, err = history.Observed(current, historyTables)
	if err != nil {
		return nil, nil, err
	}
	return current, desired, nil
}

// emptyRule is what a projection answers when the Include selectors select
// nothing on either side.
type emptyRule int

const (
	// refuseEmpty returns the [atlasfilter.EmptySelectionError]: a comparison
	// made before a change, over nothing, would report a synced database.
	refuseEmpty emptyRule = iota
	// compareEmpty returns the two empty projections: a comparison made after
	// the change, where the change may have removed everything selected.
	compareEmpty
)

// countedOn is how a projection counts its patterns: on a connection of
// dialect, as naming says, and what it answers for a selection of nothing.
// target is the connection the names the selectors meet are paired on; see
// [pairedSelection].
type countedOn struct {
	dialect string
	naming  atlasfilter.Naming
	empty   emptyRule
	target  schemascope.Target
}

// applyCounted is [LiveSelection.Apply] counting each pattern as on says.
func (s LiveSelection) applyCounted(
	ctx context.Context,
	runtime selectext.Runtime,
	on countedOn,
	current *catalog.Database,
	desired *schemamodel.Database,
) (*catalog.Database, *schemamodel.Database, error) {
	dialect, naming := on.dialect, on.naming
	scope := atlasfilter.Scope{
		Schemas:               s.Schemas,
		Include:               s.Include,
		IncludeSource:         s.IncludeSource,
		Exclude:               s.Exclude,
		DefaultSchema:         naming.DefaultSchema,
		RealmRelativePatterns: naming.RealmRelative,
		Selections:            runtime.Selections(),
		Dialect:               dialect,
		NameFolding:           on.target.Info.NameFolding,
	}
	if !slices.ContainsFunc(s.Schemas, atlasfilter.NamesSelector) &&
		!slices.ContainsFunc(s.Include, atlasfilter.NamesSelector) &&
		!slices.ContainsFunc(s.Exclude, atlasfilter.NamesSelector) {
		return current, desired, nil
	}
	scoped, err := projectLiveStates(ctx, runtime, dialect, on.target, current, desired, scope)
	if err != nil {
		return nil, nil, err
	}
	unmatched := atlasfilter.ExcludeReport{
		Unmatched: atlasfilter.UnmatchedAcrossStates(scoped.currentReports.Exclude, scoped.desiredReports.Exclude),
		Stored:    atlasfilter.StoredSpellings(scoped.currentReports.Exclude, scoped.desiredReports.Exclude),
	}
	if s.Unmatched != nil {
		s.Unmatched(unmatched)
	}
	reportUnmatchedExclude(s.Diagnostics, unmatched.Unmatched, s.ExcludeSources, unmatched.Stored)
	if emptySelection(scoped.currentErr) && emptySelection(scoped.desiredErr) && on.empty == refuseEmpty {
		return nil, nil, scoped.currentErr
	}
	applyExtensionSupportCoverage(scoped.desired, scoped.currentReports.Selection, scoped.desiredReports.Selection)
	return scoped.current, scoped.desired, nil
}

// pairedSelection is scope with its --schemas names, and desired with every
// schema and relation name it declares, spelled as target holds them in
// current, so that each selector of scope meets one spelling of a name on
// both sides; see [schemascope.Pairing]. A scope with no selector, and a
// target that compares names as bytes, are returned as they came.
//
// Without it a selection keeps one spelling of a name the target reads as one
// and leaves out the other. On a server started with lower_case_table_names=1,
// `schema apply --schemas sales` for a document declaring Sales.t keeps the
// held sales.t, leaves the declared Sales.t out, and drops the database with
// its rows (stokaro/ptah#6785).
func pairedSelection(
	ctx context.Context,
	target schemascope.Target,
	scope atlasfilter.Scope,
	current *catalog.Database,
	desired *schemamodel.Database,
) (paired, error) {
	if len(scope.Schemas) == 0 && len(scope.Include) == 0 && len(scope.Exclude) == 0 {
		return paired{scope: scope, desired: desired, identifiers: identifier.ForDialect(target.Info.Dialect)}, nil
	}
	pairing, err := target.Pairing(ctx, scope.Schemas, desired, current)
	if err != nil {
		return paired{}, fmt.Errorf("apply the selection: %w", err)
	}
	if pairing.Exact() {
		return paired{scope: scope, desired: desired, identifiers: pairing.Identifiers()}, nil
	}
	schemas, respelled, err := pairing.Selection(scope.Schemas, desired, current)
	if err != nil {
		return paired{}, fmt.Errorf("apply the selection: %w", err)
	}
	scope.Schemas = schemas
	return paired{scope: scope, desired: respelled, identifiers: pairing.Identifiers()}, nil
}

// paired is a scope and a desired state [pairedSelection] paired with a
// target, and identifiers, the rules the pairing compared names under. The
// scope's bindings are captured under them; see
// [schemascope.Pairing.Identifiers].
type paired struct {
	scope       atlasfilter.Scope
	desired     *schemamodel.Database
	identifiers identifier.Semantics
}

// scopeGeneratedSide filters one generated-schema comparison side. Positive
// scopes (--schema/--include) run the full projection with cross-scope
// dependency validation; exclusion-only scopes keep the plain --exclude path
// and its established semantics.
//
// An empty include selection is returned as a valid (empty) projection plus an
// [atlasfilter.EmptySelectionError], never wrapped: one side of a comparison
// matching nothing is ordinary — that is how a CREATE or a DROP looks — so the
// decision belongs to the caller that can see both sides.
func scopeGeneratedSide(
	db *schemamodel.Database,
	scope atlasfilter.Scope,
	side string,
) (*schemamodel.Database, atlasfilter.ScopeReports, error) {
	if scope.Positive() {
		filtered, reports, err := atlasfilter.ScopeGeneratedSelectionReport(db, scope)
		if emptySelection(err) {
			return filtered, reports, err
		}
		if err != nil {
			return nil, atlasfilter.ScopeReports{}, fmt.Errorf("apply --schema/--include to %s: %w", side, err)
		}
		return filtered, reports, nil
	}
	filtered, report, err := atlasfilter.ExcludeGeneratedScopeReport(db, scope)
	if err != nil {
		return nil, atlasfilter.ScopeReports{}, fmt.Errorf("apply exclude selectors to %s: %w", side, err)
	}
	return filtered, atlasfilter.ScopeReports{Exclude: report}, nil
}

// scopeDatabaseSide filters one introspected comparison side with the same
// projection as scopeGeneratedSide, so both sides of a comparison always see
// one selection.
func scopeDatabaseSide(
	db *catalog.Database,
	scope atlasfilter.Scope,
	side string,
) (*catalog.Database, atlasfilter.ScopeReports, error) {
	if scope.Positive() {
		filtered, reports, err := atlasfilter.ScopeDatabaseSelectionReport(db, scope)
		if emptySelection(err) {
			return filtered, reports, err
		}
		if err != nil {
			return nil, atlasfilter.ScopeReports{}, fmt.Errorf("apply --schema/--include to %s: %w", side, err)
		}
		return filtered, reports, nil
	}
	filtered, report, err := atlasfilter.ExcludeDatabaseScopeReport(db, scope)
	if err != nil {
		return nil, atlasfilter.ScopeReports{}, fmt.Errorf("apply exclude selectors to %s: %w", side, err)
	}
	return filtered, atlasfilter.ScopeReports{Exclude: report}, nil
}

// applyExtensionSupportCoverage aggregates the two positive-selection outcomes
// before comparison. A non-extension match on either side makes extensions
// support objects: desired declarations can still add them, but desired
// silence cannot request removal of an unrelated current extension.
func applyExtensionSupportCoverage(
	desired *schemamodel.Database,
	reports ...atlasfilter.SelectionReport,
) {
	if desired == nil {
		return
	}
	for _, report := range reports {
		if report.NonExtensionMatched {
			desired.NotDescribed = desired.NotDescribed.With(coverage.Object{
				Kind:       coverage.Extension,
				Reason:     coverage.OutsideScope,
				Provenance: coverage.Configured,
			})
			return
		}
	}
}

// extensionSupportScope turns a positive comparison scope into its second-pass
// projection when either side selected a non-extension resource. Both original
// sides must be projected again with this scope: carrying extensions on only
// the side that observed the match can manufacture an extension addition or
// removal that the database-wide object never underwent.
func extensionSupportScope(
	scope atlasfilter.Scope,
	reports ...atlasfilter.SelectionReport,
) (atlasfilter.Scope, bool) {
	if scope.ExtensionSupport {
		return scope, false
	}
	for _, report := range reports {
		if report.NonExtensionMatched {
			scope.ExtensionSupport = true
			return scope, true
		}
	}
	return scope, false
}

// requirementScope turns a positive comparison scope into its second-pass
// projection when either side kept an object for a requirement alone, such as
// the resource pool a kept classifier routes to. Both sides are projected
// again with what the desired side kept that way (see
// [atlasfilter.DesiredRequirements]): kept on one side only, a pool the
// database holds next to a declared classifier is planned as a creation the
// server refuses, and a pool a classifier routed to before the plan moves it
// is planned as a removal no selector asked for.
func requirementScope(scope atlasfilter.Scope, desired, current atlasfilter.SelectionReport) (atlasfilter.Scope, bool) {
	if scope.Requirements.Decided() || len(desired.Required) == 0 && len(current.Required) == 0 {
		return scope, false
	}
	scope.Requirements = atlasfilter.DesiredRequirements(desired)
	return scope, true
}

// emptySelection reports whether err is the empty-include-selection signal.
func emptySelection(err error) bool {
	var empty *atlasfilter.EmptySelectionError
	return errors.As(err, &empty)
}

// reportEmptySelection writes the selection-matched-nothing notice to the
// command's diagnostics stream. Inspection keeps exit 0 because an empty read
// is a legitimate result, but still says which selection produced it.
func reportEmptySelection(diagnostics io.Writer, err error) {
	if diagnostics == nil || err == nil {
		return
	}
	fmt.Fprintf(diagnostics, "Warning: %s.\n", err.Error())
}

// reportUnmatchedExclude writes the exclude-matched-nothing notice for verbs
// that keep their exit status, naming where sources says each selector came
// from. Silence is the one answer this must never give: an exclude selector
// that named nothing left the object in the output, and the output alone
// cannot say whether that was the schema or the selector.
func reportUnmatchedExclude(diagnostics io.Writer, selectors []string, sources atlasfilter.ExcludeSources, stored map[string]string) {
	if diagnostics == nil || len(selectors) == 0 {
		return
	}
	fmt.Fprintf(diagnostics, "Warning: %s.\n", (&atlasfilter.UnmatchedExcludeError{Selectors: selectors, Sources: sources, Stored: stored}).Error())
}

// refuseUnmatchedExclude turns unmatched --exclude selectors into the error
// `schema apply` fails with.
//
// Whether the run refuses at all is the caller's decision, resolved from
// [atlasfilter.AllowUnmatchedExcludeEnvVar] before any state is read; a caller
// that opted back into the permissive behavior calls
// [reportUnmatchedExclude] instead.
//
// Apply is the verb that executes, so it is the one that refuses: a user
// writes --exclude to keep an object out of the plan, and a selector that
// named nothing means the plan is free to change it. Diff and inspect warn
// instead, which is the split #1113 recorded for the --include side.
func refuseUnmatchedExclude(selectors []string, sources atlasfilter.ExcludeSources, stored map[string]string) error {
	if len(selectors) == 0 {
		return nil
	}
	return UnmatchedExcludeRefusal("schema apply", &atlasfilter.UnmatchedExcludeError{Selectors: selectors, Sources: sources, Stored: stored})
}

// UnmatchedExcludeRefusal words the [atlasfilter.UnmatchedExcludeError] err
// carries as the refusal of verb, a verb that executes a derived plan:
// `schema apply` and `migrations down --plan` give it in the same words. The
// refusal names [atlasfilter.AllowUnmatchedExcludeEnvVar], which the caller
// resolves before it reads any state.
//
// err may carry other failures beside the refusal, such as a cleanup that
// failed once the comparison had refused. The result states the refusal
// first and then each of them, and every one still matches errors.Is and
// errors.As. An err that carries no such error is returned unchanged.
func UnmatchedExcludeRefusal(verb string, err error) error {
	unmatched, ok := errors.AsType[*atlasfilter.UnmatchedExcludeError](err)
	if !ok {
		return err
	}
	refusal := fmt.Errorf(
		"%w; %s refuses a selection that protects nothing, set %s=1 to keep the permissive behavior",
		unmatched, verb, atlasfilter.AllowUnmatchedExcludeEnvVar)
	beside := besideUnmatched(err)
	if len(beside) == 0 {
		return refusal
	}
	return errors.Join(append([]error{refusal}, beside...)...)
}

// besideUnmatched returns the errors of err that do not lead to an
// [atlasfilter.UnmatchedExcludeError]. A wrapper whose chain ends at that
// error contributes nothing: its message only frames the refusal, which
// [UnmatchedExcludeRefusal] words itself.
func besideUnmatched(err error) []error {
	if _, ok := errors.AsType[*atlasfilter.UnmatchedExcludeError](err); !ok {
		return []error{err}
	}
	switch wrapped := err.(type) {
	case interface{ Unwrap() []error }:
		var beside []error
		for _, part := range wrapped.Unwrap() {
			beside = append(beside, besideUnmatched(part)...)
		}
		return beside
	case interface{ Unwrap() error }:
		return besideUnmatched(wrapped.Unwrap())
	}
	return nil
}

// implicitOnly returns the selectors of implicit that exclude does not write,
// split the way the parser splits them. A selector both carry is the user's:
// the scope holds it once, and it is reported or refused like any other.
func implicitOnly(exclude, implicit []string) []string {
	written := make(atlasfilter.ExcludeSources)
	written.Add("", exclude...)
	return slices.DeleteFunc(slices.Clone(implicit), func(selector string) bool {
		_, ok := written[selector]
		return ok
	})
}

// writtenSelectors leaves out of unmatched each selector of implicit, which
// [implicitOnly] has already cleared of the ones the user wrote. A caller adds
// those for its own bookkeeping, such as the names of the revision tables, and
// one that names nothing says nothing about a selector the user wrote.
func writtenSelectors(unmatched, implicit []string) []string {
	return slices.DeleteFunc(unmatched, func(selector string) bool {
		return slices.Contains(implicit, selector)
	})
}

// described returns the descriptor of the dialect a spelling selects, and the
// zero descriptor, which states none of the facts this package reads, for one
// the process registry does not know.
func described(dialect string) descriptor.Dialect {
	found, _ := platform.Lookup(dialect)
	return found
}

// dialectDefaultSchema is the schema that owns unqualified objects when no
// database-backed side pins one. See [schemaselection.DialectDefault], which a
// composite desired state's placement check reads too.
func dialectDefaultSchema(dialect string) string {
	return schemaselection.DialectDefault(dialect)
}

// scopeBindings captures, for a scope that selects anything, the tables the
// standalone feature objects on sides bind, so the selection keeps or leaves
// out each whole and refuses one it would split. A scope selecting nothing
// needs none. semantics are the identifier rules of the connection: under
// them one object on two sides is one record, and the scope matches the table
// an object names to a table of a side.
func scopeBindings(
	ctx context.Context,
	runtime any,
	dialect string,
	semantics identifier.Semantics,
	scope atlasfilter.Scope,
	sides ...featureselect.Side,
) (featureselect.Bindings, error) {
	if !scope.Positive() && len(scope.Exclude) == 0 {
		return featureselect.Bindings{}, nil
	}
	bindings, err := featureselect.CaptureBindings(ctx, featureselect.RelationsOf(runtime), dialect, semantics, sides...)
	if err != nil {
		return featureselect.Bindings{}, fmt.Errorf("capture the tables feature objects bind: %w", err)
	}
	return bindings, nil
}

// scopeForeignKeyIndexes is the rule for the index the server of dialect builds
// for a foreign key, from the comparison rules runtime serves, for a scope to
// leave that index out with a foreign key it leaves out. It is nil for a
// runtime that serves no comparison rules, which leaves every index to the
// comparison, and for a target whose server builds no such index.
func scopeForeignKeyIndexes(runtime any, dialect string) (schemacomparison.ForeignKeyIndexes, error) {
	comparison, ok := runtime.(schemacomparison.Runtime)
	if !ok || dialect == "" {
		return nil, nil
	}
	rules, err := comparison.ComparisonRules(dialect)
	if err != nil {
		return nil, fmt.Errorf("read the comparison rules of %s: %w", dialect, err)
	}
	return rules.ForeignKeyIndexes, nil
}

// generatedSide and databaseSide are the feature states of a declaration and
// of a read, for capturing bindings. A nil database holds none.
func generatedSide(db *schemamodel.Database) featureselect.Side {
	if db == nil {
		return featureselect.Side{Representation: schemaext.Desired}
	}
	return featureselect.Side{Representation: schemaext.Desired, Objects: db.FeatureObjects, Coverage: db.FeatureCoverage}
}

func databaseSide(db *catalog.Database) featureselect.Side {
	if db == nil {
		return featureselect.Side{Representation: schemaext.Observed}
	}
	return featureselect.Side{Representation: schemaext.Observed, Objects: db.FeatureObjects, Coverage: db.FeatureCoverage}
}
