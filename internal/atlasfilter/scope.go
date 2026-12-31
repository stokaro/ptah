package atlasfilter

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/schemaselection"
)

// Scope is the positive selection applied to Atlas schema apply and diff.
//
// Composition order is fixed: --schema names define the universe for
// schema-owned resources, --include selectors pick top-level resources, and
// exclude patterns (--exclude plus atlas.hcl env.schema.mode) subtract from
// the result. Extensions are database-wide: an extension-only include selects
// their identities, while any matching non-extension resource carries every
// extension as support, even beside extension selectors. In that support mode,
// an extension omitted from the desired description is not a removal request;
// schema-only and extension-only scopes remain authoritative. The final
// projection is then validated: a selected object that depends on an
// unselected or excluded object refuses the projection with a
// [*CrossScopeError] instead of producing an incomplete plan.
type Scope struct {
	// Schemas restricts schema-owned resources to the named schemas. Repeated
	// and comma-separated values union deterministically. Empty keeps all
	// schemas. Database-wide extensions are not restricted by installation
	// schema.
	Schemas []string
	// Include restricts the projection to top-level resources matched by the
	// Atlas-style selectors. Repeated and comma-separated values union
	// deterministically. Empty keeps every schema-owned resource in the schema
	// universe and every database-wide extension. A matching non-extension
	// resource carries all extensions as non-removing support; an extension-only
	// selection remains authoritative for selected extension identities.
	Include []string
	// IncludeSource names where Include was written, for the refusal of a
	// selection that selects nothing; see [EmptySelectionError.Source]. Empty
	// names --include.
	IncludeSource string
	// Exclude subtracts Atlas-style exclude patterns from the positive
	// selection.
	Exclude []string
	// ExcludeSources names where the run read each Exclude selector. A
	// selector a project setting stands for leaves its objects out as a
	// written one does, and no kept object is refused for depending on what it
	// leaves out: `types = false` beside `--include orders` keeps the change of
	// a table that uses a domain, where an operator who wrote an exclusion of
	// that domain is told that the table needs it. Nil reads every selector as
	// written.
	ExcludeSources ExcludeSources
	// Bindings are the tables each standalone feature object binds, captured
	// from both comparison sides with [featureselect.CaptureBindings]. An
	// object binding tables is kept when the scope selects every one of them,
	// left out when it selects none, and refused when it selects some. The
	// zero value keeps every standalone object.
	Bindings featureselect.Bindings
	// Selections say how the run's owners name their objects: their selector
	// types, the fields an exclusion may subtract, and what only the owner
	// computes, usually the caller's runtime's. It is required: the zero
	// value is refused with [selectext.ErrUnselected], and [selectext.None]
	// names the common objects alone.
	Selections selectext.Set
	// Dialect is the target the projected states describe. An exclusion that
	// leaves out a declared primary key reads it for whether the key made its
	// columns NOT NULL, as the comparison does. Empty answers as the
	// comparison answers for a dialect it does not know: a key column is NOT
	// NULL.
	//
	// It also decides how a generated state's names meet a selector. On a
	// target whose descriptor states an UnquotedFold, a generated state,
	// converted from a read or declared in a SQL file, spells names the way a
	// statement does: `"orders"` for the table stored as orders, and orders
	// or ORDERS for the one stored as ORDERS. A selector meets the stored
	// name on the generated side, so one selector leaves the same table from
	// both. A read reports stored names as they are, on every target, so its
	// names meet a selector as written. Empty, and on every other target, a
	// generated name meets a selector as written too: a PostgreSQL table
	// stored as "q", with its quotes, is excluded by the selector """q""", and
	// by "q", which also excludes the table q.
	Dialect string
	// ForeignKeyIndexes is the target's rule for the index its server built
	// for a foreign key, which the database side leaves out with a foreign
	// key the exclusion leaves out. Kept, the index is planned for a DROP
	// INDEX the server refuses while the key stands: MySQL and MariaDB
	// answer ERROR 1553. Nil is a target whose server builds no such index.
	ForeignKeyIndexes schemacomparison.ForeignKeyIndexes
	// NameFolding is how the target compares database and table names,
	// [catalog.ServerInfo.NameFolding]. On a target that folds them, every
	// selector of Include and Exclude meets a name lowered by the server's
	// own case table, as the server reads it, and a selector that meets two
	// names the state holds apart while that table lowers them to one is
	// refused; see [foldPatterns]. Every other value meets a name as
	// written.
	NameFolding catalog.NameFolding
	// Requirements are the objects a comparison keeps on both of its sides
	// because a kept object of its desired side requires them, though no
	// selector names them: the resource pool a kept classifier routes to.
	// The zero value leaves them to each projection, which keeps what its own
	// kept objects require, where it holds it. That is the answer for one
	// state and the wrong one for a comparison: a pool the desired side keeps
	// for its classifier and the current side holds, beside no classifier,
	// would be kept on the desired side alone and planned as a creation of a
	// pool the database holds. A comparison projects both sides again with
	// [DesiredRequirements] of its desired side's report.
	Requirements Requirements
	// ExtensionSupport keeps every database-wide extension during a
	// comparison-side reprojection. Comparison callers set it only after either
	// side reports a matching non-extension resource, so an extension-only
	// include remains authoritative for the identities it selected.
	ExtensionSupport bool
	// LiveKeys are the primary keys the database side holds, for the desired
	// side to name a declared key by; see [LiveKeys]. The zero value names a
	// declared key by the name the declaration predicts.
	LiveKeys LiveKeys
	// DefaultSchema owns unqualified objects ("public" for PostgreSQL, the
	// database name for MySQL-family targets, "main" for SQLite).
	DefaultSchema string
	// RealmRelativePatterns reports that this run describes the whole realm,
	// which decides what an exclude pattern's leading segment names.
	//
	// The two are one question asked twice. A run limited to one schema is
	// handed patterns relative to it, so `users.id` is a column and the schema
	// slot is already filled by the connection; a run describing the realm is
	// handed patterns relative to the realm, so `users` is a SCHEMA and the
	// full schema.object.child depth is addressable. The pinned community
	// binary answers both ways on the same database, and the URL is what
	// decides: `--exclude public.users.id` drops the column on
	// `postgres://.../db` and is refused on `postgres://.../db?search_path=public`
	// -- the binary prefixing the connection's schema before counting, and
	// reporting the prefixed string as "public.public.users.id". Ptah refuses
	// the same pattern and quotes the one that was typed
	// (stokaro/ptah#1703).
	//
	// It does not change what DefaultSchema means. That still owns the objects
	// introspection leaves unqualified, on either kind of run, which is why the
	// two are separate fields rather than one blanked string: blanking
	// DefaultSchema for a realm run also stops the qualified spelling of an
	// object in the connection's own schema from matching anything.
	RealmRelativePatterns bool
	// DevSchema is DefaultSchema where that is the name of the dev database, and
	// empty otherwise. A pattern that matches it by chance names objects.
	DevSchema string
}

// patternScopeSchema is the schema an exclude pattern's parts are counted
// against: nothing on a realm-scoped run, the connection's schema otherwise.
func (s Scope) patternScopeSchema() string {
	return Naming{DefaultSchema: s.DefaultSchema, RealmRelative: s.RealmRelativePatterns}.patternScope()
}

// fold is the UnquotedFold of the scope's dialect; see [Scope.Dialect].
func (s Scope) fold() identifier.Fold {
	return unquotedFold(s.Dialect)
}

// Positive reports whether the scope carries a positive selection. A scope
// with only Exclude patterns is not positive: callers keep the plain
// exclusion path for it.
func (s Scope) Positive() bool {
	if len(schemaselection.UniqueNames(s.Schemas)) > 0 {
		return true
	}
	for _, value := range s.Include {
		if strings.TrimSpace(value) != "" {
			return true
		}
	}
	return false
}

// CrossScopeError reports selected objects that depend on objects outside the
// positive selection. Emitting a plan for such a projection could produce SQL
// that references missing objects or silently drops dependencies, so the
// projection refuses instead.
type CrossScopeError struct {
	// Diagnostics are sorted, deduplicated human-readable dependency
	// violations.
	Diagnostics []string
}

func (e *CrossScopeError) Error() string {
	var out strings.Builder
	out.WriteString("the --schema/--include selection drops objects that selected objects depend on:")
	for _, diagnostic := range e.Diagnostics {
		out.WriteString("\n  - ")
		out.WriteString(diagnostic)
	}
	out.WriteString("\nadd the missing objects to the selection or exclude the dependent objects")
	return out.String()
}

// includeSelectableTypes are the top-level resource kinds an --include
// selector can name with [type=...]. Child resources (columns, indexes,
// constraints, triggers, policies, grants) ride along with their parent and
// are not independently includable.
var includeSelectableTypes = map[string]struct{}{
	"table":             {},
	"view":              {},
	"materialized_view": {},
	"function":          {},
	"enum":              {},
	"extension":         {},
	"sequence":          {},
	"domain":            {},
	"composite_type":    {},
	"range":             {},
	"role":              {},
}

// Resource is one top-level identity offered to Atlas selector matching.
// Types contains every selector type that names the same resource; for
// example, a foreign table answers both table and foreign_table selectors.
type Resource struct {
	Types  []string
	Schema string
	Name   string
}

// ScopeResources applies schema/include/exclude matching to arbitrary
// top-level identities while preserving input order. It exists for catalogs
// such as schema-clean plans whose writer-owned kinds do not all have a field
// in Database. The boolean result aligns one-for-one with resources.
func ScopeResources(resources []Resource, scope Scope) ([]bool, error) {
	if !scope.Selections.Selected() {
		return nil, selectext.ErrUnselected
	}
	words := vocabulary{selections: scope.Selections}
	selectors, err := parseResourceIncludeSelectors(scope.Include, words)
	if err != nil {
		return nil, err
	}
	patterns, err := parsePatterns(scope.Exclude, resolvedDepthScope(scope.patternScopeSchema()), words)
	if err != nil {
		return nil, err
	}
	foldPatterns(selectors, scope.NameFolding)
	foldPatterns(patterns, scope.NameFolding)
	if scope.NameFolding == catalog.NameFoldingFolds {
		if err := refuseFoldedNamesakes(selectors, heldResourceNames(resources, scope.DefaultSchema)); err != nil {
			return nil, err
		}
	}
	selection := newScopeSelection(scope, selectors)
	selected := make([]bool, len(resources))
	for i, resource := range resources {
		keep := selection.selected(resource.Types, resource.Schema, resource.Name)
		selected[i] = keep && !resourceExcluded(patterns, resource, scope.DefaultSchema)
	}
	if err := selection.emptySelectionError(scope); err != nil {
		return nil, err
	}
	return selected, nil
}

// UnmatchedResourceExcludes returns the exclude selectors of scope, as
// written, that name none of resources, neither a resource nor the schema it
// is in, in the order scope lists them. A selector that leaves out a whole
// kind counts as matched, as it does in [ExcludeReport.Unmatched], and so does
// one that leaves out every part of a table, such as `*[type=check]`; what goes
// with a relation the run drops is for [RefuseDroppedChildren] and
// [TablePartExcludes]. Nil means every selector named something.
//
// A command that drops every resource its selection keeps, `ptah-compat schema
// clean`, refuses such a selector as `schema apply` refuses one: it keeps
// nothing, so a typo in it drops the object it was written to keep. See
// [AllowUnmatchedExcludeEnvVar].
func UnmatchedResourceExcludes(resources []Resource, scope Scope) ([]string, error) {
	if !scope.Selections.Selected() {
		return nil, selectext.ErrUnselected
	}
	words := vocabulary{selections: scope.Selections}
	patterns, err := parsePatterns(scope.Exclude, resolvedDepthScope(scope.patternScopeSchema()), words)
	if err != nil {
		return nil, err
	}
	foldPatterns(patterns, scope.NameFolding)
	var unmatched []string
	for _, pattern := range patterns {
		named := pattern.leavesOutAWholeKind(words) || pattern.leavesOutTableParts() || slices.ContainsFunc(resources, func(resource Resource) bool {
			return resourceExcluded([]resourcePattern{pattern}, resource, scope.DefaultSchema)
		})
		if !named {
			unmatched = append(unmatched, pattern.raw)
		}
	}
	return unmatched, nil
}

var additionalResourceSelectableTypes = map[string]struct{}{
	"aggregate":         {},
	"collation":         {},
	"default_privilege": {},
	"event":             {},
	"foreign_table":     {},
	"procedure":         {},
}

// ValidateResourceIncludeSelectors validates include selectors for arbitrary
// writer-owned top-level resources. It is the pre-connect counterpart of
// [ScopeResources]; the ordinary schema validator intentionally remains
// narrower because a Database cannot represent these additional catalog kinds.
func ValidateResourceIncludeSelectors(values []string, selections selectext.Set) error {
	if !selections.Selected() {
		return selectext.ErrUnselected
	}
	_, err := parseResourceIncludeSelectors(values, vocabulary{selections: selections})
	return err
}

func parseResourceIncludeSelectors(values []string, words vocabulary) ([]resourcePattern, error) {
	allowed := words.includeSelectable()
	maps.Copy(allowed, additionalResourceSelectableTypes)
	var selectors []resourcePattern
	for _, value := range values {
		for part := range strings.SplitSeq(value, ",") {
			raw := strings.TrimSpace(part)
			if raw == "" {
				continue
			}
			selector, err := parsePattern(raw, filterKindInclude, words)
			if err != nil {
				return nil, err
			}
			if err := validateIncludeSelectorTypesAgainst(raw, selector.types, allowed); err != nil {
				return nil, err
			}
			selectors = append(selectors, selector)
		}
	}
	return selectors, nil
}

func resourceExcluded(patterns []resourcePattern, resource Resource, defaultSchema string) bool {
	schema := resource.Schema
	if schema == "" {
		schema = defaultSchema
	}
	objectNames := qualifiedNameCandidates(schema, resource.Name)
	for _, pattern := range patterns {
		if pattern.leavesEverySchemaOut() || schema != "" && pattern.matches("schema", schema) {
			return true
		}
		for _, resourceType := range resource.Types {
			if pattern.matches(resourceType, objectNames...) {
				return true
			}
		}
	}
	return false
}

// includeChildTypes are resource kinds that cannot be included on their own
// because Ptah cannot project a partial parent faithfully on both sides of a
// comparison.
var includeChildTypes = map[string]struct{}{
	"column":      {},
	"index":       {},
	"constraint":  {},
	"check":       {},
	"foreign_key": {},
	"foreign-key": {},
	"fk":          {},
	"trigger":     {},
	"policy":      {},
	"grant":       {},
}

// EmptySelectionError reports that a non-empty --include selection matched no
// top-level object in the state it was applied to.
//
// A selection that picks nothing and a state that holds nothing produce the
// same projection, so without this signal the two are indistinguishable and
// callers report the second. That conflation swallows every --include spelling
// that reaches past a top-level resource: `path.Match` treats "." as an
// ordinary character (only "/" separates), so `main.users*email`,
// `main.users?email`, and `main.users[.]email` all match nothing and would be
// reported as synced schemas.
//
// Emptiness is an outcome, not a shape, so it cannot be decided by inspecting
// the selector text. Each verb decides its own exit from this error: apply and
// diff refuse (nothing would be applied or compared and nothing would say so),
// while inspect keeps its exit status and reports the empty selection out of
// band.
type EmptySelectionError struct {
	// Selectors are the --include selectors as written, split and trimmed the
	// way the parser splits them.
	Selectors []string
	// Source names where the selectors were written, such as an environment
	// variable on a command with no --include flag. Empty names --include.
	Source string
}

func (e *EmptySelectionError) Error() string {
	source := e.Source
	if source == "" {
		source = "--include"
	}
	return "the " + source + " selection matched no objects: " + quoteSelectors(e.Selectors)
}

// UnmatchedExcludeError reports exclude selectors that named no object in any
// state the command filtered.
//
// An exclude pattern carries no match requirement, so without this signal a
// selector that named nothing subtracts nothing and every verb reports
// success with the object still present. That is a scoping flag failing open,
// which is worse than one that refuses: the pinned community binary v1.3.0
// also exits 0 and says nothing for `--exclude nosuchobject`, and this is the
// one place Ptah declines to reproduce it. Matching is the floor, not the
// ceiling.
//
// Each verb decides its own exit from this error the way it does from
// [EmptySelectionError]: schema apply refuses, while schema diff and schema
// inspect keep their exit status and report it out of band.
type UnmatchedExcludeError struct {
	// Selectors are the exclude selectors as written, split and trimmed the
	// way the parser splits them.
	Selectors []string
	// Sources names where the run read each selector. The message names that
	// source, and a selector it does not map is named as --exclude's.
	Sources ExcludeSources
	// Stored maps a selector to the spelling that names an object, which the
	// message gives beside it; see [ExcludeReport.Stored] and
	// [StoredSpellings]. Nil gives none.
	Stored map[string]string
	// Among is what the selectors were matched against, as the message says
	// it after "matched no". Empty says objects. A command that offers only
	// some objects to its selectors names them, so the message stays true of
	// a selector that names an object it does not offer: `ptah-compat schema
	// clean` offers what its plan drops by name, and a trigger rides with its
	// table.
	Among string
}

// Error names the selectors grouped by their source, in the order each source
// first appears among Selectors: the order [ExcludeSources.Ordered] returns.
func (e *UnmatchedExcludeError) Error() string {
	groups := e.Sources.groups(e.Selectors)
	parts := make([]string, 0, len(groups))
	for _, group := range groups {
		parts = append(parts, group.selection+" matched no "+cmp.Or(e.Among, "objects")+": "+e.quoteSelectors(group.selectors))
	}
	return strings.Join(parts, "; ")
}

// quoteSelectors quotes each of selectors, followed by the stored spelling
// that names an object where e knows one.
func (e *UnmatchedExcludeError) quoteSelectors(selectors []string) string {
	quoted := make([]string, 0, len(selectors))
	for _, selector := range selectors {
		if stored, found := e.Stored[selector]; found {
			quoted = append(quoted, fmt.Sprintf("%q (the stored name is %q)", selector, stored))
			continue
		}
		quoted = append(quoted, fmt.Sprintf("%q", selector))
	}
	return strings.Join(quoted, ", ")
}

// ErrUnmatchedExclude is the sentinel every [UnmatchedExcludeError] matches
// with errors.Is. A caller that only needs to know a selection protected
// nothing tests for it; one that names the selectors reads the error itself.
// ptah.run/migration/shadow exports it as its own ErrUnmatchedExclude, so the
// refusal an embedder receives and the one a command prints are one error.
var ErrUnmatchedExclude = errors.New("exclude selection matched no objects")

// Is reports whether target is [ErrUnmatchedExclude].
func (e *UnmatchedExcludeError) Is(target error) bool {
	return target == ErrUnmatchedExclude
}

// ExcludeSources names where a run read each of its exclude selectors, so a
// diagnostic about a selector that matched nothing points at the place the
// operator wrote it. A selector maps to its source as the operator spelled it:
// a flag with its dashes, such as `--drift-exclude`, the environment variable
// that set the flag, or the project file that lists the selector. The zero
// value maps nothing, and an unmapped selector is named as --exclude's.
type ExcludeSources map[string]string

// Add maps each selector values hold, split on commas and trimmed the way the
// parser splits them, to source. A selector Add mapped already keeps its first
// source, so values are added in the order the run applies them.
func (s ExcludeSources) Add(source string, values ...string) {
	for _, value := range values {
		for part := range strings.SplitSeq(value, ",") {
			selector := strings.TrimSpace(part)
			if _, mapped := s[selector]; selector == "" || mapped {
				continue
			}
			s[selector] = source
		}
	}
}

// impliedSource is the source of a selector a project setting stands for.
const impliedSource = "env.schema.mode"

// Imply maps each of values, the selectors a disabled `schema.mode` setting
// stands for, to that setting. A selector the operator wrote as well keeps the
// source [ExcludeSources.Add] mapped it to.
func (s ExcludeSources) Imply(values ...string) {
	s.Add(impliedSource, values...)
}

// Written returns the selectors of selectors that the operator wrote. A
// setting such as `types = false` leaves a kind out wherever the project
// reaches, and a target that holds no object of the kind says nothing about
// it, so the selector it stands for is neither warned about nor refused where
// it matched nothing, and no kept object is refused for needing what it leaves
// out ([Scope.ExcludeSources]).
func (s ExcludeSources) Written(selectors []string) []string {
	return slices.DeleteFunc(slices.Clone(selectors), func(selector string) bool {
		return s[selector] == impliedSource
	})
}

// Ordered returns selectors in the order a message about them names them:
// grouped by the source s maps each one to, the groups in the order each
// source first appears among selectors, and each group in the order of
// selectors. [UnmatchedExcludeError.Error] quotes them in this order, so a
// document that lists them beside that warning lists them as the warning reads.
// It returns nil for no selectors.
func (s ExcludeSources) Ordered(selectors []string) []string {
	var ordered []string
	for _, group := range s.groups(selectors) {
		ordered = append(ordered, group.selectors...)
	}
	return ordered
}

// sourceGroup is the selectors one source contributed, under the phrase that
// names the source.
type sourceGroup struct {
	selection string
	selectors []string
}

// groups splits selectors by source, the groups in the order each source
// first appears among selectors.
func (s ExcludeSources) groups(selectors []string) []sourceGroup {
	var groups []sourceGroup
	index := make(map[string]int)
	for _, selector := range selectors {
		selection := s.selection(selector)
		at, seen := index[selection]
		if !seen {
			at = len(groups)
			index[selection] = at
			groups = append(groups, sourceGroup{selection: selection})
		}
		groups[at].selectors = append(groups[at].selectors, selector)
	}
	return groups
}

// selection is the phrase that names the source of selector: the flag's own
// selection, or the selection from a variable or a file.
func (s ExcludeSources) selection(selector string) string {
	source := s[selector]
	switch {
	case source == "":
		return "the --exclude selection"
	case strings.HasPrefix(source, "-"):
		return "the " + source + " selection"
	default:
		return "the exclude selection from " + source
	}
}

func quoteSelectors(selectors []string) string {
	quoted := make([]string, 0, len(selectors))
	for _, selector := range selectors {
		quoted = append(quoted, fmt.Sprintf("%q", selector))
	}
	return strings.Join(quoted, ", ")
}

// ValidateIncludeSelectors parses Atlas-style --include selectors and rejects
// forms Ptah cannot honor: malformed globs, field selectors, child resource
// types, and unknown resource types. Commands run it before any database work,
// so a selector that can never be honored fails without contacting a database
// or resetting a dev database.
func ValidateIncludeSelectors(values []string, selections selectext.Set) error {
	if !selections.Selected() {
		return selectext.ErrUnselected
	}
	_, err := parseIncludeSelectors(values, vocabulary{selections: selections})
	return err
}

func parseIncludeSelectors(values []string, words vocabulary) ([]resourcePattern, error) {
	var selectors []resourcePattern
	for _, value := range values {
		for part := range strings.SplitSeq(value, ",") {
			selector, err := parseIncludeSelector(part, words)
			if err != nil {
				return nil, err
			}
			if selector.glob != "" {
				selectors = append(selectors, selector)
			}
		}
	}
	return selectors, nil
}

func parseIncludeSelector(value string, words vocabulary) (resourcePattern, error) {
	raw := strings.TrimSpace(value)
	if raw == "" {
		return resourcePattern{}, nil
	}
	pattern, err := parsePattern(raw, filterKindInclude, words)
	if err != nil {
		return resourcePattern{}, err
	}
	if err := validateIncludeSelectorTypesAgainst(raw, pattern.types, words.includeSelectable()); err != nil {
		return resourcePattern{}, err
	}
	return pattern, nil
}

// includeSelectorSpellings returns the --include selectors as written, split
// and trimmed exactly the way [parseIncludeSelectors] splits them, so an
// [EmptySelectionError] names what the user typed.
func includeSelectorSpellings(values []string) []string {
	var out []string
	for _, value := range values {
		for part := range strings.SplitSeq(value, ",") {
			part = strings.TrimSpace(part)
			if part != "" {
				out = append(out, part)
			}
		}
	}
	return out
}

func validateIncludeSelectorTypesAgainst(
	raw string,
	types,
	selectable map[string]struct{},
) error {
	for resourceType := range types {
		if _, child := includeChildTypes[resourceType]; child {
			return fmt.Errorf(
				"unsupported Atlas include selector %q: %s resources ride along with their parent and cannot be included on their own",
				raw, resourceType)
		}
		if resourceType == "schema" {
			return fmt.Errorf("unsupported Atlas include selector %q: use --schema to select schemas", raw)
		}
		if _, ok := selectable[resourceType]; !ok {
			return fmt.Errorf("unsupported Atlas include resource type %q in selector %q", resourceType, raw)
		}
	}
	return nil
}

// ScopeGenerated projects the generated-schema IR through the positive
// selection: schema universe, include selectors, exclude subtraction, and
// cross-scope dependency validation, in that order. A non-positive scope
// degrades to plain exclusion.
//
// When include selectors were given and none of them matched a top-level
// object, the projection is returned together with an [EmptySelectionError].
// The projection is valid — it is empty — so callers that tolerate an empty
// selection keep using it, and callers that refuse one have the error.
func ScopeGenerated(db *schemamodel.Database, scope Scope) (*schemamodel.Database, error) {
	filtered, _, err := ScopeGeneratedReport(db, scope)
	return filtered, err
}

// ScopeGeneratedReport is [ScopeGenerated] plus the [ExcludeReport].
//
// The report is measured against the UNPROJECTED state on purpose. An
// --include that already dropped an object is not the exclude selector naming
// nothing; asking the projection instead would report a selector as empty
// whenever a positive selection had removed its object first.
func ScopeGeneratedReport(db *schemamodel.Database, scope Scope) (*schemamodel.Database, ExcludeReport, error) {
	filtered, reports, err := ScopeGeneratedSelectionReport(db, scope)
	return filtered, reports.Exclude, err
}

// SelectionReport records which selection mode a projection actually matched.
// A comparison uses it to distinguish an authoritative extension-only scope
// from extensions that ride as support for a selected non-extension resource.
type SelectionReport struct {
	NonExtensionMatched bool
	// Required lists the objects the projection kept only because a kept
	// object requires them, each held by the projected state, in the order
	// the state lists them. A comparison reads its desired side's list with
	// [DesiredRequirements].
	Required []objectidentity.ID
}

// Requirements are the objects a comparison's scope keeps because a kept
// object requires them, decided once for both sides (see
// [Scope.Requirements]). The zero value decides nothing.
type Requirements struct {
	decided bool
	keys    map[objectidentity.Key]bool
}

// DesiredRequirements are the requirements of a comparison whose desired side
// reported report: the objects that side kept for a requirement. Each side
// projected with them keeps those objects where it holds them. A requirement
// of an object the current side alone keeps keeps nothing, so a classifier
// the plan drops or moves does not bring its old pool into the plan.
func DesiredRequirements(report SelectionReport) Requirements {
	keys := make(map[objectidentity.Key]bool, len(report.Required))
	for _, ref := range report.Required {
		keys[ref.Key()] = true
	}
	return Requirements{decided: true, keys: keys}
}

// Decided reports whether the requirements were decided for a comparison,
// rather than left to each projection.
func (r Requirements) Decided() bool {
	return r.decided
}

// ScopeReports groups the exclusion and positive-selection observations from
// one projection without overloading either report with the other's meaning.
type ScopeReports struct {
	Exclude   ExcludeReport
	Selection SelectionReport
}

// ScopeGeneratedSelectionReport is [ScopeGeneratedReport] plus the positive
// selection outcome needed when a comparison aggregates matches across both
// sides.
func ScopeGeneratedSelectionReport(
	db *schemamodel.Database,
	scope Scope,
) (*schemamodel.Database, ScopeReports, error) {
	project := func(selection *scopeSelection, db *schemamodel.Database) (*schemamodel.Database, error) {
		selection.fold, selection.names = scope.fold(), scope.relationNames()
		return selection.projectGenerated(db)
	}
	return scopeReport(db, scope, ExcludeGeneratedScopeReport, project, validateGeneratedScope, nil)
}

// scopedStates are the steps of one projection, for its validation: the state
// before it, the positive selection of it, that selection without what a
// written exclusion leaves out, and the final result, without what a project
// setting leaves out as well (see [Scope.ExcludeSources]).
type scopedStates[T any] struct {
	original, projected, written, final *T
}

// scopeReport is the composition order both projections follow, with the three
// state-specific steps supplied by the caller: exclude the state, project the
// positive selection onto it, and validate the result for cross-scope
// dependencies. The two states share every decision in between, so they share
// one body.
//
// validate receives the [scopedStates], so it can tell a table the exclusion
// left out from one the positive selection did not pick. held lists the database and relation names
// a state holds, which a folded selector is refused for meeting two of
// ([refuseFoldedNamesakes]); nil asks nothing, as for a generated state, whose
// two spellings of one name the comparison refuses before any selection.
func scopeReport[T any](
	db *T,
	scope Scope,
	exclude func(*T, Scope) (*T, ExcludeReport, error),
	project func(*scopeSelection, *T) (*T, error),
	validate func(states scopedStates[T], selection *scopeSelection) error,
	held func(*T) []heldName,
) (*T, ScopeReports, error) {
	if !scope.Positive() {
		filtered, report, err := exclude(db, scope)
		return filtered, ScopeReports{Exclude: report}, err
	}
	if !scope.Selections.Selected() {
		return nil, ScopeReports{}, selectext.ErrUnselected
	}
	selectors, err := parseIncludeSelectors(scope.Include, vocabulary{selections: scope.Selections})
	if err != nil {
		return nil, ScopeReports{}, err
	}
	foldPatterns(selectors, scope.NameFolding)
	if db == nil {
		return nil, ScopeReports{}, nil
	}
	if held != nil && scope.NameFolding == catalog.NameFoldingFolds {
		if err := refuseFoldedNamesakes(selectors, held(db)); err != nil {
			return nil, ScopeReports{}, err
		}
	}
	_, report, err := exclude(db, scope)
	if err != nil {
		return nil, ScopeReports{}, err
	}
	selection := newScopeSelection(scope, selectors)
	projected, err := project(selection, db)
	if err != nil {
		return nil, ScopeReports{}, err
	}
	final, _, err := exclude(projected, scope)
	if err != nil {
		return nil, ScopeReports{}, err
	}
	written := final
	if patterns := scope.ExcludeSources.Written(scope.Exclude); len(patterns) < len(scope.Exclude) {
		narrowed := scope
		narrowed.Exclude = patterns
		if written, _, err = exclude(projected, narrowed); err != nil {
			return nil, ScopeReports{}, err
		}
	}
	states := scopedStates[T]{original: db, projected: projected, written: written, final: final}
	if err := validate(states, selection); err != nil {
		return nil, ScopeReports{}, err
	}
	return final, ScopeReports{
		Exclude: report,
		Selection: SelectionReport{
			NonExtensionMatched: selection.nonExtensionMatched,
			Required:            selection.required,
		},
	}, selection.emptySelectionError(scope)
}

// ScopeDatabase projects the introspected database schema through the same
// positive selection as [ScopeGenerated], so both sides of a comparison see
// one projection. A non-positive scope degrades to plain exclusion. It reports
// an empty include selection the same way [ScopeGenerated] does.
func ScopeDatabase(db *catalog.Database, scope Scope) (*catalog.Database, error) {
	filtered, _, err := ScopeDatabaseReport(db, scope)
	return filtered, err
}

// ScopeDatabaseReport is [ScopeDatabase] plus the [ExcludeReport], measured
// against the unprojected state for the reason [ScopeGeneratedReport] gives.
func ScopeDatabaseReport(db *catalog.Database, scope Scope) (*catalog.Database, ExcludeReport, error) {
	filtered, reports, err := ScopeDatabaseSelectionReport(db, scope)
	return filtered, reports.Exclude, err
}

// ScopeDatabaseSelectionReport is [ScopeDatabaseReport] plus the positive
// selection outcome needed when a comparison aggregates matches across both
// sides.
func ScopeDatabaseSelectionReport(
	db *catalog.Database,
	scope Scope,
) (*catalog.Database, ScopeReports, error) {
	held := func(db *catalog.Database) []heldName { return heldDatabaseNames(db, scope.DefaultSchema) }
	filtered, reports, err := scopeReport(db, scope, ExcludeDatabaseScopeReport,
		(*scopeSelection).projectDatabase, validateDatabaseScope, held)
	if err != nil {
		return filtered, reports, err
	}
	if err := keepHoldersInContext(db, filtered, scope.Dialect); err != nil {
		return nil, ScopeReports{}, err
	}
	filtered.NamesOutOfScope = namesOutOfScope(db, filtered, scope.Dialect)
	return filtered, reports, nil
}

// scopeSelection carries the parsed positive selection during one projection.
type scopeSelection struct {
	allowed          map[string]struct{}
	selectors        []resourcePattern
	def              string
	extensionSupport bool
	// matched records whether any include selector matched a top-level object
	// during the projection. It is the outcome the emptiness check needs:
	// counting the projected objects instead would also count the support
	// objects and grants that ride along with a selection, and would miss a
	// match the exclude subtraction later removed.
	matched             bool
	nonExtensionMatched bool
	bindings            featureselect.Bindings
	// names ties a child of a generated state to its relation.
	names relationNames
	// requirements are the comparison's decided requirements, and required
	// the objects this projection kept for a requirement alone.
	requirements Requirements
	required     []objectidentity.ID
	// vocabulary is the run's owners' selector types.
	vocabulary vocabulary
	// containerPatterns spells a database or a table the projection
	// protects as this run's patterns name it, for a refusal's remedy.
	containerPatterns containerPatterns
	// fold is the UnquotedFold of a projected generated state, which spells
	// its names as a statement does; see storedSpelling. Empty meets every
	// name as written.
	fold identifier.Fold
	// stored records whether the projected state is a read whose names are the
	// stored ones; see [readNames.bare].
	stored readNames
}

// emptySelectionError reports an include selection that matched nothing.
// Selectors that were given but never matched are the whole condition; a scope
// carrying only --schema names stays silent, because narrowing to a schema
// that holds nothing is an ordinary answer rather than a selection that failed.
func (s *scopeSelection) emptySelectionError(scope Scope) error {
	if len(s.selectors) == 0 || s.matched {
		return nil
	}
	return &EmptySelectionError{Selectors: includeSelectorSpellings(scope.Include), Source: scope.IncludeSource}
}

func newScopeSelection(scope Scope, selectors []resourcePattern) *scopeSelection {
	allowed := make(map[string]struct{})
	// These names are decoded. A quoted whitespace-only identifier is a schema too.
	for _, schema := range scope.Schemas {
		if schema == "" {
			continue
		}
		allowed[schema] = struct{}{}
	}
	return &scopeSelection{
		allowed:          allowed,
		selectors:        selectors,
		def:              scope.DefaultSchema,
		extensionSupport: scope.ExtensionSupport,
		bindings:         scope.Bindings,
		requirements:     scope.Requirements,
		vocabulary:       vocabulary{selections: scope.Selections},
		containerPatterns: containerPatterns{
			scope: scope.patternScopeSchema(), defaultSchema: scope.DefaultSchema,
		},
	}
}

func (s *scopeSelection) effectiveSchema(schema string) string {
	if schema != "" {
		return schema
	}
	return s.def
}

func (s *scopeSelection) effectiveExtensionSchema(schema string) string {
	if schema != "" {
		return schema
	}
	return s.def
}

func (s *scopeSelection) schemaAllowed(schema string) bool {
	if len(s.allowed) == 0 {
		return true
	}
	_, ok := s.allowed[s.effectiveSchema(schema)]
	return ok
}

// nameCandidates returns the names an include selector can match for an
// object: the bare name and the effective-schema-qualified name.
func (s *scopeSelection) nameCandidates(schema, name string) []string {
	name = strings.TrimSpace(name)
	if s.fold != "" {
		schema, name = storedSpelling(schema, s.fold), storedSpelling(name, s.fold)
	}
	name = s.stored.bare(name)
	schema = s.effectiveSchema(schema)
	if name == "" {
		return nil
	}
	qualified := catalog.QualifyTableName(schema, name)
	if qualified == name {
		return []string{name}
	}
	return []string{name, qualified}
}

// selectedNames reports whether the include selectors match one of the name
// candidates for any of the resource types. Empty selectors select every
// candidate passed by the caller.
//
// Every call is a non-extension top-level object asking whether a selector
// names it, so a match here is exactly what
// [scopeSelection.emptySelectionError] needs to know and also records that
// database-wide extensions must ride as support. Schema-owned callers evaluate
// the schema universe first. selectedExtension deliberately skips that
// ownership check and offers extension identities directly to the selectors.
func (s *scopeSelection) selectedNames(resourceTypes []string, names ...string) bool {
	if len(s.selectors) == 0 {
		return true
	}
	for _, selector := range s.selectors {
		for _, resourceType := range resourceTypes {
			if selector.matches(resourceType, names...) {
				s.matched = true
				s.nonExtensionMatched = true
				return true
			}
		}
	}
	return false
}

// selected reports whether a top-level object survives the schema universe
// and the include selectors.
func (s *scopeSelection) selected(resourceTypes []string, schema, name string) bool {
	return s.schemaAllowed(schema) && s.selectedNames(resourceTypes, s.nameCandidates(schema, name)...)
}

func (s *scopeSelection) selectedExtension(schema, name string) bool {
	// Extensions are database-wide capabilities. Schema is installation
	// placement, not object ownership, so --schema does not remove an
	// extension merely because it was installed outside the selected schema
	// universe. An extension-only --include selects qualified or bare extension
	// identities. If a non-extension resource matches, every extension rides as
	// non-removing support even when the selection also contains extension
	// selectors.
	if len(s.selectors) == 0 {
		return true
	}
	if !s.extensionMatches(schema, name) {
		return false
	}
	s.matched = true
	return true
}

func (s *scopeSelection) extensionMatches(schema, name string) bool {
	names := extensionNameCandidates(s.effectiveExtensionSchema(schema), name)
	for _, selector := range s.selectors {
		if selector.matches("extension", names...) {
			return true
		}
	}
	return false
}

// selectedQualifiedName applies the schema universe and include selectors to
// an object whose only schema qualification is an optional "schema." prefix
// on its name (generated views, materialized views and functions). It reads the
// name as [exclusionState.qualifiedNameCandidatesFor] does: with the quotes of
// "v.w" taken for a part of the name, --include v.w would keep the live view
// alone, and the plan would drop it.
func (s *scopeSelection) selectedQualifiedName(resourceTypes []string, name string) bool {
	schema, _ := splitQualified(name)
	written := s.names.relation(name)
	return s.schemaAllowed(schema) && s.selectedNames(resourceTypes, s.nameCandidates(written.Schema, written.Name)...)
}

func typeList(resourceType string) []string {
	return []string{resourceType}
}
