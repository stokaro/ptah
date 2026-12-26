package schemamodel

import (
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/sequenceorder"
	"ptah.run/internal/tableref"
)

// Global regex cache for function dependency analysis
var (
	regexCache = make(map[string]*regexp.Regexp)
	regexMutex sync.RWMutex
)

// getCachedRegex returns a cached regex pattern or creates and caches a new one
func getCachedRegex(functionName string) *regexp.Regexp {
	pattern := `\b` + regexp.QuoteMeta(functionName) + `\s*\(`

	regexMutex.RLock()
	if regex, exists := regexCache[pattern]; exists {
		regexMutex.RUnlock()
		return regex
	}
	regexMutex.RUnlock()

	regexMutex.Lock()
	defer regexMutex.Unlock()

	// Double-check in case another goroutine added it while we were waiting
	if regex, exists := regexCache[pattern]; exists {
		return regex
	}

	regex := regexp.MustCompile(pattern)
	regexCache[pattern] = regex
	return regex
}

// sortTablesByDependencies performs topological sort to order tables by their dependencies.
//
// Strongly connected components are collapsed into a condensation graph before
// sorting. This keeps every cycle contiguous while still honoring dependencies
// into and out of the cycle. Component members and ready components are ordered
// by qualified table name so source declaration order cannot affect the result.
func sortTablesByDependencies(r *Database) {
	tableMap := make(map[string]Table, len(r.Tables))
	for _, table := range r.Tables {
		tableMap[table.QualifiedName()] = table
	}
	adjacency := internalTableDependencies(tableMap, r.Dependencies)
	components := stronglyConnectedTableComponents(adjacency)
	componentDependencies, componentDependents := tableComponentEdges(components, adjacency)
	r.Tables = orderTableComponents(tableMap, components, componentDependencies, componentDependents)
}

func internalTableDependencies(tableMap map[string]Table, dependencies map[string][]string) map[string][]string {
	adjacency := make(map[string][]string, len(tableMap))
	for tableName := range tableMap {
		internal := make(map[string]struct{})
		for _, dependency := range dependencies[tableName] {
			if _, exists := tableMap[dependency]; exists {
				internal[dependency] = struct{}{}
			}
		}
		adjacency[tableName] = slices.Sorted(maps.Keys(internal))
	}
	return adjacency
}

func stronglyConnectedTableComponents(adjacency map[string][]string) [][]string {
	visited := make(map[string]bool, len(adjacency))
	postorder := make([]string, 0, len(adjacency))
	for _, tableName := range slices.Sorted(maps.Keys(adjacency)) {
		appendTableDependencyPostorder(tableName, adjacency, visited, &postorder)
	}

	clear(visited)
	reversed := reverseTableDependencies(adjacency)
	components := make([][]string, 0, len(adjacency))
	for _, tableName := range slices.Backward(postorder) {
		component := collectTableDependencyComponent(tableName, reversed, visited)
		if len(component) == 0 {
			continue
		}
		sort.Strings(component)
		components = append(components, component)
	}
	return components
}

func appendTableDependencyPostorder(tableName string, adjacency map[string][]string, visited map[string]bool, postorder *[]string) {
	if visited[tableName] {
		return
	}
	visited[tableName] = true
	for _, dependency := range adjacency[tableName] {
		appendTableDependencyPostorder(dependency, adjacency, visited, postorder)
	}
	*postorder = append(*postorder, tableName)
}

func reverseTableDependencies(adjacency map[string][]string) map[string][]string {
	reversed := make(map[string][]string, len(adjacency))
	for tableName := range adjacency {
		reversed[tableName] = nil
	}
	for tableName, dependencies := range adjacency {
		for _, dependency := range dependencies {
			reversed[dependency] = append(reversed[dependency], tableName)
		}
	}
	for tableName := range reversed {
		sort.Strings(reversed[tableName])
	}
	return reversed
}

func collectTableDependencyComponent(tableName string, adjacency map[string][]string, visited map[string]bool) []string {
	if visited[tableName] {
		return nil
	}
	visited[tableName] = true
	component := []string{tableName}
	for _, dependency := range adjacency[tableName] {
		component = append(component, collectTableDependencyComponent(dependency, adjacency, visited)...)
	}
	return component
}

func tableComponentEdges(
	components [][]string,
	adjacency map[string][]string,
) (componentDependencies, componentDependents []map[int]struct{}) {
	componentByTable := make(map[string]int, len(adjacency))
	componentDependencies = make([]map[int]struct{}, len(components))
	componentDependents = make([]map[int]struct{}, len(components))
	for componentIndex, component := range components {
		componentDependencies[componentIndex] = make(map[int]struct{})
		componentDependents[componentIndex] = make(map[int]struct{})
		for _, tableName := range component {
			componentByTable[tableName] = componentIndex
		}
	}

	for tableName, dependencies := range adjacency {
		componentIndex := componentByTable[tableName]
		for _, dependency := range dependencies {
			dependencyComponent := componentByTable[dependency]
			if componentIndex == dependencyComponent {
				continue
			}
			componentDependencies[componentIndex][dependencyComponent] = struct{}{}
			componentDependents[dependencyComponent][componentIndex] = struct{}{}
		}
	}
	return componentDependencies, componentDependents
}

func orderTableComponents(
	tableMap map[string]Table,
	components [][]string,
	componentDependencies,
	componentDependents []map[int]struct{},
) []Table {
	remainingDependencies := make([]int, len(components))
	queue := make([]int, 0, len(components))
	for componentIndex, dependencies := range componentDependencies {
		remainingDependencies[componentIndex] = len(dependencies)
		if len(dependencies) == 0 {
			queue = insertSortedTableComponent(queue, componentIndex, components)
		}
	}

	ordered := make([]Table, 0, len(tableMap))
	for len(queue) > 0 {
		componentIndex := queue[0]
		queue = queue[1:]
		for _, tableName := range components[componentIndex] {
			ordered = append(ordered, tableMap[tableName])
		}
		for dependentComponent := range componentDependents[componentIndex] {
			remainingDependencies[dependentComponent]--
			if remainingDependencies[dependentComponent] == 0 {
				queue = insertSortedTableComponent(queue, dependentComponent, components)
			}
		}
	}
	return ordered
}

func insertSortedTableComponent(queue []int, componentIndex int, components [][]string) []int {
	componentName := components[componentIndex][0]
	position := sort.Search(len(queue), func(i int) bool {
		return components[queue[i]][0] >= componentName
	})
	return slices.Insert(queue, position, componentIndex)
}

// BuildDependencyGraph analyzes foreign key relationships to build a dependency graph.
//
// It examines all fields and embedded fields to identify foreign key
// relationships and builds a dependency graph that maps each table to the
// tables it depends on — the information that decides the table creation order
// foreign key constraints require.
//
// The analysis process:
//  1. Initializes empty dependency lists for all tables
//  2. Scans all fields for foreign key references (field.Foreign attribute)
//  3. Scans embedded fields with relation mode for references (embedded.Ref attribute)
//  4. Scans table-level FOREIGN KEY constraints
//  5. Extracts referenced table names from foreign key specifications
//  6. Maps each table to its list of dependencies
//
// Foreign key format examples:
//   - "users(id)" -> depends on "users" table
//   - "categories(uuid)" -> depends on "categories" table
//
// The derived maps are rebuilt from scratch, replacing whatever they held:
// Dependencies and FunctionDependencies (keyed by qualified table name and
// function name), plus SelfReferencingForeignKeys, because a table's reference
// to itself is not a creation-order dependency and is planned separately.
// [Finalize] and [Merge] call this and then order tables and functions from
// the graphs, so most callers never invoke it directly.
func BuildDependencyGraph(r *Database) {
	resetDependencyMaps(r)
	analyzeFieldForeignKeys(r)
	analyzeEmbeddedFieldRelations(r)
	analyzeConstraintForeignKeys(r)
	analyzeFacetParents(r)
	analyzeDeclaredTableDependencies(r)
	analyzeSequenceDefaults(r)
	buildFunctionDependencies(r)
}

// analyzeSequenceDefaults orders each table after the tables whose serial or
// identity columns create a sequence one of its nextval defaults draws from;
// see [sequenceorder.Dependencies].
func analyzeSequenceDefaults(r *Database) {
	for tableName, creators := range sequenceorder.Dependencies(sequenceOrderColumns(r)) {
		for _, creator := range creators {
			if !slices.Contains(r.Dependencies[tableName], creator) {
				r.Dependencies[tableName] = append(r.Dependencies[tableName], creator)
			}
		}
	}
}

// sequenceOrderColumns describes the columns of r whose table r declares, as
// [sequenceorder.Dependencies] reads them.
func sequenceOrderColumns(r *Database) []sequenceorder.Column {
	columns := make([]sequenceorder.Column, 0, len(r.Fields))
	for _, field := range r.Fields {
		table := findTableByStructName(r.Tables, field.StructName)
		if table == nil {
			continue
		}
		columns = append(columns, sequenceorder.Column{
			Table: table.QualifiedName(), Schema: table.Schema, TableName: table.Name,
			Name: field.Name, Type: field.Type, IdentityGeneration: field.IdentityGeneration, Default: field.DefaultExpr,
		})
	}
	return columns
}

// analyzeDeclaredTableDependencies adds the edges tables declare for
// themselves, beyond the ones a foreign key implies.
//
// A foreign key is the only evidence the sort has, and it is not always the
// whole truth: a table whose default calls a function reading another table, or
// whose rows are loaded in an order the schema does not express, depends on
// something no reference states. A declared edge says so directly.
//
// A name matching no table in this schema contributes no edge rather than an
// error: the set is what this render carries, and a table scoped to another
// dialect is absent from it by design. The qualifier folds off both sides,
// because the declaration names its dependency the way its author wrote it
// while the map is keyed on the qualified name (stokaro/ptah#3113).
func analyzeDeclaredTableDependencies(r *Database) {
	byBareName := make(map[string][]string, len(r.Tables))
	for _, table := range r.Tables {
		qualified := table.QualifiedName()
		byBareName[bareTableName(qualified)] = append(byBareName[bareTableName(qualified)], qualified)
	}
	for _, table := range r.Tables {
		qualified := table.QualifiedName()
		for _, declared := range table.DependsOn {
			wanted := bareTableName(declared)
			if wanted == "" || wanted == bareTableName(qualified) {
				continue
			}
			r.Dependencies[qualified] = append(r.Dependencies[qualified], byBareName[wanted]...)
		}
	}
}

// bareTableName drops a schema qualifier so two spellings of one table compare
// equal.
func bareTableName(name string) string {
	trimmed := strings.TrimSpace(name)
	if _, bare, qualified := strings.Cut(trimmed, "."); qualified {
		return bare
	}
	return trimmed
}

// Finalize prepares a programmatically constructed Database for rendering.
//
// Parsers that do not go through ParseDir still need the same derived metadata
// as Go annotations: deduplicated declarations, dependency maps, self-referencing
// foreign keys, and dependency-ordered tables/functions.
//
// Finalize mutates r in place and may be called again after mutating the
// declarations. The materialized embedded columns (the fields carrying
// [Field.GeneratedFromEmbedded]) are discarded and rebuilt from the source
// declarations on every call, so editing a field or an embedding and
// finalizing again leaves no stale or duplicate columns. That rebuild reads
// [Database.EmbeddedSources]: a caller that copies a finalized Database and
// expects to finalize the copy again must preserve that bookkeeping, because
// dropping it can discard the source declarations behind the materialized
// columns — see the field's own doc.
//
// Unlike [Merge], Finalize returns no error and validates nothing: two
// declarations with the same identity are collapsed rather than reported as a
// conflict. Use [Merge] where a disagreement between sources has to be an
// error instead of one of them silently winning, and [ValidateRoles] before
// Finalize where one source can declare a role twice.
func Finalize(r *Database) {
	restoreCompositeHelperDefinitions(r)
	r.Fields = ProcessEmbeddedFields(r.EmbeddedFields, r.Fields)
	NormalizeTableScopedNames(r)
	Deduplicate(r)
	stashCompositeHelperDefinitions(r)
	BuildDependencyGraph(r)
	sortTablesByDependencies(r)
	sortFunctionsByDependencies(r)
}

// NormalizeTableScopedNames resolves the names an index or constraint carries
// against the table that owns it, so two objects that name one table by
// different spellings resolve to the same owner. An index whose table name is
// exactly the name a view or a materialized view is declared under belongs to
// that view and keeps the name, unless a table matches it by its qualified
// name or by the struct that declares both the table and the index. A grant or
// a trigger that names its relation without a schema keeps the name too where
// a view of that name is declared, in any letter case and in any schema:
// whether it names the view, or a table of the name in another schema, depends
// on the schemas the target's session looks in and on how it compares names.
// A comparison and a render settle it where the target is known.
//
// The table a foreign key references keeps the schema it is written with,
// and one written without a schema stays so. Which table such a reference
// names is the target's to say: SQL Server and the PostgreSQL family read it
// in the session's default schema, MySQL in the referencing table's database,
// so the model cannot resolve it before a target is chosen
// (stokaro/ptah#7459).
//
// It is exported because the split put the parser in another package and the
// parser runs it as the last step of building a database: a description whose
// scoped names were never resolved compares by spelling, which is the drift
// object identity exists to prevent (stokaro/ptah#2246 section 2.1).
func NormalizeTableScopedNames(r *Database) {
	if r == nil {
		return
	}
	for i := range r.Constraints {
		constraint := &r.Constraints[i]
		table := resolveTableReference(r.Tables, constraint.StructName, constraint.Table)
		if table == nil {
			continue
		}
		constraint.Table = table.QualifiedName()
		constraint.ForeignTable = canonicalReference(constraint.ForeignTable)
	}
	normalizeIndexTableNames(r)
	for i := range r.RLSPolicies {
		policy := &r.RLSPolicies[i]
		if table := resolveTableReference(r.Tables, policy.StructName, policy.Table); table != nil {
			policy.Table = table.QualifiedName()
		}
	}
	for i := range r.RLSEnabledTables {
		rlsEnabled := &r.RLSEnabledTables[i]
		if table := resolveTableReference(r.Tables, rlsEnabled.StructName, rlsEnabled.Table); table != nil {
			rlsEnabled.Table = table.QualifiedName()
		}
	}
	views := declaredViewNames(r)
	for _, grants := range [][]Grant{r.Grants, r.RevokedGrants, r.DeniedGrants} {
		for i := range grants {
			grant := &grants[i]
			grant.Canonicalize()
			if grant.OnTable == "" {
				continue
			}
			if table := resolveRelationReference(r.Tables, views, grant.StructName, grant.OnTable); table != nil {
				grant.OnTable = table.QualifiedName()
			}
		}
	}
	for i := range r.Triggers {
		trigger := &r.Triggers[i]
		if table := resolveRelationReference(r.Tables, views, trigger.StructName, trigger.Table); table != nil {
			trigger.Table = table.QualifiedName()
		}
	}
	// Views and MaterializedViews: no table-scoped normalization applied here.
	// Unlike Triggers/Constraints/Grants/Indexes/RLS, which reference a .Table,
	// Views/MaterializedViews declare a standalone .Name (which may include a
	// schema prefix, e.g. "public.foo", or be unqualified). They are not table
	// scoped from a host table struct in the same manner. Current behavior is
	// preserved for compatibility with YAML and existing parser paths.
}

// declaredViewNames is the name each view and materialized view of r has in its
// schema, in one letter case.
func declaredViewNames(r *Database) map[string]bool {
	names := make(map[string]bool, len(r.Views)+len(r.MaterializedViews))
	add := func(spelled string) {
		if ref, ok := tableref.Parse(spelled); ok {
			names[strings.ToLower(ref.Name)] = true
		}
	}
	for _, view := range r.Views {
		add(view.Name)
	}
	for _, view := range r.MaterializedViews {
		add(view.Name)
	}
	return names
}

// resolveRelationReference is [resolveTableReference] for an object that may
// belong to a view as well as to a table. A name written without a schema that
// a view of any schema has in views ([declaredViewNames]) is not matched by its
// bare name.
func resolveRelationReference(tables []Table, views map[string]bool, structName, name string) *Table {
	table, settled := declaredTableReference(tables, structName, name)
	if ref, ok := tableref.Parse(name); settled || ok && views[strings.ToLower(ref.Name)] {
		return table
	}
	return onlyTableNamed(tables, name)
}

// normalizeIndexTableNames is [NormalizeTableScopedNames] for the indexes. A
// bare name a view or a materialized view is declared under is the view's
// rather than a table of that name in another schema. A table its struct
// declares keeps the index: `table="items"` on a field of a struct declaring
// app.items names that table beside a view items.
func normalizeIndexTableNames(r *Database) {
	views := make(map[string]bool, len(r.Views)+len(r.MaterializedViews))
	for _, view := range r.Views {
		views[view.Name] = true
	}
	for _, view := range r.MaterializedViews {
		views[view.Name] = true
	}
	for i := range r.Indexes {
		index := &r.Indexes[i]
		table, settled := declaredTableReference(r.Tables, index.StructName, index.TableName)
		if !settled && !views[strings.TrimSpace(index.TableName)] {
			table = onlyTableNamed(r.Tables, index.TableName)
		}
		if table != nil {
			index.TableName = table.QualifiedName()
		}
	}
}

// resolveTableReference answers the table an object of structName that names
// tableName belongs to: the one [declaredTableReference] settles on, or else
// the only table of that bare name in any schema.
func resolveTableReference(tables []Table, structName, tableName string) *Table {
	if table, settled := declaredTableReference(tables, structName, tableName); settled {
		return table
	}
	return onlyTableNamed(tables, tableName)
}

// declaredTableReference is what [resolveTableReference] answers from the
// declarations alone: the table of structName when tableName is empty, the
// table whose qualified name is tableName, nothing for a qualified name no
// table carries, and the table of structName called tableName. settled is
// false when only a match by bare name in any schema is left to try.
func declaredTableReference(tables []Table, structName, tableName string) (table *Table, settled bool) {
	tableName = strings.TrimSpace(tableName)
	if tableName == "" {
		for i := range tables {
			if tables[i].StructName == structName {
				return &tables[i], true
			}
		}
		return nil, true
	}
	for i := range tables {
		if tables[i].QualifiedName() == tableName {
			return &tables[i], true
		}
	}
	ref, ok := tableref.Parse(tableName)
	if !ok || ref.Qualified {
		return nil, true
	}
	for i := range tables {
		if tables[i].StructName == structName && tables[i].Name == ref.Name {
			return &tables[i], true
		}
	}
	return nil, false
}

// onlyTableNamed answers the one table called tableName, a bare name, in any
// schema, or nil when no table or more than one is.
func onlyTableNamed(tables []Table, tableName string) *Table {
	ref, ok := tableref.Parse(strings.TrimSpace(tableName))
	if !ok {
		return nil
	}
	var match *Table
	for i := range tables {
		table := &tables[i]
		if table.Name != ref.Name {
			continue
		}
		if match != nil {
			return nil
		}
		match = table
	}
	return match
}

type indexTableRefKey struct {
	structName string
	tableName  string
}

type indexTableMatch struct {
	qualifiedName string
	ambiguous     bool
}

type indexTableResolver struct {
	empty             bool
	firstByStruct     map[string]indexTableMatch
	byStructReference map[indexTableRefKey]indexTableMatch
	byPlainName       map[string]indexTableMatch
	byQualifiedName   map[string]indexTableMatch
}

func newIndexTableResolver(relations []indexRelation) *indexTableResolver {
	resolver := &indexTableResolver{
		empty:             len(relations) == 0,
		firstByStruct:     make(map[string]indexTableMatch, len(relations)),
		byStructReference: make(map[indexTableRefKey]indexTableMatch, len(relations)*2),
		byPlainName:       make(map[string]indexTableMatch, len(relations)),
		byQualifiedName:   make(map[string]indexTableMatch, len(relations)),
	}
	for _, relation := range relations {
		addIndexTableMatch(resolver.firstByStruct, relation.structName, relation.qualifiedName)
		resolver.addStructReference(relation.structName, relation.qualifiedName, relation.qualifiedName)
		addIndexTableMatch(resolver.byPlainName, relation.name, relation.qualifiedName)
		addIndexTableMatch(resolver.byQualifiedName, relation.qualifiedName, relation.qualifiedName)
	}
	return resolver
}

// indexRelation is something an index can belong to.
//
// Two kinds qualify, and only two. A table is the obvious one. A materialized
// view is the other: PostgreSQL accepts CREATE INDEX on one, and a UNIQUE index
// on one is the precondition REFRESH MATERIALIZED VIEW CONCURRENTLY checks --
// measured on 18.4, where the concurrent form without it answers `cannot
// refresh materialized view "public.mv" concurrently` and names the fix in its
// HINT. A plain view has no storage to index (stokaro/ptah#1725).
type indexRelation struct {
	structName    string
	name          string
	qualifiedName string
}

// indexRelations collects the relations an index may name.
//
// A struct declaring both a table and a materialized view makes its entry
// AMBIGUOUS rather than picking one, the same way two tables sharing a struct
// name already do -- addIndexTableMatch marks the second entry and resolve
// answers "" for it. That is what keeps such an index on the table path: the
// table-only resolver is unambiguous there, and the split below treats
// "resolved as a table" as the deciding fact.
func indexRelations(tables []Table, views []MaterializedView) []indexRelation {
	relations := make([]indexRelation, 0, len(tables)+len(views))
	for _, table := range tables {
		relations = append(relations, indexRelation{
			structName:    table.StructName,
			name:          table.Name,
			qualifiedName: table.QualifiedName(),
		})
	}
	for _, view := range views {
		relations = append(relations, indexRelation{
			structName:    view.StructName,
			name:          view.Name,
			qualifiedName: view.Name,
		})
	}
	return relations
}

func (r *indexTableResolver) addStructReference(structName, tableName, qualifiedName string) {
	key := indexTableRefKey{structName: structName, tableName: tableName}
	match, exists := r.byStructReference[key]
	if !exists {
		r.byStructReference[key] = indexTableMatch{qualifiedName: qualifiedName}
		return
	}
	if match.qualifiedName == qualifiedName {
		return
	}
	match.ambiguous = true
	r.byStructReference[key] = match
}

func addIndexTableMatch(matches map[string]indexTableMatch, key, qualifiedName string) {
	match, exists := matches[key]
	if !exists {
		matches[key] = indexTableMatch{qualifiedName: qualifiedName}
		return
	}
	match.ambiguous = true
	matches[key] = match
}

func (r *indexTableResolver) resolve(index Index) string {
	tableName := strings.TrimSpace(index.TableName)
	if tableName == "" {
		match := r.firstByStruct[index.StructName]
		if match.ambiguous {
			return ""
		}
		return match.qualifiedName
	}
	key := indexTableRefKey{structName: index.StructName, tableName: tableName}
	if match, exists := r.byStructReference[key]; exists {
		if match.ambiguous {
			return ""
		}
		return match.qualifiedName
	}
	if r.empty {
		return tableName
	}
	if match, exists := r.byQualifiedName[tableName]; exists {
		return match.qualifiedName
	}
	ref, ok := tableref.Parse(tableName)
	if !ok || ref.Qualified {
		return ""
	}
	match := r.byPlainName[ref.Name]
	if match.ambiguous {
		return ""
	}
	return match.qualifiedName
}

// ResolveIndexTableNames resolves every index owner in one indexed pass.
// Explicit table references and struct-based associations are matched against
// tables. An empty result entry means the owner is missing or ambiguous.
// When tables is empty, an explicit owner is retained for indexes-only inputs.
//
// It answers for tables alone. A caller holding the whole description should
// use [ResolveIndexOwners], which also resolves an index declared on a
// materialized view; this one is kept for the call sites whose question really
// is about tables -- whether a table column is backed by a unique index, for
// instance, where a matview's index is not an answer.
func ResolveIndexTableNames(indexes []Index, tables []Table) []string {
	return resolveIndexOwners(indexes, indexRelations(tables, nil))
}

// ResolveIndexOwners resolves every index owner against the relations an index
// can belong to: tables and materialized views.
//
// An index whose struct declares a materialized view resolved to nothing
// before, and the two surfaces then disagreed about what that meant. `schema
// render` fell back to the Go STRUCT name and emitted `CREATE UNIQUE INDEX ...
// ON "MV"`, which PostgreSQL answers `relation "MV" does not exist`; `schema
// apply` refused with a sentence naming a position in a slice rather than the
// index or the view (stokaro/ptah#1725).
func ResolveIndexOwners(indexes []Index, tables []Table, views []MaterializedView) []string {
	return resolveIndexOwners(indexes, indexRelations(tables, views))
}

// IndexOwners resolves the owner of every index of r, in the order of
// r.Indexes, against every relation an index can belong to: the tables,
// the materialized views and the plain views r declares. It answers as
// [ResolveIndexOwners] does, and also resolves an index on a plain view,
// which SQL Server builds on a view created WITH SCHEMABINDING. An empty
// entry means the owner is missing or ambiguous.
//
// Whether a plain view may hold an index is the dialect's question, and
// IndexOwners does not ask it: a reader refuses the index the dialect
// cannot build before a description holds one.
func (r *Database) IndexOwners() []string {
	relations := indexRelations(r.Tables, r.MaterializedViews)
	for _, view := range r.Views {
		relations = append(relations, indexRelation{
			structName:    view.StructName,
			name:          view.Name,
			qualifiedName: view.Name,
		})
	}
	return resolveIndexOwners(r.Indexes, relations)
}

func resolveIndexOwners(indexes []Index, relations []indexRelation) []string {
	resolver := newIndexTableResolver(relations)
	owners := make([]string, len(indexes))
	for position, index := range indexes {
		owners[position] = resolver.resolve(index)
	}
	return owners
}

// resetDependencyMaps discards derived state before rebuilding it from the
// current schema declarations. Finalization is intentionally idempotent.
func resetDependencyMaps(r *Database) {
	r.Dependencies = make(map[string][]string, len(r.Tables))
	r.FunctionDependencies = make(map[string][]string, len(r.Functions))
	r.SelfReferencingForeignKeys = make(map[string][]SelfReferencingFK)

	for _, table := range r.Tables {
		r.Dependencies[table.QualifiedName()] = make([]string, 0)
	}
}

// analyzeFieldForeignKeys analyzes foreign key relationships from regular fields
func analyzeFieldForeignKeys(r *Database) {
	for _, field := range r.Fields {
		if field.Foreign == "" {
			continue
		}

		refTable, _, _ := strings.Cut(field.Foreign, "(")
		table := findTableByStructName(r.Tables, field.StructName)
		if table == nil {
			continue
		}

		processForeignKeyDependency(r, *table, refTable, &SelfReferencingFK{
			FieldName:      field.Name,
			Foreign:        field.Foreign,
			ForeignKeyName: field.ForeignKeyName,
			OnDelete:       field.OnDelete,
			OnUpdate:       field.OnUpdate,
			Match:          field.ForeignKeyMatch,
			Deferrable:     field.Deferrable,
			Initially:      field.Initially,
			NotEnforced:    field.ForeignKeyNotEnforced,
		})
	}
}

// analyzeEmbeddedFieldRelations analyzes foreign key relationships from embedded fields
func analyzeEmbeddedFieldRelations(r *Database) {
	for _, embedded := range r.EmbeddedFields {
		if embedded.Mode != "relation" || embedded.Ref == "" {
			continue
		}

		refTable, _, _ := strings.Cut(embedded.Ref, "(")
		table := findTableByStructName(r.Tables, embedded.StructName)
		if table == nil {
			continue
		}

		processForeignKeyDependency(r, *table, refTable, &SelfReferencingFK{
			FieldName:      embedded.Field,
			Foreign:        embedded.Ref,
			ForeignKeyName: generateForeignKeyName(table.Name, embedded.Field),
			OnDelete:       embedded.OnDelete,
			OnUpdate:       embedded.OnUpdate,
		})
	}
}

func analyzeConstraintForeignKeys(r *Database) {
	for _, constraint := range r.Constraints {
		if constraint.ForeignTable == "" || strings.ToUpper(constraint.Type) != "FOREIGN KEY" {
			continue
		}
		table := resolveTableReference(r.Tables, constraint.StructName, constraint.Table)
		if table == nil {
			continue
		}
		// Table-level constraints retain their structured local and referenced
		// column lists. They must not be projected into SelfReferencingFK, whose
		// field-level shape is intentionally single-column and lossy.
		processForeignKeyDependency(r, *table, constraint.ForeignTable, nil)
	}
}

// analyzeFacetParents orders a table after the table a facet says it requires.
// A foreign key's dependency comes from its declaration, and this one from the
// owner that holds it.
func analyzeFacetParents(r *Database) {
	for _, table := range r.Tables {
		if parent, found := FacetParentTable(r.Tables, table); found && parent != table.QualifiedName() &&
			!slices.Contains(r.Dependencies[table.QualifiedName()], parent) {
			r.Dependencies[table.QualifiedName()] = append(r.Dependencies[table.QualifiedName()], parent)
		}
	}
}

// FacetParentTable returns the qualified name, as tables spell it, of the table a
// facet of table requires, and false when no facet requires one. A document names
// the default schema or leaves it out as it pleases, on the parent and on the
// reference alike, so a reference with no exact match pairs with the one table of
// that name a default-schema spelling can mean. It returns the reference as written
// when no declared table answers.
func FacetParentTable(tables []Table, table Table) (string, bool) {
	schema, name, found := schemaext.ParentTableOf(table.Facets)
	if !found {
		return "", false
	}
	var unqualified, sameName []Table
	for _, candidate := range tables {
		if candidate.Name != name {
			continue
		}
		if candidate.Schema == schema {
			return candidate.QualifiedName(), true
		}
		sameName = append(sameName, candidate)
		if candidate.Schema == "" {
			unqualified = append(unqualified, candidate)
		}
	}
	switch {
	case schema != "" && len(unqualified) == 1:
		return unqualified[0].QualifiedName(), true
	case schema == "" && len(sameName) == 1:
		return sameName[0].QualifiedName(), true
	default:
		return QualifyTableName(schema, name), true
	}
}

// WithParentColumns returns fields with the columns a table takes from another
// table, such as a partition from its parent, added under that table's own struct
// name, so what is declared on it is checked against the columns it will have. A
// copy holds no foreign key: the parent's is validated once, on the parent.
func WithParentColumns(tables []Table, fields []Field) []Field {
	result := slices.Clone(fields)
	for _, table := range tables {
		if slices.ContainsFunc(fields, func(field Field) bool { return field.StructName == table.StructName }) {
			continue
		}
		ancestors, _ := FacetAncestors(tables, table)
		for _, ancestor := range ancestors {
			for _, field := range fields {
				if field.StructName == ancestor.StructName {
					field.StructName = table.StructName
					field.Foreign, field.ForeignKeyName, field.OnDelete, field.OnUpdate = "", "", "", ""
					result = append(result, field)
				}
			}
		}
	}
	return result
}

// FacetAncestors returns the declared tables above table in the chain
// [FacetParentTable] answers, nearest first. complete is false when the chain leaves
// the declarations: a parent no table declares, or one the chain already holds. A
// table with no parent has an empty, complete chain.
func FacetAncestors(tables []Table, table Table) (ancestors []Table, complete bool) {
	seen := map[string]bool{table.QualifiedName(): true}
	for {
		parent, found := FacetParentTable(tables, table)
		if !found {
			return ancestors, true
		}
		position := slices.IndexFunc(tables, func(candidate Table) bool { return candidate.QualifiedName() == parent })
		if position < 0 || seen[parent] {
			return ancestors, false
		}
		seen[parent] = true
		table = tables[position]
		ancestors = append(ancestors, table)
	}
}

// ColumnsComeFromElsewhere reports a table a facet defines whose columns fields do
// not state, such as a partition of a parent the document leaves to the database. A
// server resolves them, so nothing declared on the table can be checked here.
func ColumnsComeFromElsewhere(fields []Field, table Table) bool {
	_, defined := schemaext.DefiningKind(table.Facets)
	return defined && !slices.ContainsFunc(fields, func(field Field) bool { return field.StructName == table.StructName })
}

// findTableByStructName finds a table by its struct name
func findTableByStructName(tables []Table, structName string) *Table {
	for _, table := range tables {
		if table.StructName == structName {
			return &table
		}
	}
	return nil
}

// processForeignKeyDependency processes a foreign key dependency, handling self-references appropriately
func processForeignKeyDependency(r *Database, table Table, refTable string, selfRefFK *SelfReferencingFK) {
	tableName := table.QualifiedName()
	refTable = resolveReferenceTableName(r.Tables, table, refTable)
	if tableName == refTable {
		if selfRefFK != nil && !containsSelfReferencingForeignKey(r.SelfReferencingForeignKeys[tableName], *selfRefFK) {
			r.SelfReferencingForeignKeys[tableName] = append(r.SelfReferencingForeignKeys[tableName], *selfRefFK)
		}
	} else if !slices.Contains(r.Dependencies[tableName], refTable) {
		// Add dependency: table depends on refTable (only for non-self-referencing FKs)
		r.Dependencies[tableName] = append(r.Dependencies[tableName], refTable)
	}
}

func containsSelfReferencingForeignKey(foreignKeys []SelfReferencingFK, candidate SelfReferencingFK) bool {
	for _, foreignKey := range foreignKeys {
		if foreignKey.FieldName == candidate.FieldName &&
			foreignKey.Foreign == candidate.Foreign &&
			foreignKey.OnDelete == candidate.OnDelete &&
			foreignKey.OnUpdate == candidate.OnUpdate {
			return true
		}
	}
	return false
}

// canonicalReference spells a qualified reference as [QualifyTableName]
// does, and returns any other as it is.
func canonicalReference(reference string) string {
	ref, ok := tableref.Parse(reference)
	if !ok || !ref.Qualified {
		return reference
	}
	return QualifyTableName(ref.Schema, ref.Name)
}

func resolveReferenceTableName(tables []Table, current Table, refTable string) string {
	ref, ok := tableref.Parse(refTable)
	if !ok {
		return refTable
	}
	if ref.Qualified {
		return QualifyTableName(ref.Schema, ref.Name)
	}
	for _, table := range tables {
		if table.Schema == current.Schema && table.Name == ref.Name {
			return table.QualifiedName()
		}
	}
	var match string
	for _, table := range tables {
		if table.Name != ref.Name {
			continue
		}
		if match != "" {
			return refTable
		}
		match = table.QualifiedName()
	}
	if match != "" {
		return match
	}
	return refTable
}

// generateForeignKeyName generates a consistent foreign key constraint name
// following the convention: fk_{table_name}_{field_name}
func generateForeignKeyName(tableName, fieldName string) string {
	return "fk_" + strings.ToLower(tableName) + "_" + strings.ToLower(fieldName)
}

// ProcessEmbeddedFields processes embedded fields and generates corresponding schema fields based on embedding modes.
//
// This function expands embedded struct fields into individual database fields according to their embedding mode.
// It's essential to call this BEFORE BuildDependencyGraph() to ensure that foreign keys from embedded fields
// are properly included in the dependency analysis.
//
// Supported embedding modes:
//   - "inline": Expands embedded struct fields as individual table columns
//   - "json": Creates a single JSON/JSONB column for the embedded struct
//   - "relation": Creates a foreign key field linking to another table
//   - "skip": Completely ignores the embedded field
//
// Parameters:
//   - embeddedFields: Collection of embedded field definitions to process
//   - originalFields: Complete collection of schema fields from all parsed structs
//
// Returns:
//   - Combined slice of Field containing both original fields and generated fields from embedded processing
func ProcessEmbeddedFields(embeddedFields []EmbeddedField, originalFields []Field) []Field {
	sourceFields := make([]Field, 0, len(originalFields))
	for _, field := range originalFields {
		if !field.GeneratedFromEmbedded {
			sourceFields = append(sourceFields, field)
		}
	}
	allFields := slices.Clone(sourceFields)
	declaredFields := fieldKeySet(sourceFields)

	// Process embedded fields for each struct
	structNames := UniqueStructNames(embeddedFields)
	for _, structName := range structNames {
		generatedFields := processEmbeddedFieldsForStruct(embeddedFields, sourceFields, structName)
		allFields = appendFieldsNotDeclared(allFields, generatedFields, declaredFields)
	}

	return allFields
}

// StructFields is the part of ProcessEmbeddedFields(embeddedFields,
// originalFields) that belongs to structName, in the same order: the
// struct's own fields, then the fields its embedded declarations add that it
// does not declare itself. It reads only the fields of structName and of the
// types it embeds, so a caller that wants the fields of each table in turn
// does not expand every struct's for each of them. Neither input is changed.
func StructFields(embeddedFields []EmbeddedField, originalFields []Field, structName string) []Field {
	var fields []Field
	declared := make(map[fieldKey]struct{})
	for _, field := range originalFields {
		if field.StructName == structName && !field.GeneratedFromEmbedded {
			fields = append(fields, field)
			declared[fieldKeyFor(field)] = struct{}{}
		}
	}
	return appendFieldsNotDeclared(fields, processEmbeddedFieldsForStruct(embeddedFields, originalFields, structName), declared)
}

type fieldKey struct {
	structName string
	name       string
}

func fieldKeySet(fields []Field) map[fieldKey]struct{} {
	seen := make(map[fieldKey]struct{}, len(fields))
	for _, field := range fields {
		seen[fieldKeyFor(field)] = struct{}{}
	}
	return seen
}

// appendFieldsNotDeclared leaves duplicate generated fields intact so Merge can
// distinguish identical materializations from conflicting ones. A concrete
// source field still wins over an embedded materialization with the same
// identity; Finalize and Merge apply their respective deduplication policies
// after expansion.
func appendFieldsNotDeclared(fields, newFields []Field, declared map[fieldKey]struct{}) []Field {
	for _, field := range newFields {
		key := fieldKeyFor(field)
		if _, ok := declared[key]; ok {
			continue
		}
		fields = append(fields, field)
	}
	return fields
}

func fieldKeyFor(field Field) fieldKey {
	return fieldKey{
		structName: field.StructName,
		name:       field.Name,
	}
}

// UniqueStructNames extracts the distinct StructName values from the given
// embedded fields, sorted alphabetically so callers process embedded structs
// in a deterministic order (issue #59).
func UniqueStructNames(embeddedFields []EmbeddedField) []string {
	structNameMap := make(map[string]bool)
	for _, embedded := range embeddedFields {
		structNameMap[embedded.StructName] = true
	}
	return slices.Sorted(maps.Keys(structNameMap))
}

// processEmbeddedFieldsForStruct processes embedded fields for a specific struct and generates corresponding schema fields.
//
// This function implements the core logic for transforming embedded fields into database schema fields
// according to their specified embedding mode. It processes only embedded fields that belong to the
// specified structName.
//
// Parameters:
//   - embeddedFields: Collection of embedded field definitions to process
//   - allFields: Complete collection of schema fields from all parsed structs
//   - structName: Name of the target struct to process embedded fields for
//
// Returns:
//   - Slice of Field representing the generated database fields for the specified struct
func processEmbeddedFieldsForStruct(embeddedFields []EmbeddedField, allFields []Field, structName string) []Field {
	var generatedFields []Field

	// Process each embedded field definition
	for _, embedded := range embeddedFields {
		// Filter: only process embedded fields for the target struct
		if embedded.StructName != structName {
			continue
		}

		switch embedded.Mode {
		case "inline":
			// INLINE MODE: Expand embedded struct fields as individual table columns
			generatedFields = processEmbeddedInlineMode(generatedFields, embedded, allFields, embeddedFields, structName)
		case "json":
			// JSON MODE: Create a single JSON/JSONB column for the embedded struct
			generatedFields = processEmbeddedJSONMode(generatedFields, embedded, structName)
		case "relation":
			// RELATION MODE: Create a foreign key field linking to another table
			generatedFields = processEmbeddedRelationMode(generatedFields, embedded, structName)
		case "skip":
			// SKIP MODE: Completely ignore this embedded field
			continue
		default:
			// DEFAULT MODE: Fall back to inline behavior for unrecognized modes
			generatedFields = processEmbeddedInlineMode(generatedFields, embedded, allFields, embeddedFields, structName)
		}
	}

	return generatedFields
}

// processEmbeddedInlineMode handles inline mode embedded fields by expanding them as individual table columns.
// This function now supports recursive embedded field processing to handle nested embedded structs.
func processEmbeddedInlineMode(generatedFields []Field, embedded EmbeddedField, allFields []Field, allEmbeddedFields []EmbeddedField, structName string) []Field {
	// INLINE MODE: Expand embedded struct fields as individual table columns
	generatedFields = processEmbeddedInlineModeRecursive(
		generatedFields,
		embedded,
		allFields,
		allEmbeddedFields,
		structName,
		make(map[string]bool),
	)

	return generatedFields
}

// processEmbeddedInlineModeRecursive recursively processes embedded fields in inline mode.
// This handles nested embedded structs by recursively expanding embedded fields within embedded types.
func processEmbeddedInlineModeRecursive(
	generatedFields []Field,
	embedded EmbeddedField,
	allFields []Field,
	allEmbeddedFields []EmbeddedField,
	structName string,
	activeTypes map[string]bool,
) []Field {
	if embedded.EmbeddedTypeName == "" || activeTypes[embedded.EmbeddedTypeName] {
		return generatedFields
	}
	activeTypes[embedded.EmbeddedTypeName] = true
	defer delete(activeTypes, embedded.EmbeddedTypeName)

	// Step 1: Add direct fields from the embedded type, as it declares them:
	// a field an earlier expansion generated is not one of them.
	for _, field := range allFields {
		if field.StructName != embedded.EmbeddedTypeName || field.GeneratedFromEmbedded {
			continue
		}
		// Clone the field and reassign to target struct
		newField := field
		newField.StructName = structName
		newField.Overrides = mergePlatformOverrides(field.Overrides, embedded.Overrides)
		newField.GeneratedFromEmbedded = true

		// Apply prefix to column name if specified
		if embedded.Prefix != "" {
			newField.Name = embedded.Prefix + field.Name
		}

		generatedFields = append(generatedFields, newField)
	}

	// Step 2: Recursively process embedded fields within the embedded type
	for _, nestedEmbedded := range allEmbeddedFields {
		if nestedEmbedded.StructName != embedded.EmbeddedTypeName {
			continue
		}

		recursiveEmbedded := nestedEmbedded
		recursiveEmbedded.StructName = structName
		recursiveEmbedded.Overrides = mergePlatformOverrides(
			nestedEmbedded.Overrides,
			embedded.Overrides,
		)
		recursiveEmbedded.Prefix = embedded.Prefix + nestedEmbedded.Prefix

		switch nestedEmbedded.Mode {
		case "json":
			generatedFields = processEmbeddedJSONMode(generatedFields, recursiveEmbedded, structName)
		case "relation":
			generatedFields = processEmbeddedRelationMode(generatedFields, recursiveEmbedded, structName)
		case "skip":
			continue
		default:
			generatedFields = processEmbeddedInlineModeRecursive(
				generatedFields,
				recursiveEmbedded,
				allFields,
				allEmbeddedFields,
				structName,
				activeTypes,
			)
		}
	}

	return generatedFields
}

// processEmbeddedJSONMode handles JSON mode embedded fields by creating a single JSON/JSONB column.
func processEmbeddedJSONMode(generatedFields []Field, embedded EmbeddedField, structName string) []Field {
	// JSON MODE: Serialize embedded struct into a single JSON/JSONB column
	columnName := embedded.Name
	if columnName == "" {
		// Auto-generate column name: "Meta" -> "meta_data"
		columnName = strings.ToLower(embedded.EmbeddedTypeName) + "_data"
	}
	columnName = embedded.Prefix + columnName

	columnType := embedded.Type
	if columnType == "" {
		columnType = "JSONB" // Default to PostgreSQL JSONB for best performance
	}

	// Create the JSON field
	generatedFields = append(generatedFields, Field{
		StructName: structName,
		FieldName:  embedded.EmbeddedTypeName,
		Name:       columnName,
		Type:       columnType,
		Nullable:   embedded.Nullable,
		Comment:    embedded.Comment,
		Overrides:  mergePlatformOverrides(nil, embedded.Overrides),

		GeneratedFromEmbedded: true,
	})

	return generatedFields
}

// processEmbeddedRelationMode handles relation mode embedded fields by creating foreign key fields.
func processEmbeddedRelationMode(generatedFields []Field, embedded EmbeddedField, structName string) []Field {
	// RELATION MODE: Create a foreign key field linking to another table
	if embedded.Field == "" || embedded.Ref == "" {
		// Skip incomplete relation definitions - both field name and reference are required
		return generatedFields
	}

	// An explicit relation type is authoritative. When it is omitted, use the
	// conservative numeric or string heuristic documented for relation fields.
	refType := strings.TrimSpace(embedded.Type)
	if refType == "" {
		refType = "INTEGER"
		if strings.Contains(embedded.Ref, "VARCHAR") || strings.Contains(embedded.Ref, "TEXT") ||
			strings.Contains(strings.ToLower(embedded.Ref), "uuid") {
			refType = "VARCHAR(36)"
		}
	}

	fieldName := embedded.Prefix + embedded.Field

	// Generate automatic foreign key constraint name following convention
	foreignKeyName := generateForeignKeyName(structName, fieldName)

	// A dialect that writes a SERIAL key as another integer type, as MySQL
	// and MariaDB write it as INT, writes the foreign key column referencing
	// it as that type too (descriptor.Conversion.SerialForeignKeyType).
	overrides := make(map[string]map[string]string)
	if refType == "INTEGER" {
		for _, described := range platform.Dialects().Dialects() {
			if keyType := described.Conversion.SerialForeignKeyType; keyType != "" {
				overrides[described.Name] = map[string]string{"type": keyType}
			}
		}
	}
	overrides = mergePlatformOverrides(overrides, embedded.Overrides)

	// Create the foreign key field
	generatedFields = append(generatedFields, Field{
		StructName:     structName,
		FieldName:      embedded.EmbeddedTypeName,
		Name:           fieldName,         // e.g., "user_id"
		Type:           refType,           // INTEGER or VARCHAR(36)
		Nullable:       embedded.Nullable, // Can the relationship be optional?
		Foreign:        embedded.Ref,      // e.g., "users(id)"
		ForeignKeyName: foreignKeyName,    // e.g., "fk_posts_user_id"
		OnDelete:       embedded.OnDelete, // ON DELETE action (CASCADE, SET NULL, etc.) — keeps the model-preparation and planner paths in sync (#117).
		OnUpdate:       embedded.OnUpdate,
		Comment:        embedded.Comment, // Documentation for the relationship
		Overrides:      overrides,        // Platform-specific type overrides

		GeneratedFromEmbedded: true,
	})

	return generatedFields
}

func mergePlatformOverrides(
	base,
	explicit map[string]map[string]string,
) map[string]map[string]string {
	if len(base) == 0 && len(explicit) == 0 {
		return nil
	}
	result := make(map[string]map[string]string, len(base)+len(explicit))
	for dialect, values := range base {
		result[dialect] = maps.Clone(values)
	}
	for dialect, values := range explicit {
		if result[dialect] == nil {
			result[dialect] = make(map[string]string)
		}
		maps.Copy(result[dialect], values)
	}
	return result
}

// buildFunctionDependencies analyzes function body content to identify function-to-function dependencies.
//
// This method examines function bodies to identify calls to other functions and builds
// dependency relationships. This ensures that functions are created in the correct order
// when one function calls another.
//
// The analysis process:
//  1. Scans each function's body for function calls
//  2. Identifies references to other functions defined in the same schema
//  3. Builds dependency relationships between functions
//  4. Stores dependencies in a separate map for function ordering
//
// Function call detection:
//   - Looks for function names followed by parentheses in function bodies
//   - Only considers functions that are defined in the current schema
//   - Handles both simple calls and calls within expressions
//   - Reads only the body's code: a name inside a string literal, a
//     dollar-quoted string or a comment is not a call (see [bodyCode])
//
// Example:
//
//	Function A calls Function B -> Function A depends on Function B
//	Function B must be created before Function A
func buildFunctionDependencies(r *Database) {
	// Create a map of all function names for quick lookup
	functionNames := make(map[string]bool)
	for _, function := range r.Functions {
		functionNames[function.Name] = true
	}

	// Initialize function dependencies map if it doesn't exist
	if r.FunctionDependencies == nil {
		r.FunctionDependencies = make(map[string][]string)
	}

	// Initialize dependencies for all functions
	for _, function := range r.Functions {
		r.FunctionDependencies[function.Name] = make([]string, 0)
	}

	// Analyze each function's body for calls to other functions
	for _, function := range r.Functions {
		readings := bodyCode(function.Body)
		depMap := make(map[string]bool)

		// Look for function calls in the body using cached regexes
		for otherFunctionName := range functionNames {
			if otherFunctionName == function.Name {
				continue // Skip self-references
			}

			// The cached regex matches the function name as a word, optional
			// whitespace, then '('. It runs over the code alone, so a name in
			// a string or a comment is not taken for a call.
			re := getCachedRegex(otherFunctionName)
			if slices.ContainsFunc(readings, func(code string) bool { return re.FindStringIndex(code) != nil }) {
				// Add dependency: current function depends on the called function
				depMap[otherFunctionName] = true
			}
		}

		// Convert depMap keys to a sorted slice and assign to FunctionDependencies
		r.FunctionDependencies[function.Name] = slices.Sorted(maps.Keys(depMap))
	}
}

// sortFunctionsByDependencies performs topological sort to order functions by their dependencies.
//
// This method implements Kahn's algorithm for topological sorting to determine the correct
// order for creating PostgreSQL functions. Functions with no dependencies are created first,
// followed by functions that depend on them, ensuring that function calls can be resolved
// during function creation.
func sortFunctionsByDependencies(r *Database) {
	if len(r.Functions) == 0 {
		return
	}

	functionMap := buildFunctionMap(r.Functions)
	sorted := performTopologicalSort(r.FunctionDependencies, functionMap)
	handleCircularDependencies(&sorted, r.Functions)
	r.Functions = sorted
}

// buildFunctionMap creates a map for quick function lookup by name. A name
// holds every overload declared under it, in declaration order: the graph is
// drawn between names, because a call names a function by its name, and a map
// holding one routine per name kept the last overload and dropped the others
// (stokaro/ptah#3672).
func buildFunctionMap(functions []Function) map[string][]Function {
	functionMap := make(map[string][]Function)
	for _, function := range functions {
		functionMap[function.Name] = append(functionMap[function.Name], function)
	}
	return functionMap
}

// performTopologicalSort implements Kahn's algorithm for function dependency sorting.
func performTopologicalSort(dependencies map[string][]string, functionMap map[string][]Function) []Function {
	var sorted []Function
	inDegree := calculateInDegrees(dependencies)
	queue := findZeroDegreeNodes(inDegree)

	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]

		sorted = append(sorted, functionMap[current]...)

		queue = updateInDegreesAndQueue(current, dependencies, inDegree, queue)
	}

	return sorted
}

// calculateInDegrees calculates how many dependencies each function has.
func calculateInDegrees(dependencies map[string][]string) map[string]int {
	inDegree := make(map[string]int)
	for functionName := range dependencies {
		inDegree[functionName] = len(dependencies[functionName])
	}
	return inDegree
}

// findZeroDegreeNodes finds functions with no dependencies.
func findZeroDegreeNodes(inDegree map[string]int) []string {
	var queue []string
	for functionName, degree := range inDegree {
		if degree == 0 {
			queue = append(queue, functionName)
		}
	}
	sort.Strings(queue)
	return queue
}

// updateInDegreesAndQueue reduces in-degrees and updates the processing queue.
func updateInDegreesAndQueue(current string, dependencies map[string][]string, inDegree map[string]int, queue []string) []string {
	for functionName, deps := range dependencies {
		for _, dep := range deps {
			if dep == current {
				inDegree[functionName]--
				if inDegree[functionName] == 0 {
					queue = insertSortedString(queue, functionName)
				}
			}
		}
	}
	return queue
}

func insertSortedString(values []string, value string) []string {
	index, _ := slices.BinarySearch(values, value)
	values = append(values, "")
	copy(values[index+1:], values[index:])
	values[index] = value
	return values
}

// handleCircularDependencies detects and handles circular dependencies in function relationships.
func handleCircularDependencies(sorted *[]Function, allFunctions []Function) {
	if len(*sorted) != len(allFunctions) {
		slog.Warn("Circular dependency detected in function relationships. Some functions may not be ordered correctly.")
		addRemainingFunctions(sorted, allFunctions)
	}
}

// addRemainingFunctions adds any functions not included in the sorted list to the end.
func addRemainingFunctions(sorted *[]Function, allFunctions []Function) {
	for _, function := range allFunctions {
		if !isFunctionInSorted(function, *sorted) {
			*sorted = append(*sorted, function)
		}
	}
}

// isFunctionInSorted checks if a function is already in the sorted list. It
// asks by the routine's identity rather than its name, so one overload in the
// list does not stand for another.
func isFunctionInSorted(function Function, sorted []Function) bool {
	identity := routineIdentityOf(function)
	for _, sortedFunction := range sorted {
		if routineIdentityOf(sortedFunction) == identity {
			return true
		}
	}
	return false
}

// Deduplicate removes duplicate entities that may be defined in multiple files.
//
// During recursive parsing, the same entity might be encountered multiple times
// if it's defined in different files or referenced across packages. This method
// ensures that each unique entity appears only once in the final result.
//
// The deduplication process handles:
//   - Tables: Deduplicated by table name
//   - Fields: Deduplicated by struct name + field name combination
//   - Indexes: Deduplicated by resolved table + index name combination
//   - Enums: Deduplicated by schema-qualified enum name
//   - Embedded Fields: Deduplicated by struct name + embedded type name combination
//   - Views and materialized views: Deduplicated by name
//   - Triggers: Deduplicated by table name + trigger name combination
//   - Constraints: Deduplicated by explicit table + name, or declaring struct + name when table is omitted
//   - Grants: Deduplicated by role + privileges + grant option + (table or schema) target
//   - Roles: Deduplicated by role name
//   - Schemas: Deduplicated by schema name
//   - RLS policies: Deduplicated by resolved table + policy name combination
//
// Composite finalization additionally deduplicates sequences and exact
// managed-data declarations. Grants retain
// their full role/privilege/target identity, while distinct managed-data files
// targeting the same table remain separate. This prevents duplicate emits when
// objects are declared across files or composite sources.
//
// This method modifies the Database in-place, replacing the original
// slices with deduplicated versions. The order of entities may change during
// this process, but dependency ordering is handled separately.
func Deduplicate(r *Database) {
	deduplicateDatabase(r, structDeduplicationScope)
}

func deduplicateComposite(r *Database) {
	deduplicateDatabase(r, compositeDeduplicationScope)
	r.Sequences = deduplicateNamedDefinitions(r.Sequences, func(sequence Sequence) string {
		return sequence.QualifiedName()
	})
	r.ManagedData = deduplicateNamedDefinitions(r.ManagedData, managedDataDefinitionIdentity)
}

type deduplicationScope func(tableScopeResolver, string, string) string

func structDeduplicationScope(_ tableScopeResolver, structName, _ string) string {
	return structName
}

func compositeDeduplicationScope(resolver tableScopeResolver, structName, tableName string) string {
	return resolver.resolve(structName, tableName)
}

func deduplicateDatabase(
	r *Database,
	resolveScope deduplicationScope,
) {
	resolver := newTableScopeResolver(r.Tables)
	r.Schemas = deduplicateSchemas(r.Schemas)
	r.Tables = deduplicateNamedDefinitions(r.Tables, func(table Table) string {
		return table.QualifiedName()
	})
	r.Fields = deduplicateFields(r.Fields, resolver, resolveScope)
	r.Indexes = deduplicateIndexes(r.Indexes, r.IndexOwners())
	// Qualified, not bare. A PostgreSQL enum lives in a schema, and public.mood
	// and other.mood are two types: the bare key folded them into one and the
	// second disappeared with no diagnostic, so `schema inspect` of a realm
	// holding both described a database that does not exist (stokaro/ptah#1360).
	// An enum with no schema still keys on its bare name, which is every enum
	// the Go-annotation path declares, so nothing that path folds today stops
	// folding.
	r.Enums = deduplicateNamedDefinitions(r.Enums, func(enum Enum) string {
		return enum.QualifiedName()
	})
	r.EmbeddedFields = deduplicateEmbeddedFields(r.EmbeddedFields, resolver, resolveScope)
	r.Functions = deduplicateFunctions(r.Functions)

	deduplicateSchemaObjects(r)
	rlsResolver := newRLSTableResolver(r.Tables, resolver)
	bindRLSTables(r, rlsResolver)
	r.RLSPolicies = deduplicateRLSPolicies(r.RLSPolicies, rlsResolver)
	r.RLSEnabledTables = deduplicateNamedDefinitions(r.RLSEnabledTables, func(table RLSEnabledTable) string {
		return table.Table
	})
}

func deduplicateFields(
	fields []Field,
	resolver tableScopeResolver,
	resolveScope deduplicationScope,
) []Field {
	return deduplicateNamedDefinitions(fields, func(field Field) string {
		scope := resolveScope(resolver, field.StructName, "")
		return scope + "." + field.Name
	})
}

func deduplicateEmbeddedFields(
	fields []EmbeddedField,
	resolver tableScopeResolver,
	resolveScope deduplicationScope,
) []EmbeddedField {
	return deduplicateNamedDefinitions(fields, func(field EmbeddedField) string {
		scope := resolveScope(resolver, field.StructName, "")
		return scope + "." + field.EmbeddedTypeName
	})
}

// rlsTableSemantics are the identifier rules the owning table of a row-level
// security declaration is folded with: those of the first dialect whose
// descriptor holds the shared row-level security model
// (descriptor.Conversion.RowLevelSecurity), the PostgreSQL family, so the
// default schema an unqualified table lands in is `public`.
var rlsTableSemantics = identifier.ForDialect(rowLevelSecurityDialect())

// rowLevelSecurityDialect is the first registered dialect that holds the
// shared row-level security model, or "" when none does.
func rowLevelSecurityDialect() string {
	for _, described := range platform.Dialects().Dialects() {
		if described.Conversion.RowLevelSecurity {
			return described.Name
		}
	}
	return ""
}

// rlsTableResolver answers one question: which declared table does this
// row-level security declaration name?
//
// One table has more than one spelling, and PostgreSQL reaches it through all
// of them. A table declared as `orders` is named by `orders`, by
// `public.orders`, and by `ORDERS`, because an unquoted identifier folds to
// lower case. Measured on PostgreSQL 17.10, `CREATE POLICY p ON orders`
// followed by either `CREATE POLICY p ON public.orders` or
// `CREATE POLICY p ON ORDERS` exits 3 with `policy "p" for table "orders"
// already exists`: one policy declared twice, not two policies.
//
// Answering that question in one place is the point. Keying deduplication by
// the string each declaration happened to use kept both, and `ptah schema
// render` then emitted a pair of CREATE POLICY statements the database rejects
// (stokaro/ptah#1276).
//
// Resolution never invents a name. It maps a reference onto a table that is
// declared, or leaves the reference alone:
//
//   - the exact spelling wins, through [tableScopeResolver.resolve];
//   - failing that, the table identity wins, which is what folds
//     `public.orders` onto a table declared without a schema.
//
// There is deliberately no case fold here, and that is the whole point of this
// comment. `ORDERS` and `"ORDERS"` are two different instructions to
// PostgreSQL -- the first names `orders`, the second names `ORDERS` -- and by
// the time a declaration reaches this resolver the two are the same string.
// Folding here therefore had to be wrong for one of two inputs it cannot tell
// apart, and being wrong for the quoted one relocated an access-control
// declaration onto a relation the author did not name (stokaro/ptah#1311).
// Measured on PostgreSQL 17.10 against a database holding only `orders`,
// `CREATE POLICY p ON "ORDERS"` exits 1 with `relation "ORDERS" does not
// exist`, while the folded render `CREATE POLICY "p" ON "orders"` exits 0 and
// leaves a pg_policy row on `public.orders`.
//
// Quoting is resolved where it still exists instead. The SQL frontend folds
// each component of a row-level security table reference as PostgreSQL does --
// unquoted components lose their case, quoted components keep it -- so a
// reference arrives here already naming its relation. Sources with no quoting
// syntax at all (Go annotations, YAML, HCL, a hand-built [Database]) are
// case-preserving by construction, because Ptah quotes every identifier it
// renders; for them the declaration is already the relation and there is
// nothing to fold. A reference that matches no declared table keeps its own
// spelling, so the render reproduces the database's own answer rather than
// quietly succeeding somewhere else.
type rlsTableResolver struct {
	scopes     tableScopeResolver
	byIdentity map[string]string
}

func newRLSTableResolver(tables []Table, scopes tableScopeResolver) rlsTableResolver {
	resolver := rlsTableResolver{
		scopes:     scopes,
		byIdentity: make(map[string]string, len(tables)),
	}
	for _, table := range tables {
		qualifiedName := table.QualifiedName()
		identity := rlsTableSemantics.QualifiedTableIdentityKey(qualifiedName)
		addTableScope(resolver.byIdentity, identity, qualifiedName)
	}
	return resolver
}

func (r rlsTableResolver) resolve(structName, table string) string {
	scoped := r.scopes.resolve(structName, table)
	identity := rlsTableSemantics.QualifiedTableIdentityKey(scoped)
	if declared := resolvedTableScope(r.byIdentity, identity, ""); declared != "" {
		return declared
	}
	return scoped
}

// bindRLSTables rewrites the table every row-level security declaration names
// onto the declared table it reaches, so the rest of the pipeline sees one
// spelling.
//
// Deduplicating on the resolved table is not enough on its own, because
// deduplication keeps the first declaration and the first one may be the
// variant spelling. On a table declared as `orders`, a schema whose first
// policy says `ON ORDERS` rendered `CREATE POLICY "p" ON "ORDERS"` -- a table
// nothing declared -- and PostgreSQL answered `relation "ORDERS" does not
// exist`. That predates the table-scoped key and it is what "make every
// spelling reach one answer" has to mean for a renderer that quotes what it is
// given.
//
// A declaration whose table matches nothing declared keeps its spelling: it is
// not this function's business to guess at a table it cannot see. "Matches" is
// [rlsTableResolver.resolve]'s answer, and the case fold inside it only runs
// downwards, so a file declaring `"ORDERS"` and naming `orders` does not match:
// the render keeps `orders`, and PostgreSQL answers `relation "orders" does not
// exist` exactly as it answers the source file.
func bindRLSTables(r *Database, resolver rlsTableResolver) {
	for index := range r.RLSPolicies {
		policy := &r.RLSPolicies[index]
		policy.Table = boundRLSTable(resolver, policy.StructName, policy.Table)
	}
	for index := range r.RLSEnabledTables {
		enabled := &r.RLSEnabledTables[index]
		enabled.Table = boundRLSTable(resolver, enabled.StructName, enabled.Table)
	}
}

// boundRLSTable leaves an omitted table alone. A declaration attached to a Go
// struct names its table through that struct, and the renderer resolves it
// there.
func boundRLSTable(resolver rlsTableResolver, structName, table string) string {
	if strings.TrimSpace(table) == "" {
		return table
	}
	return resolver.resolve(structName, table)
}

// rlsPolicyIdentity is what makes two row-level security policies the same
// policy: the table that owns it, and its own name.
//
// It is a struct rather than a joined string because both components are
// PostgreSQL identifiers and either may contain a dot when quoted, while
// Table.QualifiedName already spends the dot structurally. Any separator is
// therefore ambiguous; a struct key cannot be.
type rlsPolicyIdentity struct {
	table  string
	policy string
}

// deduplicateRLSPolicies keeps one policy per (table, policy name) pair.
//
// The table has to be part of the key. A PostgreSQL policy name is scoped to
// its table: `CREATE POLICY tenant_isolation` succeeds once on each of two
// tables in one schema and is refused only when repeated on the same table.
// Keying on the policy name alone silently drops the second of two identically
// named policies before the comparator ever sees it (stokaro/ptah#1276).
//
// The table component is the declared table the policy names rather than the
// string it was written with, which is [rlsTableResolver]'s subject.
func deduplicateRLSPolicies(policies []RLSPolicy, resolver rlsTableResolver) []RLSPolicy {
	return deduplicateNamedDefinitions(policies, func(policy RLSPolicy) rlsPolicyIdentity {
		return rlsPolicyIdentity{
			table:  resolver.resolve(policy.StructName, policy.Table),
			policy: policy.Name,
		}
	})
}

// deduplicateNamedDefinitions keeps the first definition per identity.
//
// The key type is a parameter rather than a string so a caller whose identity
// has SEVERAL components can use a struct instead of joining them with a
// separator. Joining is not safe here: every component is a PostgreSQL
// identifier, quoting lets any of them contain the separator, and the encoding
// then stops being injective -- table `a` with policy `"b.c"` and table `a.b`
// with policy `c` both render as `a.b.c`, and one of two distinct policies is
// dropped (stokaro/ptah#1276). Single-component callers keep passing strings.
func deduplicateNamedDefinitions[T any, K comparable](definitions []T, identity func(T) K) []T {
	seen := make(map[K]struct{}, len(definitions))
	deduplicated := make([]T, 0, len(definitions))
	for _, definition := range definitions {
		key := identity(definition)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		deduplicated = append(deduplicated, definition)
	}
	return deduplicated
}

// deduplicateFunctions keeps the first declaration of each routine, with what
// a later declaration states where the first states nothing, as
// [withStatedAttributes] allows. The conflict check refuses declarations that
// differ in anything else; see [compositeDefinitionValidator.functions].
func deduplicateFunctions(functions []Function) []Function {
	index := make(map[routineIdentity]int, len(functions))
	deduplicated := make([]Function, 0, len(functions))
	for _, function := range functions {
		identity := routineIdentityOf(function)
		kept, exists := index[identity]
		if !exists {
			index[identity] = len(deduplicated)
			deduplicated = append(deduplicated, function)
			continue
		}
		deduplicated[kept], _ = withStatedAttributes(deduplicated[kept], function)
	}
	return deduplicated
}

func deduplicateSchemaObjects(r *Database) {
	r.Views = deduplicateViews(r.Views)
	r.MaterializedViews = deduplicateMaterializedViews(r.MaterializedViews)
	r.Triggers = deduplicateTriggers(r.Triggers)
	r.Constraints = deduplicateConstraints(r.Constraints)
	r.Grants = deduplicateGrants(r.Grants)
	r.RevokedGrants = deduplicateGrants(r.RevokedGrants)
	r.DeniedGrants = deduplicateGrants(r.DeniedGrants)
	r.Roles = deduplicateRoles(r.Roles)
}

func deduplicateSchemas(schemas []Schema) []Schema {
	seen := make(map[string]bool)
	deduplicated := make([]Schema, 0, len(schemas))
	for _, schema := range schemas {
		if !seen[schema.Name] {
			seen[schema.Name] = true
			deduplicated = append(deduplicated, schema)
		}
	}
	return deduplicated
}

// deduplicateIndexes keeps the first of the indexes that share a name and an
// owner. owners is the relation of each index, in the order of indexes, and an
// index whose owner is unknown is one of its struct.
func deduplicateIndexes(indexes []Index, owners []string) []Index {
	type identity struct {
		tableName string
		indexName string
	}

	seen := make(map[identity]struct{}, len(indexes))
	deduplicated := make([]Index, 0, len(indexes))
	for position, index := range indexes {
		tableName := owners[position]
		if tableName == "" {
			tableName = index.StructName
		}
		key := identity{tableName: tableName, indexName: index.Name}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		deduplicated = append(deduplicated, index)
	}
	return deduplicated
}

func deduplicateViews(views []View) []View {
	seen := make(map[string]bool)
	deduplicated := make([]View, 0, len(views))
	for _, view := range views {
		if !seen[view.Name] {
			seen[view.Name] = true
			deduplicated = append(deduplicated, view)
		}
	}
	return deduplicated
}

func deduplicateMaterializedViews(views []MaterializedView) []MaterializedView {
	seen := make(map[string]bool)
	deduplicated := make([]MaterializedView, 0, len(views))
	for _, view := range views {
		if !seen[view.Name] {
			seen[view.Name] = true
			deduplicated = append(deduplicated, view)
		}
	}
	return deduplicated
}

func deduplicateTriggers(triggers []Trigger) []Trigger {
	type triggerIdentity struct {
		table string
		name  string
	}
	seen := make(map[triggerIdentity]bool)
	deduplicated := make([]Trigger, 0, len(triggers))
	for _, trigger := range triggers {
		trigger.Canonicalize()
		key := triggerIdentity{table: trigger.Table, name: trigger.Name}
		if !seen[key] {
			seen[key] = true
			deduplicated = append(deduplicated, trigger)
		}
	}
	return deduplicated
}

// deduplicateConstraints dedups table-level constraints by their declared
// table scope when table= is explicit, otherwise by the declaring Go type.
// The fallback is needed before NormalizeTableScopedNames fills .Table for
// annotations that rely on struct association.
func deduplicateConstraints(constraints []Constraint) []Constraint {
	seen := make(map[string][]Constraint)
	deduplicated := make([]Constraint, 0, len(constraints))
	for _, c := range constraints {
		key := constraintDedupKey(c)
		// Settings participate in equality without exposing owner payloads.
		// Two unnamed constraints may differ only in an attached setting.
		if !slices.ContainsFunc(seen[key], func(other Constraint) bool { return c.Facets.Equal(other.Facets) }) {
			seen[key] = append(seen[key], c)
			deduplicated = append(deduplicated, c)
		}
	}
	return deduplicated
}

func constraintDedupKey(c Constraint) string {
	scope := c.StructName
	if strings.TrimSpace(c.Table) != "" {
		scope = strings.TrimSpace(c.Table)
	}
	key := constraintIdentity(scope, c)
	// Two CHECKs of one name and table with different conditions are two
	// declarations, and keeping both lets the validation of CHECK names refuse
	// them as the server does. Folded by name alone, the second condition is
	// dropped without a word. Two spellings that every dialect reads alike
	// (see checkExpressionKey) are one CHECK, and nothing else is folded. The
	// identity itself stays the name, so two Go sources that give one CHECK
	// two conditions still conflict.
	if strings.TrimSpace(c.Name) != "" && strings.EqualFold(strings.TrimSpace(c.Type), "CHECK") {
		key += "\x00" + checkExpressionKey(c.CheckExpression)
	}
	return key
}

func constraintIdentity(scope string, constraint Constraint) string {
	if name := strings.TrimSpace(constraint.Name); name != "" {
		// The TYPE is part of a named constraint's identity for the same reason
		// the branch below already carries it: MySQL and MariaDB let two
		// constraints on one table share a name, and both accept
		// `CONSTRAINT same UNIQUE (a)` beside `CONSTRAINT same FOREIGN KEY
		// (a)`. Identified by scope and name alone the second was deduplicated
		// away, so a desired schema declaring both reached the comparison with
		// one -- and a database missing the other was reported in sync
		// (stokaro/ptah#2774).
		//
		// On a target whose names are unique per table whatever the type,
		// PostgreSQL among them, this keeps both rather than dropping one:
		// louder than silence, and the server says which it refuses.
		return scope + "\x00named\x00" +
			strings.ToUpper(strings.TrimSpace(constraint.Type)) + "\x00" + name
	}

	nullsDistinct := "unset"
	if constraint.NullsDistinct != nil {
		nullsDistinct = strconv.FormatBool(*constraint.NullsDistinct)
	}
	return strings.Join([]string{
		scope,
		"unnamed",
		strings.ToUpper(strings.TrimSpace(constraint.Type)),
		strings.Join(constraint.Columns, "\x01"),
		strings.Join(constraint.IncludeColumns, "\x01"),
		nullsDistinct,
		constraint.UsingMethod,
		constraint.CheckExpression,
		constraint.ForeignTable,
		strings.Join(constraint.ForeignColumnsOrDefault(), "\x01"),
		constraint.OnDelete,
		constraint.OnUpdate,
		// Two constraints that differ only in deferral are two constraints:
		// PostgreSQL 18.6 builds both of `UNIQUE (a) DEFERRABLE, UNIQUE (a)`.
		strconv.FormatBool(constraint.Deferrable),
		strings.ToLower(constraint.Initially),
		// And so are two that differ in how they check their rows
		// (stokaro/ptah#3853).
		strings.ToUpper(constraint.Match),
		strconv.FormatBool(constraint.NotEnforced),
		// Temporal keys differ from plain ones in what they refuse
		// (stokaro/ptah#6330).
		strconv.FormatBool(constraint.WithoutOverlaps),
		strconv.FormatBool(constraint.Period),
	}, "\x00")
}

// deduplicateGrants dedups by role + privileges + target (table, schema, or
// sequence). The grant option is part of identity: a plain grant and a grant
// WITH GRANT OPTION must both survive. Privilege order is normalized only for
// the key, so logically identical grants Deduplicate even when annotations list
// privileges in a different order.
//
// A routine's kind is part of the target, as [Grant.SameTarget] has it: a
// grant on FUNCTION x and one on PROCEDURE x are two grants, which MySQL holds
// as two, and either repeats an earlier grant on ROUTINE x, which names both.
func deduplicateGrants(grants []Grant) []Grant {
	seen := make(map[grantKey]bool)
	deduplicated := make([]Grant, 0, len(grants))
	for _, g := range grants {
		g.Canonicalize()
		key := newGrantKey(g)
		if repeatsSeenGrant(seen, key) {
			continue
		}
		seen[key] = true
		deduplicated = append(deduplicated, g)
	}
	return deduplicated
}

// repeatsSeenGrant reports whether key is in seen, or names a routine whose
// kind meets the kind of a key in seen that is otherwise equal.
func repeatsSeenGrant(seen map[grantKey]bool, key grantKey) bool {
	if seen[key] {
		return true
	}
	if key.onRoutine == "" {
		return false
	}
	for _, kind := range []string{"FUNCTION", "PROCEDURE", routineKindAny} {
		other := key
		other.routineKind = kind
		if routineKindsMeet(key.routineKind, kind) && seen[other] {
			return true
		}
	}
	return false
}

// grantKey is the identity deduplicateGrants compares on.
//
// It is a struct rather than a delimiter-joined string because a joined string
// makes identity depend on the delimiters being absent from every component,
// and nothing here forbids them: Grant.Canonicalize trims and upper-cases, it
// does not reject a role, table, schema or sequence name containing the
// separators. A key spelled `role|privs|t:table|s:schema|q:sequence|o:bool`
// gives a grant on the table `a|s:b` with no schema and a grant on the table
// `a` in the schema `b|s:` one string, and drops the second silently.
//
// This is the shape stokaro/ptah#1345 names as evidence -- #1283 lost distinct
// grants exactly this way -- so the answer is the one that removes the question
// rather than a better separator.
type grantKey struct {
	role string
	// privileges is still a joined string, because a slice is not comparable.
	// The separator is NUL, which no privilege token can carry: Canonicalize
	// upper-cases and trims each one, and the set they are drawn from is SQL
	// privilege words.
	privileges string
	onTable    string
	onSchema   string
	onSequence string
	// onRoutine and routineArguments together name a routine: PostgreSQL
	// overloads a name by its argument types, so two grants on f(uuid) and
	// f(text) are two grants.
	onRoutine        string
	routineArguments string
	// routineKind is FUNCTION, PROCEDURE or ROUTINE on a routine target and
	// empty on any other: a function and a procedure of one name are two
	// targets on MySQL. See repeatsSeenGrant for ROUTINE.
	routineKind string
	onDatabase  bool
	// onObject and objectKind together name a target of a kind the fields
	// above do not: a topic and a secret of one name are two targets.
	onObject   string
	objectKind string
	// columns is the column list, joined with NUL, which a column name
	// cannot carry: two grants of one privilege on different columns are two
	// grants.
	columns    string
	withOption bool
}

func newGrantKey(g Grant) grantKey {
	privileges := append([]string(nil), g.Privileges...)
	sort.Strings(privileges)
	return grantKey{
		role:             g.Role,
		privileges:       strings.Join(privileges, "\x00"),
		onTable:          g.OnTable,
		onSchema:         g.OnSchema,
		onSequence:       g.OnSequence,
		onRoutine:        g.OnRoutine,
		routineArguments: g.RoutineArguments,
		routineKind:      routineKeyKind(g),
		onDatabase:       g.OnDatabase,
		onObject:         g.OnObject,
		objectKind:       g.ObjectKind,
		columns:          strings.Join(g.Columns, "\x00"),
		withOption:       g.WithOption,
	}
}

// routineKeyKind is the routine kind of a grant's key: its kind when it names
// a routine, and empty otherwise, so a stray kind on another target splits
// nothing.
func routineKeyKind(g Grant) string {
	if g.OnRoutine == "" {
		return ""
	}
	return routineKind(g)
}

// deduplicateRoles keeps the first declaration of each role name, since a
// role is one object per database. It compares nothing: a source in which one
// role can be written twice refuses declarations that disagree through
// [ValidateRoles] before it gets here, so what it folds is a repeat that
// agrees.
func deduplicateRoles(roles []Role) []Role {
	seen := make(map[string]bool)
	deduplicated := make([]Role, 0, len(roles))
	for _, r := range roles {
		if !seen[r.Name] {
			seen[r.Name] = true
			deduplicated = append(deduplicated, r)
		}
	}
	return deduplicated
}
