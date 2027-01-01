// Package deporder provides deterministic dependency ordering for schema
// objects: stable topological sorts used to create objects such as views in
// dependency order and drop them in reverse.
package deporder

import (
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/normalize"
	"ptah.run/internal/sequenceorder"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/tableref"
)

// ViewLike is a view-like object that can reference other view-like objects in
// its SELECT body.
type ViewLike struct {
	Name         string
	Body         string
	Materialized bool
	// Routine marks a function or procedure ordered among the view-likes
	// because it names a relation the same plan creates; see
	// [RoutineWithRelations]. Its Body is [RoutineOrderingBody], so a view that
	// calls it follows it and a view it reads precedes it.
	Routine bool

	// DependsOn names objects this one must be created after, beyond the ones
	// its body mentions.
	//
	// A body is the only evidence the sort has, and it is not always the whole
	// truth: a view whose SELECT reaches a table through a function, a
	// search_path, or a name this dialect's reader does not resolve depends on
	// something no scan of the text can find. A declared edge says so directly.
	//
	// A name here that matches no object in the set contributes no edge rather
	// than an error: the set is what this render carries, and an object scoped
	// to another dialect is absent from it by design (stokaro/ptah#3121).
	DependsOn []string
}

// UserType is a PostgreSQL user-defined type -- a domain, a composite type or a
// range type -- named together with the type spellings its own definition
// mentions: a domain's base type, a composite's field types, a range's subtype.
//
// The three kinds share one namespace and can name each other in either
// direction, so they have to be ordered together rather than kind by kind.
// `CREATE DOMAIN d AS addr` needs the composite `addr` first, and
// `CREATE TYPE addr AS (f d)` needs the domain `d` first.
type UserType struct {
	// Name is the qualified name the caller uses to look the type back up.
	Name string
	// References are the type spellings the definition names, in the caller's
	// own spelling. Anything outside the set is ignored, so a reference to a
	// built-in type or to a type the database already has costs nothing.
	References []string
}

// UserTypesForCreate returns user-defined type names in creation order: a type
// another one names comes first. A cycle degrades to caller order, which is
// what PostgreSQL itself refuses to create anyway.
func UserTypesForCreate(userTypes []UserType) []string {
	return StableTopologicalSort(userTypeNames(userTypes), UserTypeDependencies(userTypes))
}

// UserTypesForDrop returns user-defined type names in drop order: a type that
// names another is dropped first, so a non-CASCADE drop is not blocked by a
// dependent the same plan is about to remove.
//
// The References the caller passes must be the ones the database holds NOW.
// A DROP executes against the current schema, so passing the definitions a plan
// intends to create instead orders the statements by a graph the server is not
// consulting, and the two differ whenever the change is what moves a reference.
// UserTypesForCreate is the call that takes the desired definitions.
func UserTypesForDrop(userTypes []UserType) []string {
	return StableReverseDependencySort(userTypeNames(userTypes), UserTypeDependencies(userTypes))
}

// UserTypeDependencies resolves each type's references against the names in the
// set and returns the edges the two sorts above run on.
func UserTypeDependencies(userTypes []UserType) map[string][]string {
	index := NewUserTypeIndex(userTypes)
	dependencies := make(map[string][]string, len(userTypes))
	for _, userType := range userTypes {
		for _, reference := range userType.References {
			name, ok := index.Resolve(reference)
			if !ok || name == userType.Name || slices.Contains(dependencies[userType.Name], name) {
				continue
			}
			dependencies[userType.Name] = append(dependencies[userType.Name], name)
		}
	}
	return dependencies
}

func userTypeNames(userTypes []UserType) []string {
	names := make([]string, 0, len(userTypes))
	for _, userType := range userTypes {
		names = append(names, userType.Name)
	}
	return names
}

// UserTypeIndex resolves type spellings onto the names of one set of types.
// The names are normalized once, when [NewUserTypeIndex] builds the index, so
// a reference costs the same however many types the set holds. The zero value
// resolves nothing. An index is safe for concurrent use.
type UserTypeIndex struct {
	// named holds the types by the name [NormalizeTypeReference] gives them.
	named map[string]string
	// bare holds the one type that carries a name in any schema, and the empty
	// string for a name that several types carry.
	bare map[string]string
}

// NewUserTypeIndex returns the index of userTypes. Of two types whose names
// normalize to one, the first is the one a reference resolves to.
func NewUserTypeIndex(userTypes []UserType) UserTypeIndex {
	index := UserTypeIndex{named: make(map[string]string, len(userTypes)), bare: make(map[string]string, len(userTypes))}
	for _, userType := range userTypes {
		key := NormalizeTypeReference(userType.Name)
		if _, taken := index.named[key]; !taken {
			index.named[key] = userType.Name
		}
		ref, ok := tableref.Parse(key)
		if !ok {
			continue
		}
		if _, taken := index.bare[ref.Name]; taken {
			index.bare[ref.Name] = ""
			continue
		}
		index.bare[ref.Name] = userType.Name
	}
	return index
}

// Resolve maps one type spelling onto a name in the set, without its array
// dimensions and type modifiers. A qualified spelling must match a qualified
// name; an unqualified one falls back to the single type carrying that bare
// name, and stays unresolved when two schemas offer it, because guessing there
// would order the plan around a type the column does not use.
func (i UserTypeIndex) Resolve(reference string) (string, bool) {
	key := NormalizeTypeReference(reference)
	if key == "" {
		return "", false
	}
	if name, found := i.named[key]; found {
		return name, true
	}
	ref, parsed := tableref.Parse(key)
	if !parsed || ref.Qualified {
		return "", false
	}
	name := i.bare[ref.Name]
	return name, name != ""
}

// NormalizeTypeReference removes array dimensions and type modifiers while
// preserving quoted identifier case and punctuation. Unquoted identifiers
// follow PostgreSQL's ASCII case folding. Quoted dots and parentheses belong
// to the name, not to its qualification or modifiers.
func NormalizeTypeReference(reference string) string {
	scan := lexer.NewLexerWithOptions(reference, dialectlexer.Options("postgres"))
	var result strings.Builder
	spaced := false
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		switch {
		case token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment:
			spaced = true
		case token.Value == "(" || token.Value == "[":
			return strings.TrimSpace(result.String())
		case token.MatchOperatorValue("."):
			result.WriteByte('.')
			spaced = false
		default:
			if spaced && result.Len() > 0 && !strings.HasSuffix(result.String(), ".") {
				result.WriteByte(' ')
			}
			if token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`) {
				result.WriteString(tableref.CanonicalExact("", sqlident.UnquoteDoubleQuoted(token.Value)))
			} else {
				result.WriteString(identifier.ComparisonASCIIInsensitive.IdentityKey(token.Value))
			}
			spaced = false
		}
	}
	return strings.TrimSpace(result.String())
}

// StableTopologicalSort returns nodes ordered so dependencies come first while
// preserving caller order for otherwise independent nodes. The members of a
// cycle keep caller order and precede the nodes that depend on the cycle.
func StableTopologicalSort(nodes []string, dependencies map[string][]string) []string {
	index := indexNodes(nodes)
	inDegree, dependents := topologicalEdges(index, dependencies)

	queue := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if inDegree[node] == 0 {
			queue = append(queue, node)
		}
	}

	result := make([]string, 0, len(nodes))
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		result = append(result, current)

		for _, dependent := range dependents[current] {
			inDegree[dependent]--
			if inDegree[dependent] == 0 {
				queue = appendStable(queue, dependent, index)
			}
		}
	}

	if len(result) == len(nodes) {
		return result
	}

	seen := make(map[string]struct{}, len(result))
	for _, node := range result {
		seen[node] = struct{}{}
	}
	var remaining []string
	for _, node := range nodes {
		if _, ok := seen[node]; !ok {
			remaining = append(remaining, node)
		}
	}
	// The inverse edges give a dependency-first order of the remaining groups.
	for _, group := range StableReverseDependencyGroups(remaining, dependents) {
		result = append(result, group...)
	}
	return result
}

// topologicalEdges counts and reverses the dependencies between distinct
// members of the requested node set, ignoring duplicate edges.
func topologicalEdges(index map[string]int, dependencies map[string][]string) (map[string]int, map[string][]string) {
	inDegree := make(map[string]int, len(index))
	dependents := make(map[string][]string, len(index))
	for node, deps := range dependencies {
		if _, indexed := index[node]; !indexed {
			continue
		}
		seenDeps := make(map[string]bool, len(deps))
		for _, dep := range deps {
			if _, indexed := index[dep]; !indexed || dep == node || seenDeps[dep] {
				continue
			}
			seenDeps[dep] = true
			inDegree[node]++
			dependents[dep] = append(dependents[dep], node)
		}
	}
	for node := range dependents {
		sortByIndex(dependents[node], index)
	}
	return inDegree, dependents
}

// StableReverseDependencyGroups is [StableReverseDependencySort] for nodes that
// may depend on each other in a cycle: nodes in one cycle form one group, a
// group of dependents comes before the groups it depends on, and independent
// nodes keep caller order. A node with no cycle is a group of its own, and a
// group lists its members in caller order.
func StableReverseDependencyGroups(nodes []string, dependencies map[string][]string) [][]string {
	index := indexNodes(nodes)
	dependents := make(map[string][]string, len(index))
	for _, child := range nodes {
		for _, parent := range dependencies[child] {
			if parent == child {
				continue
			}
			if _, ok := index[parent]; ok && !slices.Contains(dependents[parent], child) {
				dependents[parent] = append(dependents[parent], child)
			}
		}
	}
	for node := range dependents {
		sortByIndex(dependents[node], index)
	}

	// Tarjan's algorithm over the dependent edges. It finishes a group after
	// every group that depends on it, which is the order the groups are wanted.
	var (
		groups  [][]string
		stack   []string
		counter int
		visited = make(map[string]int, len(nodes))
		lowest  = make(map[string]int, len(nodes))
		onStack = make(map[string]bool, len(nodes))
		visit   func(string)
	)
	visit = func(node string) {
		counter++
		visited[node], lowest[node] = counter, counter
		stack = append(stack, node)
		onStack[node] = true
		for _, dependent := range dependents[node] {
			if visited[dependent] == 0 {
				visit(dependent)
				lowest[node] = min(lowest[node], lowest[dependent])
			} else if onStack[dependent] {
				lowest[node] = min(lowest[node], visited[dependent])
			}
		}
		if lowest[node] != visited[node] {
			return
		}
		at := slices.Index(stack, node)
		group := slices.Clone(stack[at:])
		stack = stack[:at]
		for _, member := range group {
			onStack[member] = false
		}
		sortByIndex(group, index)
		groups = append(groups, group)
	}
	for _, node := range nodes {
		if visited[node] == 0 {
			visit(node)
		}
	}
	return groups
}

// StableReverseDependencySort returns nodes ordered so dependents come before
// the objects they depend on, preserving caller order for independent nodes.
func StableReverseDependencySort(nodes []string, dependencies map[string][]string) []string {
	index := indexNodes(nodes)
	dependents := make(map[string][]string, len(index))
	for _, child := range nodes {
		for _, parent := range dependencies[child] {
			if parent == child {
				continue
			}
			if _, ok := index[parent]; ok && !slices.Contains(dependents[parent], child) {
				dependents[parent] = append(dependents[parent], child)
			}
		}
	}
	for node := range dependents {
		sortByIndex(dependents[node], index)
	}

	result := make([]string, 0, len(nodes))
	state := make(map[string]int, len(nodes))
	var visit func(string)
	visit = func(node string) {
		switch state[node] {
		case 1, 2:
			return
		}
		state[node] = 1
		for _, dependent := range dependents[node] {
			visit(dependent)
		}
		state[node] = 2
		result = append(result, node)
	}

	for _, node := range nodes {
		visit(node)
	}
	return result
}

// TablesForCreate returns target tables in dependency order for CREATE TABLE
// operations. It accepts either qualified or unqualified table names.
func TablesForCreate(schema *schemamodel.Database, tableNames []string) []schemamodel.Table {
	if schema == nil || len(tableNames) == 0 {
		return nil
	}

	tablesByKey := mapTablesByQualifiedName(schema.Tables)
	keys := tableKeysInInputOrder(schema.Tables, tableNames)
	orderedKeys := StableTopologicalSort(keys, GeneratedTableDependencies(schema))

	tables := make([]schemamodel.Table, 0, len(orderedKeys))
	for _, key := range orderedKeys {
		if table, ok := tablesByKey[key]; ok {
			tables = append(tables, table)
		}
	}
	return tables
}

// TableDropOrder returns table names in child-before-parent order for DROP
// TABLE operations. Output names match the caller's input spelling.
func TableDropOrder(tableNames []string, schema *schemamodel.Database) []string {
	if schema == nil {
		return append([]string(nil), tableNames...)
	}
	return TableDropOrderWithDependencies(tableNames, schema.Tables, GeneratedTableDependencies(schema))
}

// TableDropOrderWithDependencies is [TableDropOrder] for a caller holding the
// two inputs it reads rather than the whole schema.
//
// A planner is that caller: the diff carries the table list and the dependency
// graph, and handing the pieces over is what lets it order its drops without
// being handed the declaration they came out of (stokaro/ptah#2315).
func TableDropOrderWithDependencies(
	tableNames []string,
	tables []schemamodel.Table,
	dependencies map[string][]string,
) []string {
	ordered := append([]string(nil), tableNames...)
	if len(ordered) < 2 {
		return ordered
	}

	inputByKey := make(map[string]string, len(ordered))
	keys := make([]string, 0, len(ordered))
	for _, tableName := range ordered {
		key := resolveTableKey(tables, tableName)
		if _, seen := inputByKey[key]; seen {
			continue
		}
		inputByKey[key] = tableName
		keys = append(keys, key)
	}

	orderedKeys := StableReverseDependencySort(keys, dependencies)
	result := make([]string, 0, len(orderedKeys))
	for _, key := range orderedKeys {
		result = append(result, inputByKey[key])
	}
	return result
}

// TableDropOrderWithObservedDependencies is [TableDropOrderWithDependencies]
// with the foreign keys a database holds between the tables a plan drops.
// observed maps a name of tableNames to the names of tableNames it references.
// A forward plan drops tables its declaration no longer names, so only the
// database can say which of them references another; both sets of edges
// order one sort, so neither undoes the other. A table that references
// itself, and a cycle the edges cannot order, keep the order they arrived in.
func TableDropOrderWithObservedDependencies(
	tableNames []string,
	tables []schemamodel.Table,
	dependencies, observed map[string][]string,
) []string {
	merged := make(map[string][]string, len(dependencies)+len(observed))
	for key, parents := range dependencies {
		merged[key] = slices.Clone(parents)
	}
	for name, referenced := range observed {
		key := resolveTableKey(tables, name)
		for _, parent := range referenced {
			if parentKey := resolveTableKey(tables, parent); !slices.Contains(merged[key], parentKey) {
				merged[key] = append(merged[key], parentKey)
			}
		}
	}
	return TableDropOrderWithDependencies(tableNames, tables, merged)
}

// GeneratedTableDependencies returns table dependency edges derived from
// finalized metadata plus inline field and table-level FK definitions, facet
// parents, and the sequences column defaults draw from
// ([sequenceorder.Dependencies]). A read state is never
// finalized, so the derivation cannot rely on the metadata alone.
func GeneratedTableDependencies(schema *schemamodel.Database) map[string][]string {
	dependencies := make(map[string][]string, len(schema.Tables))
	for _, table := range schema.Tables {
		dependencies[table.QualifiedName()] = append([]string(nil), schema.Dependencies[table.QualifiedName()]...)
	}

	lookup := indexGeneratedTables(schema.Tables)
	forEachGeneratedForeignKeyField(schema, lookup, func(table schemamodel.Table, field schemamodel.Field) {
		addGeneratedTableDependency(dependencies, lookup, table, foreignReferenceTable(field.Foreign))
	})

	for _, constraint := range schema.Constraints {
		if constraint.ForeignTable == "" || !strings.EqualFold(constraint.Type, "FOREIGN KEY") {
			continue
		}
		table := lookup.reference(constraint.StructName, constraint.Table)
		if table == nil {
			continue
		}
		addGeneratedTableDependency(dependencies, lookup, *table, constraint.ForeignTable)
	}

	for _, table := range schema.Tables {
		if parent, found := schemamodel.FacetParentTable(schema.Tables, table); found {
			addGeneratedTableDependency(dependencies, lookup, table, parent)
		}
	}

	// The edges name tables as tables spell them already, so they join the
	// graph without the resolution a written reference needs.
	for tableName, creators := range sequenceorder.Dependencies(sequenceOrderColumns(schema, lookup)) {
		for _, creator := range creators {
			if !slices.Contains(dependencies[tableName], creator) {
				dependencies[tableName] = append(dependencies[tableName], creator)
			}
		}
	}

	return dependencies
}

// GeneratedSelfReferencingForeignKeys derives the self-references a declaration
// expresses, unioned with the ones it already carries.
//
// The sibling of [GeneratedTableDependencies] and for the same reason. A table
// that references itself produces no dependency edge -- it cannot be created
// after itself -- so the constraint travels separately, and reading it out of
// `Database.SelfReferencingForeignKeys` alone made it depend on
// [schemamodel.Finalize] having run. A declaration assembled in memory has an
// empty map, and an empty map is indistinguishable from a table that has no
// self-reference: the table was created, the plan reported success, and the
// constraint was not there (stokaro/ptah#2471).
//
// It reads foreign keys carried by columns and keeps only those whose
// reference resolves to the table itself.
func GeneratedSelfReferencingForeignKeys(
	schema *schemamodel.Database,
) map[string][]schemamodel.SelfReferencingFK {
	selfReferences := make(map[string][]schemamodel.SelfReferencingFK, len(schema.Tables))
	for _, table := range schema.Tables {
		name := table.QualifiedName()
		selfReferences[name] = append(
			[]schemamodel.SelfReferencingFK(nil), schema.SelfReferencingForeignKeys[name]...)
	}

	lookup := indexGeneratedTables(schema.Tables)
	forEachGeneratedForeignKeyField(schema, lookup, func(table schemamodel.Table, field schemamodel.Field) {
		addGeneratedSelfReference(selfReferences, lookup, table,
			foreignReferenceTable(field.Foreign), schemamodel.SelfReferencingFK{
				FieldName: field.Name, Foreign: field.Foreign,
				ForeignKeyName: field.ForeignKeyName,
				OnDelete:       field.OnDelete, OnUpdate: field.OnUpdate,
				Deferrable: field.Deferrable, Initially: field.Initially,
				Match: field.ForeignKeyMatch, NotEnforced: field.ForeignKeyNotEnforced,
			})
	})

	// A table-level FOREIGN KEY constraint is deliberately absent from this
	// derivation, and [schemamodel.BuildDependencyGraph] says why at its own
	// constraint branch: such a constraint keeps its structured local and
	// referenced column lists, and [schemamodel.SelfReferencingFK] is
	// intentionally single-column and lossy, so there is nothing to project it
	// into. It is also already emitted -- the constraint pool renders it, as an
	// ALTER on the targets that have one and inline on SQLite, which is why
	// deriving it here produced the object twice.
	//
	// Measured before it was removed: a single-column self-reference declared
	// this way emitted two identical ALTERs under one constraint name, and a
	// composite one emitted a second statement naming the column
	// `"owner_a, owner_b"`, which no table has (stokaro/ptah#2583).

	return selfReferences
}

// forEachGeneratedForeignKeyField visits declared foreign keys once, whether
// their embedded columns have already been materialized or only exist as raw
// declarations.
func forEachGeneratedForeignKeyField(schema *schemamodel.Database, lookup generatedTables, visit func(schemamodel.Table, schemamodel.Field)) {
	embeddingTables := make(map[string]bool)
	for _, embedded := range schema.EmbeddedFields {
		embeddingTables[embedded.StructName] = true
	}
	type fieldKey struct{ structName, name string }
	materialized := make(map[fieldKey]bool)
	for _, field := range schema.Fields {
		if embeddingTables[field.StructName] {
			materialized[fieldKey{field.StructName, field.Name}] = true
		}
		if field.Foreign != "" {
			if table := lookup.byStruct[field.StructName]; table != nil {
				visit(*table, field)
			}
		}
	}
	for _, table := range schema.Tables {
		if !embeddingTables[table.StructName] {
			continue
		}
		for _, field := range schemamodel.StructFields(schema.EmbeddedFields, schema.Fields, table.StructName) {
			if field.Foreign != "" && !materialized[fieldKey{field.StructName, field.Name}] {
				visit(table, field)
			}
		}
	}
}

// addGeneratedSelfReference records one, when the reference is to the table
// itself and the declaration does not already carry it.
func addGeneratedSelfReference(
	selfReferences map[string][]schemamodel.SelfReferencingFK,
	lookup generatedTables,
	table schemamodel.Table,
	refTable string,
	candidate schemamodel.SelfReferencingFK,
) {
	tableName := table.QualifiedName()
	if tableName != resolveGeneratedReferenceTableName(lookup, table, refTable) {
		return
	}
	for _, held := range selfReferences[tableName] {
		// By the field and the constraint name, which is what identifies one:
		// two self-references on one column with different names are two
		// constraints, and the same one derived twice is one.
		if held.FieldName == candidate.FieldName &&
			held.ForeignKeyName == candidate.ForeignKeyName {
			return
		}
	}
	selfReferences[tableName] = append(selfReferences[tableName], candidate)
}

// FunctionsForCreate orders the routines a change adds by their dependencies.
//
// It takes the routines rather than their names, and keeps every one of them.
// Keyed by name it kept a map entry per name instead, so two overloads of one
// name collapsed to whichever the schema listed last: one was created twice and
// the other never (stokaro/ptah#2408). The dependency graph is still name-level
// -- a routine body names another routine, not one of its overloads -- so the
// ORDER comes from the names and the OUTPUT is every routine that carries one.
func FunctionsForCreate(schema *schemamodel.Database, routines []schemamodel.Function) []schemamodel.Function {
	if schema == nil {
		return nil
	}
	declared := make([]string, 0, len(schema.Functions))
	for _, function := range schema.Functions {
		declared = append(declared, function.Name)
	}
	return FunctionsForCreateWithOrdering(routines, declared, schema.FunctionDependencies)
}

// FunctionsForCreateWithOrdering is [FunctionsForCreate] for a caller holding
// the two ordering inputs rather than the whole schema.
//
// A planner is that caller: the diff carries the bodies, the declaration order
// and the call graph, and handing the pieces over is what lets it order what it
// is about to create without being handed the schema they came out of
// (stokaro/ptah#2315).
func FunctionsForCreateWithOrdering(
	routines []schemamodel.Function,
	declaredOrder []string,
	dependencies map[string][]string,
) []schemamodel.Function {
	if len(routines) == 0 {
		return nil
	}

	byName := make(map[string][]schemamodel.Function, len(routines))
	for _, routine := range routines {
		byName[routine.Name] = append(byName[routine.Name], routine)
	}

	// Declaration order, so the sort below is stable against the document
	// rather than against a map walk.
	names := make([]string, 0, len(routines))
	seen := make(map[string]struct{}, len(routines))
	for _, name := range declaredOrder {
		if _, wanted := byName[name]; !wanted {
			continue
		}
		if _, already := seen[name]; already {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	// A routine the order does not name is still created, in the order it
	// arrived. An incomplete ordering input must cost the ORDER and not the
	// statement: built the other way, a caller that filled the routines and
	// forgot the order got an empty plan and a migration reporting success
	// with no function in it (stokaro/ptah#2315).
	for _, routine := range routines {
		if _, already := seen[routine.Name]; already {
			continue
		}
		seen[routine.Name] = struct{}{}
		names = append(names, routine.Name)
	}

	ordered := make([]schemamodel.Function, 0, len(routines))
	for _, name := range StableTopologicalSort(names, dependencies) {
		ordered = append(ordered, byName[name]...)
	}
	return ordered
}

// ViewLikesForCreate returns views and materialized views in dependency order
// when their bodies reference other added view-like objects.
func ViewLikesForCreate(objects []ViewLike) []ViewLike {
	return viewLikesForCreate(objects, "", orderScope{})
}

// ViewLikesForCreateForDialect returns view-like objects in dependency order
// using the target dialect's identifier quoting rules. Qualified declarations
// are matched by their canonical qualified spelling, while an unqualified body
// reference resolves only when exactly one declaration has that bare name.
//
// An unqualified name is put in the dialect's default schema, which is the
// right one only when the session's is the same; a planner that knows the
// session asks [ViewLikesForCreateIn].
func ViewLikesForCreateForDialect(objects []ViewLike, dialect string) []ViewLike {
	return viewLikesForCreate(objects, dialect, offlineScope(dialect))
}

func viewLikesForCreate(objects []ViewLike, dialect string, scope orderScope) []ViewLike {
	if len(objects) < 2 {
		return append([]ViewLike(nil), objects...)
	}
	graph := newViewLikeGraph(objects, dialect, scope)
	return graph.ordered(StableTopologicalSort(graph.ids, graph.reads))
}

// ViewLikesForDropForDialect returns view-like objects in an order they can be
// dropped one at a time without CASCADE: an object comes after every object
// of the set that reads it. Objects with no such reader keep the order they
// arrived in. Dependency is read as [ViewLikesForCreateForDialect] reads it,
// so for the edges it finds this order is the mirror of that one.
//
// A dependency cycle cannot be dropped one object at a time; the objects on
// it keep their arrival order, as they do in the creation order.
func ViewLikesForDropForDialect(objects []ViewLike, dialect string) []ViewLike {
	return viewLikesForDrop(objects, dialect, offlineScope(dialect))
}

func viewLikesForDrop(objects []ViewLike, dialect string, scope orderScope) []ViewLike {
	if len(objects) < 2 {
		return append([]ViewLike(nil), objects...)
	}
	graph := newViewLikeGraph(objects, dialect, scope)
	readers := make(map[string][]string, len(graph.reads))
	for _, reader := range graph.ids {
		for _, read := range graph.reads[reader] {
			readers[read] = append(readers[read], reader)
		}
	}
	return graph.ordered(StableTopologicalSort(graph.ids, readers))
}

// viewLikeGraph is a set of view-like objects and the edges between them:
// reads[id] holds the objects the one with that id reads.
type viewLikeGraph struct {
	ids   []string
	byID  map[string]ViewLike
	reads map[string][]string
}

func newViewLikeGraph(objects []ViewLike, dialect string, scope orderScope) viewLikeGraph {
	graph := viewLikeGraph{
		ids:   make([]string, 0, len(objects)),
		byID:  make(map[string]ViewLike, len(objects)),
		reads: make(map[string][]string, len(objects)),
	}
	idsByName := make(map[string][]string, len(objects))
	for i, object := range objects {
		id := viewLikeID(object, i)
		graph.ids = append(graph.ids, id)
		graph.byID[id] = object
		idsByName[object.Name] = append(idsByName[object.Name], id)
	}
	bareNameCounts := viewLikeBareNameCounts(idsByName)
	for i, object := range objects {
		id := viewLikeID(object, i)
		// A query reads a view where a relation can appear, and calls a
		// routine anywhere an expression can. A routine's body writes
		// relations in more places than a query reads them. Both are read
		// whole.
		scan := scanViewBody(object.Body, dialect)
		var reads *relationReads
		if !object.Routine {
			read := relationsReadBy(object.Body, dialect)
			reads = &read
		}
		for candidateName, candidateIDs := range idsByName {
			scoped := reads
			if graph.anyRoutine(candidateIDs) {
				scoped = nil
			}
			if candidateName == object.Name ||
				!scan.references(candidateName, dialect, scope, bareNameCounts, scoped) {
				continue
			}
			graph.reads[id] = append(graph.reads[id], candidateIDs...)
		}
		graph.reads[id] = append(graph.reads[id], declaredViewLikeEdges(object, idsByName)...)
	}
	return graph
}

// anyRoutine reports that one of ids is a routine.
func (g viewLikeGraph) anyRoutine(ids []string) bool {
	return slices.ContainsFunc(ids, func(id string) bool { return g.byID[id].Routine })
}

func (g viewLikeGraph) ordered(ids []string) []ViewLike {
	ordered := make([]ViewLike, 0, len(ids))
	for _, id := range ids {
		ordered = append(ordered, g.byID[id])
	}
	return ordered
}

// declaredViewLikeEdges resolves an object's [ViewLike.DependsOn] against the
// set being ordered.
//
// Matching folds the schema off BOTH sides, because the two spellings come from
// different places: the set holds whatever the frontend qualified the object
// with, and a declaration names its dependency the way its author wrote it.
// A declaration reading `depends_on = [view.v]` has to reach `app.v` in the
// set, and one reading `app.v` has to reach a set holding `v`.
//
// An object naming itself contributes no edge: the sort would report a cycle
// over a statement that is fine.
func declaredViewLikeEdges(object ViewLike, idsByName map[string][]string) []string {
	var edges []string
	for _, declared := range object.DependsOn {
		wanted := viewLikeBareName(declared)
		if wanted == "" || wanted == viewLikeBareName(object.Name) {
			continue
		}
		for candidateName, candidateIDs := range idsByName {
			if viewLikeBareName(candidateName) != wanted {
				continue
			}
			edges = append(edges, candidateIDs...)
		}
	}
	return edges
}

// viewLikeBareName drops a schema qualifier, so two spellings of one object
// compare equal.
func viewLikeBareName(name string) string {
	trimmed := strings.TrimSpace(name)
	if _, bare, qualified := strings.Cut(trimmed, "."); qualified {
		return bare
	}
	return trimmed
}

func viewLikeBareNameCounts(idsByName map[string][]string) map[string]int {
	counts := make(map[string]int, len(idsByName))
	for name, ids := range idsByName {
		ref, ok := tableref.Parse(name)
		if !ok {
			continue
		}
		counts[strings.ToLower(ref.Name)] += len(ids)
	}
	return counts
}

// A body can be compared with every other object. Reuse its token masks
// and identifiers across all those comparisons.
type viewBody struct {
	text  string
	masks sqlMasks
	names []dottedName
}

func scanViewBody(body, dialect string) *viewBody {
	text := strings.ToLower(body)
	masks := sqlMasksForDialect(text, dialect)
	return &viewBody{text: text, masks: masks, names: dottedNames(text, masks)}
}

// referencesViewLikeIdentifier is the creation order's test of whether body
// reads the object called name.
//
// It reads names part by part, as [ReferencesRelation] does, so
// `analytics."zbase"` reads analytics.zbase, and it puts unqualified names
// where scope says, so with public the default `public.zbase` reads a zbase
// declared without a schema. Unlike [ReferencesRelation] it never guesses a
// schema it does not know: an edge decides which object is created first, and
// an edge to an object of another schema that has the same name reorders the
// creation or closes a cycle, while a missing one leaves the arrival order.
// An unqualified reference to a qualified object counts where scope's path
// reaches the object's schema, or where no other object of the set has that
// bare name. The dialect's quoted spellings are asked too, which is what reads
// a SQL Server name in brackets.
//
// reads, when it is not nil, keeps the test to the names body reads as
// relations ([relationsReadBy]): `SELECT n AS b_v FROM t` does not read a
// view b_v, and two views whose aliases name each other are no cycle. A
// routine's body passes nil, since it writes relations in more places than a
// query reads them, such as INSERT INTO and UPDATE.
func referencesViewLikeIdentifier(
	body, name, dialect string,
	scope orderScope,
	bareNameCounts map[string]int,
	reads *relationReads,
) bool {
	return scanViewBody(body, dialect).references(name, dialect, scope, bareNameCounts, reads)
}

func (b *viewBody) references(name, dialect string, scope orderScope, bareNameCounts map[string]int, reads *relationReads) bool {
	ref, ok := tableref.Parse(name)
	if !ok {
		return false
	}
	if dialect == "" {
		return namesRead(b.names, ref, sessionResolution(identifier.Semantics{}))
	}
	var positions []bool
	names := b.names
	if reads != nil {
		positions = reads.positions
		names = reads.names
	}
	if namesRead(names, ref, scope.resolution()) {
		return true
	}
	if b.matches(name, positions, hasStandaloneIdentifierBoundaries) ||
		b.matches(tableref.Canonical(ref.Schema, ref.Name), positions, hasStandaloneIdentifierBoundaries) ||
		b.matches(sqlident.Qualified(dialect, ref.Schema, ref.Name), positions, hasStandaloneIdentifierBoundaries) {
		return true
	}
	if bareNameCounts[strings.ToLower(ref.Name)] != 1 {
		return false
	}
	return b.matches(ref.Name, positions, hasUnquotedIdentifierBoundaries) ||
		b.matches(tableref.Canonical("", ref.Name), positions, hasStandaloneIdentifierBoundaries) ||
		b.matches(sqlident.Quote(dialect, ref.Name), positions, hasStandaloneIdentifierBoundaries)
}

func (b *viewBody) matches(spelling string, positions []bool, hasBoundaries func(string, int, int) bool) bool {
	body, masks := b.text, b.masks
	spelling = strings.ToLower(strings.TrimSpace(spelling))
	if spelling == "" {
		return false
	}
	for start := 0; start < len(body); {
		index := strings.Index(body[start:], spelling)
		if index < 0 {
			return false
		}
		index += start
		end := index + len(spelling)
		if (positions == nil || index < len(positions) && positions[index]) &&
			spanIsCode(masks.code, index, end) && hasBoundaries(body, index, end) &&
			spanMatchesIdentifierQuoting(body, spelling, masks, index, end) {
			return true
		}
		start = end
	}
	return false
}

func spanMatchesIdentifierQuoting(body, spelling string, masks sqlMasks, start, end int) bool {
	if !spanHasMarkedByte(masks.quotedIdentifier, start, end) {
		return true
	}
	if spelling[0] != '"' && spelling[0] != '`' {
		return strings.ContainsAny(spelling, "\"`")
	}
	return masks.quoteOpen[start] && masks.quoteClose[end-1] && body[start] == body[end-1]
}

func spanHasMarkedByte(mask []bool, start, end int) bool {
	for i := start; i < end; i++ {
		if mask[i] {
			return true
		}
	}
	return false
}

func hasStandaloneIdentifierBoundaries(body string, start, end int) bool {
	return isIdentifierBoundary(body, start-1) && isIdentifierBoundary(body, end)
}

func hasUnquotedIdentifierBoundaries(body string, start, end int) bool {
	return hasStandaloneIdentifierBoundaries(body, start, end) && isUnquotedReferenceBoundary(body, start, end)
}

func isUnquotedReferenceBoundary(body string, start, end int) bool {
	if start > 0 && strings.ContainsRune("\"`[]", rune(body[start-1])) {
		return false
	}
	return end >= len(body) || !strings.ContainsRune("\"`[]", rune(body[end]))
}

func indexNodes(nodes []string) map[string]int {
	index := make(map[string]int, len(nodes))
	for i, node := range nodes {
		if _, exists := index[node]; !exists {
			index[node] = i
		}
	}
	return index
}

func sortByIndex(nodes []string, index map[string]int) {
	slices.SortFunc(nodes, func(a, b string) int {
		return index[a] - index[b]
	})
}

func appendStable(queue []string, node string, index map[string]int) []string {
	insertAt := len(queue)
	for i, queued := range queue {
		if index[node] < index[queued] {
			insertAt = i
			break
		}
	}
	queue = append(queue, "")
	copy(queue[insertAt+1:], queue[insertAt:])
	queue[insertAt] = node
	return queue
}

func mapTablesByQualifiedName(tables []schemamodel.Table) map[string]schemamodel.Table {
	result := make(map[string]schemamodel.Table, len(tables))
	for _, table := range tables {
		result[table.QualifiedName()] = table
	}
	return result
}

func tableKeysInInputOrder(tables []schemamodel.Table, tableNames []string) []string {
	keys := make([]string, 0, len(tableNames))
	seen := make(map[string]struct{}, len(tableNames))
	for _, tableName := range tableNames {
		key := resolveTableKey(tables, tableName)
		if _, ok := seen[key]; ok {
			continue
		}
		if generatedTableByName(tables, tableName) == nil {
			continue
		}
		seen[key] = struct{}{}
		keys = append(keys, key)
	}
	return keys
}

func resolveTableKey(tables []schemamodel.Table, tableName string) string {
	if table := generatedTableByName(tables, tableName); table != nil {
		return table.QualifiedName()
	}
	return tableName
}

func generatedTableByName(tables []schemamodel.Table, tableName string) *schemamodel.Table {
	tableName = strings.TrimSpace(tableName)
	for i := range tables {
		if tables[i].QualifiedName() == tableName {
			return &tables[i]
		}
	}
	ref, ok := tableref.Parse(tableName)
	if !ok || ref.Qualified {
		return nil
	}
	var match *schemamodel.Table
	for i := range tables {
		if tables[i].Name != ref.Name {
			continue
		}
		if match != nil {
			return nil
		}
		match = &tables[i]
	}
	return match
}

// sequenceOrderColumns describes the columns of schema whose table schema
// declares, as [sequenceorder.Dependencies] reads them.
func sequenceOrderColumns(schema *schemamodel.Database, lookup generatedTables) []sequenceorder.Column {
	columns := make([]sequenceorder.Column, 0, len(schema.Fields))
	for _, field := range schema.Fields {
		table := lookup.byStruct[field.StructName]
		if table == nil {
			continue
		}
		columns = append(columns, sequenceorder.Column{
			Table: table.QualifiedName(), Schema: table.Schema, TableName: table.Name,
			Name: field.Name, Type: field.Type, IdentityGeneration: field.IdentityGeneration,
			IdentityOptions: field.IdentityOptions, Default: field.DefaultExpr,
		})
	}
	return columns
}

type tableOwner struct{ structName, name string }

// The first declaration wins for an exact match. A bare name without a
// matching owner can only resolve when it identifies a single declaration.
type generatedTables struct {
	byStruct, exact, unique map[string]*schemamodel.Table
	owned                   map[tableOwner]*schemamodel.Table
}

func indexGeneratedTables(tables []schemamodel.Table) generatedTables {
	lookup := generatedTables{
		byStruct: make(map[string]*schemamodel.Table, len(tables)),
		exact:    make(map[string]*schemamodel.Table, len(tables)),
		unique:   make(map[string]*schemamodel.Table, len(tables)),
		owned:    make(map[tableOwner]*schemamodel.Table, len(tables)),
	}
	for i := range tables {
		table := &tables[i]
		if lookup.byStruct[table.StructName] == nil {
			lookup.byStruct[table.StructName] = table
		}
		if name := table.QualifiedName(); lookup.exact[name] == nil {
			lookup.exact[name] = table
		}
		if owner := (tableOwner{table.StructName, table.Name}); lookup.owned[owner] == nil {
			lookup.owned[owner] = table
		}
		if _, exists := lookup.unique[table.Name]; exists {
			lookup.unique[table.Name] = nil
		} else {
			lookup.unique[table.Name] = table
		}
	}
	return lookup
}

func (idx generatedTables) reference(structName, tableName string) *schemamodel.Table {
	tableName = strings.TrimSpace(tableName)
	if tableName == "" {
		return idx.byStruct[structName]
	}
	if exact := idx.exact[tableName]; exact != nil {
		return exact
	}
	ref, ok := tableref.Parse(tableName)
	if !ok || ref.Qualified {
		return nil
	}
	if owned := idx.owned[tableOwner{structName, ref.Name}]; owned != nil {
		return owned
	}
	return idx.unique[ref.Name]
}

func addGeneratedTableDependency(
	dependencies map[string][]string,
	lookup generatedTables,
	table schemamodel.Table,
	refTable string,
) {
	tableName := table.QualifiedName()
	refTable = resolveGeneratedReferenceTableName(lookup, table, refTable)
	if tableName == refTable || slices.Contains(dependencies[tableName], refTable) {
		return
	}
	dependencies[tableName] = append(dependencies[tableName], refTable)
}

func resolveGeneratedReferenceTableName(lookup generatedTables, table schemamodel.Table, refTable string) string {
	refTable = strings.TrimSpace(refTable)
	ref, ok := tableref.Parse(refTable)
	if !ok {
		return refTable
	}
	if ref.Qualified {
		return schemamodel.QualifyTableName(ref.Schema, ref.Name)
	}

	if table.Schema != "" {
		schemaQualified := schemamodel.QualifyTableName(table.Schema, ref.Name)
		if ref := lookup.exact[schemaQualified]; ref != nil {
			return ref.QualifiedName()
		}
	}

	if candidate := lookup.unique[ref.Name]; candidate != nil {
		return candidate.QualifiedName()
	}
	return refTable
}

func foreignReferenceTable(reference string) string {
	table, _, _ := strings.Cut(strings.TrimSpace(reference), "(")
	return strings.TrimSpace(table)
}

func viewLikeID(object ViewLike, index int) string {
	kind := "view"
	switch {
	case object.Routine:
		kind = "routine"
	case object.Materialized:
		kind = "matview"
	}
	return kind + ":" + object.Name + ":" + strconv.Itoa(index)
}

// spanIsCode reports whether every byte of body[start:end] is SQL code.
func spanIsCode(code []bool, start, end int) bool {
	for i := start; i < end; i++ {
		if !code[i] {
			return false
		}
	}
	return true
}

// maskFacts holds what each descriptor states for [sqlMasksForDialect]. The
// ordering masks every body it reads, and copying the whole descriptor through
// platform.Lookup for each costs more than masking a short one. The lexical
// facts are shared, so a caller must not modify them.
var maskFacts = descriptortable.New(func(described descriptor.Dialect) describedMasks {
	quoting := normalize.QuotingFromDescriptor(described)
	if described.Name == "" {
		// A body with no dialect, or one the registry does not know, takes
		// E'...' as a string with backslash escapes, as the rest of this
		// PostgreSQL-oriented scanner reads it.
		quoting = normalize.Quoting{EscapeStrings: true}
	}
	return describedMasks{
		lexical:   described.Lexical,
		quoting:   quoting,
		brackets:  described.Quoting.Style == descriptor.QuoteBracket,
		bareCalls: described.Grammar.Routines.Body == descriptor.RoutinePLSQL,
	}
})

// describedMasks is what [maskFacts] holds for one dialect.
type describedMasks struct {
	lexical  descriptor.Lexical
	quoting  normalize.Quoting
	brackets bool
	// bareCalls reports that a routine called with no arguments is written
	// without parentheses, as PL/SQL writes `RETURN b_callee;`.
	bareCalls bool
}

// sqlMasksForDialect marks the byte offsets of body that are SQL code:
// everything outside string literals, dollar-quoted strings, line comments and
// block comments. Quoted identifiers are code, but their contents are copied
// through without being re-scanned, so "a--b" is one identifier rather than
// the start of a comment. The masks are computed over the same string the
// caller searches, so no offset can slide out from under them.
//
// The scanner is PostgreSQL-oriented. It adds the target's nonstandard lexical
// forms, as its descriptor states them, without changing those rules: the line
// comments it opens beside -- and /* ... */, such as the #
// of the MySQL family and ClickHouse's # and //, and the dollar sign as a name
// character, where $x$ opens no string. Where a string or a quoted
// name ends is the dialect's [normalize.Quoting]: a backslash escapes in the
// MySQL family's and ClickHouse's strings, and in an E'...' string only where
// the dialect has one, and a double-quoted "..." is a string where the dialect
// reads one. MySQL's catalog writes a view's strings with backslashes, as
// 'it\'s', and a MySQL view may hold "x\"y". A target whose descriptor names a
// lexer of its own, or whose provider supplies one, is read by that lexer
// instead; see [lexerMasks].
func sqlMasksForDialect(body, dialect string) sqlMasks {
	facts := maskFacts.Get(dialect)
	lexical := facts.lexical
	quoting := facts.quoting
	brackets := facts.brackets
	options := dialectlexer.Options(dialect)
	if options.Scanner != nil {
		masks := lexerMasks(body, options)
		masks.bracketNames = brackets
		return masks
	}
	masks := sqlMasks{
		code:             make([]bool, len(body)),
		quotedIdentifier: make([]bool, len(body)),
		quoteOpen:        make([]bool, len(body)),
		quoteClose:       make([]bool, len(body)),
		bracketNames:     brackets,
	}
	quotes := lexer.NewDollarQuotes(dialectlexer.DollarTags(lexical), body)

	for i := 0; i < len(body); {
		switch {
		case lineCommentAt(body[i:], lexical, options):
			i = skipLineComment(body, i)
		case strings.HasPrefix(body[i:], "/*"):
			i = skipBlockComment(body, i, dialect == "" || options.NestedBlockComments)
		case brackets && body[i] == '[':
			end := i + lexer.NewLexerWithOptions(body[i:], options).NextToken().End
			i = masks.markCode(i, end)
		case quoting.OpensString(body, i):
			i = quotedEnd(quoting, body, i)
		case body[i] == '"' || body[i] == '`':
			end := quotedEnd(quoting, body, i)
			masks.quoteOpen[i] = true
			if closeAt, closed := quoting.ClosingQuote(body, i); closed {
				masks.quoteClose[closeAt] = true
			}
			for ; i < end; i++ {
				masks.code[i] = true
				masks.quotedIdentifier[i] = true
			}
		case options.AlternativeQuoting && alternativeQuoteAt(body, i, options):
			// Oracle's q'[...]' is one string whatever quotes it holds. The
			// lexer the splitter uses says where it ends, so an apostrophe
			// inside it opens no second string that hides the rest.
			i += lexer.NewLexerWithOptions(body[i:], options).NextToken().End
		case wordEnd(body, i, lexical) > i:
			i = masks.markCode(i, wordEnd(body, i, lexical))
		case body[i] == '$':
			end, ok := quotes.End(i)
			// A dialect whose descriptor states DollarNames has no dollar
			// quotes: Oracle's $$PLSQL_UNIT and MySQL's $x$ are words.
			if !ok || lexical.DollarNames {
				// The sign is code, and it begins a name when the bytes after
				// it continue one, as the lexer reads $1$b$x$b$.
				i = masks.markCode(i, lexer.NameEnd(body, i+1))
				continue
			}
			i = end
		default:
			masks.code[i] = true
			i++
		}
	}
	return masks
}

// wordEnd returns where the name or positional parameter at offset i of body
// ends, or i when neither starts there. A name runs whole, so a dollar sign
// inside it, as in a$b$, opens no string. A positional parameter ends with its
// digits, so a dollar quote may open right after it, as the lexer reads
// $1$b$x$b$ on the PostgreSQL family.
func wordEnd(body string, i int, lexical descriptor.Lexical) int {
	switch {
	case lexer.NameStart(body[i]):
		return lexer.NameEnd(body, i)
	case lexical.DollarParameters && !lexical.DollarNames:
		return lexer.ParameterEnd(body, i)
	}
	return i
}

// alternativeQuoteAt reports whether body holds an alternative-quoted
// literal, q'<d>...' or nq'<d>...', at offset i, as the lexer reads one with
// options: a q that begins a string token rather than a name.
func alternativeQuoteAt(body string, i int, options lexer.Options) bool {
	if body[i] != 'q' && body[i] != 'Q' && body[i] != 'n' && body[i] != 'N' {
		return false
	}
	return lexer.NewLexerWithOptions(body[i:], options).NextToken().Type == lexer.TokenString
}

type sqlMasks struct {
	code             []bool
	quotedIdentifier []bool
	quoteOpen        []bool
	quoteClose       []bool
	// bracketNames reports that the target quotes a name in brackets, as SQL
	// Server writes [dbo].[orders]. The masks mark no bracket: the spellings
	// match one as written, and [dottedNames] reads it as a quoted part.
	bracketNames bool
}

// lexerMasks marks a body by the tokens of the lexer its dialect's
// descriptor names rather than by the scanner above, whose rules are
// PostgreSQL's: a lexer of an engine's own reads strings, names and comments
// by that engine's rules, as YQL reads "x" as a string and @@...@@ as one.
// Reading the body with the lexer the splitter uses keeps the two in
// agreement about where a string ends.
//
// A string, a comment and an unknown token, such as a leading translation
// setting, are not code. An identifier the lexer kept in backticks is code and
// a quoted identifier, opened at its first byte and closed at its last. An
// unterminated one runs to the end of the body, and a quoted spelling cannot
// end at a byte it does not hold, so its last byte needs no separate test.
func lexerMasks(body string, options lexer.Options) sqlMasks {
	masks := sqlMasks{
		code:             make([]bool, len(body)),
		quotedIdentifier: make([]bool, len(body)),
		quoteOpen:        make([]bool, len(body)),
		quoteClose:       make([]bool, len(body)),
	}
	l := lexer.NewLexerWithOptions(body, options)
	for token := l.NextToken(); token.Type != lexer.TokenEOF; token = l.NextToken() {
		switch {
		case token.Type == lexer.TokenString, token.Type == lexer.TokenComment, token.Type == lexer.TokenUnknown:
			continue
		case token.Type == lexer.TokenIdentifier && strings.HasPrefix(token.Value, "`"):
			masks.quoteOpen[token.Start] = true
			masks.quoteClose[token.End-1] = true
			for i := token.Start; i < token.End; i++ {
				masks.quotedIdentifier[i] = true
			}
		}
		for i := token.Start; i < token.End; i++ {
			masks.code[i] = true
		}
	}
	return masks
}

func skipLineComment(body string, start int) int {
	if end := strings.IndexByte(body[start:], '\n'); end >= 0 {
		return start + end + 1
	}
	return len(body)
}

// skipBlockComment consumes a /* ... */ comment. PostgreSQL nests them, so the
// scan counts depth rather than stopping at the first close.
func skipBlockComment(body string, start int, nested bool) int {
	depth := 0
	for i := start; i < len(body); {
		switch {
		case (nested || depth == 0) && strings.HasPrefix(body[i:], "/*"):
			depth++
			i += 2
		case strings.HasPrefix(body[i:], "*/"):
			depth--
			i += 2
			if depth == 0 {
				return i
			}
		default:
			i++
		}
	}
	return len(body)
}

// quotedEnd is the offset after the string or quoted name opening at
// body[start], as quoting reads it, or the length of body when nothing closes
// it.
func quotedEnd(quoting normalize.Quoting, body string, start int) int {
	if closeAt, closed := quoting.ClosingQuote(body, start); closed {
		return closeAt + 1
	}
	return len(body)
}

func isIdentifierBoundary(value string, index int) bool {
	if index < 0 || index >= len(value) {
		return true
	}
	r, _ := utf8.DecodeRuneInString(value[index:])
	return !isSQLIdentifierRune(r)
}

func isSQLIdentifierRune(r rune) bool {
	return r == '_' || r == '$' || r == '.' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

// Some engines read consecutive dashes as two minus signs unless a
// space follows. Use the same rule as the statement lexer.
func lineCommentAt(rest string, lexical descriptor.Lexical, options lexer.Options) bool {
	if slices.ContainsFunc(lexical.LineComments, func(marker string) bool {
		return marker != "" && strings.HasPrefix(rest, marker)
	}) {
		return true
	}
	return strings.HasPrefix(rest, "--") && (!options.RequireWhitespaceAfterDashDash ||
		lexer.NewLexerWithOptions(rest, options).NextToken().Type == lexer.TokenComment)
}

func (m sqlMasks) markCode(start, end int) int {
	for i := start; i < end; i++ {
		m.code[i] = true
	}
	return end
}
