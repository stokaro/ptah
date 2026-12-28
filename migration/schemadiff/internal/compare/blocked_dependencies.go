package compare

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// keptTable is a table the comparison leaves as the database holds it: one
// whose drop the selection blocks, or one such a table needs.
type keptTable struct {
	table catalog.Table
	// columnsOnly confines the walk to the retained columns. Table-wide
	// edges also cover triggers and columns that can still be removed.
	columnsOnly bool
	// name is the table as the plan would name it in its DROP.
	name string
	// blocker is the blocker of the drop that keeps the table.
	blocker catalog.SelectionBlocker
}

// keptNeeds is what the tables a comparison keeps need from the database, and
// the comparison must not drop either.
type keptNeeds struct {
	tables map[tableIdentity]struct{}
	// functions holds the functions a trigger executes, of which only an
	// overload without input arguments is needed, and called the functions a
	// default or a check calls, every overload of which is. overloads holds
	// the functions the database records a kept object depends on, each
	// overload by itself ([overloadKey]).
	functions map[string]struct{}
	called    map[string]struct{}
	overloads map[string]struct{}
	types     map[string]struct{}
	// domains holds the feature objects that define a domain, or another
	// type a kept object depends on, by identity.
	domains   map[objectidentity.Key]struct{}
	sequences map[string]struct{}
	removals  []difftypes.BlockedRemoval
	// databases holds each database that holds a table in tables.
	databases HeldDatabases
}

// HeldDatabases holds, by the name the read gives it, each database that
// holds a table a comparison keeps because a table whose drop the selection
// blocks needs it, with the [difftypes.BlockedRemoval] a whole-server
// comparison records in place of its drop: dropping the database drops the
// table, and MySQL refuses `DROP DATABASE` with Error 3730 while a kept table
// in another database references a table in it. The database of a table
// whose drop the selection blocks is not among them: the selection blocks its
// drop as well ([catalog.Database.SchemaRemovalBlockers]). A nil map holds
// none.
type HeldDatabases map[string]difftypes.BlockedRemoval

// hold records the database of table, kept because needer needs it, unless it
// is recorded already or the table names no database.
func (h HeldDatabases) hold(table keptTable, needer string) {
	if table.table.Schema == "" {
		return
	}
	if _, held := h[table.table.Schema]; held {
		return
	}
	h[table.table.Schema] = difftypes.BlockedRemoval{
		Kind: difftypes.BlockedDatabase, Name: table.table.Schema, BlockedBy: table.blocker, NeededBy: needer,
	}
}

// neededByKept returns what the tables in kept need from database that
// desired does not declare, so the comparison would drop it: each table a
// foreign key of theirs references, in scope or out of it, each function a
// trigger of theirs executes, each enum type and domain a column of theirs
// has, and each function, type and sequence the database records they
// depend on, with what those depend on in turn ([neededWalk.recordedNeeds]).
// A read that recorded no dependencies is read by name instead: each
// sequence and function a column default, a check constraint, an index or a
// policy of theirs names ([neededWalk.defaultSequences],
// [neededWalk.calledFunctions]). A table it adds is kept too, so what that
// table needs is added in turn.
//
// A kept table stays whole, so the drop of an object it needs fails: MySQL
// refuses `DROP TABLE t` with Error 3730 while a foreign key of the kept
// table references t, and PostgreSQL refuses it, and the drop of a function,
// a type, a domain or a sequence, while the kept table depends on it
// (stokaro/ptah#6847). Each object returned is recorded as a drop the
// selection keeps, naming the table that needs it, and so is each database
// that holds a table kept this way.
//
// A function, a type, a domain or a sequence is held only when desired
// declares nothing with its name, in any schema and with any arguments: one
// the comparison could pair with a declaration must stay in the comparison,
// or the plan would create it again. A table coverage would not drop is left
// alone, as [WithoutBlockedTables] leaves one.
func neededByKept(
	desired *schemamodel.Database,
	database *catalog.Database,
	kept []keptTable,
	declared map[tableIdentity]struct{},
	dialect string,
	semantics identifier.Semantics,
	cov Coverage,
) keptNeeds {
	walk := neededWalk{
		database: database, declared: declared, dialect: dialect, semantics: semantics, cov: cov,
		held:              make(map[tableIdentity]struct{}, len(kept)),
		tables:            make(map[string]catalog.Table, len(database.Tables)),
		declaredFunctions: declaredBareNames(semantics, schemamodelFunctionNames(desired)...),
		declaredTypes:     declaredBareNames(semantics, schemamodelEnumNames(desired)...),
		declaredDomains:   declaredBareNames(semantics, schemamodelDomainNames(desired)...),
		declaredDefined:   declaredBareNames(semantics, schemamodelDefinedTypeNames(desired)...),
		recorded:          recordedDependencies(database.Dependencies, semantics),
		overloadNames:     make(map[string]struct{}),
		declaredSequences: declaredBareNames(semantics, schemamodelSequenceNames(desired)...),
		needs: keptNeeds{
			tables:    make(map[tableIdentity]struct{}),
			functions: make(map[string]struct{}),
			called:    make(map[string]struct{}),
			overloads: make(map[string]struct{}),
			types:     make(map[string]struct{}),
			domains:   make(map[objectidentity.Key]struct{}),
			sequences: make(map[string]struct{}),
			databases: make(HeldDatabases),
		},
	}
	for _, table := range kept {
		walk.held[tableMapIdentity(table.table.Schema, table.table.Name, dialect, semantics)] = struct{}{}
	}
	for _, table := range database.Tables {
		walk.tables[semantics.QualifiedTableIdentityKey(catalog.QualifyTableName(table.Schema, table.Name))] = table
	}
	for queue := kept; len(queue) > 0; {
		owner := queue[0]
		queue = queue[1:]
		if !owner.columnsOnly {
			queue = append(queue, walk.referencedTables(owner)...)
			walk.triggerFunctions(owner)
		}
		walk.columnTypes(owner)
		walk.columnDomains(owner)
		if !owner.columnsOnly && walk.recorded != nil {
			queue = append(queue, walk.recordedNeeds(owner)...)
			continue
		}
		queue = append(queue, walk.defaultSequences(owner)...)
		walk.calledFunctions(owner)
	}
	return walk.needs
}

// neededWalk is the state [neededByKept] carries from one kept table to the
// next.
type neededWalk struct {
	database  *catalog.Database
	declared  map[tableIdentity]struct{}
	dialect   string
	semantics identifier.Semantics
	cov       Coverage
	// held holds every table kept so far, so a table is added once.
	held map[tableIdentity]struct{}
	// tables are the tables database holds, by qualified identity key.
	tables            map[string]catalog.Table
	declaredFunctions map[string]bool
	declaredTypes     map[string]bool
	declaredDomains   map[string]bool
	declaredDefined   map[string]bool
	declaredSequences map[string]bool
	// recorded is the dependencies the read recorded, nil for a read that
	// recorded none; see [recordedDependencies].
	recorded map[recordedObject][]catalog.DependencyObject
	// overloadNames holds the name of each function in needs.overloads.
	overloadNames map[string]struct{}
	needs         keptNeeds
}

// owns reports whether schema.table names owner.
func (w *neededWalk) owns(owner keptTable, schema, table string) bool {
	return tableMapIdentity(schema, table, w.dialect, w.semantics) ==
		tableMapIdentity(owner.table.Schema, owner.table.Name, w.dialect, w.semantics)
}

// referencedTables keeps each table a foreign key of owner references, in
// scope or out of it, that the comparison would drop, and returns them, so
// what they need is kept in turn.
func (w *neededWalk) referencedTables(owner keptTable) []keptTable {
	var added []keptTable
	for _, constraint := range slices.Concat(w.database.Constraints, w.database.OutOfScope.Constraints) {
		if !strings.EqualFold(constraint.Type, "FOREIGN KEY") || !w.owns(owner, constraint.Schema, constraint.TableName) {
			continue
		}
		if needed, held := w.holdTable(owner, constraint.QualifiedForeignTableName()); held {
			added = append(added, needed)
		}
	}
	return added
}

// holdTable keeps the table database holds under the qualified name, because
// owner needs it, unless it is kept already, desired declares it or coverage
// would not drop it. It reports the table it keeps, so what that table needs
// is kept in turn.
func (w *neededWalk) holdTable(owner keptTable, qualified string) (keptTable, bool) {
	table, ok := w.tables[w.semantics.QualifiedTableIdentityKey(qualified)]
	if !ok {
		return keptTable{}, false
	}
	identity := tableMapIdentity(table.Schema, table.Name, w.dialect, w.semantics)
	_, isHeld := w.held[identity]
	_, isDeclared := w.declared[identity]
	removal := difftypes.TableRemoval{Name: removedTableName(table.Schema, table.Name, w.dialect)}
	if isHeld || isDeclared || len(keepPlannedRemovals(w.cov, coverage.Schema, []difftypes.TableRemoval{removal}, tableRemovalSchemaOnly)) == 0 {
		return keptTable{}, false
	}
	w.held[identity] = struct{}{}
	w.needs.tables[identity] = struct{}{}
	w.needs.removals = append(w.needs.removals, difftypes.BlockedRemoval{
		Kind: difftypes.BlockedTable, Name: removal.Name, BlockedBy: owner.blocker, NeededBy: owner.name,
	})
	needed := keptTable{table: table, name: removal.Name, blocker: owner.blocker}
	w.needs.databases.hold(needed, owner.name)
	return needed, true
}

// triggerFunctions keeps each function a trigger of owner executes, in scope
// or out of it, that desired does not name.
func (w *neededWalk) triggerFunctions(owner keptTable) {
	for _, trigger := range slices.Concat(w.database.Triggers, w.database.OutOfScope.Triggers) {
		if trigger.ExecuteFunction == "" || !w.owns(owner, trigger.Schema, trigger.Table) {
			continue
		}
		executed := w.semantics.QualifiedTableIdentityKey(trigger.ExecuteFunction)
		for _, function := range w.database.Functions {
			key := w.semantics.QualifiedTableIdentityKey(catalog.QualifyTableName(function.Schema, function.Name))
			if takesNoInput(function) && key == executed {
				w.holdFunction(owner, function, w.needs.functions)
			}
		}
	}
}

// holdFunction keeps function, because owner needs it, in into, unless
// desired declares a function of its name. The drop is recorded once for
// every overload of the name and both sets.
func (w *neededWalk) holdFunction(owner keptTable, function catalog.Function, into map[string]struct{}) {
	if w.declaredFunctions[w.semantics.TableIdentityKey(function.Name)] {
		return
	}
	name := catalog.QualifyTableName(function.Schema, function.Name)
	key := w.semantics.QualifiedTableIdentityKey(name)
	held := w.functionHeld(key)
	into[key] = struct{}{}
	if held {
		return
	}
	w.needs.removals = append(w.needs.removals, difftypes.BlockedRemoval{
		Kind: difftypes.BlockedFunction, Name: name, BlockedBy: owner.blocker, NeededBy: owner.name,
	})
}

// functionHeld reports whether a function of the name key is kept already,
// in any of the sets, so its drop is recorded once.
func (w *neededWalk) functionHeld(key string) bool {
	_, triggered := w.needs.functions[key]
	_, called := w.needs.called[key]
	_, recorded := w.overloadNames[key]
	return triggered || called || recorded
}

// columnTypes keeps each enum type a column of owner has that desired does
// not name.
func (w *neededWalk) columnTypes(owner keptTable) {
	for _, column := range owner.table.Columns {
		typed := columnEnumName(column)
		if typed == "" {
			continue
		}
		for _, enum := range w.database.Enums {
			schema, name := enumParts(enum.Schema, enum.Name)
			key := w.semantics.QualifiedTableIdentityKey(catalog.QualifyTableName(schema, name))
			if key != w.semantics.QualifiedTableIdentityKey(typed) || w.declaredTypes[w.semantics.TableIdentityKey(name)] {
				continue
			}
			if _, done := w.needs.types[key]; done {
				continue
			}
			w.needs.types[key] = struct{}{}
			w.needs.removals = append(w.needs.removals, difftypes.BlockedRemoval{
				Kind: difftypes.BlockedType, Name: catalog.QualifyTableName(schema, name),
				BlockedBy: owner.blocker, NeededBy: owner.name,
			})
		}
	}
}

// takesNoInput reports whether function may be the overload a trigger
// executes: PostgreSQL runs a trigger function with no input arguments. A
// function whose identity the reader did not capture may be that one.
func takesNoInput(function catalog.Function) bool {
	return function.IdentityArguments == nil || *function.IdentityArguments == ""
}

// columnEnumName is the type a column has as the catalog names it, qualified
// with its schema, for a column whose type is a user-defined type, and the
// element type of an array of one. It is empty for a column of a built-in
// type the read does not name that way.
func columnEnumName(column catalog.Column) string {
	name := column.UDTName
	if name == "" {
		return ""
	}
	if strings.EqualFold(column.DataType, "ARRAY") {
		name = strings.TrimPrefix(name, "_")
	}
	return catalog.QualifyTableName(column.UDTSchema, name)
}

// declaredBareNames is the set of names, without their schema, under the
// table rule of semantics.
func declaredBareNames(semantics identifier.Semantics, names ...string) map[string]bool {
	set := make(map[string]bool, len(names))
	for _, name := range names {
		if ref, ok := tableref.Parse(name); ok {
			name = ref.Name
		}
		set[semantics.TableIdentityKey(name)] = true
	}
	return set
}

// schemamodelFunctionNames are the names of the functions desired declares.
func schemamodelFunctionNames(desired *schemamodel.Database) []string {
	if desired == nil {
		return nil
	}
	names := make([]string, 0, len(desired.Functions))
	for _, function := range desired.Functions {
		names = append(names, function.Name)
	}
	return names
}

// schemamodelEnumNames are the names of the enum types desired declares.
func schemamodelEnumNames(desired *schemamodel.Database) []string {
	if desired == nil {
		return nil
	}
	names := make([]string, 0, len(desired.Enums))
	for _, enum := range desired.Enums {
		names = append(names, enum.Name)
	}
	return names
}

// withoutNeeds is a copy of database without the functions, enum types,
// domains and sequences needs holds; [withoutTables] takes the tables.
func withoutNeeds(database *catalog.Database, needs keptNeeds, semantics identifier.Semantics) *catalog.Database {
	if len(needs.functions) == 0 && len(needs.called) == 0 && len(needs.overloads) == 0 && len(needs.types) == 0 &&
		len(needs.domains) == 0 && len(needs.sequences) == 0 {
		return database
	}
	out := *database
	out.Functions = without(database.Functions, func(function catalog.Function) bool {
		return needs.function(function, semantics)
	})
	out.Sequences = without(database.Sequences, func(sequence catalog.Sequence) bool {
		_, needed := needs.sequences[semantics.QualifiedTableIdentityKey(sequence.QualifiedName())]
		return needed
	})
	out.FeatureObjects = database.FeatureObjects.Select(func(ref objectidentity.ID) bool {
		_, needed := needs.domains[ref.Key()]
		return !needed
	})
	out.Enums = without(database.Enums, func(enum catalog.Enum) bool {
		schema, name := enumParts(enum.Schema, enum.Name)
		_, needed := needs.types[semantics.QualifiedTableIdentityKey(catalog.QualifyTableName(schema, name))]
		return needed
	})
	return &out
}

func (n keptNeeds) function(function catalog.Function, semantics identifier.Semantics) bool {
	key := objectKey(semantics, function.Schema, function.Name)
	_, called := n.called[key]
	_, triggered := n.functions[key]
	_, recorded := n.overloads[overloadKey(key, function)]
	return called || recorded || triggered && takesNoInput(function)
}
