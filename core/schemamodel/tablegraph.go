package schemamodel

import (
	"maps"
	"slices"
	"strings"

	"ptah.run/internal/sequenceorder"
	"ptah.run/internal/tableref"
	"ptah.run/internal/tablereference"
	"ptah.run/internal/toposort"
)

// TableGraph is what a description says about the order its tables are created
// in. Both maps are keyed by the table's qualified name, as the description
// spells it.
type TableGraph struct {
	// Dependencies lists the tables each table is created after: the ones its
	// foreign keys reference, the parent its facets require, the ones it names
	// in [Table.DependsOn], and the ones whose serial or identity columns
	// create a sequence its defaults draw from. Every declared table has an
	// entry, empty for a table that depends on none. A reference to a table the
	// description does not declare is listed as it is written.
	//
	// No target is known here, so a reference without a schema is the table of
	// that name in the schema of the table that holds the key, or else the only
	// table of that name. A target that reads it in another schema creates the
	// tables in the same order, because its foreign keys do not rest on it: they
	// are added after every table, or checked first when a row is written.
	Dependencies map[string][]string
	// SelfReferences lists the foreign keys from a column of a table to the
	// table itself. Such a key is no dependency, because a table cannot be
	// created after itself, so it is planned on its own. A table-level FOREIGN
	// KEY constraint is not listed: it keeps its own column lists, which
	// [SelfReferencingFK] cannot hold, and is planned from the constraint.
	//
	// The reference is read as Dependencies reads it. [SelfReferencesOf] lists
	// the keys as a target reads them.
	SelfReferences map[string][]SelfReferencingFK
}

// TableGraphOf derives the table graph of r from its declarations: the tables,
// the fields, the embedded fields whether or not [Finalize] has expanded them,
// and the constraints. It does not read [Database.Dependencies] or
// [Database.SelfReferencingForeignKeys], which hold the graph [Finalize] stored,
// and it does not change r. Both maps are the caller's. Derived twice from one
// description they are equal, and the lists keep declaration order.
func TableGraphOf(r *Database) TableGraph {
	names := newTableNames(r.Tables)
	graph := TableGraph{
		Dependencies:   make(map[string][]string, len(r.Tables)),
		SelfReferences: selfReferences(r, names, names.referenced),
	}
	for _, table := range r.Tables {
		graph.Dependencies[table.QualifiedName()] = make([]string, 0)
	}
	names.eachFieldForeignKey(r, func(table Table, field Field, reference string) {
		graph.depend(table.QualifiedName(), names.referenced(table, reference))
	})
	graph.addConstraintForeignKeys(r, names)
	graph.addFacetParents(r)
	graph.addDeclaredDependencies(r)
	for table, creators := range sequenceorder.Dependencies(sequenceOrderColumns(r, names)) {
		for _, creator := range creators {
			graph.depend(table, creator)
		}
	}
	return graph
}

// depend orders table after dependency. A table does not depend on itself.
func (g TableGraph) depend(table, dependency string) {
	if table != dependency && !slices.Contains(g.Dependencies[table], dependency) {
		g.Dependencies[table] = append(g.Dependencies[table], dependency)
	}
}

// SelfReferencesOf is [TableGraph.SelfReferences] of r for a target that reads
// the reference of a foreign key in its own way. referenced returns the
// qualified name of the table that reference names from table, or the reference
// itself where it names no declared one. It does not change r, and the map is
// the caller's.
func SelfReferencesOf(r *Database, referenced func(table Table, reference string) string) map[string][]SelfReferencingFK {
	return selfReferences(r, newTableNames(r.Tables), referenced)
}

func selfReferences(r *Database, names tableNames, referenced func(Table, string) string) map[string][]SelfReferencingFK {
	references := make(map[string][]SelfReferencingFK)
	names.eachFieldForeignKey(r, func(table Table, field Field, reference string) {
		name := table.QualifiedName()
		if referenced(table, reference) != name {
			return
		}
		key := SelfReferencingFK{
			FieldName:      field.Name,
			Foreign:        field.Foreign,
			ForeignKeyName: field.ForeignKeyName,
			OnDelete:       field.OnDelete,
			OnUpdate:       field.OnUpdate,
			Deferrable:     field.Deferrable,
			Initially:      field.Initially,
			Match:          field.ForeignKeyMatch,
			NotEnforced:    field.ForeignKeyNotEnforced,
		}
		// A column a description declares twice has one foreign key.
		if !slices.ContainsFunc(references[name], key.SameConstraint) {
			references[name] = append(references[name], key)
		}
	})
	return references
}

// eachFieldForeignKey calls visit with each foreign key a field of r declares,
// the table that holds the field and the table part of its reference. The
// embedded columns r does not hold as fields yet come after its fields.
func (n tableNames) eachFieldForeignKey(r *Database, visit func(table Table, field Field, reference string)) {
	visitField := func(field Field) {
		table := n.byStruct[field.StructName]
		if field.Foreign == "" || table == nil {
			return
		}
		reference, _, _ := strings.Cut(field.Foreign, "(")
		visit(*table, field, reference)
	}
	for _, field := range r.Fields {
		visitField(field)
	}
	if len(r.EmbeddedFields) == 0 {
		return
	}
	materialized := fieldKeySet(r.Fields)
	for _, field := range ProcessEmbeddedFields(r.EmbeddedFields, r.Fields) {
		if _, present := materialized[fieldKeyFor(field)]; !present {
			visitField(field)
		}
	}
}

func (g TableGraph) addConstraintForeignKeys(r *Database, names tableNames) {
	for _, constraint := range r.Constraints {
		if constraint.ForeignTable == "" || !strings.EqualFold(constraint.Type, "FOREIGN KEY") {
			continue
		}
		if table := names.owner(constraint.StructName, constraint.Table); table != nil {
			g.depend(table.QualifiedName(), names.referenced(*table, constraint.ForeignTable))
		}
	}
}

// addFacetParents orders a table after the table a facet says it requires. A
// foreign key's dependency comes from its declaration, and this one from the
// owner that holds it.
func (g TableGraph) addFacetParents(r *Database) {
	for _, table := range r.Tables {
		if parent, found := FacetParentTable(r.Tables, table); found {
			g.depend(table.QualifiedName(), parent)
		}
	}
}

// addDeclaredDependencies adds the edges tables declare for themselves, beyond
// the ones a foreign key implies.
//
// A foreign key is the only evidence the sort has, and it is not always the
// whole truth: a table whose default calls a function reading another table, or
// whose rows are loaded in an order the schema does not express, depends on
// something no reference states. A declared edge says so directly.
//
// A name matching no table in this schema contributes no edge rather than an
// error: the set is what this render carries, and a table scoped to another
// dialect is absent from it by design. A qualified reference selects one
// table. An unqualified reference keeps every matching table except itself.
func (g TableGraph) addDeclaredDependencies(r *Database) {
	byBareName := make(map[string][]string, len(r.Tables))
	for _, table := range r.Tables {
		byBareName[table.Name] = append(byBareName[table.Name], table.QualifiedName())
	}
	for _, table := range r.Tables {
		for _, declared := range table.DependsOn {
			ref, ok := tableref.Parse(declared)
			if !ok {
				continue
			}
			for _, candidate := range byBareName[ref.Name] {
				if !ref.Qualified || candidate == tableref.Canonical(ref.Schema, ref.Name) {
					g.depend(table.QualifiedName(), candidate)
				}
			}
		}
	}
}

// sequenceOrderColumns describes the columns of r whose table r declares, as
// [sequenceorder.Dependencies] reads them.
func sequenceOrderColumns(r *Database, names tableNames) []sequenceorder.Column {
	columns := make([]sequenceorder.Column, 0, len(r.Fields))
	for _, field := range r.Fields {
		table := names.byStruct[field.StructName]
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

// sortTablesByDependencies orders r.Tables so that a table follows the ones it
// depends on ([toposort.Stable]). Whatever the dependencies leave open is
// ordered by qualified name, so the order the source declares its tables in
// cannot affect the result.
func sortTablesByDependencies(r *Database) {
	tables := make(map[string]Table, len(r.Tables))
	for _, table := range r.Tables {
		tables[table.QualifiedName()] = table
	}
	ordered := make([]Table, 0, len(tables))
	for _, name := range toposort.Stable(slices.Sorted(maps.Keys(tables)), r.Dependencies) {
		ordered = append(ordered, tables[name])
	}
	r.Tables = ordered
}

// tableNames finds a declared table by the names a description gives it. The
// first declaration wins for a struct and for an exact name.
type tableNames struct {
	byStruct, byQualifiedName map[string]*Table
	// named holds the tables of each name, whatever their schemas are.
	named map[string][]*Table
	owned map[ownedTable]*Table
}

// ownedTable is a table by the struct that declares it and its bare name.
type ownedTable struct{ structName, name string }

func newTableNames(tables []Table) tableNames {
	names := tableNames{
		byStruct:        make(map[string]*Table, len(tables)),
		byQualifiedName: make(map[string]*Table, len(tables)),
		named:           make(map[string][]*Table, len(tables)),
		owned:           make(map[ownedTable]*Table, len(tables)),
	}
	for i := range tables {
		table := &tables[i]
		if names.byStruct[table.StructName] == nil {
			names.byStruct[table.StructName] = table
		}
		if name := table.QualifiedName(); names.byQualifiedName[name] == nil {
			names.byQualifiedName[name] = table
		}
		if owner := (ownedTable{table.StructName, table.Name}); names.owned[owner] == nil {
			names.owned[owner] = table
		}
		names.named[table.Name] = append(names.named[table.Name], table)
	}
	return names
}

// owner is the table an object of structName that names tableName belongs to,
// by the rule of [resolveTableReference].
func (n tableNames) owner(structName, tableName string) *Table {
	tableName = strings.TrimSpace(tableName)
	if tableName == "" {
		return n.byStruct[structName]
	}
	if table := n.byQualifiedName[tableName]; table != nil {
		return table
	}
	ref, ok := tableref.Parse(tableName)
	if !ok || ref.Qualified {
		return nil
	}
	if table := n.owned[ownedTable{structName, ref.Name}]; table != nil {
		return table
	}
	if tables := n.named[ref.Name]; len(tables) == 1 {
		return tables[0]
	}
	return nil
}

// referenced is the qualified name of the table a foreign key of current
// references, read with no target ([tablereference.Rules]). A reference no table
// answers stays as it is written.
func (n tableNames) referenced(current Table, reference string) string {
	reference = strings.TrimSpace(reference)
	ref, ok := tableref.Parse(reference)
	if !ok {
		return reference
	}
	if ref.Qualified {
		return QualifyTableName(ref.Schema, ref.Name)
	}
	tables := n.named[ref.Name]
	schemas := make([]string, len(tables))
	for i, table := range tables {
		schemas[i] = table.Schema
	}
	if found := (tablereference.Rules{}).Resolve(schemas, current.Schema, ref); found >= 0 {
		return tables[found].QualifiedName()
	}
	return reference
}
