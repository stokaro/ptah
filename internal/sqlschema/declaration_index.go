package sqlschema

import (
	"maps"

	"ptah.run/core/ast"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgnamespace"
)

// declarationIndex belongs to one conversion. Slice offsets survive appends.
// A lookup that needs case folding or inherited columns falls back to the
// normal resolver. A removal invalidates offsets, so rebuild on the next use.
type declarationIndex struct {
	tables                 map[string]int
	structs                map[string]bool
	columns                map[string][]int
	tableCount, fieldCount int
	names                  map[string]*schemaNames
}

func (ix *declarationIndex) extend(db *schemamodel.Database) {
	if ix.tables == nil {
		ix.tables = make(map[string]int)
		ix.structs = make(map[string]bool)
		ix.columns = make(map[string][]int)
	}
	for ; ix.tableCount < len(db.Tables); ix.tableCount++ {
		t := &db.Tables[ix.tableCount]
		if _, exists := ix.tables[t.QualifiedName()]; !exists {
			ix.tables[t.QualifiedName()] = ix.tableCount
		}
		ix.structs[t.StructName] = true
	}
	for ; ix.fieldCount < len(db.Fields); ix.fieldCount++ {
		key := db.Fields[ix.fieldCount].StructName
		ix.columns[key] = append(ix.columns[key], ix.fieldCount)
	}
}

func (ix *declarationIndex) after(stmt ast.Node) {
	switch stmt.(type) {
	case *ast.CreateTableNode, *ast.IndexNode:
	case *ast.AlterTableNode:
		ix.names = nil
	default:
		*ix = declarationIndex{}
	}
}

func (d *Document) exactTable(db *schemamodel.Database, name string) *schemamodel.Table {
	d.declarations.extend(db)
	if i, ok := d.declarations.tables[name]; ok {
		return &db.Tables[i]
	}
	return nil
}

func (d *Document) alterTarget(db *schemamodel.Database, written, dialect string) (alterTarget, bool) {
	if d.base == nil {
		if table := d.exactTable(db, normalizeSQLTableReference(dialect, written)); table != nil {
			return alterTarget{written: written, qualified: table.QualifiedName(), table: table, structName: table.StructName, databases: []*schemamodel.Database{db}, sourcePlatform: dialect, document: d}, true
		}
	}
	return findAlterTarget(db, d.base, written, dialect)
}

func (d *Document) fieldPositions(db *schemamodel.Database, structName string) []int {
	d.declarations.extend(db)
	return d.declarations.columns[structName]
}

func (t alterTarget) fields() []*schemamodel.Field {
	if t.document != nil && len(t.databases) == 1 {
		db := t.databases[0]
		positions := t.document.fieldPositions(db, t.structName)
		fields := make([]*schemamodel.Field, 0, len(positions))
		for _, i := range positions {
			fields = append(fields, &db.Fields[i])
		}
		return fields
	}
	var fields []*schemamodel.Field
	for i := len(t.databases) - 1; i >= 0; i-- {
		db := t.databases[i]
		for j := range db.Fields {
			if db.Fields[j].StructName == t.structName {
				fields = append(fields, &db.Fields[j])
			}
		}
	}
	return fields
}

func (d *Document) keyColumns(db *schemamodel.Database, table schemamodel.Table) []string {
	if d.base == nil {
		positions := d.fieldPositions(db, table.StructName)
		if len(positions) > 0 {
			names := make([]string, 0, len(positions))
			for _, i := range positions {
				names = append(names, db.Fields[i].Name)
			}
			return names
		}
	}
	return keyableColumns(declaringDatabases(db, d.base), table)
}

// schemaNames accumulates claims in table creation order. The unprocessed
// suffix contains whole tables and their fields. ALTER and DROP invalidate
// the names, so renames and removals cannot leave stale claims.
type schemaNames struct {
	constraints, relations        pgnamespace.Names
	tables, fields, keys, indexes int
}

func (ix *declarationIndex) earlierNames(db, base *schemamodel.Database, table schemamodel.Table, created createdRange, dialect string) *schemaNames {
	if ix.names == nil {
		ix.names = make(map[string]*schemaNames)
	}
	schema := table.Schema
	names := ix.names[schema]
	if names == nil {
		names = &schemaNames{constraints: make(pgnamespace.Names), relations: make(pgnamespace.Names)}
		ix.names[schema] = names
	} else {
		base = nil
	}
	added := *db
	added.Tables = db.Tables[names.tables : len(db.Tables)-1]
	added.Fields = db.Fields[names.fields:created.fields]
	added.Constraints = db.Constraints[names.keys:created.constraints]
	added.Indexes = db.Indexes[names.indexes:]
	prior := []*schemamodel.Database{&added, base}
	maps.Copy(names.constraints, constraintNamesInSchema(prior, schema))
	maps.Copy(names.relations, pgnamespace.RelationNames(prior, schema))
	names.tables, names.fields, names.keys, names.indexes = len(db.Tables)-1, created.fields, created.constraints, len(db.Indexes)
	if namesConstraintsForTheServer(dialect) {
		claimNamesBesideChecks(names.constraints, prior, schema, dialect)
		claimColumnCheckNames(names.constraints, prior, schema, dialect)
	}
	return names
}
