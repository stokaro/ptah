// Package schemadoc renders a declared schema as one self-contained HTML
// document.
//
// Self-contained is the constraint everything else follows from: no stylesheet,
// font, script or image is fetched when the page is opened. That makes the
// document shareable by copying, attachable to a review, readable on a machine
// with no network, and it means looking at a schema never sends the schema
// anywhere (stokaro/ptah#1862).
//
// The diagram is drawn here rather than delegated for the same reason. Mermaid
// would be a megabyte of JavaScript inside the binary, and Graphviz would be an
// external program a document quietly depends on -- a document that is only
// complete when a tool happens to be installed is not one.
package schemadoc

import (
	"sort"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/declaredenum"
	"ptah.run/internal/schemaexport"
	"ptah.run/internal/schemaprep"
)

// document is everything the page renders, resolved once so the templates and
// the diagram read the same schema rather than each walking it their own way.
type document struct {
	Title     string
	Source    string
	Tables    []tableDoc
	Enums     []enumDoc
	Relations []relation
}

// tableDoc is one table as the page presents it.
type tableDoc struct {
	Name string
	// Anchor is the identifier of the table's section, unique in the document.
	Anchor      string
	Comment     string
	Columns     []columnDoc
	Indexes     []indexDoc
	Constraints []string
	// Change is what a comparison found about this table, or empty when the
	// caller supplied no marks or none for this name.
	Change ChangeKind
}

// columnDoc is one column, with the facts a reader looks for first.
type columnDoc struct {
	Name     string
	Type     string
	Nullable bool
	Key      string
	Default  string
	Foreign  string
	Comment  string
	// Target is the table of this document the column references, and
	// TargetAnchor the section of that table. Both are empty for a reference to
	// a table that is not in the document.
	Target       string
	TargetAnchor string
	// EnumAnchor is the section of the declared enum the column's type names,
	// or empty when it names none.
	EnumAnchor string
}

type indexDoc struct {
	Name    string
	Columns string
	Unique  bool
}

type enumDoc struct {
	Name   string
	Anchor string
	Values []string

	schema string
}

// relation is one foreign key, table to table. The diagram draws these; the
// column list names them per column.
type relation struct {
	From string
	To   string
}

// build resolves the document model from a declared schema.
func build(db *schemamodel.Database, opts Options) document {
	columnEnums := columnEnumsOf(db)
	db = declaredenum.NameColumns(db)
	selected := schemaexport.SelectTables(db, schemaexport.Options{
		IncludeTables: opts.IncludeTables,
		ExcludeTables: opts.ExcludeTables,
	})
	included := make(map[string]struct{}, len(selected))
	byStruct := make(map[string]schemamodel.Table, len(selected))
	for _, table := range selected {
		included[table.QualifiedName()] = struct{}{}
		byStruct[table.StructName] = table
	}

	fields := schemaexport.DocumentColumns(db)
	primaryKeys := primaryKeysOf(db.Tables, byStruct, fields)
	columns := make(map[string][]columnDoc, len(selected))
	var relations []relation
	anchors := newAnchors()
	tableAnchors := tableAnchorsOf(anchors, selected)
	enums, enumAnchors := enumsOf(anchors, db)
	for _, field := range fields {
		table, known := byStruct[field.StructName]
		if !known {
			continue
		}
		name := table.QualifiedName()
		col := columnOf(field, primaryKeys[name])
		if enum := columnEnums[columnIdentity{owner: field.StructName, name: field.Name}]; enum.name == field.Type {
			col.EnumAnchor = enumAnchors[enum]
		}
		col.Target = schemaexport.ResolveReferenceTable(selected, included, table, field.Foreign)
		col.TargetAnchor = tableAnchors[col.Target]
		columns[name] = append(columns[name], col)
		if col.Target != "" {
			relations = append(relations, relation{From: name, To: col.Target})
		}
	}
	for _, table := range selected {
		for _, constraint := range db.Constraints {
			if constraint.ForeignTable == "" || !schemaprep.ConstraintBelongsToTable(constraint, table) {
				continue
			}
			target := schemaexport.ResolveReferenceTable(selected, included, table, constraint.ForeignTable)
			if target != "" {
				relations = append(relations, relation{From: table.QualifiedName(), To: target})
			}
		}
	}
	doc := document{Title: opts.Title, Source: opts.Source, Relations: dedupeRelations(relations), Enums: enums}
	indexes := schemaexport.IndexesByTable(db)
	for _, table := range selected {
		doc.Tables = append(doc.Tables, tableDoc{
			Name:        table.QualifiedName(),
			Anchor:      tableAnchors[table.QualifiedName()],
			Constraints: schemaexport.DocumentConstraints(db, table),
			Comment:     table.Comment,
			Columns:     columns[table.QualifiedName()],
			Indexes:     indexDocs(indexes[table.QualifiedName()]),
			Change:      changeOf(opts.Changes, table.QualifiedName()),
		})
	}
	sort.Slice(doc.Tables, func(i, j int) bool { return doc.Tables[i].Name < doc.Tables[j].Name })
	return doc
}

// tableAnchorsOf assigns the sections of the selected tables, in the order the
// document shows them, by qualified name.
func tableAnchorsOf(anchors anchorSet, selected []schemamodel.Table) map[string]string {
	names := make([]string, 0, len(selected))
	for _, table := range selected {
		names = append(names, table.QualifiedName())
	}
	sort.Strings(names)
	assigned := make(map[string]string, len(names))
	for _, name := range names {
		if _, done := assigned[name]; !done {
			assigned[name] = anchors.assign(name)
		}
	}
	return assigned
}

// primaryKeysOf resolves each selected table's effective primary key over the
// same field set the columns are drawn from, so a table-level PRIMARY KEY marks
// its columns as a column flag would.
func primaryKeysOf(tables []schemamodel.Table, byStruct map[string]schemamodel.Table, fields []schemamodel.Field) map[string]map[string]bool {
	byTable := make(map[string][]schemamodel.Field, len(byStruct))
	for _, field := range fields {
		if table, known := byStruct[field.StructName]; known {
			byTable[table.QualifiedName()] = append(byTable[table.QualifiedName()], field)
		}
	}
	keys := make(map[string]map[string]bool, len(byStruct))
	for _, table := range byStruct {
		keys[table.QualifiedName()] = schemaexport.DocumentPrimaryKey(tables, table, byTable[table.QualifiedName()])
	}
	return keys
}

func columnOf(field schemamodel.Field, primaryKey map[string]bool) columnDoc {
	return columnDoc{
		Name:     field.Name,
		Type:     field.Type,
		Nullable: schemaexport.Nullable(field, primaryKey),
		Key:      keyOf(field, primaryKey),
		Default:  defaultOf(field),
		Foreign:  field.Foreign,
		Comment:  field.Comment,
	}
}

// keyOf names the strongest key role a column carries, because a column that is
// both primary and unique is described by the first alone.
func keyOf(field schemamodel.Field, primaryKey map[string]bool) string {
	switch {
	case primaryKey[field.Name]:
		return "primary"
	case field.Unique:
		return "unique"
	default:
		return ""
	}
}

// defaultOf reads a default that was set to an empty string as a default,
// because DefaultSet is what separates "defaults to empty" from "has none".
func defaultOf(field schemamodel.Field) string {
	if field.DefaultExpr != "" {
		return field.DefaultExpr
	}
	if field.Default != "" || field.DefaultSet {
		return field.Default
	}
	return ""
}

func indexDocs(declared []schemamodel.Index) []indexDoc {
	indexes := make([]indexDoc, 0, len(declared))
	for _, index := range declared {
		indexes = append(indexes, indexDoc{
			Name:    index.Name,
			Columns: schemaexport.DocumentIndexColumns(index),
			Unique:  index.Unique,
		})
	}
	sort.Slice(indexes, func(i, j int) bool { return indexes[i].Name < indexes[j].Name })
	return indexes
}

// enumIdentity tells apart two enums of one name in two schemas.
type enumIdentity struct{ schema, name string }

// columnIdentity names a column by the struct of its table.
type columnIdentity struct{ owner, name string }

// columnEnumsOf returns the enum each column of db is typed by. It reads the
// types as the source spells them: after the columns are typed by the bare name
// of their enum, two enums of one name are one word.
func columnEnumsOf(db *schemamodel.Database) map[columnIdentity]enumIdentity {
	declared := declaredenum.Of(db.Enums)
	enums := make(map[columnIdentity]enumIdentity)
	for _, field := range schemaexport.DocumentColumns(db) {
		if enum := declared.Named(field); enum != nil {
			enums[columnIdentity{owner: field.StructName, name: field.Name}] = enumIdentity{schema: enum.Schema, name: enum.Name}
		}
	}
	return enums
}

// enumsOf describes the declared enums and assigns their sections.
func enumsOf(anchors anchorSet, db *schemamodel.Database) ([]enumDoc, map[enumIdentity]string) {
	var enums []enumDoc
	for _, enum := range db.Enums {
		enums = append(enums, enumDoc{Name: enum.Name, Values: enum.Values, schema: enum.Schema})
	}
	sort.SliceStable(enums, func(i, j int) bool {
		if enums[i].Name != enums[j].Name {
			return enums[i].Name < enums[j].Name
		}
		return enums[i].schema < enums[j].schema
	})
	assigned := make(map[enumIdentity]string, len(enums))
	for i := range enums {
		enums[i].Anchor = anchors.assign("enum-" + enums[i].Name)
		assigned[enumIdentity{schema: enums[i].schema, name: enums[i].Name}] = enums[i].Anchor
	}
	return enums, assigned
}

func dedupeRelations(relations []relation) []relation {
	seen := make(map[relation]bool, len(relations))
	var unique []relation
	for _, r := range relations {
		if seen[r] {
			continue
		}
		seen[r] = true
		unique = append(unique, r)
	}
	sort.Slice(unique, func(i, j int) bool {
		if unique[i].From != unique[j].From {
			return unique[i].From < unique[j].From
		}
		return unique[i].To < unique[j].To
	})
	return unique
}

// changeOf reads the mark for one table, dropping a value this package does not
// know. An unrecognized mark renders as no mark rather than as a default one:
// showing a table as removed because a caller misspelled "modified" would be a
// worse answer than showing it unmarked.
//
// This is the only place a mark is checked. The renderers below it ask whether
// the field is set, not whether it is known, so there is one answer to "is this
// a mark" rather than three that agree until one of them is edited -- and a
// test that removes this check reddens, which it could not do while the
// renderers repeated it.
func changeOf(changes map[string]ChangeKind, table string) ChangeKind {
	kind := changes[table]
	if !kind.valid() {
		return ""
	}
	return kind
}
