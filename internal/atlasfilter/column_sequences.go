package atlasfilter

import (
	"cmp"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/columnsequence"
	"ptah.run/internal/pgname"
	"ptah.run/internal/tableref"
)

// A sequence that is part of a column -- the one a serial or identity column
// creates -- is not a sequence either side describes: the column creates it.
// A grant on it is still a grant on a sequence, and it follows the column. So
// under a selection it stays where its table stays and leaves where its table
// or its column leaves. A selector can also name the sequence itself, under
// type sequence, and then the grant on it stays or leaves on its own.
//
// Each side answers which column a sequence belongs to with the facts it has.
// A database read carries the owner in [catalog.Column.OwnedSequence]. A
// desired schema answers with the name PostgreSQL gives the sequence when it
// creates the column, [columnsequence.Declared]. Without either answer, a
// grant on such a sequence named an object neither side holds: an include
// selection dropped it from both sides, and an exclusion kept it beside the
// table it excluded.

// sequenceIdentity is the identity of a sequence in schema, the blank schema
// meaning the default one.
func (s *scopeSelection) sequenceIdentity(schema, name string) tableIdentity {
	return exactIdentities.SchemaScopedParts(objectidentity.KindSequence, s.effectiveSchema(schema), name).Key()
}

// databaseColumnSequences collects the sequences that are part of a column of
// tables and survive the selection: every one of a kept table, and one a
// selector names.
func (s *scopeSelection) databaseColumnSequences(
	tables []catalog.Table,
	keptTables map[tableIdentity]struct{},
) map[tableIdentity]struct{} {
	kept := make(map[tableIdentity]struct{})
	for _, table := range tables {
		for _, column := range table.Columns {
			if column.OwnedSequence == "" {
				continue
			}
			named := s.selected(typeList("sequence"), table.Schema, column.OwnedSequence)
			if named || s.tableKept(keptTables, table.Schema, table.Name) {
				kept[s.sequenceIdentity(table.Schema, column.OwnedSequence)] = struct{}{}
			}
		}
	}
	return kept
}

// generatedColumnSequences is [scopeSelection.databaseColumnSequences] for a
// desired schema, whose fields name no sequence: each is the one PostgreSQL
// creates for the field.
func (s *scopeSelection) generatedColumnSequences(db, out *schemamodel.Database) map[tableIdentity]struct{} {
	tables := generatedTableByStruct(db.Tables)
	keptByStruct := generatedTableByStruct(out.Tables)
	kept := make(map[tableIdentity]struct{})
	for _, field := range db.Fields {
		table, ok := tables[field.StructName]
		if !ok {
			continue
		}
		name, ok := columnsequence.Declared(table.Name, field)
		if !ok {
			continue
		}
		named := s.selected(typeList("sequence"), table.Schema, name)
		_, tableKept := keptByStruct[field.StructName]
		if named || tableKept {
			kept[s.sequenceIdentity(table.Schema, name)] = struct{}{}
		}
	}
	return kept
}

// columnSequenceKept answers whether the sequence a grant names, written
// `schema.name` or `name`, is a column's sequence the selection kept.
func (s *scopeSelection) columnSequenceKept(kept map[tableIdentity]struct{}, schema, name string) bool {
	_, ok := kept[s.sequenceIdentity(schema, name)]
	return ok
}

// excludeColumnSequences records as excluded each sequence that is part of a
// column of tables whose table or column an exclusion removed, or that a
// selector names. tables is the read before the exclusion, since an excluded
// table takes its columns with it.
//
// The selector is asked for every such sequence, so one that names a sequence
// is reported as matched even where its table left anyway.
func (s *exclusionState) excludeColumnSequences(tables []catalog.Table) {
	for _, table := range tables {
		for _, column := range table.Columns {
			if column.OwnedSequence == "" {
				continue
			}
			named := s.matches("sequence", s.nameCandidates(table.Schema, column.OwnedSequence)...)
			if named || s.tableExcluded(table.Schema, table.Name) ||
				s.anyColumnExcluded(table.Schema, table.Name, []string{column.Name}) {
				s.excludeSequence(table.Schema, column.OwnedSequence)
			}
		}
	}
}

// markExcludedSequences marks each column of tables, which are this run's own copies, whose
// sequence a selector names ([catalog.Column.OwnedSequenceExcluded]). The table and the column
// stay in the run, and the comparison changes the type of a serial column's sequence with the
// column, so it has to be told that this one is not part of the run.
func (s *exclusionState) markExcludedSequences(tables []catalog.Table, sequences []catalog.Sequence) {
	standalone := make(map[tableIdentity]catalog.Sequence)
	for _, sequence := range sequences {
		schema := s.effectiveSchema(sequence.Schema)
		if key, ok := sequenceIdentityKey(schema, sequence.Name); ok && s.sequenceExcluded(schema, sequence.Name) {
			standalone[key] = sequence
		}
	}
	for i := range tables {
		for j := range tables[i].Columns {
			column := &tables[i].Columns[j]
			if column.OwnedSequence != "" {
				column.OwnedSequenceExcluded = s.sequenceExcluded(tables[i].Schema, column.OwnedSequence) || column.OwnedSequenceExcluded
				continue
			}
			s.markExcludedOwnedDefault(tables[i], column, standalone)
		}
	}
}

// The standalone sequence disappears from the filtered catalog. Preserve the
// proven ownership of a direct default so a SERIAL declaration keeps using it.
func (s *exclusionState) markExcludedOwnedDefault(table catalog.Table, column *catalog.Column, sequences map[tableIdentity]catalog.Sequence) {
	if column.DefaultSequence == "" || column.ColumnDefault == nil {
		return
	}
	key, _ := sequenceIdentityKey(s.effectiveSchema(column.DefaultSequenceSchema), column.DefaultSequence)
	sequence, found := sequences[key]
	owner, owned := tableref.ParseColumn(sequence.OwnedBy)
	if !found || !owned || s.names.key(owner.Table) != s.names.key(table.Name) || s.names.key(owner.Column) != s.names.key(column.Name) ||
		s.effectiveSchema(cmp.Or(owner.Schema, sequence.Schema)) != s.effectiveSchema(table.Schema) {
		return
	}
	if _, direct := pgname.NextvalSequence(*column.ColumnDefault); !direct {
		return
	}
	column.OwnedSequence = sequence.Name
	column.OwnedSequenceType = sequence.DataType
	column.OwnedSequenceExcluded = true
	column.IsAutoIncrement = true
	column.DefaultSequenceSchema, column.DefaultSequence = "", ""
}

// excludeGeneratedColumnSequences is [exclusionState.excludeColumnSequences]
// for a desired schema, before its exclusion.
func (s *exclusionState) excludeGeneratedColumnSequences(tables []schemamodel.Table, fields []schemamodel.Field) {
	byStruct := generatedTableByStruct(tables)
	for _, field := range fields {
		table, ok := byStruct[field.StructName]
		if !ok {
			continue
		}
		name, ok := columnsequence.Declared(table.Name, field)
		if !ok {
			continue
		}
		named := s.matches("sequence", s.nameCandidates(table.Schema, name)...)
		if named || s.tableExcluded(table.Schema, table.Name) ||
			s.anyColumnExcluded(table.Schema, table.Name, []string{field.Name}) {
			s.excludeSequence(table.Schema, name)
		}
	}
}

// generatedSequenceKeyExcluded answers whether the sequence a desired grant
// names, written `schema.name` or `name`, was excluded: a sequence of its own,
// or one that is part of a column.
func generatedSequenceKeyExcluded(s *exclusionState, sequence string) bool {
	written := s.names.relation(sequence)
	return s.sequenceExcluded(written.Schema, written.Name)
}

// ownerExcluded answers whether the table or the column a sequence is OWNED BY
// was excluded. The include side keeps such a sequence with its table
// ([sequenceOwnerTable]), so the exclusion takes it with its table: without
// that, `--exclude items` planned a DROP SEQUENCE for a sequence OWNED BY
// items, which `--include other` leaves alone.
func (s *exclusionState) ownerExcluded(sequenceSchema, ownedBy string) bool {
	owner, ok := tableref.ParseColumn(ownedBy)
	if !ok {
		return false
	}
	schema := cmp.Or(owner.Schema, sequenceSchema)
	return s.tableExcluded(schema, owner.Table) || s.anyColumnExcluded(schema, owner.Table, []string{owner.Column})
}
