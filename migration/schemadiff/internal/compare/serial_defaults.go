package compare

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgname"
	"ptah.run/migration/internal/generatedschema"
)

// WithOwnedSerialDefaults compares a declared SERIAL or BY DEFAULT identity
// to an existing direct nextval default that draws from its own sequence.
// Reading keeps nonstandard sequences independent so an export can reproduce
// their names and options. A shorthand declaration leaves those options
// alone and continues to use the sequence and its current counter.
func WithOwnedSerialDefaults(desired *schemamodel.Database, database *catalog.Database, dialect string, semantics identifier.Semantics) *catalog.Database {
	if !comparisonOf(dialect).SerialSequenceType || len(database.Sequences) == 0 {
		return database
	}
	sequences := make(map[objectIdentity]catalog.Sequence, len(database.Sequences))
	for _, sequence := range database.Sequences {
		sequences[serialSequenceIdentity(sequence.Schema, sequence.Name, semantics)] = sequence
	}
	for _, sequence := range desired.Sequences {
		// A separate declaration manages the sequence as a distinct object.
		delete(sequences, serialSequenceIdentity(sequence.Schema, sequence.Name, semantics))
	}
	tables := make(map[tableIdentity]schemamodel.Table, len(desired.Tables))
	for _, table := range desired.Tables {
		tables[newTableIdentity(table.Schema, table.Name, semantics)] = table
	}
	projected := *database
	projected.Tables = slices.Clone(database.Tables)
	used := make(map[objectIdentity]bool)
	for i, table := range database.Tables {
		declared, ok := tables[newTableIdentity(table.Schema, table.Name, semantics)]
		if !ok {
			continue
		}
		fields := generatedschema.FieldsForTable(desired, declared)
		projected.Tables[i].Columns = serialDefaultColumns(table, fields, semantics, sequences, used)
	}
	if len(used) == 0 {
		return database
	}
	projected.Sequences = slices.DeleteFunc(slices.Clone(database.Sequences), func(sequence catalog.Sequence) bool {
		return used[serialSequenceIdentity(sequence.Schema, sequence.Name, semantics)]
	})
	return &projected
}

func serialDefaultColumns(table catalog.Table, fields []schemamodel.Field, semantics identifier.Semantics, sequences map[objectIdentity]catalog.Sequence, used map[objectIdentity]bool) []catalog.Column {
	var columns []catalog.Column
	for i, column := range table.Columns {
		if column.DefaultSequence == "" || column.ColumnDefault == nil {
			continue
		}
		identity := serialSequenceIdentity(column.DefaultSequenceSchema, column.DefaultSequence, semantics)
		sequence, ok := sequences[identity]
		if !ok || !sequenceOwnedBy(sequence, table, column.Name, semantics) || !declaresSerialDefault(fields, column.Name, semantics) {
			continue
		}
		if _, direct := pgname.NextvalSequence(*column.ColumnDefault); !direct {
			continue
		}
		column.OwnedSequence = sequence.Name
		column.OwnedSequenceType = sequence.DataType
		column.IsAutoIncrement = true
		column.DefaultSequenceSchema, column.DefaultSequence = "", ""
		if columns == nil {
			columns = slices.Clone(table.Columns)
		}
		columns[i] = column
		used[identity] = true
	}
	if columns == nil {
		return table.Columns
	}
	return columns
}

func declaresSerialDefault(fields []schemamodel.Field, column string, semantics identifier.Semantics) bool {
	key := semantics.ColumnIdentityKey(column)
	return slices.ContainsFunc(fields, func(field schemamodel.Field) bool {
		return semantics.ColumnIdentityKey(field.Name) == key && !field.DefaultSet && field.Default == "" && field.DefaultExpr == "" &&
			(declaresColumnSequence(field) || canonicalIdentity(field.IdentityGeneration) == "BY_DEFAULT")
	})
}

func serialSequenceIdentity(schema, name string, semantics identifier.Semantics) objectIdentity {
	return newObjectIdentity(objectidentity.KindSequence, schema, name, semantics)
}
