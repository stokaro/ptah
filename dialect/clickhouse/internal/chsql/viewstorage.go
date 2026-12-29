package chsql

import (
	"cmp"

	"ptah.run/dialect/clickhouse/chschema"
)

// Columns is the list of columns a materialized view states in front of its
// engine.
const Columns Clause = "the column list"

// ChangedInner returns the clauses in which declared differs from the storage
// of the inner table current records, by the rules [Changed] compares two
// tables with, the server's replica defaults of the inner table included. A
// nil Inner of current stands for [chschema.DefaultInnerStorage].
//
// A declaration without a column list agrees with a view whose observation
// holds none, which is one whose query gives the columns it stores. One with a
// list agrees with a view that stores the same columns by [sameColumnList],
// whether or not the query gives them.
func ChangedInner(current *chschema.ObservedViewStorage, declared chschema.InnerStorage) []Clause {
	stated, stored := "", ""
	if current != nil && current.Inner != nil {
		stated = current.Inner.Columns
		stored = cmp.Or(current.StoredColumns, stated)
	}
	changed := Changed(innerTable(current), declared.Table())
	if declared.Columns == "" && stated != "" || declared.Columns != "" && !sameColumnList(declared.Columns, stored) {
		return append([]Clause{Columns}, changed...)
	}
	return changed
}

// DeclaredViewStorage is the declaration that creates the view again with the
// storage observed records: the target as observed, or every clause of the
// inner table's storage with the engine [DeclaredEngine] writes, so a view
// applies to a Replicated database on every supported line. An invalid
// observation returns a schemaext.InvalidModelError.
func DeclaredViewStorage(observed *chschema.ObservedViewStorage) (*chschema.DesiredViewStorage, error) {
	declared, err := observed.Desired()
	if err != nil || declared.Inner == nil {
		return declared, err
	}
	declared.Inner.Engine = DeclaredEngine(innerTable(observed))
	return declared, nil
}

// innerTable is the inner table of the view storage describes, as the
// observation of a table.
func innerTable(storage *chschema.ObservedViewStorage) *chschema.ObservedTable {
	if storage == nil || storage.Inner == nil {
		return chschema.DefaultInnerStorage().Table()
	}
	table := storage.Inner.Table()
	table.ReplicaDefaults = storage.ReplicaDefaults
	return table
}

// SameColumnList compares the names and types of two view column lists.
func SameColumnList(a, b string) bool { return sameColumnList(a, b) }
