package chsql

import (
	"cmp"
	"slices"

	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chtype"
)

// ColumnList is the list of columns a materialized view states in front of its
// engine.
const ColumnList Clause = "the column list"

// ChangedInner returns the clauses in which declared differs from the storage
// of the inner table current records, by the rules [Changed] compares two
// tables with, the server's replica defaults of the inner table included. A
// nil Inner of current stands for [chschema.DefaultInnerStorage].
//
// A declaration without a column list agrees with a view whose query gives its
// columns. One with a list agrees with a view that stores the same columns by
// [sameColumnList], whether or not the query gives them.
func ChangedInner(current *chschema.ObservedViewStorage, declared chschema.InnerStorage) []Clause {
	stated, stored := "", ""
	if current != nil && current.Inner != nil {
		stated = current.Inner.Columns
		stored = cmp.Or(current.StoredColumns, stated)
	}
	changed := Changed(innerTable(current), declared.Table())
	if declared.Columns == "" && stated != "" || declared.Columns != "" && !sameColumnList(declared.Columns, stored) {
		return append([]Clause{ColumnList}, changed...)
	}
	return changed
}

// sameColumnList reports whether two column lists state the same elements in
// the same order. A name compares by the name it spells, with its case, and
// what follows it as [chtype.Canonical] writes it, so a type written as an
// alias, such as INT, is the one the server stores for it.
func sameColumnList(a, b string) bool {
	return slices.EqualFunc(splitList(a, significant(a)), splitList(b, significant(b)), func(x, y listItem) bool {
		return sameColumnElement(x.text, y.text)
	})
}

func sameColumnElement(a, b string) bool {
	if SameExpression(a, b) {
		return true
	}
	nameA, restA := columnName(a)
	nameB, restB := columnName(b)
	return nameA != "" && nameA == nameB && chtype.Canonical(restA) == chtype.Canonical(restB)
}

// columnName splits an element of a column list into the name it opens with, as
// the name it spells, and the rest. The name is empty for an element of one
// token or none.
func columnName(element string) (name, rest string) {
	tokens := significant(element)
	if len(tokens) < 2 {
		return "", element
	}
	return expressionTokens(tokens[0].Value)[0], element[tokens[1].Start:]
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
