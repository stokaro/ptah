package chsql

import (
	"ptah.run/dialect/clickhouse/chschema"
)

// ChangedInner returns the clauses in which declared differs from the storage
// of the inner table current records, by the rules [Changed] compares two
// tables with, the server's replica defaults of the inner table included. A
// nil Inner of current stands for [chschema.DefaultInnerStorage].
func ChangedInner(current *chschema.ObservedViewStorage, declared chschema.InnerStorage) []Clause {
	return Changed(innerTable(current), declared.Table())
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
