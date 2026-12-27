package catalog

// ColumnDependent records an object a read found that reads columns of a
// table, where nothing else in the description says it does, and that the
// database keeps standing while a change of those columns would alter what it
// reads. On SQL Server these are statistics made with CREATE STATISTICS, and
// views and functions created WITH SCHEMABINDING: the server refuses an ALTER
// COLUMN of a column one of them reads with Msg 5074. On PostgreSQL they are
// policies and triggers, whose text does not say which of its names is a column.
//
// Nothing compares a dependent and no document records one: the planner of
// the table's engine reads it to refuse a column change the database would
// refuse, before a statement runs.
type ColumnDependent struct {
	// Schema and Table name the table whose columns the object reads, as the
	// read spelled them.
	Schema string `json:"schema"`
	Table  string `json:"table"`
	// Kind says what the object is.
	Kind ColumnDependentKind `json:"kind"`
	// Name is the object's name as the engine spells it: a statistics name,
	// or a view's or function's name qualified by its schema.
	Name string `json:"name"`
	// Host is the table a policy or a trigger belongs to, qualified by its schema
	// as the read qualifies it, which may be another one than Table. Empty for
	// an object that belongs to no table.
	Host string `json:"host,omitempty"`
	// Columns are the table's columns the object reads, each once.
	Columns []string `json:"columns"`
}

// ColumnDependentKind says what a [ColumnDependent] is.
type ColumnDependentKind string

const (
	// ColumnDependentStatistics is a statistics object made with CREATE
	// STATISTICS. One the server creates on its own, or for an index, is not
	// recorded: the index is described, and an automatic one is dropped with
	// the change.
	ColumnDependentStatistics ColumnDependentKind = "statistics"
	// ColumnDependentStatisticsFilter is a statistics object made with CREATE
	// STATISTICS ... WHERE, and its columns are the ones the WHERE reads. The
	// key columns of the same object are a [ColumnDependentStatistics].
	ColumnDependentStatisticsFilter ColumnDependentKind = "filtered statistics"
	// ColumnDependentIndex is an index of a kind the description leaves out, such
	// as a SQL Server columnstore, XML or spatial index.
	ColumnDependentIndex ColumnDependentKind = "index"
	// ColumnDependentSchemaBoundView is a view created WITH SCHEMABINDING
	// that reads the columns.
	ColumnDependentSchemaBoundView ColumnDependentKind = "schema-bound view"
	// ColumnDependentSchemaBoundFunction is a scalar or table-valued function
	// created WITH SCHEMABINDING that reads the columns.
	ColumnDependentSchemaBoundFunction ColumnDependentKind = "schema-bound function"
	// ColumnDependentPolicy is a PostgreSQL row security policy whose conditions
	// read the columns.
	ColumnDependentPolicy ColumnDependentKind = "policy"
	// ColumnDependentTrigger is a PostgreSQL trigger whose UPDATE OF list or WHEN
	// condition names the columns.
	ColumnDependentTrigger ColumnDependentKind = "trigger"
)
