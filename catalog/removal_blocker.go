package catalog

// RemovalBlocker records an object outside the model that names a table and
// blocks its removal, as a read found it, such as a Spanner change stream that
// names the table in its FOR clause. The database refuses to drop the table
// while the object names it, and refuses to drop each column the object
// names. A blocker that names no column blocks the removal of no column.
//
// Nothing compares a blocker and no document records one: the planning service
// of the table's engine reads it to refuse a plan that drops what it blocks,
// before a statement runs.
//
// A foreign key in a schema a SQL Server read leaves out that references a
// table the read covers is one too, of kind [RemovalBlockerForeignKey]: the
// server refuses to drop the table while it stands, and the key over its
// columns.
type RemovalBlocker struct {
	// Schema and Table name the table the object names, as the read spelled
	// them.
	Schema string `json:"schema"`
	Table  string `json:"table"`
	// Kind says what the object is, as a lowercase token such as
	// change_stream or [RemovalBlockerForeignKey].
	Kind string `json:"kind"`
	// Name is the object's name, as the engine spells it.
	Name string `json:"name"`
	// Columns are the table's columns the object names, each once; empty when
	// it names the table as a whole.
	Columns []string `json:"columns,omitempty"`
	// Key is the name of the key or the unique index of the table the object
	// binds to, which the database refuses to drop while the object stands:
	// for a [RemovalBlockerForeignKey], the primary key, unique constraint or
	// unique index the foreign key references. Empty when the object binds to
	// none.
	Key string `json:"key,omitempty"`
}

// RemovalBlockerForeignKey is the [RemovalBlocker.Kind] of a foreign key in a
// schema the read leaves out that references the table. Its Name is the
// foreign key's name qualified by its schema, its Columns are the referenced
// columns in key order, and its Key is the key or unique index it references.
// Measured on SQL Server 2025, the server refuses to drop that key with error
// 3725, and the table with error 3726, while the foreign key stands.
const RemovalBlockerForeignKey = "foreign_key"
