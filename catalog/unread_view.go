package catalog

// UnreadView records a view a read found and holds no definition of, with the
// reason the reader gave: SQL Server answers none for a view created WITH
// ENCRYPTION, or for one the connection holds no VIEW DEFINITION on. The view
// exists, so its absence from [Database.Views] is not the absence of a view.
// A read holding one fails closed, as [Database.UnreadViews] says; a
// selection can leave it out, as it leaves out any view.
type UnreadView struct {
	// Schema is the schema the view is defined in, as the server names it,
	// the default schema included.
	Schema string `json:"schema"`
	// ReadSchema is the schema in the spelling the read gives its other
	// objects ([View.Schema]): Schema, or empty where the read leaves the
	// default schema out of the names it writes. A report that names the view
	// beside views the read did resolve uses it ([UnreadView.ReadName]), so
	// one view is not spelled two ways in one answer.
	ReadSchema string `json:"read_schema,omitempty"`
	// Name is the view's name.
	Name string `json:"name"`
	// Reason says why the read holds no definition, in the reader's words:
	// one clause, which a report prints after the view's name.
	Reason string `json:"reason"`
	// Reads are the table columns the view reads, as the server's dependency
	// records name them, where ReadsKnown is set. A rule that asks what reads a
	// column, such as the migration linter's check of a dropped column, takes
	// the view's readers from here, since the body is not there to resolve.
	Reads []UnreadViewRead `json:"reads,omitempty"`
	// ReadsKnown reports whether Reads is the whole of what the view reads.
	// False where the server's records could not say: for a view the
	// connection lacks VIEW DEFINITION on, which the server answers with no
	// records, for one that reads through a synonym or another view, and for
	// one that reads a column gone from its table. A rule that needs the
	// view's readers then says it cannot judge the view rather than treat it
	// as one that reads nothing.
	ReadsKnown bool `json:"reads_known,omitempty"`
}

// UnreadViewRead is one table column an [UnreadView] reads.
type UnreadViewRead struct {
	// Schema and Table name the table, as the read spells its tables.
	Schema string `json:"schema,omitempty"`
	Table  string `json:"table"`
	// Column is the column the view reads.
	Column string `json:"column"`
}

// QualifiedName returns schema.view when Schema is set, or Name otherwise.
func (v UnreadView) QualifiedName() string {
	return QualifyTableName(v.Schema, v.Name)
}

// ReadName is the view's name in the spelling the read gives the views it
// resolved: ReadSchema and Name.
func (v UnreadView) ReadName() string {
	return QualifyTableName(v.ReadSchema, v.Name)
}
