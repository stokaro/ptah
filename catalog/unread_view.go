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
	// ReadsKnown reports whether the server answered the view's dependency
	// records. False where it could not, such as for a view the connection
	// lacks VIEW DEFINITION on, or one that reads a column gone from its
	// table; a rule that needs the view's readers then says it cannot judge
	// the view rather than treat it as one that reads nothing.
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
