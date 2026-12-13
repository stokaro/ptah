package catalog

// UnreadView records a view a read found and holds no definition of, with the
// reason the reader gave: SQL Server answers none for a view created WITH
// ENCRYPTION, or for one the connection holds no VIEW DEFINITION on. The view
// exists, so its absence from [Database.Views] is not the absence of a view.
// A comparison refuses a read that still holds one after the run's selection,
// since it can neither tell whether the view matches a declaration nor
// replace it; a selection can leave it out, as it leaves out any view.
type UnreadView struct {
	// Schema is the schema the view is defined in, as the read names it.
	Schema string `json:"schema"`
	// Name is the view's name.
	Name string `json:"name"`
	// Reason says why the read holds no definition, in the reader's words:
	// one clause, which a report prints after the view's name.
	Reason string `json:"reason"`
}

// QualifiedName returns schema.view when Schema is set, or Name otherwise.
func (v UnreadView) QualifiedName() string {
	return QualifyTableName(v.Schema, v.Name)
}
