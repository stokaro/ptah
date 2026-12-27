package catalog

// UnmodeledObject records an object or setting the reader cannot describe
// fully, such as a MySQL event, or the whole kind when a read could not list
// its objects. A report names these gaps in what it compared.
type UnmodeledObject struct {
	// Kind names the kind with a singular noun, such as "event".
	Kind string `json:"kind"`
	// Schema is the database the object is in, on a read of a whole server. It
	// is empty on a read of one database.
	Schema string `json:"schema,omitempty"`
	// Name names the object. It is empty on a record of every object of Kind in
	// Schema, which is the honest answer when the read could not list them.
	Name string `json:"name,omitempty"`
	// Table names the table in Schema the object is a property of, such as a
	// MySQL table's partitioning. A selection that leaves the table out leaves
	// the object out with it. It is empty on an object of its own, which a
	// selection names by Kind and Name.
	Table string `json:"table,omitempty"`
	// PropertyOf is the kind of the object Name, in the word a selection uses
	// for it, such as "sequence", on a record of a property of that object
	// which Ptah does not model. A selection that leaves the object out leaves
	// the record out with it. It is empty on a record of an object of its own,
	// and on a property of a table, which names Table.
	PropertyOf string `json:"property_of,omitempty"`
	// Reason says why nothing compares the object, in the reader's words: one
	// line, which a report prints after its name.
	Reason string `json:"reason"`
	// DefinitionIncomplete means the object remains in the catalog for
	// comparison, but its captured definition cannot recreate it.
	DefinitionIncomplete bool `json:"-"`
}
