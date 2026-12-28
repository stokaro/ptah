package catalog

// DependencyKind is the kind of object a [DependencyObject] names.
type DependencyKind string

const (
	// DependencyTable is a table. As the dependent side of an edge it stands
	// for the objects the table holds as well: its columns, defaults,
	// constraints, indexes, row-level security policies and triggers.
	DependencyTable DependencyKind = "table"
	// DependencyFunction is a routine. [DependencyObject.Arguments] tells
	// its overloads apart.
	DependencyFunction DependencyKind = "function"
	// DependencyType is a user-defined type: an enum, a domain, a composite
	// type or a range type. As the dependent side of an edge a domain stands
	// for its constraints as well.
	DependencyType DependencyKind = "type"
	// DependencySequence is a sequence.
	DependencySequence DependencyKind = "sequence"
	// DependencyExtension supplies members a retained definition uses.
	DependencyExtension DependencyKind = "extension"
)

// DependencyObject names an object on one side of a dependency the database
// records. Schema follows the convention of the [Database] that holds the
// edge: it is the schema the read records for objects of that schema
// elsewhere, so it is empty where the read leaves the schema of its tables
// and functions empty.
type DependencyObject struct {
	Kind   DependencyKind `json:"kind"`
	Schema string         `json:"schema,omitempty"`
	Name   string         `json:"name"`
	// Arguments are the identity arguments of a routine, spelled as
	// [Function.IdentityArguments] spells them. They are empty for every
	// other kind.
	Arguments string `json:"arguments,omitempty"`
}
