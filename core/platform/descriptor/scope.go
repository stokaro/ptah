package descriptor

import (
	"fmt"
	"slices"
	"strings"
)

// Schemas states what a schema is on an engine and how a database URL
// selects one. The zero value is an engine whose schema boundary has not been
// measured: a URL limits a run to nothing, and a run describes the schema the
// connection works in.
type Schemas struct {
	// Selection is how a database URL limits a run to one schema.
	Selection SchemaSelection `json:"selection,omitempty"`
	// Implicit reports that an object a desired state declares without a
	// schema belongs to DefaultSchema when no database URL names one. It is
	// false where only the connection can name that schema, and where the
	// rule has not been measured. It requires DefaultSchema.
	Implicit bool `json:"implicit,omitempty"`
	// BareReferenceInSessionSchema reports that the server reads a table a
	// foreign key references without a schema, as in REFERENCES u, along the
	// session's search path, whichever schema holds the referencing table:
	// SQL Server in the user's default schema and then in dbo, the PostgreSQL
	// family through the search path. A plan then writes such a reference
	// without a schema, as declared, and a comparison reads it in the first
	// schema of the connection's search path that declares the table. A
	// reference that names a schema keeps it. False where the server reads it
	// in the referencing table's own schema, and where that has not been
	// measured: a plan resolves the reference against the declared tables,
	// the referencing table's schema first.
	BareReferenceInSessionSchema bool `json:"bare_reference_in_session_schema,omitempty"`
	// UnscopedReadOmitsDefaultSchema reports that a read no schema list
	// scopes writes a table of DefaultSchema without its schema, and every
	// other table with one, so a table such a read names without a schema is
	// in DefaultSchema. A statement that restores what the database holds,
	// or looks it up, then names DefaultSchema again for a table other than
	// its own, since the server resolves a bare name in the session's
	// default schema first. False where the read leaves out the schema the
	// connection works in, which need not be DefaultSchema, and where that
	// has not been measured.
	UnscopedReadOmitsDefaultSchema bool `json:"unscoped_read_omits_default_schema,omitempty"`
	// ConnectedDatabaseOnly reports that a schema is a database of the server
	// and a run reaches the one the connection selected, with no URL that
	// reaches a wider scope. A document that puts anything in another database
	// is refused, since the read cannot find it there and the plan creates no
	// database. It excludes SchemaSelectionDatabase, whose URL can name a whole
	// server.
	ConnectedDatabaseOnly bool `json:"connected_database_only,omitempty"`
	// StoredViewBodyNamesDatabase reports that the server stores a view body
	// with each relation of the view's own database qualified by that
	// database. A read of one database takes that qualifier off, so the body
	// reads the same whichever database holds the view, and a plan written
	// from it runs on another database. A comparison takes the same qualifier
	// off the declared body and off the held one before reading them against
	// each other, so a read of the whole server, which keeps it, compares the
	// same way.
	StoredViewBodyNamesDatabase bool `json:"stored_view_body_names_database,omitempty"`
	// MoveTable is the statement that moves a table to another schema and
	// keeps its rows, with {table} standing for the table's qualified name,
	// {schema} for the schema it moves to and {name} for the table's own
	// name. A planner refuses a plan that drops a table and creates one of
	// the same name in another schema, and the refusal names this statement.
	// Empty where the engine has no such statement or it was not measured.
	MoveTable string `json:"move_table,omitempty"`
	// RenameTable is the statement that renames a table in its schema and
	// keeps its rows, with {table} standing for the table's qualified name and
	// {name} for its new own name. A planner refuses a plan that drops a table
	// and creates one in the same schema whose name differs from it only in
	// case, and the refusal names this statement. Empty where the engine has
	// no such statement or it was not measured.
	RenameTable string `json:"rename_table,omitempty"`
	// RenameColumn is the statement that renames a column and keeps its
	// values, with {table} standing for the table's qualified name, {column}
	// for the column's name and {name} for its new name. A planner refuses a
	// plan that drops a column and adds one to the same table whose name
	// differs from it only in case, and the refusal names this statement.
	// Empty where the engine has no such statement or it was not measured.
	RenameColumn string `json:"rename_column,omitempty"`
}

// SchemaSelection is how a database URL limits a run to one schema.
type SchemaSelection string

const (
	// SchemaSelectionSearchPath is an engine whose schemas are namespaces
	// inside one database, PostgreSQL's model: the URL's search_path query
	// parameter names the schema a run is limited to, and a URL without one
	// leaves the run at realm scope, every schema of the database. A
	// database is not a schema there, so it is created and listed through
	// the server's database catalog.
	SchemaSelectionSearchPath SchemaSelection = "search-path"
	// SchemaSelectionDatabase is an engine whose schemas are the databases
	// of a server, MySQL's model: the database a URL names is the schema a
	// run is limited to, and a URL naming none is the whole server.
	SchemaSelectionDatabase SchemaSelection = "database"
	// SchemaSelectionSingle is an engine with one namespace, DefaultSchema:
	// every URL limits a run to it, and there is no wider scope to select.
	// It requires DefaultSchema.
	SchemaSelectionSingle SchemaSelection = "single"
)

// SchemaSelections returns every declared schema selection.
func SchemaSelections() []SchemaSelection {
	return []SchemaSelection{SchemaSelectionSearchPath, SchemaSelectionDatabase, SchemaSelectionSingle}
}

// Roles states which of the roles Ptah manages a schema read leaves out of a
// description, and how the engine drops a role. The zero value is an engine
// whose read leaves out the roles nothing in the inspected schemas refers to,
// offers no way to widen it, and drops a role with DROP ROLE alone.
type Roles struct {
	// OutOfScope is which roles a read leaves out of a description.
	OutOfScope RoleScope `json:"out_of_scope,omitempty"`
	// Widenable reports that the read describes every role Ptah manages on
	// the server when the operator asks for it; internal/rolescope names the
	// variable that asks.
	Widenable bool `json:"widenable,omitempty"`
	// DropOwned reports that the engine has DROP OWNED BY, which drops the
	// objects a role owns in the current database and revokes its privileges
	// there, so a statement that drops the role runs after it. An engine
	// without it refuses the statement as a syntax error.
	DropOwned bool `json:"drop_owned,omitempty"`
	// DropIfExists reports that DROP ROLE takes IF EXISTS, so the drop of a
	// role that is absent succeeds. Without it the statement names the role
	// alone, and the engine refuses the drop of an absent role.
	DropIfExists bool `json:"drop_if_exists,omitempty"`
}

// RoleScope is which roles a schema read leaves out of a description.
type RoleScope string

const (
	// RoleScopeReferenced leaves out the roles nothing in the inspected
	// schemas refers to.
	RoleScopeReferenced RoleScope = "referenced"
	// RoleScopeUserMade leaves out the users and groups the server made for
	// itself and the database's owner, and every user and group when the read
	// is of a dev realm, which shares its database's users and groups.
	RoleScopeUserMade RoleScope = "user-made"
	// RoleScopeNone leaves out no role: a read lists every role the target
	// holds, whatever schemas it covers, so being listed says nothing about
	// being used.
	RoleScopeNone RoleScope = "none"
)

// RoleScopes returns every declared role scope.
func RoleScopes() []RoleScope {
	return []RoleScope{RoleScopeReferenced, RoleScopeUserMade, RoleScopeNone}
}

// validateScope checks the fields declared in this file.
func (d Dialect) validateScope() error {
	if d.Schemas.Selection != "" && !slices.Contains(SchemaSelections(), d.Schemas.Selection) {
		return fmt.Errorf("%w: dialect %q: schema selection %q is not one of %q",
			ErrInvalidDescriptor, d.Name, d.Schemas.Selection, SchemaSelections())
	}
	if d.DefaultSchema == "" && (d.Schemas.Implicit || d.Schemas.Selection == SchemaSelectionSingle) {
		return fmt.Errorf("%w: dialect %q: an implicit or single schema needs a default schema",
			ErrInvalidDescriptor, d.Name)
	}
	if d.Schemas.ConnectedDatabaseOnly && d.Schemas.Selection == SchemaSelectionDatabase {
		return fmt.Errorf("%w: dialect %q: a URL that selects a database can name a whole server, so a run is not limited to the connected database",
			ErrInvalidDescriptor, d.Name)
	}
	if d.Schemas.StoredViewBodyNamesDatabase && d.Schemas.Selection != SchemaSelectionDatabase {
		return fmt.Errorf("%w: dialect %q: a stored view body can name its database only when a URL selects a database schema",
			ErrInvalidDescriptor, d.Name)
	}
	if d.Roles.OutOfScope != "" && !slices.Contains(RoleScopes(), d.Roles.OutOfScope) {
		return fmt.Errorf("%w: dialect %q: role scope %q is not one of %q",
			ErrInvalidDescriptor, d.Name, d.Roles.OutOfScope, RoleScopes())
	}
	seen := make(map[string]bool, len(d.URLValuedParameters))
	for _, parameter := range d.URLValuedParameters {
		folded := strings.ToLower(parameter)
		if strings.TrimSpace(parameter) == "" || seen[folded] {
			return fmt.Errorf("%w: dialect %q: URL-valued parameter %q is empty or repeated",
				ErrInvalidDescriptor, d.Name, parameter)
		}
		seen[folded] = true
	}
	return nil
}
