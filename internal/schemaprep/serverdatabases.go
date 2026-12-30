package schemaprep

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/chlambda"
	"ptah.run/internal/tableref"
)

// serverObject is one object a desired state places in a database of its own
// choosing on a MySQL or MariaDB server. database is empty for one that names
// none.
type serverObject struct {
	kind, name, database string
}

// serverObjects is every object desired creates in a database: its tables,
// sequences, views, materialized views, functions and procedures. It is the
// one list [ServerDatabases] and [RequireServerDatabases] read, so a kind that
// declares its database is a kind that has to name one. A kind missing here
// declares nothing, and the plan drops the database that holds it.
//
// A view and a routine name their database in front of their own name, as
// `app.v`. An index, a constraint and a grant name a relation that is in the
// list on its own.
func serverObjects(desired *schemamodel.Database) []serverObject {
	var objects []serverObject
	for _, dictionary := range desired.Dictionaries {
		objects = append(objects, serverObject{kind: "dictionary", name: dictionary.Name, database: dictionary.Schema})
	}
	for _, table := range desired.Tables {
		objects = append(objects, serverObject{kind: "table", name: table.Name, database: table.Schema})
	}
	for _, sequence := range desired.Sequences {
		objects = append(objects, serverObject{kind: "sequence", name: sequence.Name, database: sequence.Schema})
	}
	for _, view := range desired.Views {
		objects = append(objects, serverObject{kind: "view", name: view.Name, database: qualifier(view.Name)})
	}
	for _, view := range desired.MaterializedViews {
		objects = append(objects, serverObject{kind: "materialized view", name: view.Name, database: qualifier(view.Name)})
	}
	for _, function := range desired.Functions {
		kind := "function"
		if function.IsProcedure() {
			kind = "procedure"
		}
		objects = append(objects, serverObject{kind: kind, name: function.Name, database: qualifier(function.Name)})
	}
	return objects
}

// qualifier is the database a name writes in front of itself, empty for a name
// that writes none.
func qualifier(name string) string {
	ref, ok := tableref.Parse(name)
	if !ok || !ref.Qualified {
		return ""
	}
	return ref.Schema
}

// ServerDatabases is the databases desired declares, in declaration order:
// each schema block, then each database an object names that no block does,
// with no attribute of its own. A trigger and declared rows are in the
// database of their table, which they name themselves where the table is
// declared elsewhere.
//
// The comparison plans the removal of a database the server holds and this
// list lacks, and the --include pairing keeps on both sides of a comparison a
// database this list names. One rule serves both: a pairing that read only the
// schema blocks would let a database declared through its tables lose its
// pairing, and the comparison would then plan its drop.
func ServerDatabases(desired *schemamodel.Database) []schemamodel.Schema {
	if desired == nil {
		return nil
	}
	databases := slices.Clone(desired.Schemas)
	declared := make(map[string]struct{}, len(databases))
	for _, schema := range databases {
		declared[schema.Name] = struct{}{}
	}
	named := func(name string) {
		if _, seen := declared[name]; seen || strings.TrimSpace(name) == "" {
			return
		}
		declared[name] = struct{}{}
		databases = append(databases, schemamodel.Schema{Name: name})
	}
	for _, object := range serverObjects(desired) {
		named(object.database)
	}
	for _, trigger := range desired.Triggers {
		named(qualifier(trigger.Table))
	}
	for _, data := range desired.ManagedData {
		named(data.Schema)
	}
	return databases
}

// RequireServerDatabases refuses a desired state for a whole MySQL or MariaDB
// server that holds an object naming no database. Compared with a server, such
// an object is created where the session selected no database, which the
// server refuses, and the object it stands for in its database is dropped. The
// pinned community binary v1.3.0 refuses an HCL table without a schema for the
// same reason, measured on MySQL 8.4.11: `cannot extract schema name for table
// "t"`.
func RequireServerDatabases(desired *schemamodel.Database, dialect string) error {
	if desired == nil {
		return nil
	}
	for _, object := range serverObjects(desired) {
		if object.kind == "function" && chlambda.Enabled(dialect) {
			continue
		}
		if strings.TrimSpace(object.database) == "" {
			return fmt.Errorf("the desired %s %q names no database, and a URL naming no database "+
				"is compared as a whole server, database by database; declare the database the %s is in, "+
				"or name a database in the URL", object.kind, object.name, object.kind)
		}
	}
	return nil
}
