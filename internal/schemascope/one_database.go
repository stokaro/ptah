package schemascope

import (
	"cmp"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/tableref"
)

// OutsideDatabaseError refuses a desired object that a URL naming one database
// cannot hold: the document qualifies it with another database.
//
// A URL naming one database is the scope of the run. Without this refusal, a
// schema file with `CREATE TABLE other.u`, against a URL naming app, is
// planned as CREATE TABLE other.u, and `ptah schema apply --auto-approve`
// creates it in a database the URL does not name. A declaration of other alone
// reports synced, since nothing plans a database. The pinned community binary
// v1.3.0 refuses the same file, measured on MySQL 8.4.11, since it runs it on
// the dev database, which holds no such database: `Error 1049 (42000): Unknown
// database 'other'`. With `CREATE DATABASE other` first, the binary reads the
// file as synced and drops other.u without a word, and an HCL document
// declaring other alone is `mismatched HCL and database schemas: "app" <>
// "other"` (stokaro/ptah#3928).
//
// On ClickHouse a read reaches the URL's database alone, so a table the plan
// writes in another database is planned again by every run, and the plan
// creates no database for it: measured on ClickHouse 26.9, `Code: 81. Database
// other does not exist` without one, and `CREATE TABLE other.t` on every run
// with one.
type OutsideDatabaseError struct {
	// Kind and Name identify the object: "table", "other.u".
	Kind, Name string
	// Database is the database the document puts it in.
	Database string
	// Side names the URL limited to one database, "--from", "--to" or "the
	// target URL", and Limit is that database.
	Side, Limit string
	// NoServerScope reports an engine where no URL reaches a whole server.
	NoServerScope bool
	// Privilege reports that the object is a grant or a revoke, which names
	// its database to mean it: left out, the grant is on another object.
	Privilege bool
}

// Error implements error.
func (e *OutsideDatabaseError) Error() string {
	remedy := "name no database in the URL to reach the whole server, or leave the database out of the name"
	switch {
	case e.NoServerScope:
		remedy = "name that database in the URL, or leave the database out of the name"
	case e.Privilege:
		remedy = fmt.Sprintf("name no database in the URL and select %q and %q with --schemas "+
			"(--schema in ptah-compat), which reads the grants on each", e.Limit, e.Database)
	}
	if e.Kind == "database" {
		return fmt.Sprintf("the document declares database %q, but %s is limited to database %q; %s",
			e.Database, e.Side, e.Limit, remedy)
	}
	return fmt.Sprintf("%s %q is in database %q, but %s is limited to database %q; %s",
		e.Kind, e.Name, e.Database, e.Side, e.Limit, remedy)
}

// RefuseOutsideDatabase answers an [OutsideDatabaseError] for the first object
// of desired that a one-database scope cannot hold, and nil for every other
// dialect, a whole server, and a document that names only the database it is
// limited to. A one-database scope is a URL that names a database on an
// engine whose URL selects a database as its schema, the MySQL family's, or an
// engine whose run reaches the connected database alone, ClickHouse's. A name
// the document leaves unqualified is in the one database, and so is one
// qualified with its name.
//
// names is how the server compares database names, from
// [catalog.ServerInfo.NameFolding]: on a server that folds names, the one
// database is any spelling of limit, under the rule
// [ptah.run/internal/schemaprep.RespellReadNames] respells by. Folding no
// connection read compares as bytes.
// Measured on MySQL 26.10.0 and MariaDB 12.3.3 with lower_case_table_names=1,
// `CREATE TABLE FA.items` on a connection to fa creates fa.items.
//
// On ClickHouse and the MySQL family a grant or a revoke on another database, or on an
// object of one, is refused too. A read of one database reads the grants on
// that database and its objects alone. Without the refusal, a declared
// `GRANT SELECT ON other.* TO r` is planned again on every run, and a declared
// `REVOKE SELECT ON other.* FROM r` reads as satisfied whether or not r holds
// the privilege, so it is never planned. A read of the whole server reads the
// grants on each database it describes, and a plan there converges.
func RefuseOutsideDatabase(dialect, limit string, names mysqlname.Names, side string, desired *schemamodel.Database) error {
	described, _ := platform.Lookup(dialect)
	noServerScope := described.Schemas.ConnectedDatabaseOnly
	if described.Schemas.Selection != descriptor.SchemaSelectionDatabase && !noServerScope {
		return nil
	}
	if limit == "" || desired == nil {
		return nil
	}
	objects := append(placedObjects(desired), placedGrants(desired)...)
	for _, object := range objects {
		if object.database == "" || names.Same(object.database, limit) {
			continue
		}
		return &OutsideDatabaseError{
			Kind: object.kind, Name: object.name, Database: object.database, Side: side, Limit: limit, NoServerScope: noServerScope,
			Privilege: object.privilege,
		}
	}
	return nil
}

// placedObject is an object of a desired schema as [OutsideDatabaseError]
// names it, and the database the document puts it in, or "" where the
// document names none.
type placedObject struct {
	kind, name, database string
	// privilege reports a grant or a revoke; see
	// [OutsideDatabaseError.Privilege].
	privilege bool
}

// placedObjects lists the databases, tables, sequences, views, routines and
// trigger tables of desired, in that order, each kind in document order.
func placedObjects(desired *schemamodel.Database) []placedObject {
	var objects []placedObject
	for _, schema := range desired.Schemas {
		objects = append(objects, placedObject{kind: "database", name: schema.Name, database: schema.Name})
	}
	for _, d := range desired.Dictionaries {
		objects = append(objects, placedObject{kind: "dictionary", name: qualifiedName(d.Schema, d.Name), database: d.Schema})
	}
	for _, table := range desired.Tables {
		objects = append(objects, placedObject{kind: "table", name: qualifiedName(table.Schema, table.Name), database: table.Schema})
	}
	for _, sequence := range desired.Sequences {
		objects = append(objects, placedObject{kind: "sequence", name: qualifiedName(sequence.Schema, sequence.Name), database: sequence.Schema})
	}
	for _, view := range desired.Views {
		objects = append(objects, placedObject{kind: "view", name: view.Name, database: qualifier(view.Name)})
	}
	for _, view := range desired.MaterializedViews {
		objects = append(objects, placedObject{kind: "materialized view", name: view.Name, database: qualifier(view.Name)})
	}
	for _, function := range desired.Functions {
		objects = append(objects, placedObject{kind: "routine", name: function.Name, database: qualifier(function.Name)})
	}
	for _, trigger := range desired.Triggers {
		objects = append(objects, placedObject{kind: "trigger table", name: trigger.Table, database: qualifier(trigger.Table)})
	}
	return objects
}

// placedGrants lists the objects the grants of desired name, then those its
// revokes name, each in document order.
func placedGrants(desired *schemamodel.Database) []placedObject {
	var objects []placedObject
	for _, grant := range desired.Grants {
		target, database := grantTarget(grant)
		objects = append(objects, placedObject{kind: "grant on", name: target, database: database, privilege: true})
	}
	for _, grant := range desired.RevokedGrants {
		target, database := grantTarget(grant)
		objects = append(objects, placedObject{kind: "revoke on", name: target, database: database, privilege: true})
	}
	return objects
}

// grantTarget answers the object grant names, as a statement writes it, and
// the database the name qualifies it with, or "" where it names none. A grant
// on a database names that database.
func grantTarget(grant schemamodel.Grant) (target, database string) {
	if grant.OnSchema != "" {
		return grant.OnSchema + ".*", grant.OnSchema
	}
	target = cmp.Or(grant.OnTable, grant.OnSequence, grant.OnRoutine)
	return target, qualifier(target)
}

// qualifiedName joins a database and a name, or answers the name alone.
func qualifiedName(database, name string) string {
	if database == "" {
		return name
	}
	return database + "." + name
}

// qualifier answers the database a dotted name carries, or "". A dot inside
// quotes is part of a name, so `"v.x"` carries none.
func qualifier(name string) string {
	ref, ok := tableref.Parse(name)
	if !ok || !ref.Qualified {
		return ""
	}
	return ref.Schema
}

// RefuseOutsideTargetDatabase is [RefuseOutsideDatabase] for a verb that plans
// against a target connection: the connection's database limits the desired
// schema, unless the connection is a whole server.
func RefuseOutsideTargetDatabase(info catalog.ServerInfo, desired *schemamodel.Database) error {
	if info.WholeServer {
		return nil
	}
	return RefuseOutsideDatabase(info.Dialect, info.Schema, mysqlname.NamesOf(info.NameFolding == catalog.NameFoldingFolds), "the target URL", desired)
}
