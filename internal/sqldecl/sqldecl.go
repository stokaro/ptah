// Package sqldecl lists what one file of a SQL schema directory declares, in
// the terms of the directory's check that a later file does not declare again
// what an earlier one did: the objects the file leaves declared, the ones it
// declares under IF NOT EXISTS or OR REPLACE, and its CREATE TABLE and DROP
// TABLE statements in order. The schema file loader reads it for the files it
// parses, and an owner that reads a load in its own grammar answers it for the
// files it reads, so the check is one check for every SQL directory.
package sqldecl

import (
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlext"
)

// The object kinds a declaration names, spelled the way the directory check's
// refusal names them.
const (
	Schema           = "schema"
	Table            = "table"
	View             = "view"
	MaterializedView = "materialized view"
	Index            = "index"
	Trigger          = "trigger"
	Policy           = "policy"
	Type             = "type"
	Sequence         = "sequence"
	Role             = "role"
)

// Of describes what one SQL file declares. db is what the file declares once it
// has run and statements what it runs. A SQL file creates its schemas, so a
// schema it declares counts as an object; see [objects].
func Of(path string, db *schemamodel.Database, statements *ast.StatementList) sqlext.FileDeclarations {
	listed := schemas(db)
	listed = append(listed, objects(db)...)
	return sqlext.FileDeclarations{
		Path: path, Objects: listed, Guards: append(guards(statements), ownerGuards(db)...), Tables: tables(statements),
	}
}

// OfDocument describes what one file that is no script declares, an HCL file.
// Such a file only names the schema it is in, so no schema counts as an
// object.
func OfDocument(path string, db *schemamodel.Database) sqlext.FileDeclarations {
	return sqlext.FileDeclarations{Path: path, Objects: objects(db)}
}

// schemas lists the schemas a SQL file declares.
func schemas(db *schemamodel.Database) []sqlext.Declaration {
	if db == nil {
		return nil
	}
	listed := make([]sqlext.Declaration, 0, len(db.Schemas))
	for _, schema := range db.Schemas {
		listed = append(listed, declaration(Schema, schema.Name))
	}
	return listed
}

// declaration is one object as the file names it.
func declaration(kind, name string) sqlext.Declaration {
	return sqlext.Declaration{Kind: kind, Name: name}
}

// objects lists the named objects one parsed schema file declares, apart from
// its schemas.
//
// The schema split by format is measured rather than a convenience.
// `CREATE SCHEMA app` twice is an engine error, so a SQL directory that repeats
// one is exit 1 on the pinned binary; an HCL directory whose files each open
// with `schema "main" {}` is exit 0 there against a realm-scoped dev database,
// because HCL files are one document and not a script. Refusing that layout
// would remove a capability.
func objects(db *schemamodel.Database) []sqlext.Declaration {
	if db == nil {
		return nil
	}

	listed := make([]sqlext.Declaration, 0, len(db.Tables)+len(db.Indexes)+len(db.Views))
	for _, table := range db.Tables {
		listed = append(listed, declaration(Table, schemamodel.QualifyTableName(table.Schema, table.Name)))
	}
	for _, view := range db.Views {
		listed = append(listed, declaration(View, view.Name))
	}
	for _, view := range db.MaterializedViews {
		listed = append(listed, declaration(MaterializedView, view.Name))
	}
	for _, index := range db.Indexes {
		listed = append(listed, declaration(Index, qualifyWithOwner(indexOwner(index), index.Name)))
	}
	for _, trigger := range db.Triggers {
		listed = append(listed, declaration(Trigger, qualifyWithOwner(trigger.Table, trigger.Name)))
	}
	for _, policy := range db.RLSPolicies {
		listed = append(listed, declaration(Policy, qualifyWithOwner(policy.Table, policy.Name)))
	}
	// An owner's object is listed whichever owner reads it, by its identity:
	// a SQL file's extensions, and the policies an HCL document hands to the
	// row-security owner as it is read. A SQL file's policies are handed over
	// once the whole directory is read, so they are listed above.
	for _, ref := range db.FeatureObjects.Refs() {
		// A data type an owner's object defines is listed with the common
		// types below, as a type: it takes its name from the namespace an
		// enum and a common type take theirs from.
		if definesType(db.FeatureObjects, ref) {
			continue
		}
		listed = append(listed, Owned(ref))
	}
	listed = append(listed, declaredTypes(db)...)
	for _, sequence := range db.Sequences {
		listed = append(listed, declaration(Sequence, schemamodel.QualifyTableName(sequence.Schema, sequence.Name)))
	}
	for _, role := range db.Roles {
		listed = append(listed, declaration(Role, role.Name))
	}
	return listed
}

// Owned is how the ledger names an owner's object: by the noun its kind ends
// in, with hyphens read as spaces, and by its name qualified with its schema,
// as written, and its parent. `ptah.run/pgpolicy/policy` on table app.users is
// policy "app.users.p", as the shared grammar's policies are named, and
// `ptah.run/pgextension/extension` is extension "pg_trgm". A component that
// holds a dot or a double quote is written in double quotes, as
// [objectidentity.ID.String] writes it, so a YDB table named `app.events` and
// a table events in the directory app keep apart. A refusal names the object
// by the same words.
func Owned(ref objectidentity.ID) sqlext.Declaration {
	noun := string(ref.Kind)
	if index := strings.LastIndex(noun, "/"); index >= 0 {
		noun = noun[index+1:]
	}
	if !ref.Database.Empty() || !ref.Namespace.IsZero() {
		return declaration(strings.ReplaceAll(noun, "-", " "), ref.Path())
	}
	parts := make([]string, 0, 4)
	for _, part := range []string{ref.Catalog.Authored(), ref.Schema.Authored(), ref.Parent.Source, ref.Name.Source} {
		switch {
		case part == "":
		case strings.ContainsAny(part, `."`):
			parts = append(parts, `"`+strings.ReplaceAll(part, `"`, `""`)+`"`)
		default:
			parts = append(parts, part)
		}
	}
	name := strings.Join(parts, ".")
	if !ref.Signature.IsZero() {
		name += "(" + ref.SignatureText() + ")"
	}
	return declaration(strings.ReplaceAll(noun, "-", " "), name)
}

// ownerGuards lists the owners' objects a SQL file declares under the
// statement's "may already exist" clause, as each value states it; see
// [schemaext.Guarded]. A value that cannot be read is not a guard, so its
// redeclaration is refused rather than admitted.
func ownerGuards(db *schemamodel.Database) []sqlext.Declaration {
	if db == nil {
		return nil
	}
	var guarded []sqlext.Declaration
	for _, ref := range db.FeatureObjects.Refs() {
		object, found, err := db.FeatureObjects.Get(ref)
		if err != nil || !found {
			continue
		}
		if value, ok := object.Value.(schemaext.Guarded); ok && value.Guarded() {
			guarded = append(guarded, Owned(ref))
		}
	}
	return guarded
}

// definesType reports whether the object ref names in objects defines a data
// type ([schemaext.TypeDefiner]). An object the collection cannot hand back
// is listed as its owner's, as every other object is.
func definesType(objects schemaext.Objects, ref objectidentity.ID) bool {
	object, found, err := objects.Get(ref)
	if err != nil || !found {
		return false
	}
	_, defines := object.Value.(schemaext.TypeDefiner)
	return defines
}

// declaredTypes lists the object kinds that share one type namespace, so a
// domain and an enum spelled the same collide the way the engine collides them.
func declaredTypes(db *schemamodel.Database) []sqlext.Declaration {
	listed := make([]sqlext.Declaration, 0, len(db.Enums))
	for _, enum := range db.Enums {
		listed = append(listed, declaration(Type, enum.Name))
	}
	// A type a feature owner's object defines, such as a domain, takes a name
	// in the same namespace, and collides with an enum the same way.
	for _, defined := range schemaext.DefinedTypes(db.FeatureObjects) {
		listed = append(listed, declaration(Type, schemamodel.QualifyTableName(defined.ID.Schema.Authored(), defined.ID.Name.Source)))
	}
	return listed
}

// indexOwner names the table an index belongs to, preferring the qualified
// spelling the SQL loader records.
func indexOwner(index schemamodel.Index) string {
	if index.TableName != "" {
		return index.TableName
	}
	return index.StructName
}

// qualifyWithOwner prefixes a table-scoped object with its table.
//
// Index and trigger names are unique per TABLE on MySQL and MariaDB, so two
// tables carrying an `idx_name` each is legal there and must not be read as a
// redeclaration.
func qualifyWithOwner(owner, name string) string {
	if owner == "" {
		return name
	}
	return owner + "." + name
}

// guards lists the objects a SQL file declares under its own "may already
// exist" clause.
func guards(statements *ast.StatementList) []sqlext.Declaration {
	if statements == nil {
		return nil
	}
	var guarded []sqlext.Declaration
	for _, statement := range statements.Statements {
		kind, name, ok := guardedDeclaration(statement)
		if !ok {
			continue
		}
		guarded = append(guarded, declaration(kind, name))
	}
	return guarded
}

// guardedDeclaration reports whether one statement declares an object under a
// guard, and which object.
//
// The nodes listed here are exactly those whose guard Ptah's SQL parser keeps.
// A node whose guard it does not model must not appear: reading its absence as
// "unguarded" would refuse a script the engine runs.
func guardedDeclaration(statement ast.Node) (kind, name string, guarded bool) {
	switch node := statement.(type) {
	case *ast.CreateTableNode:
		return Table, node.Name, node.IfNotExists
	case *ast.CreateSchemaNode:
		return Schema, node.Name, node.IfNotExists
	case *ast.IndexNode:
		return Index, node.Name, node.IfNotExists
	case *ast.CreateSequenceNode:
		return Sequence, node.Name, node.IfNotExists
	case *ast.CreateViewNode:
		return View, node.Name, node.Replace || node.IfNotExists
	case *ast.CreateTriggerNode:
		return Trigger, node.Name, node.Replace
	case *ast.CreatePolicyNode:
		return Policy, node.Name, node.Replace
	}
	return "", "", false
}

// tables lists a SQL file's CREATE TABLE and DROP TABLE statements in the
// order the file runs them.
func tables(statements *ast.StatementList) []sqlext.TableStatement {
	if statements == nil {
		return nil
	}
	var listed []sqlext.TableStatement
	for _, statement := range statements.Statements {
		switch node := statement.(type) {
		case *ast.CreateTableNode:
			listed = append(listed, sqlext.TableStatement{Name: node.Name, Guarded: node.IfNotExists})
		case *ast.CreateViewNode:
			listed = append(listed, sqlext.TableStatement{Kind: View, Name: node.Name, Guarded: node.IfNotExists || node.Replace})
		case *ast.DropViewNode:
			listed = append(listed, sqlext.TableStatement{Kind: View, Name: node.Name, Drop: true})
		case *ast.CreateMaterializedViewNode:
			listed = append(listed, sqlext.TableStatement{Kind: MaterializedView, Name: node.Name, Guarded: node.IfNotExists})
		case *ast.DropMaterializedViewNode:
			listed = append(listed, sqlext.TableStatement{Kind: MaterializedView, Name: node.Name, Drop: true})
		case *ast.IndexNode:
			listed = append(listed, sqlext.TableStatement{Kind: Index, Name: node.Name, Owner: node.Table, Guarded: node.IfNotExists})
		case *ast.DropIndexNode:
			listed = append(listed, sqlext.TableStatement{Kind: Index, Name: node.Name, Owner: node.Table, Drop: true})
		case *ast.DropTableNode:
			for _, name := range droppedTableNames(node) {
				listed = append(listed, sqlext.TableStatement{Name: name, Drop: true})
			}
		}
	}
	return listed
}

// droppedTableNames answers every table a DROP TABLE names.
func droppedTableNames(node *ast.DropTableNode) []string {
	if len(node.Names) > 0 {
		return node.Names
	}
	return []string{node.Name}
}
