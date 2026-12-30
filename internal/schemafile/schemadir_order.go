package schemafile

import (
	"cmp"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlext"
	"ptah.run/internal/sqldecl"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/tableref"
)

// A schema DIRECTORY is an ordered script, not a set of declarations.
//
// The pinned Atlas community binary v1.3.0 reads one by executing every file in
// filename order against the dev database, so a file that declares an object an
// earlier file already declared is an engine error rather than a merge:
//
//	read state from "2_b.sql": executing statement:
//	"CREATE TABLE users (id INTEGER PRIMARY KEY, extra TEXT);":
//	table users already exists
//
// Merging the parsed files instead produced a desired state that appears in
// NEITHER file and exited 0 where that binary exits 1 -- on `schema diff` and,
// worse, on `schema apply`, which really wrote it. The declaration ledger below
// is what makes the second file measurable against the first.
//
// The ledger is not the engine, so what it replays of the script is stated here:
//
//   - A guard is honored rather than executed. `CREATE TABLE IF NOT EXISTS`
//     twice is exit 0 on that binary, measured, so a guarded redeclaration is
//     admitted instead of refused. The SQL reader skips the guarded statement
//     whole, as the server does, so the first file's definition stands; see
//     internal/sqlschema/guarded_declarations.go.
//   - An ALTER is not replayed. A file that alters what an earlier file created
//     declares nothing, so it neither refuses nor contributes -- the same as
//     before this file existed.
//   - CREATE TABLE and DROP TABLE are replayed in the order the file runs them,
//     so a file may drop a table an earlier file created and create it again
//     (see [dirDeclarations.admit]).
//   - Two names are one name where the dialect's server takes them for one,
//     the comparison the read of a single file makes ([sqlschema.NameKey]).
//     ClickHouse 26.11 keeps a view `W` and a view `w` apart, and so does
//     PostgreSQL 18.7 for a table `"T"` and a table `t`, so a directory may
//     declare both; SQLite 3.54 folds ASCII letters and refuses the second.
//     A key in lower case on every engine refuses a directory whose files,
//     joined into one, the read and the server accept. An index is compared
//     as the server compares index names, which MySQL and MariaDB compare
//     without case ([sqlschema.TableMemberKey]). A trigger is compared as the
//     server compares trigger names, in its table's schema where the server
//     keeps one namespace per schema ([sqlschema.TriggerKey]): SQLite 3.54
//     and MySQL 26.10 refuse a trigger h on u after a trigger h on t, and
//     MariaDB 12.3 creates a trigger G beside a trigger g.

// objectKey identifies one named object across the files of a schema directory.
//
// Functions are deliberately absent from every producer below. A PostgreSQL
// function's identity includes its argument types, so two overloads share a
// name legally, and `CREATE OR REPLACE FUNCTION` is not modeled as a guard --
// keying them by name would refuse directories the pinned binary accepts.
type objectKey struct {
	kind string
	name string // keyed as the server compares it, qualified as the file declared it
}

// guardKey identifies a declaration that carries its own "this may already
// exist" clause: IF NOT EXISTS, or OR REPLACE.
//
// It is keyed on the UNQUALIFIED name while [objectKey] is keyed on the
// qualified one, and the asymmetry is deliberate. A guard that matches too
// widely can only fail to refuse something; a collision key that matches too
// widely refuses a directory the pinned binary accepts, and two schemas each
// holding a `users` table is an ordinary layout rather than a conflict.
type guardKey struct {
	kind string
	base string
}

// declaredObject is one object a file declares, carrying both the identity it
// is compared by and the spelling the refusal prints.
type declaredObject struct {
	key     objectKey
	display string
}

func (d *dirDeclarations) declaredObject(kind, name string) declaredObject {
	return declaredObject{
		key:     objectKey{kind: kind, name: d.keyOf(kind, name)},
		display: name,
	}
}

// keyOf is the key of a name of kind: an index's, qualified by its table, by
// [sqlschema.TableMemberKey], a trigger's by [sqlschema.TriggerKey], and any
// other by [sqlschema.NameKey].
func (d *dirDeclarations) keyOf(kind, name string) string {
	switch kind {
	case sqldecl.Index:
		return d.memberKey(name)
	case sqldecl.Trigger:
		return d.triggerKey(name)
	}
	return d.nameKey(name)
}

// baseName drops a qualifier, so `app.users` and `users` guard alike.
func baseName(name string) string {
	if index := strings.LastIndex(name, "."); index >= 0 {
		return name[index+1:]
	}
	return name
}

// dirDeclarations is the ledger of what the files read so far have declared.
type dirDeclarations struct {
	declared map[objectKey]struct{}
	// nameKey is the key two names the server takes for one share,
	// memberKey that key for an index qualified by its table, and triggerKey
	// that key for a trigger qualified by its table.
	semantics   identifier.Semantics
	indexOwners map[objectKey]string
	nameKey     func(string) string
	memberKey   func(string) string
	triggerKey  func(string) string
}

// newDirDeclarations is the ledger of a directory read for dialect, whose
// server compares table names as folding states.
func newDirDeclarations(dialect string, folding catalog.NameFolding) *dirDeclarations {
	return &dirDeclarations{
		declared: make(map[objectKey]struct{}), semantics: identifier.ForDialect(dialect), indexOwners: make(map[objectKey]string),
		nameKey:    sqlschema.NameKey(dialect, folding),
		memberKey:  sqlschema.TableMemberKey(dialect, folding),
		triggerKey: sqlschema.TriggerKey(dialect, folding),
	}
}

// admit records one file's declarations, refusing an object an earlier file
// already declared unless this file declares it under a guard.
//
// declared.Tables lists the file's table, view and index operations in
// order, none for a file that is not a script. They are replayed on the ledger before the
// file's objects are admitted, because a SQL file runs in order: `DROP TABLE a;
// CREATE TABLE a (...)` after a file that created a is exit 0 on the pinned
// binary, measured on PostgreSQL 18.6 (stokaro/ptah#3914). Without the replay
// the file's final state holds a table a, and the ledger refuses it as a second
// declaration. A table the replay decided is not admitted again from the final
// state. `CREATE TABLE a; DROP TABLE a;` still refuses on the CREATE, as the
// engine does, and a file that only drops a takes a out of the ledger.
//
// file is the entry name rather than the path, because that is what the pinned
// binary names in the same refusal.
func (d *dirDeclarations) admit(file string, declared sqlext.FileDeclarations) error {
	objects := make([]declaredObject, 0, len(declared.Objects))
	for _, object := range declared.Objects {
		objects = append(objects, d.declaredObject(object.Kind, object.Name))
	}
	guarded := make(map[guardKey]struct{}, len(declared.Guards))
	for _, guard := range declared.Guards {
		guarded[guardKey{kind: guard.Kind, base: d.keyOf(guard.Kind, baseName(guard.Name))}] = struct{}{}
	}
	replayed := make(map[objectKey]struct{}, len(declared.Tables))
	for _, stmt := range declared.Tables {
		kind := cmp.Or(stmt.Kind, sqldecl.Table)
		name := stmt.Name
		if stmt.Owner != "" {
			name = stmt.Owner + "." + name
		}
		object := d.declaredObject(kind, name)
		replayed[object.key] = struct{}{}
		if stmt.Drop {
			switch {
			case kind == sqldecl.Table:
				d.forgetTable(object.key)
			case kind == sqldecl.Index && stmt.Owner == "":
				d.forgetIndexByName(stmt.Name)
			default:
				delete(d.declared, object.key)
				delete(d.indexOwners, object.key)
			}
			continue
		}
		if _, seen := d.declared[object.key]; seen && !stmt.Guarded {
			return fmt.Errorf("read state from %q: %s %q already exists", file, kind, name)
		}
		d.declared[object.key] = struct{}{}
		if kind == sqldecl.Index {
			owner, _ := tableref.Parse(stmt.Owner)
			d.indexOwners[object.key] = d.semantics.QualifiedTableIdentityKey(tableref.Canonical(owner.Schema, stmt.Name))
		}
	}
	for _, object := range objects {
		if _, decided := replayed[object.key]; decided {
			continue
		}
		if _, seen := d.declared[object.key]; !seen {
			d.declared[object.key] = struct{}{}
			continue
		}
		if _, ok := guarded[guardKey{kind: object.key.kind, base: d.keyOf(object.key.kind, baseName(object.display))}]; ok {
			continue
		}
		return fmt.Errorf("read state from %q: %s %q already exists", file, object.key.kind, object.display)
	}
	return nil
}

// forgetIndexByName removes an index dropped without naming its table.
func (d *dirDeclarations) forgetIndexByName(name string) {
	target := d.semantics.QualifiedTableIdentityKey(name)
	for key, index := range d.indexOwners {
		if target == index {
			delete(d.declared, key)
			delete(d.indexOwners, key)
		}
	}
}

// forgetTable takes a dropped table out of the ledger, with the indexes,
// triggers and policies keyed under it: the engine drops those with the table,
// so a later CREATE of the same name may declare them again.
func (d *dirDeclarations) forgetTable(table objectKey) {
	delete(d.declared, table)
	for key := range d.declared {
		switch key.kind {
		case sqldecl.Index, sqldecl.Trigger, sqldecl.Policy:
			// The rest must be one name, so dropping a table app leaves the
			// indexes of a table app.users alone.
			if name, owned := strings.CutPrefix(key.name, table.name+"."); owned && !strings.Contains(name, ".") {
				delete(d.declared, key)
				delete(d.indexOwners, key)
			}
		}
	}
}

// fileDeclarations is what one file of a directory in format declares: a SQL
// file is a script that creates its schemas, and an HCL file names them.
func fileDeclarations(
	name string, db *schemamodel.Database, statements *ast.StatementList, format schemaDirFormat,
) sqlext.FileDeclarations {
	if format == schemaDirFormatSQL {
		return sqldecl.Of(name, db, statements)
	}
	return sqldecl.OfDocument(name, db)
}

// schemaDirFormat names the format a schema directory's files are written in.
// It decides one thing here: whether a repeated schema declaration is a
// redeclaration.
type schemaDirFormat int

const (
	// schemaDirFormatSQL is a directory of .sql files, executed in order.
	schemaDirFormatSQL schemaDirFormat = iota
	// schemaDirFormatHCL is a directory of .hcl files, read as one document.
	schemaDirFormatHCL
)
