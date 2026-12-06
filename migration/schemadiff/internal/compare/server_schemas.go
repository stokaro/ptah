package compare

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mysqlroutine"
	"ptah.run/internal/mysqlsystemdb"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/tableref"
)

// ServerSchemas records on diff the databases a comparison of a whole MySQL or
// MariaDB server creates, drops and changes: desired is the desired state,
// current the read of the server, whose Schemas are the user databases it
// holds. A database the desired state
// puts a table or a sequence in is declared, whether or not a schema block
// names it: a database dropped under the tables the plan creates in it would
// take them with it.
//
// The pinned community binary v1.3.0 plans the same three, measured on MySQL
// 8.4.11 and MariaDB 11.8.9 with `schema apply` against a URL naming no
// database:
//
//	a database only the file declares      CREATE DATABASE `r9` COLLATE utf8mb4_bin
//	a database only the server holds       DROP DATABASE `r3`
//	a declared character set or collation  ALTER DATABASE `r1` CHARSET latin1
//	that differs                             COLLATE latin1_swedish_ci
//
// A character set or collation the declaration leaves out is the server's to
// choose, and is not compared: `schema "r1" {}` is synced with any database
// r1. A database the server owns is neither created nor changed, because the
// reader leaves them out and a declaration of one would plan a CREATE for a
// database that exists. Names are compared the way the server compares table
// names, which is how it compares database names too.
//
// A character set alias names the character set the server stores, as
// [catalog.Database.CharsetAliases] of current reports it, or the dialect's
// descriptor where it reports none: on MySQL a declared utf8 is the utf8mb3
// a database holds, and utf8_bin its utf8mb3_bin.
//
// A database the desired state records with `ptah:not-described schema`,
// unnamed or by name, is left alone: cov does not plan its removal, so the
// comparison neither drops it nor reports it.
// [catalog.Database.SchemaRemovalBlockers] of current names an object outside
// the selection for each database that holds one. Such a database is not
// dropped either: it is recorded in [difftypes.SchemaDiff.RemovalsBlocked],
// for a command that plans SQL to refuse and a command that reports to list.
// A nil map leaves every database eligible for removal. A database in
// heldDatabases holds a table the comparison keeps, and is recorded the same way,
// with the entry heldDatabases gives it.
func ServerSchemas(
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	current *catalog.Database,
	dialect string,
	semantics identifier.Semantics,
	cov Coverage,
	heldDatabases HeldDatabases,
) {
	names := collationNamesOn(columnFactsOf(dialect).CollationNames, current.CharsetAliases)
	held := make(map[string]catalog.Schema, len(current.Schemas))
	for _, schema := range current.Schemas {
		held[semantics.TableIdentityKey(schema.Name)] = schema
	}
	declaredSchemas := schemaprep.ServerDatabases(desired)
	declared := make(map[string]struct{}, len(declaredSchemas))
	for _, schema := range declaredSchemas {
		key := semantics.TableIdentityKey(schema.Name)
		if strings.TrimSpace(schema.Name) == "" || mysqlsystemdb.IsMySQLSystemDatabase(schema.Name) {
			continue
		}
		if _, seen := declared[key]; seen {
			continue
		}
		declared[key] = struct{}{}
		existing, exists := held[key]
		if !exists {
			diff.SchemasAdded = append(diff.SchemasAdded, schema)
			continue
		}
		diff.Matched.Schemas++
		if change, changed := schemaAttributeChange(schema, existing, names); changed {
			diff.SchemasModified = append(diff.SchemasModified, change)
		}
	}
	for _, schema := range current.Schemas {
		if _, kept := declared[semantics.TableIdentityKey(schema.Name)]; kept || !cov.PlansRemovalIn(schema.Name) {
			continue
		}
		if blocker, blocked := current.SchemaRemovalBlockers[schema.Name]; blocked {
			diff.RemovalsBlocked = append(diff.RemovalsBlocked, difftypes.BlockedRemoval{
				Kind: difftypes.BlockedDatabase, Name: schema.Name, BlockedBy: blocker,
			})
			continue
		}
		if removal, kept := heldDatabases[schema.Name]; kept {
			diff.RemovalsBlocked = append(diff.RemovalsBlocked, removal)
			continue
		}
		diff.SchemasRemoved = append(diff.SchemasRemoved, schema.Name)
	}
	slices.SortFunc(diff.SchemasAdded, func(a, b schemamodel.Schema) int { return cmp.Compare(a.Name, b.Name) })
	slices.SortFunc(diff.SchemasModified, func(a, b difftypes.SchemaChange) int { return cmp.Compare(a.Name, b.Name) })
	slices.Sort(diff.SchemasRemoved)
	SortRemovalsBlocked(diff)
}

// CurrentDatabase records on diff the change a declared schema asks of the
// one database current describes, [catalog.Database.CurrentDatabase]: the
// character set or collation the declaration gives the schema of that name
// where the database holds another, as [ServerSchemas] records it for a
// database of a whole server, an alias read as that function reads it. An
// attribute the declaration leaves out is the server's to choose, and a read
// of no one database records nothing. The server keeps every table's own
// settings through the change.
//
// Without it a declaration whose only change is the database's character set
// reads as synced over a one-database URL, and a table created later takes
// the server's default rather than the declared one.
func CurrentDatabase(
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	current *catalog.Database,
	dialect string,
	semantics identifier.Semantics,
) {
	if desired == nil || current == nil || current.CurrentDatabase == "" {
		return
	}
	names := collationNamesOn(columnFactsOf(dialect).CollationNames, current.CharsetAliases)
	key := semantics.TableIdentityKey(current.CurrentDatabase)
	for _, schema := range desired.Schemas {
		if semantics.TableIdentityKey(schema.Name) != key {
			continue
		}
		existing := catalog.Schema{Name: current.CurrentDatabase, Charset: current.CurrentCharset, Collate: current.CurrentCollate}
		if change, changed := schemaAttributeChange(schema, existing, names); changed {
			change.Name = current.CurrentDatabase
			diff.SchemasModified = append(diff.SchemasModified, change)
		}
		return
	}
}

// SortRemovalsBlocked puts [difftypes.SchemaDiff.RemovalsBlocked] in the order
// its documentation states: the drops the selection blocks before the ones a
// kept table needs, then by kind, then name.
func SortRemovalsBlocked(diff *difftypes.SchemaDiff) {
	needed := func(removal difftypes.BlockedRemoval) int {
		if removal.NeededBy != "" {
			return 1
		}
		return 0
	}
	slices.SortFunc(diff.RemovalsBlocked, func(a, b difftypes.BlockedRemoval) int {
		return cmp.Or(cmp.Compare(needed(a), needed(b)), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Name, b.Name))
	})
}

// schemaAttributeChange answers the change from existing to declared, and
// false when every attribute the declaration sets already holds. The server
// compares character set and collation names without case, and stores a
// name written with a character set alias under the name the alias stands
// for in names.
func schemaAttributeChange(
	declared schemamodel.Schema,
	existing catalog.Schema,
	names descriptor.CollationNames,
) (difftypes.SchemaChange, bool) {
	charsetDiffers := declared.Charset != "" && !strings.EqualFold(storedCharset(declared.Charset, names), existing.Charset)
	collateDiffers := declared.Collate != "" && !sameStoredCollation(declared.Collate, existing.Collate, names)
	if !charsetDiffers && !collateDiffers {
		return difftypes.SchemaChange{}, false
	}
	return difftypes.SchemaChange{
		Name:           declared.Name,
		Charset:        declared.Charset,
		Collate:        declared.Collate,
		CurrentCharset: existing.Charset,
		CurrentCollate: existing.Collate,
	}, true
}

// storedCharset is the name the server stores charset under: an alias such
// as utf8 takes the name it stands for in names.
func storedCharset(charset string, names descriptor.CollationNames) string {
	if stored, aliased := names.CharsetAliases[strings.ToLower(charset)]; aliased {
		return stored
	}
	return charset
}

// ServerRoutineCalls writes, in each view body diff creates or replaces, the
// view's database in front of each call that names by a bare name a function
// desired declares in that database. desired is the state the comparison
// read, dialect the target's and semantics its rule for database names; a
// function's name is compared as the server compares routine names, without
// case ([mysqlroutine.IdentityKey]).
//
// A comparison of a whole MySQL or MariaDB server plans statements for a
// session that selects no database, and the server resolves a stored
// function a view calls when it creates the view: `CREATE VIEW app.v AS
// SELECT f(1)` is refused with Error 1046 on MySQL 26.10 and Error 1305 on
// MariaDB 12.3, and `SELECT app.f(1)` is accepted. The renderer writes the
// database in front of the tables a body reads; which bare names are stored
// functions only the desired state says, so the calls are qualified here, in
// the view the plan creates, and the declaration the next comparison reads is
// left as written. The server stores the call as `app`.`f`(1), and the
// comparison takes the view's own database off a stored body.
//
// A name a built-in function has keeps its bare call, which reaches the
// built-in on the server ([mysqlroutine.NativeFunction]). A function the
// desired state does not declare, and a procedure, which a view cannot call,
// are not qualified.
func ServerRoutineCalls(diff *difftypes.SchemaDiff, desired *schemamodel.Database, dialect string, semantics identifier.Semantics) {
	if diff == nil || desired == nil {
		return
	}
	declared := make(map[[2]string]bool, len(desired.Functions))
	for _, function := range desired.Functions {
		ref, ok := tableref.Parse(function.Name)
		if ok && ref.Qualified && !function.IsProcedure() {
			declared[[2]string{semantics.TableIdentityKey(ref.Schema), mysqlroutine.IdentityKey(ref.Name)}] = true
		}
	}
	if len(declared) == 0 {
		return
	}
	qualify := func(view *schemamodel.View) {
		ref, ok := tableref.Parse(view.Name)
		if !ok || !ref.Qualified {
			return
		}
		database := semantics.TableIdentityKey(ref.Schema)
		view.Body = sqlqualifier.QualifiedRoutineCalls(view.Body, dialect, ref.Schema, func(name string) bool {
			return declared[[2]string{database, mysqlroutine.IdentityKey(name)}] && !mysqlroutine.NativeFunction(name)
		})
	}
	for i := range diff.ViewsAdded {
		qualify(&diff.ViewsAdded[i])
	}
	for i := range diff.ViewsModified {
		qualify(&diff.ViewsModified[i].Desired)
	}
}

// RequireServerDatabases refuses a desired state for a whole MySQL or MariaDB
// server that holds a table or a sequence naming no database. Compared with a
// server, such an object is created where the session selected no database,
// which the server refuses, and the table it stands for in its database is
// dropped. The pinned community binary v1.3.0 refuses an HCL table without a
// schema for the same reason, measured on MySQL 8.4.11: `cannot extract
// schema name for table "t"`.
func RequireServerDatabases(desired *schemamodel.Database) error {
	if desired == nil {
		return nil
	}
	for _, table := range desired.Tables {
		if strings.TrimSpace(table.Schema) == "" {
			return serverObjectWithoutDatabase("table", table.Name)
		}
	}
	for _, sequence := range desired.Sequences {
		if strings.TrimSpace(sequence.Schema) == "" {
			return serverObjectWithoutDatabase("sequence", sequence.Name)
		}
	}
	return nil
}

func serverObjectWithoutDatabase(kind, name string) error {
	return fmt.Errorf("the desired %s %q names no database, and a MySQL or MariaDB URL naming no database "+
		"is compared as a whole server, database by database; declare the database the %s is in, "+
		"or name a database in the URL", kind, name, kind)
}
