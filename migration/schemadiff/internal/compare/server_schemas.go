package compare

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mysqlsystemdb"
	"ptah.run/internal/schemaprep"
)

// ServerSchemas records on diff the databases a comparison of a whole MySQL or
// MariaDB server creates, drops and changes: desired is the desired state,
// current the user databases the server holds. A database the desired state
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
// A database the desired state records with `ptah:not-described schema`,
// unnamed or by name, is left alone: cov does not plan its removal, so the
// comparison neither drops it nor reports it. removalBlockers names an object
// outside the selection for each database that holds one. Such a database is
// not dropped either: it is recorded in [difftypes.SchemaDiff.RemovalsBlocked],
// for a command that plans SQL to refuse and a command that reports to list.
// A nil map leaves every database eligible for removal. A database in
// heldDatabases holds a table the comparison keeps, and is recorded the same way,
// with the entry heldDatabases gives it.
func ServerSchemas(
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	current []catalog.Schema,
	semantics identifier.Semantics,
	cov Coverage,
	removalBlockers map[string]catalog.SelectionBlocker,
	heldDatabases HeldDatabases,
) {
	held := make(map[string]catalog.Schema, len(current))
	for _, schema := range current {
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
		if change, changed := schemaAttributeChange(schema, existing); changed {
			diff.SchemasModified = append(diff.SchemasModified, change)
		}
	}
	for _, schema := range current {
		if _, kept := declared[semantics.TableIdentityKey(schema.Name)]; kept || !cov.PlansRemovalIn(schema.Name) {
			continue
		}
		if blocker, blocked := removalBlockers[schema.Name]; blocked {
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
// database of a whole server. An attribute the declaration leaves out is the
// server's to choose, and a read of no one database records nothing. The
// server keeps every table's own settings through the change.
//
// Without it a declaration whose only change is the database's character set
// reads as synced over a one-database URL, and a table created later takes
// the server's default rather than the declared one.
func CurrentDatabase(
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	current *catalog.Database,
	semantics identifier.Semantics,
) {
	if desired == nil || current == nil || current.CurrentDatabase == "" {
		return
	}
	key := semantics.TableIdentityKey(current.CurrentDatabase)
	for _, schema := range desired.Schemas {
		if semantics.TableIdentityKey(schema.Name) != key {
			continue
		}
		existing := catalog.Schema{Name: current.CurrentDatabase, Charset: current.CurrentCharset, Collate: current.CurrentCollate}
		if change, changed := schemaAttributeChange(schema, existing); changed {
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
// compares character set and collation names without case.
func schemaAttributeChange(declared schemamodel.Schema, existing catalog.Schema) (difftypes.SchemaChange, bool) {
	charsetDiffers := declared.Charset != "" && !strings.EqualFold(declared.Charset, existing.Charset)
	collateDiffers := declared.Collate != "" && !strings.EqualFold(declared.Collate, existing.Collate)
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
