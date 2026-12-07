package sqlschema

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
)

// NameKey returns the key under which the server of dialect takes two names a
// schema model holds for one, the key the read of a single document compares
// the names of the tables' namespace by. It is the name the server stores, cut
// where the server cuts long names, and on a server that cuts none, that name
// as the server compares it ([sharedNameKey]): SQLite folds ASCII letters,
// ClickHouse and the PostgreSQL family compare exactly, and Oracle compares the
// name it stores.
//
// folding is how a connection read the server's comparison of table names, the
// zero value where none answered. A qualified name, such as `app.users` or a
// table and its index, is keyed one part at a time and joined with dots, so
// keys of two names that share a qualifier share its key.
func NameKey(dialect string, folding catalog.NameFolding) func(string) string {
	key := newStoredNames(dialect, folding).nameKey
	return func(name string) string {
		parts := splitSQLIdentifier(name)
		for i, part := range parts {
			parts[i] = key(part)
		}
		return strings.Join(parts, ".")
	}
}

// TableMemberKey returns the key of a name qualified by the table it belongs
// to, as an index's or a trigger's: the table keyed by [NameKey], and the
// object's own name by the server's comparison of index names
// ([identifier.Semantics.IndexIdentityKey]). The two differ on MySQL and
// MariaDB, which compare index and trigger names without case where they keep
// the case of table names. Measured on MySQL 26.10 under
// lower_case_table_names 0: an index IDX beside an index idx on one table
// answers Error 1061, "Duplicate key name 'IDX'", and a trigger G beside a
// trigger g answers Error 1359, "Trigger already exists". PostgreSQL 18.7
// creates an index "IDX" beside an index idx.
//
// A name of one part is the object's own name, keyed as the last part is.
func TableMemberKey(dialect string, folding catalog.NameFolding) func(string) string {
	table := NameKey(dialect, folding)
	semantics := identifier.ForDialect(dialect)
	return func(name string) string {
		parts := splitSQLIdentifier(name)
		last := len(parts) - 1
		member := semantics.IndexIdentityKey(storedIdentifier(dialect, parts[last]))
		if last == 0 {
			return member
		}
		return table(strings.Join(parts[:last], ".")) + "." + member
	}
}
