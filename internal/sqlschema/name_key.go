package sqlschema

import (
	"strings"

	"ptah.run/catalog"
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
