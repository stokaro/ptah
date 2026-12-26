// Package yugabytecomparison holds the rules YugabyteDB gives the shared
// schema comparison ([schemacomparison.Rules]): how an index definition reads
// on YugabyteDB. The built-in runtime registers them on its YugabyteDB target,
// so the shared comparison holds no YugabyteDB knowledge of its own.
package yugabytecomparison

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/indexkey"
)

// Rules returns YugabyteDB's comparison rules.
func Rules() schemacomparison.Rules {
	return schemacomparison.Rules{Indexes: Indexes{}}
}

// Indexes compares YugabyteDB index definitions.
//
// Registering the rules has the shared comparison compare the definition the
// reader reports: the uniqueness, each key's column or expression and its
// direction, the INCLUDE columns, and the options below. A changed definition
// is a DROP INDEX and a CREATE INDEX.
//
// The storage parameters are left out. YugabyteDB 2026.1.2 refuses every one
// Ptah writes for an index: fillfactor and deduplicate_items are unrecognized,
// a ybgin index does not support fastupdate, and BRIN, the method
// pages_per_range belongs to, is not supported. So no index on the server
// carries one to compare.
type Indexes struct{}

// OptionsEqual reports whether a YugabyteDB index has the access method, and
// each key the operator class, NULLS ordering, collation and sharding, declared
// for it. YugabyteDB orders NULLs as PostgreSQL does.
func (Indexes) OptionsEqual(desired schemamodel.Index, current catalog.Index) bool {
	return accessMethod(desired.Type) == accessMethod(current.Method) && indexkey.SameKeys(desired, current, platform.YugabyteDB)
}

// RenameCarries reports that a YugabyteDB index keeps every facet through a
// rename: ALTER INDEX ... RENAME TO changes the name and nothing else.
func (Indexes) RenameCarries(schemaext.Kind) bool {
	return true
}

// accessMethod reduces an access method to the name YugabyteDB builds it
// under. No method is the default. YugabyteDB substitutes lsm for btree and
// for hash ("substituting access method "lsm" for "hash"", measured on
// 2026.1.2), and ybgin for gin, and the catalog reports what it built.
func accessMethod(method string) string {
	switch normalized := strings.ToLower(strings.TrimSpace(method)); normalized {
	case "", "btree", "hash", "lsm":
		return "lsm"
	case "gin", "ybgin":
		return "ybgin"
	default:
		return normalized
	}
}
