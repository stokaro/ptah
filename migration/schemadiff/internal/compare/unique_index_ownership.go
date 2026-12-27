package compare

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/indexscope"
)

// WithIndexOwnedUniqueKeys exposes the complete representation to comparison
// when a target reports a unique key alongside a lossy constraint row.
func WithIndexOwnedUniqueKeys(database *catalog.Database, semantics identifier.Semantics, rules schemacomparison.Indexes) *catalog.Database {
	keyRules, ok := rules.(schemacomparison.UniqueKeyIndexes)
	if !ok {
		return database
	}
	owned := make(map[tableMemberKey]bool)
	for _, index := range database.Indexes {
		if index.IsUnique && !index.IsPrimary && keyRules.NeedsIndexKeyParts(index) {
			owned[newTableMemberKey(index.QualifiedTableName(), index.Name, semantics)] = true
		}
	}
	if len(owned) == 0 {
		return database
	}
	filtered := *database
	filtered.Constraints = slices.DeleteFunc(slices.Clone(database.Constraints), func(key catalog.Constraint) bool {
		return strings.EqualFold(key.Type, "UNIQUE") &&
			owned[newTableMemberKey(key.QualifiedTableName(), key.Name, semantics)]
	})
	return &filtered
}

// generatedIndexIdentities is the identity of every index the desired state
// declares, in the same key space the database index pool uses. It exists so
// constraint comparison can ask the one question index comparison already
// answers -- "does the desired state name this object as an index?" -- without
// re-deriving index table resolution or identifier folding.
func generatedIndexIdentities(
	desired *schemamodel.Database,
	semantics identifier.Semantics,
) map[difftypes.IndexRef]struct{} {
	declared, _ := collectGeneratedIndexes(desired, semantics)
	identities := make(map[difftypes.IndexRef]struct{}, len(declared))
	for identity := range declared {
		identities[identity] = struct{}{}
	}
	return identities
}

// uniqueConstraintOwnedByDeclaredIndex reports whether a database UNIQUE
// constraint names the same object as an index the desired state declares, and
// so must be left to index comparison instead of compared again here.
//
// PostgreSQL, MySQL and MariaDB enforce a UNIQUE constraint with an index of
// the constraint's own name on the constraint's own table, and introspection
// reports that one object twice: once in the index catalog, once in the
// constraint catalog. On MySQL and MariaDB there is not even a separate notion
// to report --
//
//	ALTER TABLE users ADD CONSTRAINT uq_users_email UNIQUE (email)
//	CREATE UNIQUE INDEX uq_users_email ON users (email)
//
// leave the identical catalog row, which is why `schema inspect` writes MySQL
// uniqueness back out as `index { unique = true }` and never as a constraint,
// on both `ptah-compat` and the pinned community binary.
//
// **Which representation wins is decided by the desired state, not by the
// dialect.** When the desired state names the object as an index, the index
// pool owns it and this pool stays out; when the desired state names it as a
// constraint, or does not name it at all, nothing changes and this pool keeps
// it. That is what makes the two sides agree without either one guessing:
// the side that has an opinion is the side that wrote the schema.
//
// Compared here, the object was reported removed while index comparison
// reported the very same name added, because the desired state written as
// `index { unique = true }` produces no [schemamodel.Constraint] to match it. The
// resulting plan cannot be applied: measured on MySQL 9.7.1 and MariaDB
// 11.8.8, the CREATE comes back as
// `Error 1061 (42000): Duplicate key name 'uq_users_email'` and the apply exits
// 1; measured on PostgreSQL 17.10, where the statements carry IF NOT EXISTS and
// IF EXISTS, the create was skipped, the drop ran, the apply exited 0 and the
// table was left with no unique index at all. The pinned community binary
// reported "Schema is synced" for every one of those fixtures
// (stokaro/ptah#1245).
//
// Uniqueness of the declared index is deliberately *not* required for the
// hand-off. A desired plain `index "uq_users_email"` against a database
// `UNIQUE KEY uq_users_email` is a real change, and it is one index comparison
// states correctly as a replacement of a single object; splitting it across the
// two pools would state one object's replacement as two objects' lifecycles,
// with no order between the drop and the create that the two pools agree on.
//
// The object stays the constraint's for both directions of the plan, which is
// recorded at removal time rather than here; see
// [uniqueConstraintEnforcesTheIndex]. The drop is spelled per engine -- one
// catalog row on MySQL and MariaDB, a constraint owning an index everywhere
// else, so on PostgreSQL 17.10 it is
// `ALTER TABLE "users" DROP CONSTRAINT "uq_users_email"`, which is what the
// pinned community binary plans and the only spelling the server takes
// -- and the down direction restores the constraint on every engine.
//
// SQL Server is excluded because a UNIQUE constraint and a unique index are
// separate objects there, which is the same reason it is excluded from
// [constraintBackedIndexIdentities]. SQLite needs no exclusion and gets none:
// it names a UNIQUE constraint's backing index itself --
// `CREATE TABLE t (a TEXT, CONSTRAINT uq_t_a UNIQUE(a))` leaves
// `sqlite_autoindex_t_1` in sqlite_master -- so the two representations never
// share an identity to hand off, and the reader's autoindex rows are dropped
// before the pools are built ([unaddressableDatabaseIndex]).
func uniqueConstraintOwnedByDeclaredIndex(
	constraint catalog.Constraint,
	dialect string,
	declaredIndexes map[difftypes.IndexRef]struct{},
	semantics identifier.Semantics,
) bool {
	if constraint.Type != "UNIQUE" ||
		comparisonOf(dialect).UniqueIndexStandsAlone {
		return false
	}
	identity := indexscope.IdentityKeyWithSemantics(semantics, difftypes.IndexRef{
		Name:      constraint.Name,
		TableName: constraint.QualifiedTableName(),
	})
	_, declared := declaredIndexes[identity]
	return declared
}
