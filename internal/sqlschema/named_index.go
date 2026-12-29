package sqlschema

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
)

// namedIndex is what an index name reaches on one table or materialized view:
// an index the schema declares, the constraint whose index it is, the primary
// key, or a column's own UNIQUE. Exactly one of index, constraint, primaryKey
// and column is set.
//
// DROP INDEX and ALTER INDEX read an index name through this one type, so the
// two statements cannot disagree about what a name holds: which one deletes
// or renames, and which one refuses because a constraint owns the index.
type namedIndex struct {
	// target is the table the index belongs to. It is the zero alterTarget
	// for an index of a materialized view, which only an index the schema
	// declares can be.
	target alterTarget
	// view is the materialized view the index belongs to, empty for an index
	// of a table.
	view string
	// owner and position place a declared index, which DROP INDEX deletes.
	owner      *schemamodel.Database
	position   int
	index      *schemamodel.Index
	constraint *schemamodel.Constraint
	owned      *objectidentity.ID
	primaryKey bool
	column     *schemamodel.Field
}

// backsConstraint reports whether the index is the one a constraint is
// enforced by: renamed, it renames the constraint, and it cannot be dropped
// apart from it.
func (n namedIndex) backsConstraint() bool {
	return n.index == nil
}

// describe names the constraint the index backs, the way a refusal says it.
func (n namedIndex) describe(name string) string {
	switch {
	case n.owned != nil:
		return "constraint " + n.owned.Name.Source
	case n.constraint != nil:
		return fmt.Sprintf("%s constraint %s", strings.ToLower(n.constraint.Type), n.constraint.Name)
	case n.primaryKey:
		return "primary key constraint " + name
	default:
		return "unique constraint " + name
	}
}

// drop deletes the declared index. It is for an index that backs no
// constraint.
func (n namedIndex) drop() {
	n.owner.Indexes = slices.Delete(n.owner.Indexes, n.position, n.position+1)
}

// rename gives the index, and the constraint it backs, the name to.
func (n namedIndex) rename(database *schemamodel.Database, to string) error {
	if n.owned != nil {
		return n.target.renameOwnedConstraint(n.owner, *n.owned, to)
	}
	switch {
	case n.index != nil:
		n.index.Name = to
	case n.constraint != nil:
		n.target.renamePromotedColumnKey(n.constraint.Name, to)
		n.constraint.Name = to
	case n.primaryKey:
		n.target.table.PrimaryKeyName = to
	default:
		n.target.keyAsConstraint(database, n.column, to)
	}
	return nil
}

// findNamedIndex looks name up among the indexes of the tables and the
// materialized views in schema, a bare name among those of the default schema;
// see [sameSchema]. PostgreSQL indexes a materialized view as it indexes a
// table, in one namespace with the tables' indexes: measured on 18.6, `DROP
// INDEX`, `ALTER INDEX ... RENAME TO` and `COMMENT ON INDEX` each reach an
// index of a materialized view, and `ALTER INDEX IF EXISTS ... RENAME TO`
// renames it rather than skipping.
func findNamedIndex(
	databases []*schemamodel.Database, document *Document, schema, name, sourcePlatform string,
) (namedIndex, bool) {
	// Resolve only the owner of the matching index. A schema dump with an
	// ATTACH PARTITION per index would otherwise visit every table's indexes
	// for every attachment.
	for _, owner := range databases {
		for i := range owner.Indexes {
			if !sameIndexName(sourcePlatform, owner.Indexes[i].Name, name) {
				continue
			}
			holder, found := indexHolder(databases, owner.Indexes[i], sourcePlatform)
			if !found || !sameSchema(sourcePlatform, schema, holder.schema) {
				continue
			}
			index := namedIndex{owner: owner, position: i, index: &owner.Indexes[i]}
			if holder.table == nil {
				index.view = holder.qualified
			} else {
				index.target = tableTarget(holder.table, databases, document, sourcePlatform)
			}
			return index, true
		}
	}
	// The name can also belong to a key the table declares as a constraint.
	for _, holder := range databases {
		for i := range holder.Tables {
			if !sameSchema(sourcePlatform, schema, holder.Tables[i].Schema) {
				continue
			}
			target := tableTarget(&holder.Tables[i], databases, document, sourcePlatform)
			if index, found := target.namedIndex(name); found {
				return index, true
			}
		}
	}
	return namedIndex{}, false
}

// tableTarget answers the alterTarget of a table a statement reached by
// something other than the table's name, such as one of its indexes.
func tableTarget(
	table *schemamodel.Table, databases []*schemamodel.Database, document *Document, sourcePlatform string,
) alterTarget {
	return alterTarget{
		written:        table.QualifiedName(),
		structName:     table.StructName,
		qualified:      table.QualifiedName(),
		table:          table,
		databases:      databases,
		sourcePlatform: sourcePlatform,
		statement:      &alterStatement{},
		keys:           &document.keys,
		document:       document,
	}
}

// namedIndex answers what the index name reaches on the table, if anything.
func (t alterTarget) namedIndex(name string) (namedIndex, bool) {
	for _, database := range t.databases {
		for _, definition := range schemaext.DefinedConstraints(database.FeatureObjects) {
			if definition.Indexed && t.ownsConstraint(definition.Ref) &&
				sameIndexName(t.sourcePlatform, normalizeSQLIdentifier("", definition.Ref.Name.Source), name) {
				ref := definition.Ref
				return namedIndex{target: t, owner: database, owned: &ref}, true
			}
		}
		for i := range database.Indexes {
			if sameIndexName(t.sourcePlatform, database.Indexes[i].Name, name) && t.ownsIndex(database.Indexes[i]) {
				return namedIndex{target: t, owner: database, position: i, index: &database.Indexes[i]}, true
			}
		}
		for i := range database.Constraints {
			constraint := &database.Constraints[i]
			if constraint.StructName == t.structName && sameIndexName(t.sourcePlatform, constraint.Name, name) && isIndexBacked(*constraint) {
				return namedIndex{target: t, constraint: constraint}, true
			}
		}
	}
	if hasPrimaryKey(t.databases, *t.table) && sameIndexName(t.sourcePlatform, primaryKeyIndexName(*t.table, t.sourcePlatform), name) {
		return namedIndex{target: t, primaryKey: true}, true
	}
	if field := t.columnWithKey(name); field != nil {
		return namedIndex{target: t, column: field}, true
	}
	return namedIndex{}, false
}

// sameIndexName reports whether written, an index name a statement writes,
// reaches declared, the name of an index or of a constraint the schema
// declares, as the dialect's server compares index names
// ([descriptor.Identifiers.IndexNames]).
//
// Measured on SQLite 3.54, which folds ASCII letters: `CREATE INDEX i ON t
// (a); DROP INDEX I` drops i, `CREATE INDEX "Ix" ...; DROP INDEX "iX"` drops
// Ix, and `CREATE INDEX "Ärger" ...; DROP INDEX "ärger"` answers "no such
// index". A server that compares a catalog's names by its collation, as SQL
// Server does, is compared exactly: the read has no collation to fold by. On a
// server that stores a bare name folded and a quoted one as written, as Oracle
// does, both names arrive as the server stores them, and they are compared
// exactly ([resolveDeclaredName]).
func sameIndexName(sourcePlatform, declared, written string) bool {
	if declared == written {
		return true
	}
	facts := factsOf(sourcePlatform)
	if facts.foldsUnquoted {
		return false
	}
	switch facts.indexNames {
	case identifier.ComparisonASCIIInsensitive, identifier.ComparisonASCIIFoldedNonASCIIUnknown,
		identifier.ComparisonUnicodeInsensitive:
		return facts.indexNames.IdentityKey(declared) == facts.indexNames.IdentityKey(written)
	default:
		return false
	}
}
