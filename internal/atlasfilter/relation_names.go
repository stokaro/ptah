package atlasfilter

import (
	"cmp"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mysqlname"
)

// relationNames is how the target compares the names of a generated state,
// for one question: which declared relation does an index, a trigger, a grant
// or another child belong to. A child may write the name of its relation in
// another spelling than the declaration does. The server reads both as one
// name, so the child leaves with the relation and stays with it. Compared as
// bytes, a trigger declared ON V belongs to no view of a file that declares
// v: it leaves the declared side alone, and the plan drops the trigger the
// database holds.
//
// The rule is the target's own. PostgreSQL, ClickHouse, and a MySQL server
// that keeps names apart hold V and v as two relations, and there a child of
// one is no child of the other. A selector still meets every name as written.
type relationNames struct {
	// key gives two spellings the target reads as one schema or relation name
	// one value, and column does so for a column name.
	key, column func(string) string
	// fold is the UnquotedFold of the state; see [Scope.Dialect].
	fold identifier.Fold
	// effectiveSchema resolves the schema of a name written without one.
	effectiveSchema func(string) string
}

// relationNames is how the scope's target compares the names of a generated
// state: the rules the scope's bindings were captured under, the offline rules
// of its dialect where there are none, and the folding a MySQL-family
// connection read for schema and relation names.
func (s Scope) relationNames() relationNames {
	semantics := s.Bindings.Identifiers()
	if semantics.TableNames == "" {
		semantics = identifier.ForDialect(s.Dialect)
	}
	names := relationNames{
		key: semantics.TableIdentityKey, column: semantics.ColumnIdentityKey,
		fold:            s.fold(),
		effectiveSchema: func(schema string) string { return cmp.Or(schema, s.DefaultSchema) },
	}
	if s.NameFolding == catalog.NameFoldingFolds {
		names.key = mysqlname.Lowered
	}
	return names
}

// asWritten is the relation key of a state whose names are a catalog's own: a
// read reports a child under the stored name of its relation.
func asWritten(name string) string { return name }

// relation is the schema and the name that spelled writes, as a declared
// table keeps them.
func (n relationNames) relation(spelled string) schemamodel.Table {
	return generatedViewTable(spelled, n.fold)
}

// identity is the value two spellings of one relation share. A relation
// written without a schema stands in the default one.
func (n relationNames) identity(relation schemamodel.Table) relationID {
	return relationID{schema: n.key(n.effectiveSchema(relation.Schema)), name: n.key(relation.Name)}
}

// relationID is a relation under the target's own comparison of names.
type relationID struct{ schema, name string }

// matches reports whether name can stand for table: it names the table in
// full or in the default schema, it is the bare name of a table in any
// schema, or it is empty, for a child its struct ties to the table.
func (n relationNames) matches(table schemamodel.Table, name string) bool {
	if name = strings.TrimSpace(name); name == "" {
		return true
	}
	written := n.relation(name)
	return n.identity(written) == n.identity(table) || written.Schema == "" && n.key(written.Name) == n.key(table.Name)
}
