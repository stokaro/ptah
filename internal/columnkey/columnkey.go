// Package columnkey names the key a column's own UNIQUE builds, as the server
// names it, on the engines whose naming is measured.
//
// The schema comparison and the migration planners need one answer. The
// comparison reads the database key under that name as the column's own, and
// plans every other key over the column for removal. A planner drops a removed
// key that holds the name before the column takes its key; otherwise the server
// gives the column's key another name, and the next comparison plans it again.
// Two copies of the rule would agree when the second is written and drift when
// the first changes.
//
// Measured on MySQL 8.4.11 and 26.7.0, MariaDB 11.8.9 and 12.3.3 and
// PostgreSQL 18.6, with Atlas CE v1.3.0 comparing a file that writes `x int
// UNIQUE` on table c with a database whose one key over x has another name:
//
//	key in the database   MySQL, MariaDB                     PostgreSQL
//	c_x_uq                DROP INDEX c_x_uq, ADD ... x (x)   DROP c_x_uq, ADD c_x_key
//	x                     synced                             DROP x, ADD c_x_key
//	c_x_key               DROP INDEX c_x_key, ADD ... x (x)  synced
package columnkey

import (
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintowner"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/pgname"
	"ptah.run/internal/pgnamespace"
)

// keyNamings holds what each descriptor states about naming a column's own
// key, and the zero answer, which names no key, for a dialect the process
// registry does not describe. The comparison and the planners ask once per
// column and key, and copying the whole descriptor through platform.Lookup
// costs more than naming one.
var keyNamings = descriptortable.New(func(described descriptor.Dialect) keyNaming {
	return keyNaming{columnKeys: described.ColumnKeys, baseBytes: described.IndexNaming.BaseBytes}
})

// keyNaming is what [keyNamings] holds for one dialect: its ColumnKeys and its
// IndexNaming.BaseBytes.
type keyNaming struct {
	columnKeys descriptor.ColumnKeyNaming
	baseBytes  int
}

// naming is the dialect descriptor's naming of a column's own key, or empty
// where none is measured or the dialect is not described.
func naming(dialect string) descriptor.ColumnKeyNaming {
	return keyNamings.Get(dialect).columnKeys
}

// Named reports whether the package names a column's own UNIQUE on dialect:
// whether the dialect's descriptor states how its server names the key. On
// another engine the naming is not measured, and a caller keeps the column's
// uniqueness with whichever key covers the column.
func Named(dialect string) bool {
	return naming(dialect) != ""
}

// Name answers the name the server of dialect gives the own UNIQUE of column
// on table, and false where [Named] is false. table is the bare relation name,
// without its schema. taken reports whether another key of the table holds a
// name; a nil taken holds none.
//
// MySQL and MariaDB name the key after the column, with `_2` and on where
// another key of the table holds that name, keeping as much of the column as
// the descriptor's IndexNaming.BaseBytes says; see [mysqlname.IndexName].
// taken answers for the table's index names there.
//
// PostgreSQL names it `<table>_<column>_key`, with `1` and on where a relation
// or a constraint of the schema holds that name; see [pgname.Constraint].
// taken answers for both namespaces of the table's schema there; see
// [pgnamespace.ConstraintNames] and [pgnamespace.RelationNames]. Measured on PostgreSQL
// 18.6, `ALTER TABLE c ADD COLUMN x int UNIQUE` beside an index c_x_key over y
// names the key c_x_key1.
func Name(dialect, table, column string, taken func(string) bool) (string, bool) {
	if taken == nil {
		taken = func(string) bool { return false }
	}
	described := keyNamings.Get(dialect)
	switch described.columnKeys {
	case descriptor.ColumnKeyAfterColumn:
		return mysqlname.IndexName(described.baseBytes, column, taken), true
	case descriptor.ColumnKeyTableColumnKey:
		return pgname.Constraint(table, []string{column}, "key", taken), true
	default:
		return "", false
	}
}

// Taken reports whether a name the databases hold keeps the own UNIQUE of a
// column of table from the name the server tries first; it is the taken
// argument of [Name]. The schema comparison reads it from the desired state,
// and the SQL reader from the schema it has read so far, so the two resolve a
// column's key to one name.
//
// On MySQL and MariaDB that is an index name of the table: an index, a UNIQUE
// constraint, or the primary key's reserved PRIMARY. On PostgreSQL it is a
// relation or a constraint anywhere in the table's schema; see
// [pgnamespace.ConstraintNames] and [pgnamespace.RelationNames]. A column's own UNIQUE
// holds a name in both, and none is counted here: the column whose name is
// asked for would count its own, and another column's is `<column>` or
// `<table>_<column>_key` of a different column.
func Taken(dialect string, databases []*schemamodel.Database, table schemamodel.Table) func(string) bool {
	if naming(dialect) == descriptor.ColumnKeyTableColumnKey {
		constraints := pgnamespace.ConstraintNames(databases, table.Schema)
		relations := pgnamespace.RelationNames(databases, table.Schema)
		return func(name string) bool { return constraints.Taken(name) || relations.Taken(name) }
	}
	var tables []schemamodel.Table
	for _, database := range databases {
		if database != nil {
			tables = append(tables, database.Tables...)
		}
	}
	names := []string{"PRIMARY"}
	for _, database := range databases {
		if database == nil {
			continue
		}
		owners := schemamodel.ResolveIndexTableNames(database.Indexes, tables)
		for position, index := range database.Indexes {
			if owners[position] == table.QualifiedName() {
				names = append(names, index.Name)
			}
		}
		for _, constraint := range database.Constraints {
			if strings.EqualFold(constraint.Type, "UNIQUE") &&
				constraintowner.TableName(constraint, tables) == table.QualifiedName() {
				names = append(names, constraint.Name)
			}
		}
	}
	return func(name string) bool {
		return slices.ContainsFunc(names, func(held string) bool { return Same(dialect, held, name) })
	}
}

// Same reports whether the server of dialect reads two key names as one. MySQL
// and MariaDB compare index names without case, so a key named `X` over x is
// the column's own there; Atlas CE renames it to `x`, which changes
// nothing the server tells apart. Other engines compare the names as written.
func Same(dialect, a, b string) bool {
	if naming(dialect) == descriptor.ColumnKeyAfterColumn {
		return strings.EqualFold(a, b)
	}
	return a == b
}

// Shares reports whether a constraint of kind, on the column's table, holds a
// name the column's own key cannot take on dialect.
//
// On MySQL and MariaDB a UNIQUE constraint is an index, and a table's index
// names are one namespace; a CHECK and a foreign key name another, so a CHECK
// named `x` leaves the key `x` free. On PostgreSQL every constraint of a table
// shares one namespace: ADD CONSTRAINT c_x_key UNIQUE (x) beside a CHECK named
// c_x_key answers `constraint "c_x_key" for relation "c" already exists`.
// Measured on MySQL 8.4.11 and PostgreSQL 18.6.
func Shares(dialect, kind string) bool {
	switch naming(dialect) {
	case descriptor.ColumnKeyAfterColumn:
		return strings.EqualFold(kind, "UNIQUE")
	case descriptor.ColumnKeyTableColumnKey:
		return true
	default:
		return false
	}
}
