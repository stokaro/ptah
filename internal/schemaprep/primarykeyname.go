package schemaprep

import (
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlservername"
	"ptah.run/internal/tableref"
)

// DerivedPrimaryKeyName is the name Ptah writes for the primary key of the
// table named table when nobody named the key, on a server that would name
// such a key with a hash ([descriptor.ConstraintNamingServerHash]): the bare
// name of the table with _pkey ([sqlservername.PrimaryKey]). The second
// result is false on any other server, which names the key itself.
func DerivedPrimaryKeyName(table, dialect string) (string, bool) {
	if describe(dialect).constraintNaming != descriptor.ConstraintNamingServerHash {
		return "", false
	}
	leaf := table
	if ref, ok := tableref.Parse(table); ok {
		leaf = ref.Name
	}
	return sqlservername.PrimaryKey(leaf), true
}

// numberedPrimaryKeyName is the derived name of the primary key of the table
// named table followed by number, cut to the length the server takes
// ([sqlservername.NumberedPrimaryKey]).
func numberedPrimaryKeyName(table string, number int) string {
	leaf := table
	if ref, ok := tableref.Parse(table); ok {
		leaf = ref.Name
	}
	return sqlservername.NumberedPrimaryKey(leaf, number)
}

// NameCreatedPrimaryKey answers table with the name its unnamed primary key,
// which a plan creates, takes past the names the feature objects of database
// and the ones held answers hold in the object namespace of its schema
// ([FeatureNamesBesideChecks], [HeldNamesBesideChecks]): the name Ptah derives ([DerivedPrimaryKeyName])
// with the first number from 1 that none of them holds, cut to the length the
// server takes ([sqlservername.NumberedPrimaryKey]). A key declared on its
// columns is listed on the table too, since a named key is written as a
// constraint of the table. Measured on SQL Server 2025, CREATE TABLE nt with
// an unnamed primary key fails with error 2714 beside a synonym nt_pkey. The
// second result is false, and table is returned as it is, where the derived
// name is free, where table names its key or the server names it
// ([schemamodel.Table.PrimaryKeyServerNamed]), where it has no primary key,
// and on a server that names an unnamed key itself.
//
// Only a key the plan creates takes such a name: the key of a table the plan
// creates, and a key the plan adds to a table that holds none. Measured on
// SQL Server 2025, ALTER TABLE nt ADD CONSTRAINT nt_pkey PRIMARY KEY fails
// with error 2714 beside a synonym nt_pkey too. A key the database holds
// pairs with its declaration under the name the database gives it, a name
// the server chose included, and a name set here would rename it.
func NameCreatedPrimaryKey(database *schemamodel.Database, table schemamodel.Table, dialect string, held HeldNamesBesideChecks) (schemamodel.Table, bool) {
	derived, writes := DerivedPrimaryKeyName(table.Name, dialect)
	if !writes || table.PrimaryKeyName != "" || table.PrimaryKeyServerNamed || !hasPrimaryKey(database, table) {
		return table, false
	}
	taken := newTakenNames(dialect)
	for _, name := range namesBesideForeignKeys(database, table.Schema, dialect, held) {
		taken.add(name)
	}
	if !taken.has(derived) {
		return table, false
	}
	for number := 1; ; number++ {
		if name := numberedPrimaryKeyName(table.Name, number); !taken.has(name) {
			table.PrimaryKeyName = name
			break
		}
	}
	if len(table.PrimaryKey) == 0 && len(table.PrimaryKeyParts) == 0 {
		for _, field := range database.Fields {
			if field.StructName == table.StructName && field.Primary {
				table.PrimaryKey = append(slices.Clone(table.PrimaryKey), field.Name)
			}
		}
	}
	return table, true
}

// NameCreatedPrimaryKeys answers database with every unnamed primary key
// named past the names its feature objects hold ([NameCreatedPrimaryKey]),
// as a render names them: a render creates every table it writes. The input
// is not modified; a database that needs no name is returned as it is.
// A render and a plan of the same declaration then write one name for the
// key. Without it a render beside a declared synonym nt_pkey writes
// CONSTRAINT nt_pkey, which fails with error 2714 at CREATE SYNONYM on SQL
// Server 2025, where a plan names the key nt_pkey1.
func NameCreatedPrimaryKeys(database *schemamodel.Database, dialect string) *schemamodel.Database {
	if database == nil {
		return nil
	}
	var named *schemamodel.Database
	for i, table := range database.Tables {
		keyed, renamed := NameCreatedPrimaryKey(database, table, dialect, nil)
		if !renamed {
			continue
		}
		if named == nil {
			copied := *database
			copied.Tables = slices.Clone(database.Tables)
			named = &copied
		}
		named.Tables[i] = keyed
	}
	if named == nil {
		return database
	}
	return named
}

// hasPrimaryKey reports whether table declares a primary key: a key column
// list, a column that is the key, or a PRIMARY KEY constraint of its own.
func hasPrimaryKey(database *schemamodel.Database, table schemamodel.Table) bool {
	if len(table.PrimaryKey) > 0 || len(table.PrimaryKeyParts) > 0 {
		return true
	}
	for _, field := range database.Fields {
		if field.StructName == table.StructName && field.Primary {
			return true
		}
	}
	for _, constraint := range database.Constraints {
		if strings.EqualFold(strings.TrimSpace(constraint.Type), "PRIMARY KEY") && ConstraintBelongsToTable(constraint, table) {
			return true
		}
	}
	return false
}
