package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

// TestPrimaryKeyNameRefusal pins which names each engine cannot give a primary
// key, as the descriptor states it: every name on ClickHouse, whose key is a
// clause of the table; every name but PRIMARY, in any ASCII letter case, on
// MySQL and MariaDB, which compare index names so; none on PostgreSQL, which
// keeps the name it is given, and none on a dialect with no descriptor. An
// empty name asks for nothing. A non-ASCII letter is not folded, since the two
// servers fold one differently.
func TestPrimaryKeyNameRefusal(t *testing.T) {
	tests := []struct {
		name, dialect, key, want string
	}{
		{name: "ClickHouse", dialect: "clickhouse", key: "items_pk", want: "clickhouse keeps no name for a primary key, which is a clause of the table"},
		{name: "ClickHouse with no name", dialect: "clickhouse"},
		{name: "MySQL", dialect: "mysql", key: "items_pk", want: "mysql names every primary key PRIMARY"},
		{name: "MySQL's own name", dialect: "mysql", key: "primary"},
		{name: "MySQL's own name as the server spells it", dialect: "mysql", key: "PRIMARY"},
		{name: "MariaDB", dialect: "mariadb", key: "items_pk", want: "mariadb names every primary key PRIMARY"},
		{name: "MariaDB's own name", dialect: "mariadb", key: "Primary"},
		{name: "a dotted capital I", dialect: "mysql", key: "PR\u0130MARY", want: "mysql names every primary key PRIMARY"},
		{name: "PostgreSQL", dialect: "postgres", key: "items_pk"},
		{name: "no descriptor", dialect: "nosuchdb", key: "items_pk"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(schemaprep.PrimaryKeyNameRefusal(test.dialect, test.key), qt.Equals, test.want)
		})
	}
}

// TestValidatePrimaryKeyNames_HappyPath pins the schemas a desired state may
// declare a primary key name in: an engine that keeps the name it is given, on
// the table and in a PRIMARY KEY constraint, a dialect with no descriptor, and
// on MySQL and MariaDB the name the server gives every key, PRIMARY. A nil
// database declares nothing, on ClickHouse too, and neither does a table with
// an unnamed key.
func TestValidatePrimaryKeyNames_HappyPath(t *testing.T) {
	named := &schemamodel.Database{Tables: []schemamodel.Table{{Name: "items", PrimaryKeyName: "items_pk"}}}
	constrained := &schemamodel.Database{Tables: []schemamodel.Table{{Name: "items", StructName: "Item"}},
		Constraints: []schemamodel.Constraint{{StructName: "Item", Name: "items_pk", Type: "PRIMARY KEY"}}}
	ownName := &schemamodel.Database{Tables: []schemamodel.Table{{Name: "items", StructName: "Item", PrimaryKeyName: "PRIMARY"}},
		Constraints: []schemamodel.Constraint{{StructName: "Item", Name: "primary", Type: "PRIMARY KEY"}}}
	unnamed := &schemamodel.Database{Tables: []schemamodel.Table{{Name: "items", PrimaryKey: []string{"id"}}}}
	tests := []struct {
		name     string
		database *schemamodel.Database
		dialect  string
	}{
		{name: "PostgreSQL", database: named, dialect: "postgres"},
		{name: "a constraint on PostgreSQL", database: constrained, dialect: "postgres"},
		{name: "MySQL's own name", database: ownName, dialect: "mysql"},
		{name: "MariaDB's own name", database: ownName, dialect: "mariadb"},
		{name: "an unnamed key on MySQL", database: unnamed, dialect: "mysql"},
		{name: "an unnamed key on ClickHouse", database: unnamed, dialect: "clickhouse"},
		{name: "no descriptor", database: named, dialect: "nosuchdb"},
		{name: "no database on ClickHouse", dialect: "clickhouse"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(schemaprep.ValidatePrimaryKeyNames(test.database, test.dialect), qt.IsNil)
		})
	}
}

// TestValidatePrimaryKeyNames_FailurePath pins the refusal of a name the
// engine cannot give the key, on the table as a SQL or DBML file names it and
// in a PRIMARY KEY constraint as a YAML file or a Go annotation names it, on
// ClickHouse, whose key has no name, and on MySQL and MariaDB, which name
// every key PRIMARY. The first table in declaration order is named.
func TestValidatePrimaryKeyNames_FailurePath(t *testing.T) {
	onTable := &schemamodel.Database{Tables: []schemamodel.Table{
		{Name: "plain"},
		{Name: "items", PrimaryKeyName: "items_pk"},
	}}
	inConstraint := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "plain", StructName: "Plain"}, {Name: "items", StructName: "Item"}},
		Constraints: []schemamodel.Constraint{
			{StructName: "Plain", Name: "plain_positive", Type: "CHECK"},
			{StructName: "Item", Name: "items_pk", Type: "PRIMARY KEY"},
		},
	}
	inTopLevelConstraint := &schemamodel.Database{
		Tables:      []schemamodel.Table{{Name: "items"}},
		Constraints: []schemamodel.Constraint{{Table: "items", Name: "items_pk", Type: "primary key"}},
	}
	const clickhouse = `clickhouse keeps no name for a primary key, which is a clause of the table`
	tests := []struct {
		name     string
		database *schemamodel.Database
		dialect  string
		reason   string
	}{
		{name: "on the table on ClickHouse", database: onTable, dialect: "clickhouse", reason: clickhouse},
		{name: "in a constraint on ClickHouse", database: inConstraint, dialect: "clickhouse", reason: clickhouse},
		{name: "on the table on MySQL", database: onTable, dialect: "mysql", reason: "mysql names every primary key PRIMARY"},
		{name: "in a constraint on MySQL", database: inConstraint, dialect: "mysql", reason: "mysql names every primary key PRIMARY"},
		{name: "on the table on MariaDB", database: onTable, dialect: "mariadb", reason: "mariadb names every primary key PRIMARY"},
		{name: "in a top-level constraint on MariaDB", database: inTopLevelConstraint, dialect: "mariadb",
			reason: "mariadb names every primary key PRIMARY"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := schemaprep.ValidatePrimaryKeyNames(test.database, test.dialect)

			c.Assert(err, qt.ErrorIs, schemaprep.ErrPrimaryKeyNameLost)
			c.Assert(err, qt.ErrorMatches, `the engine cannot give the primary key that name: table "items" declares primary key "items_pk", `+
				`and `+test.reason+`, so the key cannot carry the name; remove the name`)
		})
	}
}
