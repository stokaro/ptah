package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

// TestPrimaryKeyNameRefusal pins which names each engine cannot give a primary
// key, as the descriptor states it: every name on ClickHouse, whose key is a
// clause of the table; every name but PRIMARY, in any case, on MySQL; none on
// PostgreSQL, which keeps the name it is given, and none on a dialect with no
// descriptor. An empty name asks for nothing.
func TestPrimaryKeyNameRefusal(t *testing.T) {
	tests := []struct {
		name, dialect, key, want string
	}{
		{name: "ClickHouse", dialect: "clickhouse", key: "items_pk", want: "clickhouse keeps no name for a primary key, which is a clause of the table"},
		{name: "ClickHouse with no name", dialect: "clickhouse"},
		{name: "MySQL", dialect: "mysql", key: "items_pk", want: "mysql names every primary key PRIMARY"},
		{name: "MySQL's own name", dialect: "mysql", key: "primary"},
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

// TestValidatePrimaryKeyNames_HappyPath pins the schemas a schema file may
// declare a primary key name in: every engine whose grammar names a primary
// key, MySQL and MariaDB included, which accept CONSTRAINT items_pk PRIMARY
// KEY and name the key PRIMARY, and a dialect with no descriptor. A nil
// database declares nothing, on ClickHouse too.
func TestValidatePrimaryKeyNames_HappyPath(t *testing.T) {
	named := &schemamodel.Database{Tables: []schemamodel.Table{{Name: "items", PrimaryKeyName: "items_pk"}}}
	tests := []struct {
		name     string
		database *schemamodel.Database
		dialect  string
	}{
		{name: "PostgreSQL", database: named, dialect: "postgres"},
		{name: "MySQL", database: named, dialect: "mysql"},
		{name: "MariaDB", database: named, dialect: "mariadb"},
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

func TestValidatePrimaryKeyNames_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{Tables: []schemamodel.Table{
		{Name: "plain"},
		{Name: "items", PrimaryKeyName: "items_pk"},
	}}

	err := schemaprep.ValidatePrimaryKeyNames(database, "clickhouse")

	c.Assert(err, qt.ErrorIs, schemaprep.ErrPrimaryKeyNameLost)
	c.Assert(err, qt.ErrorMatches, `the engine cannot give the primary key that name: table "items" declares primary key "items_pk", `+
		`and clickhouse keeps no name for a primary key, which is a clause of the table, so the key cannot carry the name; remove the name`)
}
