package sqlschema_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlschema"
)

// tableCheckNames lists the table CHECKs database carries as
// `<table> <name>: <expression>`, sorted.
func tableCheckNames(database *schemamodel.Database) []string {
	var names []string
	for _, constraint := range database.Constraints {
		if strings.EqualFold(constraint.Type, "CHECK") {
			names = append(names, constraint.Table+" "+constraint.Name+": "+constraint.CheckExpression)
		}
	}
	slices.Sort(names)
	return names
}

// itemsWithChecks is the Go entity of table items with columns id, n and m,
// declaring checks as table CHECKs, each unnamed where its name is empty.
func itemsWithChecks(checks ...schemamodel.Constraint) *schemamodel.Database {
	for i := range checks {
		checks[i].StructName, checks[i].Table, checks[i].Type = "Item", "items", "CHECK"
	}
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Item", Name: "items"}},
		Fields: []schemamodel.Field{
			{StructName: "Item", Name: "id", Type: "INT", Primary: true},
			{StructName: "Item", Name: "n", Type: "INT", Nullable: true},
			{StructName: "Item", Name: "m", Type: "INT", Nullable: true},
		},
		Constraints: checks,
	}
}

// besideView adds to database a view of name in the default schema.
func besideView(name string, database *schemamodel.Database) *schemamodel.Database {
	database.Views = append(database.Views, schemamodel.View{Name: name, Body: "SELECT 1 AS one"})
	return database
}

// TestRead_SQLServerUnnamedCheckNames_HappyPath names an unnamed table CHECK
// of a schema file read for SQL Server and the same CHECK declared by a Go
// entity alike. SQL Server would name it with a hash that differs from one
// database to the next, so Ptah writes the name; a CHECK the two readers name
// apart is created under one name and looked for under the other, and every
// plan adds it again (stokaro/ptah#7311). The name passes over a view of the
// schema, which SQL Server holds in one namespace with its constraints, as the
// reader reads the statement that declares the CHECK: the read answers the
// name without the later pass of [schemaprep.AssignDefaultCheckNames].
func TestRead_SQLServerUnnamedCheckNames_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		sql    string
		entity *schemamodel.Database
		want   []string
	}{
		{
			name:   "a condition on one column",
			sql:    "CREATE TABLE items (id INT PRIMARY KEY, n INT, m INT, CHECK (n > 0));",
			entity: itemsWithChecks(schemamodel.Constraint{CheckExpression: "n > 0"}),
			want:   []string{"items items_n_check: n > 0"},
		},
		{
			name:   "a condition on two columns",
			sql:    "CREATE TABLE items (id INT PRIMARY KEY, n INT, m INT, CHECK (n < m));",
			entity: itemsWithChecks(schemamodel.Constraint{CheckExpression: "n < m"}),
			want:   []string{"items items_check: n < m"},
		},
		{
			name: "two conditions on one column",
			sql:  "CREATE TABLE items (id INT PRIMARY KEY, n INT, m INT, CHECK (n > 0), CHECK (n < 9));",
			entity: itemsWithChecks(
				schemamodel.Constraint{CheckExpression: "n > 0"}, schemamodel.Constraint{CheckExpression: "n < 9"},
			),
			want: []string{"items items_n_check1: n < 9", "items items_n_check: n > 0"},
		},
		{
			name: "a named CHECK takes the name first",
			sql:  "CREATE TABLE items (id INT PRIMARY KEY, n INT, m INT, CONSTRAINT items_n_check CHECK (n < 9), CHECK (n > 0));",
			entity: itemsWithChecks(
				schemamodel.Constraint{Name: "items_n_check", CheckExpression: "n < 9"}, schemamodel.Constraint{CheckExpression: "n > 0"},
			),
			want: []string{"items items_n_check1: n > 0", "items items_n_check: n < 9"},
		},
		{
			name:   "a view holds the name",
			sql:    "CREATE VIEW items_n_check AS SELECT 1 AS one; CREATE TABLE items (id INT PRIMARY KEY, n INT, m INT, CHECK (n > 0));",
			entity: besideView("items_n_check", itemsWithChecks(schemamodel.Constraint{CheckExpression: "n > 0"})),
			want:   []string{"items items_n_check1: n > 0"},
		},
		{
			name:   "a view holds the name of a CHECK an ALTER TABLE adds",
			sql:    "CREATE VIEW items_n_check AS SELECT 1 AS one; CREATE TABLE items (id INT PRIMARY KEY, n INT, m INT); ALTER TABLE items ADD CHECK (n > 0);",
			entity: besideView("items_n_check", itemsWithChecks(schemamodel.Constraint{CheckExpression: "n > 0"})),
			want:   []string{"items items_n_check1: n > 0"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			read, _, err := sqlschema.Read([]byte(test.sql), platform.SQLServer)
			named := schemaprep.AssignDefaultCheckNames(test.entity, platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(tableCheckNames(&read), qt.DeepEquals, test.want)
			c.Assert(tableCheckNames(named), qt.DeepEquals, test.want)
		})
	}
}

// TestRead_SQLServerColumnCheckNames_HappyPath names an unnamed CHECK written
// on a column of a schema file read for SQL Server beside a CHECK of the table
// on the same column, or beside a CHECK named as the column's CHECK would be.
// The two take two names, the one written on the column first: with one name,
// a plan against the database drops one of the CHECKs the file declares, and
// the file fails on an empty database with error 2714 (stokaro/ptah#7382).
func TestRead_SQLServerColumnCheckNames_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		sql    string
		column string
		table  []string
	}{
		{
			name:   "a CHECK of the table on the same column",
			sql:    "CREATE TABLE items (id INT PRIMARY KEY, n INT CHECK (n > 0), m INT, CHECK (n < 9));",
			column: "items_n_check",
			table:  []string{"items items_n_check1: n < 9"},
		},
		{
			name:   "a CHECK named as the column's CHECK would be",
			sql:    "CREATE TABLE items (id INT PRIMARY KEY, n INT CHECK (n > 0), m INT, CONSTRAINT items_n_check CHECK (m > 0));",
			column: "items_n_check1",
			table:  []string{"items items_n_check: m > 0"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			read, _, err := sqlschema.Read([]byte(test.sql), platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(tableCheckNames(&read), qt.DeepEquals, test.table)
			c.Assert(schemaprep.ColumnCheckNames(read.Tables[0], read.Fields, read.Constraints, platform.SQLServer)["n"], qt.Equals, test.column)
		})
	}
}
