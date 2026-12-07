package dbschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/dbschematogo"
)

// keyedTable is a catalog holding table t with a single-column primary key
// on id named name, as the dialect's reader reports it.
func keyedTable(name string, generated bool) *catalog.Database {
	return &catalog.Database{
		Tables: []catalog.Table{{
			Name: "t", Type: "BASE TABLE",
			Columns: []catalog.Column{{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true}},
		}},
		Constraints: []catalog.Constraint{{
			TableName: "t", Name: name, Type: "PRIMARY KEY", ColumnNames: []string{"id"}, GeneratedName: generated,
		}},
	}
}

// TestConvert_KeepsTheHeldPrimaryKeyName keeps the name of a primary key on a
// dialect whose converted declarations keep one. Measured on SQL Server 2025:
// `id int CONSTRAINT rich_pk PRIMARY KEY` is held as rich_pk, and a
// description that named no key created rich_pkey on the copy
// (stokaro/ptah#7113). A name the server made up is held too, and a DROP
// CONSTRAINT written against the source names it.
func TestConvert_KeepsTheHeldPrimaryKeyName(t *testing.T) {
	tests := []struct {
		name    string
		held    string
		dialect string
	}{
		{name: "chosen name", held: "rich_pk", dialect: "sqlserver"},
		{name: "name the server made up", held: "PK__t__3213E83F2B3A1E5C", dialect: "sqlserver"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), keyedTable(test.held, false), test.dialect, must.Must(builtin.New())))

			c.Assert(database.Tables[0].PrimaryKeyName, qt.Equals, test.held)
			c.Assert(database.Tables[0].PrimaryKey, qt.DeepEquals, []string{"id"})
		})
	}
}

// TestConvert_LeavesAPrimaryKeyUnnamed leaves the key unnamed where naming it
// would change nothing: the name is table_pkey, which a key declared without a
// name gets anyway, the reader marks the name as one the server chose, or the
// dialect's converted declarations keep no key name.
func TestConvert_LeavesAPrimaryKeyUnnamed(t *testing.T) {
	tests := []struct {
		name      string
		held      string
		generated bool
		dialect   string
	}{
		{name: "the name a declaration gets anyway", held: "t_pkey", dialect: "sqlserver"},
		{name: "a name the reader marks as generated", held: "PK__t__3213E83F2B3A1E5C", generated: true, dialect: "sqlserver"},
		{name: "a dialect that keeps no key name", held: "PRIMARY", dialect: "mysql"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), keyedTable(test.held, test.generated), test.dialect, must.Must(builtin.New())))

			c.Assert(database.Tables[0].PrimaryKeyName, qt.Equals, "")
		})
	}
}
