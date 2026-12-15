package mssql

// White-box testing required: the column read is package-local, and the name
// of a default it carries reaches no exported API without a live server.

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
)

// TestReadColumnsByTable_CarriesTheDefaultName pins that the name a statement
// gave a default reaches the column, and that a default whose name the query
// leaves out, as it leaves out a name the server made up, reads as unnamed
// (stokaro/ptah#7113).
func TestReadColumnsByTable_CarriesTheDefaultName(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c.TB, answeringDefaultNames)
	reader := NewSQLServerReader(db.SQL, "dbo")

	columns, err := reader.readColumnsByTable(c.Context())

	c.Assert(err, qt.IsNil)
	names := make(map[string]string)
	for _, column := range columns[catalogTableKey{schema: "dbo", table: "t"}] {
		names[column.Name] = column.DefaultConstraintName
	}
	c.Assert(names, qt.DeepEquals, map[string]string{"code": "df_t_code", "n": ""})
}

// answeringDefaultNames is a table with a named default and one the server
// named, whose name the projection answers as NULL.
func answeringDefaultNames(_ string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	return dbtest.QueryResult{
		Columns: []string{
			"schema_name", "table_name", "column_name", "type_name",
			"max_length", "precision", "scale", "is_nullable",
			"is_identity", "ident_seed", "ident_incr", "column_id",
			"default_definition", "default_name", "generated_expression", "is_persisted", "comment", "collation_name", "database_collation", "is_user_defined",
		},
		Rows: [][]driver.Value{
			{"dbo", "t", "code", "nvarchar",
				int64(10), int64(0), int64(0), true,
				int64(0), nil, nil, int64(1), "(N'x')", "df_t_code", nil, nil, nil, nil, "SQL_Latin1_General_CP1_CI_AS", false},
			{"dbo", "t", "n", "int",
				int64(4), int64(10), int64(0), true,
				int64(0), nil, nil, int64(2), "((0))", nil, nil, nil, nil, nil, "SQL_Latin1_General_CP1_CI_AS", false},
		},
	}, nil
}
