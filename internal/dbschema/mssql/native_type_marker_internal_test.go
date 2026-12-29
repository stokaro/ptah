package mssql

// White-box testing required: the column read is package-local and the marker
// it sets is not reachable through an exported API.

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
)

// A type read from SQL Server's catalog is marked as the target's own --
// stokaro/ptah#2147.
//
// The portable mapping turns a declared VARCHAR into NVARCHAR, because a schema
// written for several engines means Unicode by it. Applied to a type SQL Server
// itself reported, that is a different column: varchar is one byte per
// character and nvarchar is two. Without the marker a description of this
// database replayed as Unicode -- measured on SQL Server 2025, `varchar/50`
// came back `nvarchar/100` and `char/8` came back `nchar/16`.
func TestReadColumnsByTable_MarksTheTypeAsTheTargetsOwn(t *testing.T) {
	c := qt.New(t)

	db := dbtest.Open(t, answeringNativeTypes)
	reader := NewSQLServerReader(db.SQL, "dbo")

	columns, err := reader.readColumnsByTable(t.Context())

	c.Assert(err, qt.IsNil)
	byTable := columns[catalogTableKey{schema: "dbo", table: "t"}]
	c.Assert(byTable, qt.HasLen, 2)
	for _, column := range byTable {
		c.Assert(column.TypeIsDeclaredText, qt.IsTrue,
			qt.Commentf("column %q", column.Name))
	}
}

func answeringNativeTypes(_ string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	return dbtest.QueryResult{
		Columns: []string{
			"schema_name", "table_name", "column_name", "type_name",
			"max_length", "precision", "scale", "is_nullable",
			"is_identity", "ident_seed", "ident_incr", "column_id",
			"default_definition", "default_name", "generated_expression", "is_persisted", "comment", "collation_name", "database_collation", "type_schema",
		},
		Rows: [][]driver.Value{
			{"dbo", "t", "id", "int",
				int64(4), int64(10), int64(0), false,
				int64(1), int64(1), int64(1), int64(1), nil, nil, nil, nil, nil, nil, "SQL_Latin1_General_CP1_CI_AS", nil},
			{"dbo", "t", "a", "varchar",
				int64(50), int64(0), int64(0), false,
				int64(0), nil, nil, int64(2), nil, nil, nil, nil, nil, nil, "SQL_Latin1_General_CP1_CI_AS", nil},
		},
	}, nil
}

func TestReadColumnsByTable_DeclaredTypeNames(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, answeringDeclaredTypes)
	cols, err := NewSQLServerReader(db.SQL, "dbo").readColumnsByTable(t.Context())
	c.Assert(err, qt.IsNil)
	table := cols[catalogTableKey{schema: "dbo", table: "t"}]
	c.Assert(table, qt.HasLen, 2)
	c.Assert(table[0].ColumnType, qt.Equals, "app.PhoneNumber")
	c.Assert(table[0].DataType, qt.Equals, "app.PhoneNumber")
	c.Assert(table[1].ColumnType, qt.Equals, "VECTOR(1536)")
}

func answeringDeclaredTypes(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	if strings.Contains(query, "vector_dimensions") {
		return dbtest.QueryResult{Columns: []string{"schema", "table", "column", "dimensions", "base_type"}, Rows: [][]driver.Value{{"dbo", "t", "a", int64(1536), int64(0)}}}, nil
	}
	r, err := answeringNativeTypes(query, args)
	r.Rows[0][3] = "PhoneNumber"
	r.Rows[0][19] = "app"
	r.Rows[1][3] = "vector"
	return r, err
}
