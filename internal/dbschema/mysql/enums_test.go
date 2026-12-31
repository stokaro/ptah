package mysql_test

import (
	"database/sql/driver"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mysql"
)

// typedColumn is one row of information_schema.COLUMNS: the table or the view
// it belongs to, its name and its full type.
type typedColumn struct{ relation, name, columnType string }

// answerTypedColumns answers a reader of the database app as a server that
// holds columns. Every relation in views is a view, and every other one a
// table.
func answerTypedColumns(columns []typedColumn, views ...string) dbtest.QueryHandler {
	return dbtest.MySQLSession(dbtest.MySQLVersion, dbtest.MySQLAllGrants, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "SELECT DATABASE()"):
			return dbtest.QueryResult{Columns: []string{"DATABASE()"}, Rows: [][]driver.Value{{"app"}}}, nil
		case strings.Contains(query, "TABLE_TYPE IN ('BASE TABLE'"):
			result := dbtest.QueryResult{Columns: []string{"TABLE_NAME", "TABLE_TYPE", "TABLE_COMMENT", "TABLE_COLLATION", "ROW_FORMAT", "ENGINE", "DEFAULT_ENGINE", "CREATE_OPTIONS"}}
			var tables []string
			for _, column := range columns {
				if !slices.Contains(views, column.relation) && !slices.Contains(tables, column.relation) {
					tables = append(tables, column.relation)
					result.Rows = append(result.Rows, []driver.Value{column.relation, "BASE TABLE", "", "utf8mb4_0900_ai_ci", "Dynamic", "", "", ""})
				}
			}
			return result, nil
		case strings.Contains(query, "FROM information_schema.COLUMNS") && strings.Contains(query, "COLUMN_COMMENT"):
			result := dbtest.QueryResult{Columns: fakeViewColumns(nil, "").Columns}
			for position, column := range columns {
				dataType, _, _ := strings.Cut(column.columnType, "(")
				result.Rows = append(result.Rows, []driver.Value{
					column.relation, column.name, dataType, column.columnType, "YES", nil, nil, nil, nil, int64(position + 1), nil, nil, "", "", "", nil,
				})
			}
			return result, nil
		case strings.Contains(query, "FROM information_schema.VIEWS"):
			result := dbtest.QueryResult{Columns: []string{"TABLE_NAME", "VIEW_DEFINITION", "CHECK_OPTION", "SECURITY_TYPE", "DEFINER", "CURRENT_USER()"}}
			for _, view := range views {
				result.Rows = append(result.Rows, []driver.Value{view, "select 1 AS `state`", "NONE", "DEFINER", "root@%", "root@%"})
			}
			return result, nil
		}
		return dbtest.QueryResult{}, nil
	})
}

// TestReader_EnumsAreTheEnumColumnsOfTables_HappyPath covers stokaro/ptah#1716
// and stokaro/ptah#8122.
//
// MySQL has no enum type in its catalog: an enum is a COLUMN whose type carries
// a value list. Naming each one after those values -- `enum_active_inactive` --
// makes the identity a function of the thing most likely to change: adding one
// value renames the declaration `schema inspect` prints and, through
// `introspect`, the generated Go type and every constant, so
// EnumActiveInactive becomes EnumActiveInactiveArchived and
// EnumActiveInactiveActive becomes EnumActiveInactiveArchivedActive, and an
// author who has committed those models gets a rename across their code for
// adding a value.
//
// The rows below are what the two namings disagree about. The same value list
// on two columns is TWO enums here, because the engine has no shared type for
// them to be; naming by values collapses them into one and asserts a
// relationship the database does not record. A view column that selects an
// enum column has its type in the catalog, and is no enum of its own.
func TestReader_EnumsAreTheEnumColumnsOfTables_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		columns []typedColumn
		views   []string
		want    []catalog.Enum
	}{
		{
			name:    "the name is the column, not the values",
			columns: []typedColumn{{"users", "state", "enum('active','inactive')"}},
			want:    []catalog.Enum{{Name: "users_state", Values: []string{"active", "inactive"}}},
		},
		{
			name:    "adding a value leaves the name alone",
			columns: []typedColumn{{"users", "state", "enum('active','inactive','archived')"}},
			want:    []catalog.Enum{{Name: "users_state", Values: []string{"active", "inactive", "archived"}}},
		},
		{
			name:    "one value list on two columns is two enums",
			columns: []typedColumn{{"orders", "state", "enum('open','closed')"}, {"tickets", "state", "enum('open','closed')"}},
			want: []catalog.Enum{
				{Name: "orders_state", Values: []string{"open", "closed"}},
				{Name: "tickets_state", Values: []string{"open", "closed"}},
			},
		},
		{
			name:    "two columns of one table stay apart, in the order of their names",
			columns: []typedColumn{{"t", "level", "enum('low','high')"}, {"t", "kind", "enum('a','b')"}},
			want: []catalog.Enum{
				{Name: "t_kind", Values: []string{"a", "b"}},
				{Name: "t_level", Values: []string{"low", "high"}},
			},
		},
		{
			name:    "a type carrying no values is skipped rather than named",
			columns: []typedColumn{{"t", "broken", "enum()"}, {"t", "kind", "enum('a')"}},
			want:    []catalog.Enum{{Name: "t_kind", Values: []string{"a"}}},
		},
		{
			name:    "a SET is no enum",
			columns: []typedColumn{{"t", "flags", "set('a','b')"}, {"t", "id", "int"}},
		},
		{
			name:    "a view column that selects an enum column",
			columns: []typedColumn{{"en", "state", "enum('a','b')"}, {"ev", "state", "enum('a','b')"}},
			views:   []string{"ev"},
			want:    []catalog.Enum{{Name: "en_state", Values: []string{"a", "b"}}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			reader := mysql.NewMySQLReader(dbtest.Open(c, answerTypedColumns(test.columns, test.views...)).SQL, "")

			schema, err := reader.ReadSchemaContext(c.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(schema.Enums, qt.DeepEquals, test.want)
			c.Assert(schema.Views, qt.HasLen, len(test.views))
		})
	}
}
