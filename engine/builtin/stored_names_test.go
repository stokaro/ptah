package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgrole"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgpolicy"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/tableref"
)

// namesakeDatabase holds, for each entry of names, a table and a column of that
// name, the index of the same position in indexes over that column, and an
// index over the table's own column.
func namesakeDatabase(names, indexes []string) *schemamodel.Database {
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Holder", Name: "holder"}},
		Fields: []schemamodel.Field{{StructName: "Holder", Name: "id", Type: "INTEGER"}},
	}
	for i, name := range names {
		table := "T" + string(rune('a'+i))
		database.Tables = append(database.Tables, schemamodel.Table{StructName: table, Name: name, Engine: "InnoDB"})
		database.Fields = append(database.Fields,
			schemamodel.Field{StructName: table, Name: "id", Type: "INTEGER"},
			schemamodel.Field{StructName: "Holder", Name: name, Type: "INTEGER", Nullable: true},
		)
		database.Indexes = append(database.Indexes,
			schemamodel.Index{StructName: "Holder", Name: indexes[i], Fields: []string{name}},
			schemamodel.Index{StructName: table, Name: "on_" + table, Fields: []string{"id"}},
		)
	}
	return database
}

func tableNames(database schemamodel.Database) []string {
	names := make([]string, 0, len(database.Tables))
	for _, table := range database.Tables {
		names = append(names, table.Name)
	}
	return names
}

func columnNames(database schemamodel.Database, table string) []string {
	var names []string
	for _, declared := range database.Tables {
		for _, field := range database.Fields {
			if declared.Name == table && field.StructName == declared.StructName {
				names = append(names, field.Name)
			}
		}
	}
	return names
}

// indexNames lists each index as its name, its table and its columns.
func indexNames(database schemamodel.Database) []string {
	names := make([]string, 0, len(database.Indexes))
	for _, index := range database.Indexes {
		table, _ := tableref.Parse(index.TableName)
		names = append(names, index.Name+" on "+table.Name+" ("+strings.Join(index.Fields, ", ")+")")
	}
	return names
}

// A schema written as SQL and read back holds the names it was written with.
// Rendered with one level of quotes removed, x, "x", `x` and [x] were one
// column written four times (stokaro/ptah#7752).
func TestGetOrderedCreateStatements_NamesHoldingQuotesReadBack(t *testing.T) {
	// Each name is one column, and none of them is another. SQLite keeps tables
	// and indexes in one namespace, so the indexes take names of their own.
	names := []string{"x", `"x"`, "`x`", "[x]"}
	indexes := []string{"i", `"i"`, "`i`", "[i]"}
	tests := []string{platform.Postgres, platform.MySQL, platform.MariaDB, platform.SQLite, platform.SQLServer}

	for _, dialect := range tests {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			statements, err := builtin.GetOrderedCreateStatements(namesakeDatabase(names, indexes), dialect)
			c.Assert(err, qt.IsNil)

			read, _, err := sqlschema.Read([]byte(strings.Join(statements, "\n")), dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(tableNames(read), qt.ContentEquals, append([]string{"holder"}, names...))
			c.Assert(columnNames(read, "holder"), qt.DeepEquals, append([]string{"id"}, names...))
			c.Assert(indexNames(read), qt.ContentEquals, []string{
				"i on holder (x)", `"i" on holder ("x")`, "`i` on holder (`x`)", "[i] on holder ([x])",
				"on_Ta on x (id)", `on_Tb on "x" (id)`, "on_Tc on `x` (id)", "on_Td on [x] (id)",
			})
		})
	}
}

// A backtick inside a double-quoted schema name is part of the name, so the dot
// after it still separates the schema from the table.
func TestGetOrderedCreateStatements_ASchemaNameHoldingABacktick(t *testing.T) {
	tests := []struct {
		dialect string
		want    string
	}{
		{dialect: platform.Postgres, want: "CREATE TABLE \"a`b\".\"c\" ("},
		{dialect: platform.SQLite, want: "CREATE TABLE \"a`b\".\"c\" ("},
		{dialect: platform.Oracle, want: "CREATE TABLE \"a`b\".\"c\" ("},
		{dialect: platform.SQLServer, want: "CREATE TABLE [a`b].[c] ("},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			read, _, err := sqlschema.Read([]byte("CREATE TABLE \"a`b\".\"c\" (id INTEGER PRIMARY KEY);"), test.dialect)
			c.Assert(err, qt.IsNil)

			statements, err := builtin.GetOrderedCreateStatements(&read, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, "\n"), qt.Contains, test.want)
		})
	}
}

// A statement about one object names it as the server stores it. Read without
// its quotes, DROP POLICY and ALTER ROLE reach the object of the plain name.
func TestRenderSQL_NamesKeepTheirQuotes(t *testing.T) {
	c := qt.New(t)
	settings, err := pgrole.WithSettings(schemaext.Facets{}, []pgrole.Setting{{Name: "work_mem", Value: "'64MB'"}})
	c.Assert(err, qt.IsNil)
	role := ast.NewCreateRole(`"reader"`)
	role.Facets = settings
	tests := []struct {
		name    string
		dialect string
		node    ast.Node
		want    string
	}{
		{
			name: "a dropped policy", dialect: platform.Postgres,
			node: &ast.ExtensionStatement{Payload: &pgpolicy.PolicyOperation{Table: "orders", Name: `"tenant"`, Change: pgpolicy.PolicyChange{
				Before: &pgpolicy.ObservedPolicy{Command: pgpolicy.CommandAll, Roles: []pgpolicy.RoleSelector{{Keyword: pgpolicy.Public}}, Composition: pgpolicy.Permissive},
				Access: schemaext.AccessEffect{Access: schemaext.AccessUnknown, Reason: "r"},
			}}},
			want: `DROP POLICY """tenant""" ON "orders";`,
		},
		{name: "a role with a setting", dialect: platform.Postgres, node: role, want: `ALTER ROLE """reader""" SET "work_mem" = '64MB';`},
		{name: "a SQL Server sequence", dialect: platform.SQLServer, node: &ast.CreateSequenceNode{Schema: "dbo", Name: `"s"`},
			want: `CREATE SEQUENCE [dbo].["s"]`},
		{name: "a grant on a PostgreSQL schema", dialect: platform.Postgres,
			node: ast.NewGrantPrivilege("app_role", "SCHEMA", `"app"`, []string{"USAGE"}), want: `ON SCHEMA """app""" TO "app_role";`},
		{name: "a grant on a SQL Server schema", dialect: platform.SQLServer,
			node: ast.NewGrantPrivilege("app_role", "SCHEMA", `"app"`, []string{"SELECT"}), want: `ON SCHEMA::["app"] TO [app_role];`},
		{name: "a SQL Server sequence with no schema", dialect: platform.SQLServer, node: &ast.CreateSequenceNode{Name: "[s]"},
			want: `CREATE SEQUENCE [[s]]]`},
		{name: "a SQL Server schema", dialect: platform.SQLServer, node: &ast.CreateSchemaNode{Name: "[s]"},
			want: `CREATE SCHEMA [[s]]]`},
		{name: "a SQL Server role", dialect: platform.SQLServer, node: ast.NewCreateRole("[r]"), want: `CREATE ROLE [[r]]];`},
		{name: "a dropped SQL Server role", dialect: platform.SQLServer, node: ast.NewDropRole(`"r"`), want: `DROP ROLE ["r"];`},
		{name: "a grant to a SQL Server role", dialect: platform.SQLServer,
			node: ast.NewGrantPrivilege("[r]", "TABLE", "orders", []string{"SELECT"}), want: `TO [[r]]];`},
		{name: "a new default of a SQL Server column", dialect: platform.SQLServer, node: &ast.AlterTableNode{
			Name: "orders",
			Operations: []ast.AlterOperation{&ast.AlterColumnOperation{
				ColumnName: "[a]", Action: ast.AlterColumnSetDefault, Default: &ast.DefaultValue{Expression: "5"},
			}},
		}, want: `FOR [[a]]];`},
		{name: "a renamed SQL Server column", dialect: platform.SQLServer, node: &ast.AlterTableNode{
			Name:       "orders",
			Operations: []ast.AlterOperation{&ast.RenameColumnOperation{OldName: `"a"`, NewName: "b"}},
		}, want: `N'[orders].["a"]', N'b', N'COLUMN'`},
		{name: "a grant on a MySQL table", dialect: platform.MySQL,
			node: ast.NewGrantPrivilege("app_role", "TABLE", `"""orders"""`, []string{"SELECT"}), want: "ON `\"orders\"` TO `app_role`;"},
		{name: "an Oracle column with backticks", dialect: platform.Oracle,
			node: ast.NewCreateTable("t").AddColumn(ast.NewColumn("`x`", "NUMBER")), want: "\"`x`\" NUMBER"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := builtin.RenderSQL(test.dialect, test.node)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, test.want)
		})
	}
}
