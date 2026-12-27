package dbschematogo_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/dbschematogo"
)

// TestConvert_ServerNamedKeyRendersUnnamed renders the description of a SQL
// Server table whose primary key holds a name the server chose or a name
// somebody chose. Measured on SQL Server 2025, a key declared with no name is
// held as PK__items__3213E83F1435EC19 and reads is_system_named 1. The
// description writes that key with no name, as it was declared, in the
// column's spelling and in the table's, so applied it pairs with the server's
// key and renames nothing. Written as items_pkey, the name Ptah writes for an
// unnamed key of a schema file, the description would ask for a name the
// database does not hold.
func TestConvert_ServerNamedKeyRendersUnnamed(t *testing.T) {
	tests := []struct {
		name      string
		columns   []string
		generated bool
		keyName   string
		want      string
	}{
		{name: "a column's key the server named", columns: []string{"id"}, generated: true,
			keyName: "PK__items__3213E83F1435EC19", want: "[id] int PRIMARY KEY,"},
		{name: "a composite key the server named", columns: []string{"id", "n"}, generated: true,
			keyName: "PK__items__3213E83F1435EC19", want: "PRIMARY KEY ([id], [n])"},
		{name: "a key somebody named", columns: []string{"id"},
			keyName: "items_pk", want: "CONSTRAINT [items_pk] PRIMARY KEY ([id])"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := &catalog.Database{
				Tables: []catalog.Table{{Schema: "dbo", Name: "items", Type: "BASE TABLE", Columns: []catalog.Column{
					{Name: "id", DataType: "int", UDTName: "int", IsNullable: "NO", IsPrimaryKey: true},
					{Name: "n", DataType: "int", UDTName: "int", IsNullable: "NO", IsPrimaryKey: len(test.columns) > 1},
				}}},
				Constraints: []catalog.Constraint{{
					Schema: "dbo", TableName: "items", Name: test.keyName, Type: "PRIMARY KEY",
					ColumnNames: test.columns, ColumnName: test.columns[0], GeneratedName: test.generated,
				}},
			}
			runtime := must.Must(builtin.New())
			described := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), read, platform.SQLServer, runtime))

			result, err := renderer.RenderSchema(t.Context(), runtime, renderer.SchemaRequest{
				Target: platform.SQLServer, Schema: described, Capabilities: capability.ForDialect(platform.SQLServer),
			})

			c.Assert(err, qt.IsNil)
			script := strings.Join(result.Statements, "\n")
			c.Assert(script, qt.Contains, test.want)
			c.Assert(script, qt.Not(qt.Contains), "items_pkey")
			c.Assert(script, qt.Not(qt.Contains), "PK__")
		})
	}
}

// TestConvert_UniqueTheServerNamed describes a SQLite table with a UNIQUE over
// one column. SQLite reports a key nobody named under the name of the index
// behind it, sqlite_autoindex_t_1, and the column's flag is that key: written
// as a constraint of its own as well, the description declares two keys, and
// the comparison with the database it came from rebuilds the table. A key over
// two columns has no flag to ride on, and a name somebody chose stays.
func TestConvert_UniqueTheServerNamed(t *testing.T) {
	tests := []struct {
		name string
		read catalog.Constraint
		want string
		flag bool
	}{
		{name: "one column", read: catalog.Constraint{Name: "sqlite_autoindex_t_1", ColumnNames: []string{"a"}, GeneratedName: true}, flag: true,
			want: "CREATE TABLE \"t\" (\n  \"a\" TEXT UNIQUE,\n  \"b\" TEXT\n);"},
		{name: "two columns", read: catalog.Constraint{Name: "sqlite_autoindex_t_1", ColumnNames: []string{"a", "b"}, GeneratedName: true},
			want: "CREATE TABLE \"t\" (\n  \"a\" TEXT,\n  \"b\" TEXT,\n  UNIQUE (\"a\", \"b\")\n);"},
		{name: "one column under a chosen name", read: catalog.Constraint{Name: "t_a", ColumnNames: []string{"a"}}, flag: true,
			want: "CREATE TABLE \"t\" (\n  \"a\" TEXT,\n  \"b\" TEXT,\n  CONSTRAINT \"t_a\" UNIQUE (\"a\")\n);"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			key := test.read
			key.TableName, key.Type, key.ColumnName = "t", "UNIQUE", key.ColumnNames[0]
			read := &catalog.Database{
				Tables: []catalog.Table{{Name: "t", Type: "BASE TABLE", Columns: []catalog.Column{
					{Name: "a", DataType: "TEXT", IsNullable: "YES", IsUnique: test.flag},
					{Name: "b", DataType: "TEXT", IsNullable: "YES"},
				}}},
				Constraints: []catalog.Constraint{key},
			}
			runtime := must.Must(builtin.New())
			described := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), read, platform.SQLite, runtime))

			result, err := renderer.RenderSchema(t.Context(), runtime, renderer.SchemaRequest{
				Target: platform.SQLite, Schema: described, Capabilities: capability.ForDialect(platform.SQLite),
			})

			c.Assert(err, qt.IsNil)
			c.Assert(strings.TrimSpace(strings.Join(result.Statements, "\n")), qt.Equals, test.want)
		})
	}
}

// A disabled key keeps its constraint: the column's flag cannot say that the
// server does not check it.
func TestConvert_DisabledUniqueTheServerNamedStaysAConstraint(t *testing.T) {
	c := qt.New(t)
	read := &catalog.Database{
		StoredNames: true,
		Tables: []catalog.Table{{Name: "T", Type: "BASE TABLE", Columns: []catalog.Column{
			{Name: "A", DataType: "NUMBER", IsNullable: "YES", IsUnique: true},
		}}},
		Constraints: []catalog.Constraint{{Name: "SYS_C008800", TableName: "T", Type: "UNIQUE", ColumnName: "A", ColumnNames: []string{"A"}, GeneratedName: true, Disabled: true}},
	}

	described := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), read, platform.Oracle, must.Must(builtin.New())))

	c.Assert(described.Constraints, qt.HasLen, 1)
}
