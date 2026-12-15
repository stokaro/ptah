package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
	"ptah.run/engine/builtin"
)

// constraintTableDatabase parses a YAML document declaring table items, in
// schema app where schema is set, and a top-level constraint of type kind on
// the table its table key names.
func constraintTableDatabase(c *qt.C, schema, table, kind string) *schemamodel.Database {
	c.Helper()
	document := "tables:\n  items:\n"
	if schema != "" {
		document += "    schema: " + schema + "\n"
	}
	document += "    columns:\n      id:\n        type: INT\n        not_null: true\n" +
		"constraints:\n  items_c:\n    table: " + table + "\n    type: " + kind + "\n"
	document += map[string]string{
		"PRIMARY KEY": "    columns: [id]\n",
		"UNIQUE":      "    columns: [id]\n",
		"CHECK":       "    check: id > 0\n",
	}[kind]
	database, err := yamlschema.Parse(c.Context(), yamlext.None(), []byte(document))
	c.Assert(err, qt.IsNil)
	return database
}

// A render refuses a constraint whose table names no table the schema
// declares: another name, the same name in another letter case, or the name
// in another schema, including a schema other than the default beside a bare
// table, and any schema on a dialect that has no default one. The render writes the constraint inside its table's
// CREATE TABLE, so without the refusal it is in no statement and the render
// says nothing.
func TestGetOrderedCreateStatements_ConstraintTable_FailurePath(t *testing.T) {
	tests := []struct {
		name, dialect, schema, table, kind, wantErr string
	}{
		{name: "another name on PostgreSQL", dialect: platform.Postgres, table: "nosuch", kind: "PRIMARY KEY",
			wantErr: `.*constraint "items_c" names table "nosuch", which the schema does not declare; .*`},
		{name: "another letter case on PostgreSQL", dialect: platform.Postgres, table: "ITEMS", kind: "PRIMARY KEY",
			wantErr: `.*constraint "items_c" names table "ITEMS", which the schema does not declare; .*`},
		{name: "another letter case on MySQL", dialect: platform.MySQL, table: "ITEMS", kind: "PRIMARY KEY",
			wantErr: `.*constraint "items_c" names table "ITEMS", which the schema does not declare; .*`},
		{name: "another schema on PostgreSQL", dialect: platform.Postgres, schema: "app", table: "other.items", kind: "PRIMARY KEY",
			wantErr: `.*constraint "items_c" names table "other.items", which the schema does not declare; .*`},
		{name: "another schema beside a bare table on PostgreSQL", dialect: platform.Postgres, table: "other.items", kind: "PRIMARY KEY",
			wantErr: `.*constraint "items_c" names table "other.items", which the schema does not declare; .*`},
		{name: "a schema on a dialect without a default schema", dialect: platform.MySQL, table: "public.items", kind: "UNIQUE",
			wantErr: `.*constraint "items_c" names table "public.items", which the schema does not declare; .*`},
		{name: "a unique key", dialect: platform.Postgres, table: "nosuch", kind: "UNIQUE",
			wantErr: `.*constraint "items_c" names table "nosuch", which the schema does not declare; .*`},
		{name: "a check", dialect: platform.MySQL, table: "nosuch", kind: "CHECK",
			wantErr: `.*constraint "items_c" names table "nosuch", which the schema does not declare; .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := constraintTableDatabase(c, test.schema, test.table, test.kind)

			statements, err := builtin.GetOrderedCreateStatements(database, test.dialect)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.HasLen, 0)
		})
	}
}

// The control: a constraint naming its table as the schema declares it, bare
// or in its schema, is written in the table's CREATE TABLE. So is one naming
// a bare table in the dialect's default schema, where the target puts the
// table and where an apply of the same file finds it. MySQL takes no name for
// a primary key, so its row is a unique key.
func TestGetOrderedCreateStatements_ConstraintTable_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect, schema, table, kind, want string
	}{
		{name: "the table's name on PostgreSQL", dialect: platform.Postgres, table: "items", kind: "PRIMARY KEY",
			want: `CONSTRAINT "items_c" PRIMARY KEY ("id")`},
		{name: "the table's name on MySQL", dialect: platform.MySQL, table: "items", kind: "UNIQUE",
			want: "CONSTRAINT `items_c` UNIQUE (`id`)"},
		{name: "the table in its schema", dialect: platform.Postgres, schema: "app", table: "app.items", kind: "PRIMARY KEY",
			want: `CONSTRAINT "items_c" PRIMARY KEY ("id")`},
		{name: "the default schema beside a bare table on PostgreSQL", dialect: platform.Postgres, table: "public.items", kind: "PRIMARY KEY",
			want: `CONSTRAINT "items_c" PRIMARY KEY ("id")`},
		{name: "a quoted default schema and bare table on PostgreSQL", dialect: platform.Postgres, table: `'"public"."items"'`, kind: "PRIMARY KEY",
			want: `CONSTRAINT "items_c" PRIMARY KEY ("id")`},
		{name: "the default schema beside a bare table on SQL Server", dialect: platform.SQLServer, table: "dbo.items", kind: "UNIQUE",
			want: `CONSTRAINT [items_c] UNIQUE ([id])`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := constraintTableDatabase(c, test.schema, test.table, test.kind)

			statements, err := builtin.GetOrderedCreateStatements(database, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.Any(qt.Contains), test.want)
		})
	}
}

func TestGetOrderedCreateStatements_QualifiedForeignKeyOwner_HappyPath(t *testing.T) {
	c := qt.New(t)
	database, err := yamlschema.Parse(c.Context(), yamlext.None(), []byte(`tables:
  items:
    columns:
      id:
        type: integer
        primary: true
  children:
    columns:
      item_id:
        type: integer
constraints:
  child_item:
    type: FOREIGN KEY
    table: public.children
    columns: [item_id]
    foreign_table: items
    foreign_column: id
`))
	c.Assert(err, qt.IsNil)

	statements, err := builtin.GetOrderedCreateStatements(database, platform.Postgres)

	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.Any(qt.Contains), `ALTER TABLE "children" ADD CONSTRAINT "child_item" FOREIGN KEY ("item_id") REFERENCES "items"("id")`)
	c.Assert(database.Constraints[0].Table, qt.Equals, "public.children")
}
