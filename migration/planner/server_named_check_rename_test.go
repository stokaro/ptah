package planner_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/sqlserverexec"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// TestServerNamedCheckRename_HappyPath pins the plan over a CHECK SQL Server
// named itself, CK__items__n__4AB81AF0, because the statement that created it
// gave none. A name the author writes over it renames it in place, and that
// includes the name Ptah writes for an unnamed CHECK. An unnamed declaration
// is the same CHECK and plans nothing.
func TestServerNamedCheckRename_HappyPath(t *testing.T) {
	tests := []struct {
		name, desired string
		want          []string
	}{
		{
			name:    "the name Ptah writes for an unnamed CHECK",
			desired: `CREATE TABLE items (id int PRIMARY KEY, n int, CONSTRAINT items_n_check CHECK (n > 0));`,
			want:    []string{"EXEC sp_rename N'[CK__items__n__4AB81AF0]', N'items_n_check', N'OBJECT'"},
		},
		{
			name:    "another name",
			desired: `CREATE TABLE items (id int PRIMARY KEY, n int, CONSTRAINT ck_n CHECK (n > 0));`,
			want:    []string{"EXEC sp_rename N'[CK__items__n__4AB81AF0]', N'ck_n', N'OBJECT'"},
		},
		{
			name:    "no name",
			desired: `CREATE TABLE items (id int PRIMARY KEY, n int CHECK (n > 0));`,
			want:    make([]string, 0),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := serverNamedCheckPlan(c, "sqlserver", test.desired)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestServerNamedCheckRename_NotRenamed holds the controls: a CHECK of another
// condition is a different CHECK, and a dialect that renames no CHECK in place
// drops the server's CHECK and adds the written one.
func TestServerNamedCheckRename_NotRenamed(t *testing.T) {
	tests := []struct {
		name, dialect, desired string
		want                   []string
	}{
		{
			name:    "another condition",
			dialect: "sqlserver",
			desired: `CREATE TABLE items (id int PRIMARY KEY, n int, CONSTRAINT items_n_check CHECK (n > 1));`,
			want: []string{
				"ALTER TABLE [items] ADD CONSTRAINT [items_n_check] CHECK (n > 1)",
				// The server named the CHECK, so the drop looks the name up when
				// it runs (stokaro/ptah#7378).
				strings.TrimSuffix(sqlserverexec.GeneratedDrop{Table: []string{"items"}, Name: "CK__items__n__4AB81AF0", Definition: "n > 0"}.Statement(), ";"),
			},
		},
		{
			name:    "a dialect that renames no CHECK",
			dialect: "mysql",
			desired: `CREATE TABLE items (id int PRIMARY KEY, n int, CONSTRAINT items_n_check CHECK (n > 0));`,
			want: []string{
				"ALTER TABLE `items` ADD CONSTRAINT `items_n_check` CHECK (n > 0)",
				"ALTER TABLE `items` DROP CONSTRAINT `CK__items__n__4AB81AF0`",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := serverNamedCheckPlan(c, test.dialect, test.desired)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// serverNamedCheckPlan plans on dialect the change from table items, holding
// the CHECK (n > 0) the reader reports for a CHECK SQL Server named itself, to
// the SQL schema desired, read as dialect writes it. Read as PostgreSQL, an
// unnamed column CHECK takes the name PostgreSQL gives it.
func serverNamedCheckPlan(c *qt.C, dialect, desired string) []string {
	c.Helper()
	runtime := builtintest.Runtime()
	read := func(sql string) schemamodel.Database {
		schema, _, err := sqlschema.ReadWith(c.Context(), []byte(sql), dialect, nil, sqlschema.Options{Owners: runtime.SQL()})
		c.Assert(err, qt.IsNil, qt.Commentf("%s", sql))
		return schema
	}
	heldSchema, desiredSchema := read(`CREATE TABLE items (id int PRIMARY KEY, n int);`), read(desired)
	current, err := goschematodb.ToDBSchema(c.Context(), &heldSchema, dialect, runtime)
	c.Assert(err, qt.IsNil)
	current.Constraints = append(current.Constraints, catalog.Constraint{Name: "CK__items__n__4AB81AF0", TableName: "items",
		Type: "CHECK", CheckClause: new("n > 0"), GeneratedName: true})
	diff, err := schemadiff.CompareWithDialect(c.Context(), &desiredSchema, current, dialect, runtime)
	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(c.Context(), must.Must(builtin.New()), diff, dialect,
		planext.Options{Capabilities: capability.ForDialect(dialect), Statements: planext.StatementStyleExact, Shape: planext.StatementShapePlanned})
	c.Assert(err, qt.IsNil)
	return statements
}
