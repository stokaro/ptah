package generator_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// sqlServerTableChange plans both directions of a change of dbo.users on SQL
// Server from the held fields to the desired ones, with constraints declared, beside a table dbo.p and a
// table dbo.nokey that has no primary key.
func sqlServerTableChange(c *qt.C, held, desired []schemamodel.Field, constraints ...schemamodel.Constraint) (*generator.BidirectionalSchemaPlan, error) {
	c.Helper()
	return sqlServerChange(c, held, schemamodel.Database{Fields: desired, Constraints: constraints})
}

// sqlServerChange is [sqlServerTableChange] for a desired schema that adds more
// than fields and constraints.
func sqlServerChange(c *qt.C, held []schemamodel.Field, added schemamodel.Database) (*generator.BidirectionalSchemaPlan, error) {
	c.Helper()
	runtime := must.Must(builtin.New())
	tables := []schemamodel.Table{{Name: "users", Schema: "dbo", StructName: "User"}, {Name: "p", Schema: "dbo", StructName: "P"},
		{Name: "nokey", Schema: "dbo", StructName: "NoKey"}}
	kept := []schemamodel.Field{{Name: "id", StructName: "User", Type: "INT", Primary: true}, {Name: "k", StructName: "P", Type: "INT", Primary: true},
		{Name: "x", StructName: "NoKey", Type: "INT"}}
	current, err := goschematodb.ToDBSchema(c.Context(), &schemamodel.Database{Tables: tables, Fields: slices.Concat(kept, held)}, platform.SQLServer, runtime)
	c.Assert(err, qt.IsNil)
	declared := &added
	declared.Tables, declared.Fields = tables, slices.Concat(kept, added.Fields)
	caps := capability.SQLServer2022()
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), declared, current, catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: caps}, nil, runtime)
	c.Assert(err, qt.IsNil)
	return generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: declared, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps,
	})
}

// rendered is the SQL of the plan's nodes in one direction, one statement to a
// line, without its comments.
func rendered(c *qt.C, plan generator.SchemaDirectionPlan) []string {
	c.Helper()
	sql, err := builtin.RenderSQL(platform.SQLServer, plan.Nodes...)
	c.Assert(err, qt.IsNil)
	var statements []string
	for line := range strings.Lines(sql) {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "--") {
			statements = append(statements, line)
		}
	}
	return statements
}

// TestPlanBidirectionalSchemaDiff_SQLServerAddsAColumn_HappyPath plans the
// addition of a column with what ADD COLUMN writes beside it, and its rollback.
// SQL Server drops no constraint with its column, so the rollback drops each one
// first: a default and a UNIQUE by looking up the name the server chose.
func TestPlanBidirectionalSchemaDiff_SQLServerAddsAColumn_HappyPath(t *testing.T) {
	const drop = "ALTER TABLE [dbo].[users] DROP "
	tests := []struct {
		name   string
		fields []schemamodel.Field
		up     []string
		// down holds a part of each statement of the rollback, in order.
		down []string
	}{
		{name: "a nullable column", fields: []schemamodel.Field{{Name: "n", StructName: "User", Type: "INT", Nullable: true}},
			up: []string{"ALTER TABLE [dbo].[users] ADD [n] INT;"}, down: []string{drop + "COLUMN [n];"}},
		{name: "a default", fields: []schemamodel.Field{{Name: "n", StructName: "User", Type: "INT", Default: "5"}},
			up: []string{"ALTER TABLE [dbo].[users] ADD [n] INT NOT NULL DEFAULT 5;"}, down: []string{"FROM sys.default_constraints AS dc", drop + "COLUMN [n];"}},
		{name: "UNIQUE", fields: []schemamodel.Field{{Name: "n", StructName: "User", Type: "INT", Nullable: true, Unique: true}},
			up: []string{"ALTER TABLE [dbo].[users] ADD [n] INT UNIQUE;"}, down: []string{"AND c.type = ''UQ'' AND", drop + "COLUMN [n];"}},
		{name: "a primary key", fields: []schemamodel.Field{{Name: "id", StructName: "NoKey", Type: "INT", Primary: true}},
			up:   []string{"ALTER TABLE [dbo].[nokey] ADD [id] INT CONSTRAINT [nokey_pkey] PRIMARY KEY;"},
			down: []string{"ALTER TABLE [dbo].[nokey] DROP CONSTRAINT [nokey_pkey];", "ALTER TABLE [dbo].[nokey] DROP COLUMN [id];"}},
		{name: "a CHECK", fields: []schemamodel.Field{{Name: "n", StructName: "User", Type: "INT", Nullable: true, Check: "n > 0"}},
			up:   []string{"ALTER TABLE [dbo].[users] ADD [n] INT CONSTRAINT [users_n_check] CHECK (n > 0);"},
			down: []string{drop + "CONSTRAINT [users_n_check];", drop + "COLUMN [n];"}},
		{name: "a foreign key", fields: []schemamodel.Field{{Name: "n", StructName: "User", Type: "INT", Nullable: true, Foreign: "p(k)"}},
			up: []string{"ALTER TABLE [dbo].[users] ADD [n] INT;",
				"ALTER TABLE [dbo].[users] ADD CONSTRAINT [fk_users_n] FOREIGN KEY ([n]) REFERENCES [p] ([k]);"},
			down: []string{drop + "CONSTRAINT IF EXISTS [fk_users_n];", drop + "COLUMN [n];"}},
		{name: "a column another one is computed from", fields: []schemamodel.Field{
			{Name: "n", StructName: "User", Type: "INT", Nullable: true},
			{Name: "g", StructName: "User", Type: "INT", Nullable: true, GeneratedExpression: "n * 2", GeneratedKind: "STORED"},
			{Name: "m", StructName: "User", Type: "INT", Nullable: true},
		},
			up: []string{"ALTER TABLE [dbo].[users] ADD [n] INT;", "ALTER TABLE [dbo].[users] ADD [g] AS (n * 2) PERSISTED;",
				"ALTER TABLE [dbo].[users] ADD [m] INT;"},
			down: []string{drop + "COLUMN [g];", drop + "COLUMN [m];", drop + "COLUMN [n];"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan, err := sqlServerTableChange(c, nil, test.fields)

			c.Assert(err, qt.IsNil)
			c.Assert(rendered(c, plan.Forward), qt.DeepEquals, test.up)
			down := rendered(c, plan.Reverse)
			c.Assert(down, qt.HasLen, len(test.down))
			for i, part := range test.down {
				c.Assert(down[i], qt.Contains, part)
			}
		})
	}
}

// TestPlanBidirectionalSchemaDiff_SQLServerDropsADeclaredColumn_FailurePath keeps
// the refusal of a removal the schema asks for. What the database holds on such
// a column is not known from the plan.
func TestPlanBidirectionalSchemaDiff_SQLServerDropsADeclaredColumn_FailurePath(t *testing.T) {
	c := qt.New(t)

	plan, err := sqlServerTableChange(c, []schemamodel.Field{{Name: "n", StructName: "User", Type: "INT", Nullable: true}}, nil)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*SQL Server planner does not support automatic DROP COLUMN for dbo\.users; .*`)
	c.Assert(plan, qt.IsNil)
}

// TestPlanBidirectionalSchemaDiff_SQLServerDropsANamedKeyOnce rolls back an added
// column whose primary key is declared under a name. The plan adds the key with a
// statement of its own, and the rollback drops that key and no other.
func TestPlanBidirectionalSchemaDiff_SQLServerDropsANamedKeyOnce(t *testing.T) {
	c := qt.New(t)

	plan, err := sqlServerTableChange(c, nil, []schemamodel.Field{{Name: "id", StructName: "NoKey", Type: "INT", Primary: true}},
		schemamodel.Constraint{StructName: "NoKey", Table: "dbo.nokey", Name: "pk_nokey", Type: "PRIMARY KEY", Columns: []string{"id"}})

	c.Assert(err, qt.IsNil)
	c.Assert(rendered(c, plan.Forward), qt.DeepEquals, []string{
		"ALTER TABLE [dbo].[nokey] ADD [id] INT NOT NULL;", "ALTER TABLE [dbo].[nokey] ADD CONSTRAINT [pk_nokey] PRIMARY KEY ([id]);",
	})
	c.Assert(rendered(c, plan.Reverse), qt.DeepEquals, []string{
		"ALTER TABLE [dbo].[nokey] DROP CONSTRAINT IF EXISTS [pk_nokey];", "ALTER TABLE [dbo].[nokey] DROP COLUMN [id];",
	})
}

// TestPlanBidirectionalSchemaDiff_SQLServerDropsReadersFirst rolls back a column
// with the views and functions the same change added over it. The down file drops
// each one ahead of what it reads, and the column last. A function that reads one
// added column and that the CHECK of another calls goes behind that CHECK.
func TestPlanBidirectionalSchemaDiff_SQLServerDropsReadersFirst(t *testing.T) {
	const drop = "ALTER TABLE [dbo].[users] DROP "
	view := func(name, body string) schemamodel.View {
		return schemamodel.View{Name: name, Body: body, Attributes: []string{"SCHEMABINDING"}}
	}
	function := func(name, body string) schemamodel.Function {
		return schemamodel.Function{Name: name, Parameters: "@a int", Returns: "int", Language: "sql", Body: body}
	}
	column := schemamodel.Field{Name: "n", StructName: "User", Type: "INT", Nullable: true}
	calling := schemamodel.Field{Name: "m", StructName: "User", Type: "INT", Nullable: true, Check: "dbo.g(m) > 0"}
	tests := []struct {
		name  string
		added schemamodel.Database
		down  []string
	}{
		{name: "a view", added: schemamodel.Database{Fields: []schemamodel.Field{column}, Views: []schemamodel.View{view("dbo.v", "SELECT id, n FROM dbo.users")}},
			down: []string{"DROP VIEW IF EXISTS [dbo].[v];", drop + "COLUMN [n];"}},
		{name: "a function", added: schemamodel.Database{Fields: []schemamodel.Field{column},
			Functions: []schemamodel.Function{function("dbo.f", "BEGIN RETURN (SELECT MAX(n) FROM dbo.users) END")}},
			down: []string{"DROP FUNCTION IF EXISTS [dbo].[f];", drop + "COLUMN [n];"}},
		{name: "a view over a function over a view", added: schemamodel.Database{Fields: []schemamodel.Field{column},
			Views:     []schemamodel.View{view("dbo.z", "SELECT id, n FROM dbo.users"), view("dbo.a", "SELECT id, dbo.f(id) AS m FROM dbo.p")},
			Functions: []schemamodel.Function{function("dbo.f", "BEGIN RETURN (SELECT MAX(n) FROM dbo.z WHERE id = @a) END")}},
			down: []string{"DROP VIEW IF EXISTS [dbo].[a];", "DROP FUNCTION IF EXISTS [dbo].[f];", "DROP VIEW IF EXISTS [dbo].[z];", drop + "COLUMN [n];"}},
		{name: "a function the CHECK of another added column calls", added: schemamodel.Database{Fields: []schemamodel.Field{column, calling},
			Views:     []schemamodel.View{view("dbo.v", "SELECT id, dbo.g(n) AS q FROM dbo.users")},
			Functions: []schemamodel.Function{function("dbo.g", "BEGIN RETURN (SELECT MAX(n) FROM dbo.users WHERE id = @a) END")}},
			down: []string{"DROP VIEW IF EXISTS [dbo].[v];", drop + "CONSTRAINT [users_m_check];", "DROP FUNCTION IF EXISTS [dbo].[g];",
				drop + "COLUMN [m];", drop + "COLUMN [n];"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan, err := sqlServerChange(c, nil, test.added)

			c.Assert(err, qt.IsNil)
			c.Assert(rendered(c, plan.Reverse), qt.DeepEquals, test.down)
		})
	}
}
