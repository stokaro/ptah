package generator_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/generator"
)

// heldKeyTables is a read of u and of t, whose a two foreign keys reference u,
// one its author named and one the server named, both written as a read no
// schema list scopes writes them: without the schema of u.
func heldKeyTables() *catalog.Database {
	key := catalog.Constraint{
		TableName: "t", Type: "FOREIGN KEY", ColumnName: "a", ColumnNames: []string{"a"},
		ForeignTable: new("u"), ForeignColumn: new("id"), ForeignColumns: []string{"id"},
	}
	authored, serverNamed := key, key
	authored.Name = "fk_t_a"
	serverNamed.Name, serverNamed.GeneratedName = "FK__t__a__1234ABCD", true
	return &catalog.Database{
		Tables: []catalog.Table{
			{Name: "u", Columns: []catalog.Column{{Name: "id", DataType: "INT", ColumnType: "INT", IsNullable: "NO", IsPrimaryKey: true}}},
			{Name: "t", Columns: []catalog.Column{
				{Name: "id", DataType: "INT", ColumnType: "INT", IsNullable: "NO", IsPrimaryKey: true},
				{Name: "a", DataType: "INT", ColumnType: "INT", IsNullable: "YES"},
			}},
		},
		Constraints: []catalog.Constraint{
			{Name: "pk_u", TableName: "u", Type: "PRIMARY KEY", ColumnNames: []string{"id"}},
			{Name: "pk_t", TableName: "t", Type: "PRIMARY KEY", ColumnNames: []string{"id"}},
			authored, serverNamed,
		},
	}
}

// referencingStatements is each line of the SQL nodes render for dialect that
// writes a REFERENCES clause.
func referencingStatements(c *qt.C, dialect string, plan *generator.BidirectionalSchemaPlan) []string {
	c.Helper()
	sql := must.Must(builtin.RenderSQLWithCapabilities(dialect, capability.ForDialect(dialect), plan.Reverse.Nodes...))
	var statements []string
	for line := range strings.SplitSeq(sql, "\n") {
		if strings.Contains(line, "REFERENCES") {
			statements = append(statements, strings.TrimSpace(line))
		}
	}
	return statements
}

// TestRollbackAddsAKeyBackOnTheTableTheReadHolds_HappyPath drops both keys of
// heldKeyTables, or the table t that holds them, and reads the rollback that
// adds them back. A SQL Server read no schema list scopes writes dbo.u as u,
// and the server resolves a bare name in the default schema of the session
// that runs the rollback before dbo: for a user whose default schema holds a
// u, REFERENCES [u] adds the key on that table. So the rollback names
// [dbo].[u]. A PostgreSQL read leaves out the connection's schema, which need
// not be the default one, so the rollback names u as read.
func TestRollbackAddsAKeyBackOnTheTableTheReadHolds_HappyPath(t *testing.T) {
	keysDropped := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "U", Name: "u"}, {StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{
			{StructName: "U", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: "a", Type: "int", Nullable: true},
		},
	}
	tableDropped := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "U", Name: "u"}},
		Fields: []schemamodel.Field{{StructName: "U", Name: "id", Type: "int", Primary: true}},
	}
	tests := []struct {
		name    string
		dialect string
		desired *schemamodel.Database
		want    []string
	}{
		{
			name:    "SQL Server keys dropped",
			dialect: platform.SQLServer,
			desired: keysDropped,
			want: []string{
				"ALTER TABLE [t] ADD FOREIGN KEY ([a]) REFERENCES [dbo].[u] ([id]);",
				"ALTER TABLE [t] ADD CONSTRAINT [fk_t_a] FOREIGN KEY ([a]) REFERENCES [dbo].[u] ([id]);",
			},
		},
		{
			name:    "SQL Server table dropped",
			dialect: platform.SQLServer,
			desired: tableDropped,
			want: []string{
				"ALTER TABLE [t] ADD CONSTRAINT [fk_t_a] FOREIGN KEY ([a]) REFERENCES [dbo].[u] ([id]);",
				"ALTER TABLE [t] ADD CONSTRAINT [FK__t__a__1234ABCD] FOREIGN KEY ([a]) REFERENCES [dbo].[u] ([id]);",
			},
		},
		{
			name:    "PostgreSQL keys dropped",
			dialect: platform.Postgres,
			desired: keysDropped,
			want: []string{
				`ALTER TABLE "t" ADD CONSTRAINT "FK__t__a__1234ABCD" FOREIGN KEY ("a") REFERENCES "u"("id");`,
				`ALTER TABLE "t" ADD CONSTRAINT "fk_t_a" FOREIGN KEY ("a") REFERENCES "u"("id");`,
			},
		},
		{
			name:    "PostgreSQL table dropped",
			dialect: platform.Postgres,
			desired: tableDropped,
			want: []string{
				`ALTER TABLE "t" ADD CONSTRAINT "fk_t_a" FOREIGN KEY ("a") REFERENCES "u"("id");`,
				`ALTER TABLE "t" ADD CONSTRAINT "FK__t__a__1234ABCD" FOREIGN KEY ("a") REFERENCES "u"("id");`,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planBothWays(c, test.dialect, test.desired, heldKeyTables())

			c.Assert(referencingStatements(c, test.dialect, plan), qt.DeepEquals, test.want)
		})
	}
}
