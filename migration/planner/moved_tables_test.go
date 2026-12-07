package planner_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

// createdTable is a table the plan creates in schema, with one column.
func createdTable(schema, name string) difftypes.TableCreation {
	qualified := name
	if schema != "" {
		qualified = schema + "." + name
	}
	return difftypes.TableCreation{
		Name:   qualified,
		Table:  schemamodel.Table{Name: name, Schema: schema, PrimaryKey: []string{"id"}},
		Fields: []schemamodel.Field{{Name: "id", Type: "INT", Primary: true}},
	}
}

// A database an earlier Ptah built from a file with `SET search_path TO app`
// holds public.t, and the file now declares app.t: the plan drops public.t
// with its rows and creates app.t empty. The rows with a SQL Server snapshot
// put the two schemas in two classes, so the namesake check, which reads
// every two tables as one name offline, lets the pair through to this one.
func TestGenerateSchemaDiffAST_RefusesATableMovedToAnotherSchema_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		diff    difftypes.SchemaDiff
		opts    planext.Options
		want    string
	}{
		{
			name:    "a PostgreSQL table declared in another schema",
			dialect: platform.Postgres,
			diff: difftypes.SchemaDiff{
				TablesAdded:   difftypes.TableChanges{createdTable("app", "t")},
				TablesRemoved: difftypes.TableRemovals{{Name: "t"}},
			},
			want: "table moved to another schema: the plan drops table public.t and creates table app.t, and the rows " +
				"of public.t would be lost; the comparison reads a table in another schema as another table. To keep " +
				"the rows, move the table before the plan runs: ALTER TABLE public.t SET SCHEMA app. To drop the " +
				"table and create the new one, pass --recreate-moved-tables",
		},
		{
			name:    "a SQL Server table declared in another schema",
			dialect: platform.SQLServer,
			diff: difftypes.SchemaDiff{
				IdentifierSemantics: sqlServerCollation("SQL_Latin1_General_CP1_CI_AS", []string{"dbo"}, []string{"app"}, []string{"t"}),
				TablesAdded:         difftypes.TableChanges{createdTable("app", "t")},
				TablesRemoved:       difftypes.TableRemovals{{Name: "dbo.t"}},
			},
			want: "move the table before the plan runs: ALTER SCHEMA app TRANSFER dbo.t",
		},
		{
			name:    "a SQL Server table whose name differs in case under a case-insensitive collation",
			dialect: platform.SQLServer,
			diff: difftypes.SchemaDiff{
				IdentifierSemantics: sqlServerCollation("SQL_Latin1_General_CP1_CI_AS", []string{"dbo"}, []string{"app"}, []string{"T", "t"}),
				TablesAdded:         difftypes.TableChanges{createdTable("app", "T")},
				TablesRemoved:       difftypes.TableRemovals{{Name: "dbo.t"}},
			},
			want: "the plan drops table dbo.t and creates table app.T, .*ALTER SCHEMA app TRANSFER dbo.t",
		},
		{
			name:    "a MySQL table declared in another database",
			dialect: platform.MySQL,
			diff: difftypes.SchemaDiff{
				TablesAdded:   difftypes.TableChanges{createdTable("shop", "t")},
				TablesRemoved: difftypes.TableRemovals{{Name: "legacy.t"}},
			},
			want: "move the table before the plan runs: RENAME TABLE legacy.t TO shop.t",
		},
		{
			name:    "a target that states no move",
			dialect: platform.MariaDB,
			diff: difftypes.SchemaDiff{
				TablesAdded:   difftypes.TableChanges{createdTable("shop", "t")},
				TablesRemoved: difftypes.TableRemovals{{Name: "legacy.t"}},
			},
			want: "To keep the rows, move the table to shop before the plan runs. To drop the table and create the new " +
				"one, pass --recreate-moved-tables",
		},
		{
			name:    "a table moved into a schema the plan creates",
			dialect: platform.Postgres,
			diff: difftypes.SchemaDiff{
				SchemasAdded:  []schemamodel.Schema{{Name: "app"}},
				TablesAdded:   difftypes.TableChanges{createdTable("app", "t")},
				TablesRemoved: difftypes.TableRemovals{{Name: "t"}},
			},
			want: "To keep the rows, create schema app and move the table before the plan runs: ALTER TABLE public.t SET SCHEMA app\\.",
		},
		{
			name:    "a surface that asks with a variable",
			dialect: platform.Postgres,
			diff: difftypes.SchemaDiff{
				TablesAdded:   difftypes.TableChanges{createdTable("app", "t")},
				TablesRemoved: difftypes.TableRemovals{{Name: "public.t"}},
			},
			opts: planext.Options{MovedTablesRequest: "PTAH_RECREATE_MOVED_TABLES=1"},
			want: "To drop the table and create the new one, pass PTAH_RECREATE_MOVED_TABLES=1",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			nodes, err := planner.GenerateSchemaDiffASTWithOptions(
				t.Context(), must.Must(builtin.New()), &test.diff, test.dialect, test.opts,
			)

			c.Assert(err, qt.ErrorIs, planner.ErrMovedTable)
			c.Assert(err, qt.ErrorMatches, "(?s).*"+test.want+".*")
			c.Assert(nodes, qt.IsNil)
		})
	}
}

func TestGenerateSchemaDiffAST_RefusesATableMovedToAnotherSchema_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		diff    difftypes.SchemaDiff
		want    []string
	}{
		{
			name:    "a table of another name in another schema",
			dialect: platform.Postgres,
			diff: difftypes.SchemaDiff{
				TablesAdded:   difftypes.TableChanges{createdTable("app", "u")},
				TablesRemoved: difftypes.TableRemovals{{Name: "t"}},
			},
			want: []string{`CREATE TABLE "app"."u"`, `DROP TABLE IF EXISTS "t"`},
		},
		{
			name:    "a table created and another dropped in one schema",
			dialect: platform.Postgres,
			diff: difftypes.SchemaDiff{
				TablesAdded:   difftypes.TableChanges{createdTable("app", "u")},
				TablesRemoved: difftypes.TableRemovals{{Name: "app.t"}},
			},
			want: []string{`CREATE TABLE "app"."u"`, `DROP TABLE IF EXISTS "app"."t"`},
		},
		{
			// One table written with its schema and without it is one name in
			// one schema, which is not a move.
			name:    "a table of one name in one schema",
			dialect: platform.Postgres,
			diff: difftypes.SchemaDiff{
				TablesAdded:   difftypes.TableChanges{createdTable("public", "t")},
				TablesRemoved: difftypes.TableRemovals{{Name: "t"}},
			},
			want: []string{`CREATE TABLE "public"."t"`, `DROP TABLE IF EXISTS "t"`},
		},
		{
			// PostgreSQL compares a stored name by its bytes, so app."T" and
			// public.t are two table names.
			name:    "a PostgreSQL table whose name differs in case",
			dialect: platform.Postgres,
			diff: difftypes.SchemaDiff{
				TablesAdded:   difftypes.TableChanges{createdTable("app", "T")},
				TablesRemoved: difftypes.TableRemovals{{Name: "t"}},
			},
			want: []string{`CREATE TABLE "app"."T"`, `DROP TABLE IF EXISTS "t"`},
		},
		{
			name:    "a SQL Server table whose name differs in case under a case-sensitive collation",
			dialect: platform.SQLServer,
			diff: difftypes.SchemaDiff{
				IdentifierSemantics: sqlServerCollation("Latin1_General_100_CS_AS", []string{"dbo"}, []string{"app"}, []string{"T"}, []string{"t"}),
				TablesAdded:         difftypes.TableChanges{createdTable("app", "T")},
				TablesRemoved:       difftypes.TableRemovals{{Name: "dbo.t"}},
			},
			want: []string{"CREATE TABLE [app].[T]", "DROP TABLE IF EXISTS [dbo].[t]"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), must.Must(builtin.New()), &test.diff, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(planHolds(statements, test.want), qt.DeepEquals, test.want)
		})
	}
}

// TestGenerateSchemaDiffAST_RecreatesAMovedTableOnRequest asks for the drop
// and the create, and the plan holds both.
func TestGenerateSchemaDiffAST_RecreatesAMovedTableOnRequest(t *testing.T) {
	c := qt.New(t)
	diff := difftypes.SchemaDiff{
		TablesAdded:   difftypes.TableChanges{createdTable("app", "t")},
		TablesRemoved: difftypes.TableRemovals{{Name: "t"}},
	}
	want := []string{`CREATE TABLE "app"."t"`, `DROP TABLE IF EXISTS "t"`}

	statements, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(
		t.Context(), must.Must(builtin.New()), &diff, platform.Postgres, planext.Options{RecreateMovedTables: true},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(planHolds(statements, want), qt.DeepEquals, want)
}

// planHolds is each of fragments that a statement of statements holds, in
// the order of fragments.
func planHolds(statements, fragments []string) []string {
	found := make([]string, 0, len(fragments))
	for _, fragment := range fragments {
		for _, statement := range statements {
			if strings.Contains(statement, fragment) {
				found = append(found, fragment)
				break
			}
		}
	}
	return found
}
