package revisiontable_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/revisiontable"
)

// tableNames lists the names of schema's tables.
func tableNames(schema *catalog.Database) []string {
	names := make([]string, 0, len(schema.Tables))
	for _, table := range schema.Tables {
		names = append(names, table.Name)
	}
	return names
}

// WithoutOn removes the revision table under the server's table name rules:
// where the server keeps table names apart by case, a table that differs from
// the revision table only in case is a user's table and stays. Where the
// server compares table names without regard to case, either spelling goes.
func TestWithoutOn(t *testing.T) {
	tests := []struct {
		name   string
		info   catalog.ServerInfo
		tables []string
		names  []string
		want   []string
	}{
		{
			name:   "ClickHouse keeps names apart by case",
			info:   catalog.ServerInfo{Dialect: platform.ClickHouse, IdentifierSemantics: identifier.ForDialect(platform.ClickHouse)},
			tables: []string{"schema_migrations", "Schema_Migrations", "users"},
			names:  []string{"schema_migrations"},
			want:   []string{"Schema_Migrations", "users"},
		},
		{
			name:   "MySQL with lower_case_table_names 0",
			info:   catalog.ServerInfo{Dialect: platform.MySQL, IdentifierSemantics: identifier.ForDialect(platform.MySQL), NameFolding: catalog.NameFoldingExact},
			tables: []string{"schema_migrations", "Schema_Migrations"},
			names:  []string{"schema_migrations"},
			want:   []string{"Schema_Migrations"},
		},
		{
			name:   "MySQL with lower_case_table_names 1",
			info:   catalog.ServerInfo{Dialect: platform.MySQL, IdentifierSemantics: identifier.ForDialect(platform.MySQL), NameFolding: catalog.NameFoldingFolds},
			tables: []string{"Schema_Migrations", "users"},
			names:  []string{"schema_migrations"},
			want:   []string{"users"},
		},
		{
			name:   "PostgreSQL stores the quoted revision table as configured",
			info:   catalog.ServerInfo{Dialect: platform.Postgres, IdentifierSemantics: identifier.ForDialect(platform.Postgres)},
			tables: []string{"My_Revisions", "my_revisions"},
			names:  []string{"My_Revisions"},
			want:   []string{"my_revisions"},
		},
		{
			name:   "Oracle stores the quoted revision table in lower case",
			info:   catalog.ServerInfo{Dialect: platform.Oracle, IdentifierSemantics: identifier.ForDialect(platform.Oracle)},
			tables: []string{"schema_migrations", "SCHEMA_MIGRATIONS"},
			names:  []string{"schema_migrations"},
			want:   []string{"SCHEMA_MIGRATIONS"},
		},
		{
			name:   "SQL Server compares table names without regard to case",
			info:   catalog.ServerInfo{Dialect: platform.SQLServer, IdentifierSemantics: identifier.ForDialect(platform.SQLServer)},
			tables: []string{"Schema_Migrations", "users"},
			names:  []string{"schema_migrations"},
			want:   []string{"users"},
		},
		{
			name:   "SQLite compares without regard to case",
			info:   catalog.ServerInfo{Dialect: platform.SQLite, IdentifierSemantics: identifier.ForDialect(platform.SQLite)},
			tables: []string{"Schema_Migrations", "users"},
			names:  []string{"schema_migrations"},
			want:   []string{"users"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			schema := &catalog.Database{}
			for _, name := range test.tables {
				schema.Tables = append(schema.Tables, catalog.Table{Name: name})
			}

			got := revisiontable.WithoutOn(schema, test.names, test.info)

			c.Assert(tableNames(got), qt.DeepEquals, test.want)
		})
	}
}

// SQLName writes a bookkeeping table quoted, so the server stores the name as
// written and the exact comparison of [revisiontable.IsNative] finds it. The
// Oracle row is the defect a bare name meets: Oracle stores a bare
// schema_seeds as SCHEMA_SEEDS, which IsNative does not match, and a plan
// drops the seed ledger.
func TestSQLName(t *testing.T) {
	tests := []struct {
		name, dialect, schema, table, want string
	}{
		{name: "Oracle seed ledger", dialect: platform.Oracle, table: revisiontable.Seeds, want: `"schema_seeds"`},
		{name: "PostgreSQL revision table in a schema", dialect: platform.Postgres, schema: "app", table: revisiontable.Ptah, want: `"app"."schema_migrations"`},
		{name: "MySQL tags table", dialect: platform.MySQL, table: revisiontable.Tags, want: "`ptah_migration_tags`"},
		{name: "SQL Server seed ledger in dbo", dialect: platform.SQLServer, schema: "dbo", table: revisiontable.Seeds, want: "[dbo].[schema_seeds]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := revisiontable.SQLName(test.dialect, test.schema, test.table)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestWithoutTablesLeavesGrantsAndRemovesAttachedTriggers(t *testing.T) {
	c := qt.New(t)
	schema := &catalog.Database{
		Triggers: []catalog.Trigger{{Table: "schema_migrations", Name: "audit"}, {Table: "users", Name: "business"}},
		Grants:   []catalog.Grant{{}},
	}
	got := revisiontable.WithoutTables(schema, revisiontable.IsNative)
	c.Assert(got.Triggers, qt.DeepEquals, schema.Triggers[1:])
	c.Assert(got.Grants, qt.DeepEquals, schema.Grants)
	c.Assert(schema.Triggers, qt.HasLen, 2)
}

// An apply can create the log even if the plan fails. Its presence must
// leave the same empty lists in the catalog the next plan check reads.
func TestWithoutTablesKeepsTheCatalogStableWhenOnlyTheLogAppears(t *testing.T) {
	c := qt.New(t)
	read := &catalog.Database{
		Tables:      []catalog.Table{{Name: revisiontable.ApplyLog}},
		Indexes:     []catalog.Index{{TableName: revisiontable.ApplyLog}},
		Constraints: []catalog.Constraint{{TableName: revisiontable.ApplyLog}},
		Triggers:    []catalog.Trigger{{Table: revisiontable.ApplyLog}},
	}

	before := revisiontable.WithoutTables(&catalog.Database{}, revisiontable.IsNative)
	after := revisiontable.WithoutTables(read, revisiontable.IsNative)

	c.Assert(after.Tables, qt.DeepEquals, before.Tables)
	c.Assert(after.Indexes, qt.DeepEquals, before.Indexes)
	c.Assert(after.Constraints, qt.DeepEquals, before.Constraints)
	c.Assert(after.Triggers, qt.DeepEquals, before.Triggers)
}
