package planner_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// namesakeDesired is a table users (id, email) with an index idx and a trigger
// t1: the plain names each catalog below holds a namesake of.
func namesakeDesired() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "U", Name: "users"}},
		Fields: []schemamodel.Field{
			{StructName: "U", Name: "id", Type: "INTEGER"},
			{StructName: "U", Name: "email", Type: "INTEGER", Nullable: true},
		},
		Indexes:  []schemamodel.Index{{StructName: "U", Name: "idx", Fields: []string{"email"}}},
		Triggers: []schemamodel.Trigger{namesakeTriggerDeclaration()},
	}
}

func namesakeTriggerDeclaration() schemamodel.Trigger {
	return schemamodel.Trigger{Name: "t1", Table: "users", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "SET @x = 1;"}
}

func namesakeTrigger(name string) catalog.Trigger {
	return catalog.Trigger{Name: name, Table: "users", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "SET @x = 1;"}
}

// namesakeCurrent is the live schema of [namesakeDesired], before the objects a
// row adds to it.
func namesakeCurrent() *catalog.Database {
	return &catalog.Database{
		Tables: []catalog.Table{{Name: "users", Type: "TABLE", Columns: []catalog.Column{
			{Name: "id", DataType: "integer", IsNullable: "NO", OrdinalPosition: 1},
			{Name: "email", DataType: "integer", IsNullable: "YES", OrdinalPosition: 2},
		}}},
		Indexes:  []catalog.Index{{Name: "idx", TableName: "users", Columns: []string{"email"}}},
		Triggers: []catalog.Trigger{namesakeTrigger("t1")},
	}
}

func withColumns(current *catalog.Database, names ...string) *catalog.Database {
	for _, name := range names {
		current.Tables[0].Columns = append(current.Tables[0].Columns, catalog.Column{
			Name: name, DataType: "integer", IsNullable: "YES", OrdinalPosition: len(current.Tables[0].Columns) + 1,
		})
	}
	return current
}

func withTable(current *catalog.Database, name string) *catalog.Database {
	current.Tables = append(current.Tables, catalog.Table{Name: name, Type: "TABLE", Columns: []catalog.Column{
		{Name: "id", DataType: "integer", IsNullable: "NO", OrdinalPosition: 1},
	}})
	return current
}

func withIndexes(current *catalog.Database, names ...string) *catalog.Database {
	for _, name := range names {
		current.Indexes = append(current.Indexes, catalog.Index{Name: name, TableName: "users", Columns: []string{"email"}})
	}
	return current
}

func withTrigger(current *catalog.Database, name string) *catalog.Database {
	current.Triggers = append(current.Triggers, namesakeTrigger(name))
	return current
}

func withCheck(current *catalog.Database, name string) *catalog.Database {
	current.Constraints = append(current.Constraints, catalog.Constraint{Name: name, TableName: "users", Type: "CHECK", CheckClause: new("id > 0")})
	return current
}

// A name a catalog reports is the stored name, quote characters included. A
// plan that removes an object stored as "email" names that object. Named as
// email, it dropped the other column, and its data with it
// (stokaro/ptah#7752).
func TestGenerateSchemaDiffSQLStatements_DropsTheStoredName(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		current *catalog.Database
		want    []string
	}{
		{name: "PostgreSQL columns", dialect: platform.Postgres,
			current: withColumns(namesakeCurrent(), `"email"`, "[email]", "`email`"),
			want: []string{
				"-- Remove columns from table: users\nALTER TABLE \"users\" DROP COLUMN \"\"\"email\"\"\" CASCADE",
				"-- WARNING: Dropping column users.\"email\" with CASCADE - This will delete data and dependent objects!\nALTER TABLE \"users\" DROP COLUMN \"[email]\" CASCADE",
				"-- WARNING: Dropping column users.[email] with CASCADE - This will delete data and dependent objects!\nALTER TABLE \"users\" DROP COLUMN \"`email`\" CASCADE",
				"-- WARNING: Dropping column users.`email` with CASCADE - This will delete data and dependent objects!",
			}},
		{name: "MySQL columns", dialect: platform.MySQL,
			current: withColumns(namesakeCurrent(), `"email"`, "[email]", "`email`"),
			want: []string{
				"-- Modify table: users\nALTER TABLE `users` DROP COLUMN `\"email\"`",
				"-- WARNING: Dropping column users.\"email\" - This will delete data!\nALTER TABLE `users` DROP COLUMN `[email]`",
				"-- WARNING: Dropping column users.[email] - This will delete data!\nALTER TABLE `users` DROP COLUMN ```email```",
				"-- WARNING: Dropping column users.`email` - This will delete data!",
			}},
		{name: "PostgreSQL table", dialect: platform.Postgres, current: withTable(namesakeCurrent(), `"users"`),
			want: []string{"-- WARNING: This will delete all data!\nDROP TABLE IF EXISTS \"\"\"users\"\"\" CASCADE"}},
		{name: "MySQL table", dialect: platform.MySQL, current: withTable(namesakeCurrent(), `"users"`),
			want: []string{"-- WARNING: This will delete all data!\nDROP TABLE IF EXISTS `\"users\"`"}},
		{name: "SQLite table", dialect: platform.SQLite, current: withTable(namesakeCurrent(), `"users"`),
			want: []string{"-- WARNING: This will delete all data!\nDROP TABLE IF EXISTS \"\"\"users\"\"\""}},
		{name: "SQL Server table", dialect: platform.SQLServer, current: withTable(namesakeCurrent(), `"users"`),
			want: []string{"-- WARNING: This will delete all data!\nDROP TABLE IF EXISTS [\"users\"]"}},
		{name: "PostgreSQL indexes", dialect: platform.Postgres, current: withIndexes(namesakeCurrent(), `"idx"`, "[idx]", "`idx`"),
			want: []string{`DROP INDEX IF EXISTS """idx"""`, `DROP INDEX IF EXISTS "[idx]"`, "DROP INDEX IF EXISTS \"`idx`\""}},
		{name: "MySQL indexes", dialect: platform.MySQL, current: withIndexes(namesakeCurrent(), `"idx"`, "[idx]", "`idx`"),
			want: []string{"DROP INDEX `\"idx\"` ON `users`", "DROP INDEX `[idx]` ON `users`", "DROP INDEX ```idx``` ON `users`"}},
		{name: "SQLite indexes", dialect: platform.SQLite, current: withIndexes(namesakeCurrent(), `"idx"`, "[idx]", "`idx`"),
			want: []string{`DROP INDEX IF EXISTS """idx"""`, `DROP INDEX IF EXISTS "[idx]"`, "DROP INDEX IF EXISTS \"`idx`\""}},
		{name: "SQL Server indexes", dialect: platform.SQLServer, current: withIndexes(namesakeCurrent(), `"idx"`, "[idx]"),
			want: []string{`DROP INDEX IF EXISTS ["idx"] ON [users]`, "DROP INDEX IF EXISTS [[idx]]] ON [users]"}},
		{name: "PostgreSQL trigger", dialect: platform.Postgres, current: withTrigger(namesakeCurrent(), `"t1"`),
			want: []string{`DROP TRIGGER IF EXISTS """t1""" ON "users" CASCADE`, `DROP FUNCTION IF EXISTS "ptah_trigger_users_t1"()`}},
		{name: "MySQL trigger", dialect: platform.MySQL, current: withTrigger(namesakeCurrent(), `"t1"`),
			want: []string{"DROP TRIGGER IF EXISTS `\"t1\"`"}},
		{name: "SQLite trigger", dialect: platform.SQLite, current: withTrigger(namesakeCurrent(), `"t1"`),
			want: []string{`DROP TRIGGER IF EXISTS """t1"""`}},
		{name: "SQL Server trigger", dialect: platform.SQLServer, current: withTrigger(namesakeCurrent(), `"t1"`),
			want: []string{`DROP TRIGGER IF EXISTS ["t1"]`}},
		{name: "PostgreSQL check", dialect: platform.Postgres, current: withCheck(namesakeCurrent(), `"ck"`),
			want: []string{`ALTER TABLE "users" DROP CONSTRAINT IF EXISTS """ck"""`}},
		{name: "MySQL check", dialect: platform.MySQL, current: withCheck(namesakeCurrent(), `"ck"`),
			want: []string{"ALTER TABLE `users` DROP CONSTRAINT `\"ck\"`"}},
		{name: "SQL Server check", dialect: platform.SQLServer, current: withCheck(namesakeCurrent(), `"ck"`),
			want: []string{`ALTER TABLE [users] DROP CONSTRAINT IF EXISTS ["ck"]`}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := must.Must(schemadiff.CompareWithDialect(t.Context(), namesakeDesired(), test.current, test.dialect, must.Must(builtin.New())))

			got, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()), diff, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// A view stored as "v" is dropped under that name. A catalog that reports no
// schema for it names it as it names a table, so the view v stays.
func TestGenerateSchemaDiffSQLStatements_DropsTheStoredViewName(t *testing.T) {
	tests := []struct {
		dialect string
		want    []string
	}{
		{dialect: platform.Postgres, want: []string{`DROP VIEW IF EXISTS """v""" CASCADE`}},
		{dialect: platform.MySQL, want: []string{"DROP VIEW IF EXISTS `\"v\"`"}},
		{dialect: platform.SQLite, want: []string{`DROP VIEW IF EXISTS """v"""`}},
	}

	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			desired := namesakeDesired()
			desired.Views = []schemamodel.View{{Name: "v", Body: "SELECT id FROM users"}}
			current := namesakeCurrent()
			current.Views = []catalog.View{{Name: "v", Body: "SELECT id FROM users"}, {Name: `"v"`, Body: "SELECT id FROM users"}}
			diff := must.Must(schemadiff.CompareWithDialect(t.Context(), desired, current, test.dialect, must.Must(builtin.New())))

			got, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()), diff, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
