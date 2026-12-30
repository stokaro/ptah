package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/sqlserverexec"
)

// TestRead_CreateDatabase reads a CREATE DATABASE as the schema it declares on
// the MySQL family, where CREATE DATABASE and CREATE SCHEMA are synonyms, and on
// ClickHouse, where a database is the only namespace, and as nothing on PostgreSQL,
// where it names the database the model already is.
// Unread on the MySQL family, a schema file for a whole server declares tables
// in databases nothing creates, and materializing it on a dev server fails with
// ERROR 1049, unknown database (stokaro/ptah#3885).
func TestRead_CreateDatabase(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
		sql     string
		want    []schemamodel.Schema
	}{
		{
			name: "mysql", dialect: platform.MySQL,
			sql:  "CREATE DATABASE app;\nCREATE TABLE app.t (id int PRIMARY KEY);\n",
			want: []schemamodel.Schema{{Name: "app"}},
		},
		{
			name: "mariadb with IF NOT EXISTS", dialect: platform.MariaDB,
			sql:  "CREATE DATABASE IF NOT EXISTS app;\nCREATE TABLE app.t (id int PRIMARY KEY);\n",
			want: []schemamodel.Schema{{Name: "app"}},
		},
		{
			name: "mysql, the same as CREATE SCHEMA", dialect: platform.MySQL,
			sql:  "CREATE SCHEMA app;\nCREATE TABLE app.t (id int PRIMARY KEY);\n",
			want: []schemamodel.Schema{{Name: "app"}},
		},
		{
			name: "clickhouse", dialect: platform.ClickHouse,
			sql:  "CREATE DATABASE app;\n",
			want: []schemamodel.Schema{{Name: "app"}},
		},
		{
			name: "postgres", dialect: platform.Postgres,
			sql:  "CREATE DATABASE app;\nCREATE TABLE t (id int PRIMARY KEY);\n",
			want: make([]schemamodel.Schema, 0),
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(row.sql), row.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Schemas, qt.DeepEquals, row.want)
		})
	}
}

// TestRead_GuardedCreateSchema_HappyPath reads the statement a description of a SQL
// Server database writes for a schema, so a schema file takes what it printed.
func TestRead_GuardedCreateSchema_HappyPath(t *testing.T) {
	rows := []struct {
		name, sql, want string
	}{
		{name: "as a description writes it", sql: "IF SCHEMA_ID('app') IS NULL\n    EXEC('CREATE SCHEMA [app]');\nGO\n", want: "app"},
		{name: "national strings", sql: "IF SCHEMA_ID(N'app') IS NULL EXEC(N'CREATE SCHEMA [app]');\n", want: "app"},
		{name: "a bracket in the name", sql: "IF SCHEMA_ID('a]b') IS NULL EXEC('CREATE SCHEMA [a]]b]');\n", want: "a]b"},
		{name: "a quote in the name", sql: "IF SCHEMA_ID('a''b') IS NULL EXEC('CREATE SCHEMA [a''b]');\n", want: "a'b"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(row.sql), platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Schemas, qt.DeepEquals, []schemamodel.Schema{{Name: row.want}})
		})
	}
}

// TestRead_GuardedCreateSchema_FailurePath refuses every other IF. Each could do
// something the model does not hold, so reading it as a schema would lose it.
func TestRead_GuardedCreateSchema_FailurePath(t *testing.T) {
	rows := []struct {
		name, sql string
	}{
		{name: "another guard", sql: "IF OBJECT_ID('t') IS NULL EXEC('CREATE SCHEMA [app]');\n"},
		{name: "a guard that is not on the schema it creates", sql: "IF SCHEMA_ID('other') IS NULL EXEC('CREATE SCHEMA [app]');\n"},
		{name: "a body that is not a creation", sql: "IF SCHEMA_ID('app') IS NULL EXEC('DROP SCHEMA [app]');\n"},
		{name: "a guard on a schema that exists", sql: "IF SCHEMA_ID('app') IS NOT NULL EXEC('CREATE SCHEMA [app]');\n"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, _, err := sqlschema.Read([]byte(row.sql), platform.SQLServer)

			c.Assert(err, qt.ErrorMatches, `line 1, column 1: .*unsupported SQL statement: IF.*`)
			c.Assert(got.Schemas, qt.HasLen, 0)
		})
	}
}

// sqlServerSchemaCommentCall is the statement a description writes for a schema's
// comment, with the literals varied.
func sqlServerSchemaCommentCall(name, comment, kind, schema string) string {
	return "EXEC sp_addextendedproperty @name = N'" + name + "', @value = N'" + comment +
		"', @level0type = N'" + kind + "', @level0name = N'" + schema + "'"
}

// TestRead_SchemaCommentCall_HappyPath reads a schema's comment back from the
// statements a description writes it in, guarded where the statement may find the
// schema holding one.
func TestRead_SchemaCommentCall_HappyPath(t *testing.T) {
	const creation = "IF SCHEMA_ID('app') IS NULL\n    EXEC('CREATE SCHEMA [app]');\n"
	const absent = "IF NOT EXISTS (SELECT 1 FROM sys.extended_properties WHERE class = 3 AND major_id = SCHEMA_ID('app') " +
		"AND minor_id = 0 AND name = N'MS_Description')\n    "
	rows := []struct {
		name, sql, want string
	}{
		{name: "guarded", sql: creation + absent + sqlServerSchemaCommentCall("MS_Description", "application", "SCHEMA", "app") + ";\nGO\n", want: "application"},
		{name: "plain", sql: "CREATE SCHEMA [app];\n" + sqlServerSchemaCommentCall("MS_Description", "application", "SCHEMA", "app") + ";\n", want: "application"},
		{name: "a quote in the comment", sql: creation + sqlServerSchemaCommentCall("MS_Description", "it''s", "SCHEMA", "app") + ";\n", want: "it's"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(row.sql), platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Schemas, qt.DeepEquals, []schemamodel.Schema{{Name: "app", Comment: row.want}})
		})
	}
}

// TestRead_SchemaCommentCall_FailurePath refuses every other EXEC, and any other
// condition on one. Each could do something the model does not hold.
func TestRead_SchemaCommentCall_FailurePath(t *testing.T) {
	rows := []struct {
		name, sql, want string
	}{
		{name: "another procedure", sql: "EXEC sp_rename 'a', 'b';\n", want: "EXEC"},
		{name: "dynamic SQL", sql: "EXEC('CREATE SCHEMA [app]');\n", want: "EXEC"},
		{name: "another property", sql: sqlServerSchemaCommentCall("other", "x", "SCHEMA", "app") + ";\n", want: "EXEC"},
		{name: "a property on something else", sql: sqlServerSchemaCommentCall("MS_Description", "x", "USER", "app") + ";\n", want: "EXEC"},
		{
			name: "a property on a view",
			sql:  sqlServerSchemaCommentCall("MS_Description", "x", "SCHEMA", "app") + ", @level1type = N'VIEW', @level1name = N'v';\n",
			want: "EXEC",
		},
		{
			name: "another property on a table",
			sql:  sqlServerSchemaCommentCall("owner", "x", "SCHEMA", "app") + ", @level1type = N'TABLE', @level1name = N't';\n",
			want: "EXEC",
		},
		{
			name: "a property on a table's constraint",
			sql: sqlServerSchemaCommentCall("MS_Description", "x", "SCHEMA", "app") +
				", @level1type = N'TABLE', @level1name = N't', @level2type = N'CONSTRAINT', @level2name = N'c';\n",
			want: "EXEC",
		},
		{
			name: "another condition",
			sql:  "IF NOT EXISTS (SELECT 1 FROM sys.tables) " + sqlServerSchemaCommentCall("MS_Description", "x", "SCHEMA", "app") + ";\n",
			want: "IF",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, _, err := sqlschema.Read([]byte(row.sql), platform.SQLServer)

			c.Assert(err, qt.ErrorMatches, `line \d+, column \d+: unsupported SQL statement: `+row.want)
			c.Assert(got.Schemas, qt.HasLen, 0)
		})
	}
}

// TestRead_TableCommentCall_HappyPath reads a table's comment and a column's back
// from the statements a description writes them in, for a table in the connected
// schema, for one in another, and for one written without a schema, whose
// calls read the schema when they run.
func TestRead_TableCommentCall_HappyPath(t *testing.T) {
	onTable := func(schema string) string {
		return sqlServerSchemaCommentCall("MS_Description", "it''s t", "SCHEMA", schema) + ", @level1type = N'TABLE', @level1name = N't';\n"
	}
	onColumn := func(schema string) string {
		return sqlServerSchemaCommentCall("MS_Description", "the id", "SCHEMA", schema) +
			", @level1type = N'TABLE', @level1name = N't', @level2type = N'COLUMN', @level2name = N'id';\n"
	}
	rows := []struct {
		name, sql string
	}{
		{name: "the connected schema", sql: "CREATE TABLE [t] (\n  [id] INT NOT NULL\n);\nGO\n" + onTable("dbo") + "GO\n" + onColumn("dbo") + "GO\n"},
		{name: "another schema", sql: "CREATE SCHEMA [app];\nGO\nCREATE TABLE [app].[t] (\n  [id] INT NOT NULL\n);\n" + onTable("app") + onColumn("app")},
		{name: "a table written without a schema", sql: "CREATE TABLE [t] (\n  [id] INT NOT NULL\n);\n" + resolvedComment("") + resolvedComment("id")},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(row.sql), platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Tables, qt.HasLen, 1)
			c.Assert(database.Tables[0].Comment, qt.Equals, "it's t")
			c.Assert(database.Fields, qt.HasLen, 1)
			c.Assert(database.Fields[0].Comment, qt.Equals, "the id")
		})
	}
}

// resolvedComment is the batch the SQL Server renderer writes for the comment
// on t, written without a schema, or on its column.
func resolvedComment(column string) string {
	value := "it's t"
	if column != "" {
		value = "the id"
	}
	return (sqlserverexec.ResolvedTableComment{Table: "t", Column: column, Value: value}).Statement() + "\n"
}

// TestRead_ResolvedCommentCall_FailurePath refuses an sp_executesql batch
// that is not the renderer's: a call addressing another table than the one
// the batch resolves, a variable of another name, a statement after the
// call, and another procedure.
func TestRead_ResolvedCommentCall_FailurePath(t *testing.T) {
	const table = "CREATE TABLE [t] (\n  [id] INT NOT NULL\n);\n"
	const head = "EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'x', @level0type = N'SCHEMA', "
	rows := []struct {
		name, call string
	}{
		{name: "another table", call: head + "@level0name = @ptah_schema, @level1type = N'TABLE', @level1name = N'other';"},
		{name: "another variable", call: head + "@level0name = @other, @level1type = N'TABLE', @level1name = N't';"},
		{name: "a statement after the call", call: head + "@level0name = @ptah_schema, @level1type = N'TABLE', @level1name = N't'; PRINT N'finished';"},
		{name: "another procedure", call: "EXEC dbo.reshape @schema = @ptah_schema;"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			file := table + sqlserverexec.ResolvedSchemaCall{Table: "t", Call: row.call}.Statement() + "\n"

			got, _, err := sqlschema.Read([]byte(file), platform.SQLServer)

			c.Assert(err, qt.ErrorMatches, `line 4, column 1: .*unsupported SQL statement: EXEC.*`)
			c.Assert(got.Tables, qt.HasLen, 0)
		})
	}
}

// TestRead_TableCommentCall_FailurePath refuses a comment on a table the file does
// not declare, as COMMENT ON does, rather than losing it. A table declared without a
// schema is in the default one, so a call naming another schema does not find it.
func TestRead_TableCommentCall_FailurePath(t *testing.T) {
	rows := []struct {
		name, schema, table, want string
	}{
		{name: "another table", schema: "dbo", table: "other", want: `.*COMMENT ON TABLE .*other.* names an object this schema.*`},
		{name: "another schema", schema: "app", table: "t", want: `.*COMMENT ON TABLE .*app.* names an object this schema.*`},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			file := "CREATE TABLE [t] (\n  [id] INT NOT NULL\n);\n" +
				sqlServerSchemaCommentCall("MS_Description", "x", "SCHEMA", row.schema) + ", @level1type = N'TABLE', @level1name = N'" + row.table + "';\n"

			_, _, err := sqlschema.Read([]byte(file), platform.SQLServer)

			c.Assert(err, qt.ErrorMatches, row.want)
		})
	}
}

// TestRead_CommentQualifiedWithTheDefaultSchema_HappyPath reads a comment naming
// public.t onto the table declared as t on PostgreSQL. Every statement that names
// a table reads an unqualified name as one in the default schema, as a sequence, a
// view and a DROP INDEX are read, so the file describes one table whichever
// spelling a statement uses.
func TestRead_CommentQualifiedWithTheDefaultSchema_HappyPath(t *testing.T) {
	c := qt.New(t)

	database, _, err := sqlschema.Read([]byte("CREATE TABLE t (id int);\nCOMMENT ON TABLE public.t IS 'x';\n"), platform.Postgres)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Tables, qt.HasLen, 1)
	c.Assert(database.Tables[0].Comment, qt.Equals, "x")
}

func TestExportedSchemaGuards(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql     string
		schemas, tables, enums int
	}{
		{"ef schema", "sqlserver", `IF SCHEMA_ID(N'app') IS NULL EXEC(N'CREATE SCHEMA [app];');`, 1, 0, 0},
		{"object id", "sqlserver", `IF OBJECT_ID('[dbo].[r]', 'U') IS NULL CREATE TABLE [dbo].[r] (id int);`, 0, 1, 0},
		{"try catch", "sqlserver", `BEGIN TRY
 BEGIN TRAN;
 CREATE TABLE [dbo].[r](id int);
 ALTER TABLE [dbo].[r] ADD name nvarchar(10);
 COMMIT TRAN;
 END TRY
 BEGIN CATCH
 IF @@TRANCOUNT > 0
 BEGIN
 ROLLBACK TRAN;
 END;
 THROW;
 END CATCH`, 0, 1, 0},
		{"pg schema", "postgres", `DO $EF$ BEGIN IF NOT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = 'app') THEN CREATE SCHEMA app; END IF; END $EF$;`, 1, 0, 0},
		{"enum", "postgres", `DO $$ BEGIN CREATE TYPE "role" AS ENUM('a'); EXCEPTION WHEN duplicate_object THEN null; END $$;`, 0, 0, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, _, err := sqlschema.Read([]byte(test.sql), test.dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(db.Schemas, qt.HasLen, test.schemas)
			c.Assert(db.Tables, qt.HasLen, test.tables)
			c.Assert(db.Enums, qt.HasLen, test.enums)
		})
	}
}

func TestRefuseOtherGuards(t *testing.T) {
	for _, test := range []struct{ dialect, sql string }{
		{"sqlserver", `IF OBJECT_ID('[dbo].[r]', 'U') IS NULL CREATE TABLE [dbo].[s] (id int);`},
		{"sqlserver", `BEGIN TRY BEGIN TRAN; CREATE TABLE r(id int); COMMIT TRAN; END TRY BEGIN CATCH DROP TABLE r; THROW; END CATCH;`},
		{"sqlserver", `IF SCHEMA_ID(N'app') IS NULL EXEC(N'CREATE SCHEMA [app]; DROP TABLE r;');`},
		{"postgres", `DO $$ BEGIN CREATE TYPE "role" AS ENUM('a'); DROP TABLE t; EXCEPTION WHEN duplicate_object THEN null; END $$;`},
		{"postgres", `DO $$ BEGIN IF NOT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = 'x') THEN CREATE SCHEMA app; END IF; END $$;`},
		{"postgres", `DO $$ BEGIN CREATE TYPE "role" AS ENUM('a'); EXCEPTION WHEN others THEN null; END $$;`},
		{"postgres", "ALTER DATABASE CHARACTER SET utf8mb4;"},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			_, _, err := sqlschema.Read([]byte(test.sql), test.dialect)
			c.Assert(err, qt.IsNotNil)
		})
	}
}

func TestAlterDatabaseCharacterSet(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			db, _, err := sqlschema.Read([]byte("ALTER DATABASE CHARACTER SET utf8mb4;"), dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(db.Schemas, qt.HasLen, 1)
			c.Assert(db.Schemas[0].Charset, qt.Equals, "utf8mb4")
		})
	}
}
