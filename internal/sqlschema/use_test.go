package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/sqlschema"
)

// useDocument creates two databases and selects each with USE before the
// tables that belong in it, writing the table names and the foreign key's
// targets without a database, and one name already qualified. Both databases
// hold a table t, so a key into t has to find the one its USE selected.
const useDocument = "CREATE DATABASE app;\nUSE app;\n" +
	"CREATE TABLE t (id int PRIMARY KEY);\n" +
	"CREATE TABLE u (id int PRIMARY KEY, t_id int, CONSTRAINT fk FOREIGN KEY (t_id) REFERENCES t (id));\n" +
	"CREATE INDEX u_t ON u (t_id);\n" +
	"ALTER TABLE t ADD COLUMN name varchar(20);\n" +
	"CREATE DATABASE b;\nUSE b;\nCREATE TABLE v (id int PRIMARY KEY);\nCREATE TABLE app.w (id int PRIMARY KEY);\n" +
	"CREATE TABLE t (id int PRIMARY KEY);\n" +
	"CREATE TABLE x (id int PRIMARY KEY, t_id int, CONSTRAINT fx FOREIGN KEY (t_id) REFERENCES t (id));\n" +
	"CREATE TABLE app.y (id int PRIMARY KEY, t_id int, CONSTRAINT fy FOREIGN KEY (t_id) REFERENCES t (id));\n"

// qualifiedDocument is useDocument with every name written with its database.
const qualifiedDocument = "CREATE DATABASE app;\n" +
	"CREATE TABLE app.t (id int PRIMARY KEY);\n" +
	"CREATE TABLE app.u (id int PRIMARY KEY, t_id int, CONSTRAINT fk FOREIGN KEY (t_id) REFERENCES app.t (id));\n" +
	"CREATE INDEX u_t ON app.u (t_id);\n" +
	"ALTER TABLE app.t ADD COLUMN name varchar(20);\n" +
	"CREATE DATABASE b;\nCREATE TABLE b.v (id int PRIMARY KEY);\nCREATE TABLE app.w (id int PRIMARY KEY);\n" +
	"CREATE TABLE b.t (id int PRIMARY KEY);\n" +
	"CREATE TABLE b.x (id int PRIMARY KEY, t_id int, CONSTRAINT fx FOREIGN KEY (t_id) REFERENCES b.t (id));\n" +
	"CREATE TABLE app.y (id int PRIMARY KEY, t_id int, CONSTRAINT fy FOREIGN KEY (t_id) REFERENCES app.t (id));\n"

// TestRead_UseSelectsTheDatabase reads a MySQL-family USE as the database the
// unqualified table names after it are in, as the server reads them: the
// document reads as the one that writes every name with its database.
// Measured on MySQL 8.4.11 with the pinned community binary v1.3.0, such a
// document compared with a whole server plans app.t, app.u with its key into
// app.t, and b.v. Without USE, every unqualified table names no database, and
// the whole-server comparison refuses the document (stokaro/ptah#3926).
func TestRead_UseSelectsTheDatabase(t *testing.T) {
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			want, _, err := sqlschema.Read([]byte(qualifiedDocument), dialect)
			c.Assert(err, qt.IsNil)

			got, _, err := sqlschema.Read([]byte(useDocument), dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, want)
			c.Assert(got.Tables, qt.HasLen, 7)
		})
	}
}

// TestRead_UseChangesNothingElsewhere is the control: a USE before any
// statement on a dialect whose USE selects no database for the schema, and a
// dialect-neutral document, read a USE as nothing.
func TestRead_UseChangesNothingElsewhere(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
	}{
		{name: "sql server", dialect: platform.SQLServer},
		{name: "a dialect-neutral document", dialect: ""},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			want, _, err := sqlschema.Read([]byte("CREATE TABLE t (id int PRIMARY KEY);\n"), row.dialect)
			c.Assert(err, qt.IsNil)

			got, _, err := sqlschema.Read([]byte("USE app;\nCREATE TABLE t (id int PRIMARY KEY);\n"), row.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, want)
		})
	}
}

// TestRead_UseWithoutADatabase_FailurePath refuses a MySQL-family USE that
// names no database, which the server refuses too.
func TestRead_UseWithoutADatabase_FailurePath(t *testing.T) {
	c := qt.New(t)

	got, _, err := sqlschema.Read([]byte("USE ;\nCREATE TABLE t (id int PRIMARY KEY);\n"), platform.MySQL)

	c.Assert(err, qt.ErrorMatches, `(?s).*expected database name after USE.*`)
	c.Assert(got.Tables, qt.HasLen, 0)
}

// useObjectsDocument selects a database with USE and creates a view, routines
// and a trigger in it with unqualified names, the way the mysql client reads
// such a file. One view names another database and stays there.
const useObjectsDocument = "CREATE DATABASE app;\nCREATE DATABASE b;\nUSE app;\n" +
	"CREATE TABLE t (id int PRIMARY KEY);\n" +
	"CREATE VIEW v AS SELECT id FROM t;\n" +
	"CREATE OR REPLACE VIEW `w` AS SELECT 1 AS a;\n" +
	"CREATE SQL SECURITY INVOKER VIEW x AS SELECT 2 AS a;\n" +
	"CREATE VIEW b.y AS SELECT 3 AS a;\n" +
	"CREATE FUNCTION f(x int) RETURNS int DETERMINISTIC RETURN x;\n" +
	"CREATE DEFINER = CURRENT_USER FUNCTION `g`() RETURNS int DETERMINISTIC RETURN 1;\n" +
	"CREATE PROCEDURE p() BEGIN SELECT 1; END;\n" +
	"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.id = NEW.id;\n"

// qualifiedObjectsDocument is useObjectsDocument with every name written with
// its database.
const qualifiedObjectsDocument = "CREATE DATABASE app;\nCREATE DATABASE b;\n" +
	"CREATE TABLE app.t (id int PRIMARY KEY);\n" +
	"CREATE VIEW app.v AS SELECT id FROM t;\n" +
	"CREATE OR REPLACE VIEW app.`w` AS SELECT 1 AS a;\n" +
	"CREATE SQL SECURITY INVOKER VIEW app.x AS SELECT 2 AS a;\n" +
	"CREATE VIEW b.y AS SELECT 3 AS a;\n" +
	"CREATE FUNCTION app.f(x int) RETURNS int DETERMINISTIC RETURN x;\n" +
	"CREATE DEFINER = CURRENT_USER FUNCTION app.`g`() RETURNS int DETERMINISTIC RETURN 1;\n" +
	"CREATE PROCEDURE app.p() BEGIN SELECT 1; END;\n" +
	"CREATE TRIGGER tr BEFORE INSERT ON app.t FOR EACH ROW SET NEW.id = NEW.id;\n"

// TestRead_UseSelectsTheDatabaseOfEveryObject reads the views, routines and
// trigger a statement after USE creates without a database in the database
// USE selected, as the server creates them. Read without it, a view and a
// routine named no database, and a whole-server plan created them where the
// session selected none, which the server refuses with Error 1046.
func TestRead_UseSelectsTheDatabaseOfEveryObject(t *testing.T) {
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			want, _, err := sqlschema.Read([]byte(qualifiedObjectsDocument), dialect)
			c.Assert(err, qt.IsNil)

			got, _, err := sqlschema.Read([]byte(useObjectsDocument), dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, want)
			c.Assert(got.Views, qt.HasLen, 4)
			c.Assert(got.Functions, qt.HasLen, 3)
			c.Assert(got.Triggers, qt.HasLen, 1)
		})
	}
}

// TestRead_UseSelectsTheDatabaseOfASequence reads a MariaDB sequence created
// after USE without a database in the database USE selected. Read without it,
// the whole-server comparison refused the sequence as naming no database.
func TestRead_UseSelectsTheDatabaseOfASequence(t *testing.T) {
	c := qt.New(t)
	want, _, err := sqlschema.Read([]byte("CREATE DATABASE app;\nCREATE SEQUENCE app.s;\nCREATE SEQUENCE app.`r`;\n"), platform.MariaDB)
	c.Assert(err, qt.IsNil)

	got, _, err := sqlschema.Read([]byte("CREATE DATABASE app;\nUSE app;\nCREATE SEQUENCE s;\nCREATE SEQUENCE `r`;\n"), platform.MariaDB)

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, want)
	c.Assert(got.Sequences, qt.HasLen, 2)
}

// TestRead_UseSwitchingDatabase_HappyPath reads a SQL Server USE that keeps
// every object in one database as nothing: one before any statement, and one
// that names the database an earlier USE selected, in any case, since SQL
// Server compares database names without case under its default collation,
// measured on SQL Server 2025 under SQL_Latin1_General_CP1_CI_AS. A USE ends
// with its name, so the batches after one written without semicolons are read.
// A USE of another database that no declaration follows changes nothing the
// schema holds, and CREATE DATABASE declares nothing on SQL Server, so a
// script that creates a database and then selects it reads its objects.
func TestRead_UseSwitchingDatabase_HappyPath(t *testing.T) {
	rows := []struct {
		name      string
		document  string
		qualified string
	}{
		{
			name:      "batches without semicolons",
			document:  "USE app\nGO\nCREATE TABLE t (id int)\nGO\nCREATE TABLE u (id int)\nGO\n",
			qualified: "CREATE TABLE t (id int);\nCREATE TABLE u (id int);\n",
		},
		{
			name:      "a USE of the selected database in another spelling",
			document:  "USE app;\nCREATE TABLE t (id int);\nUSE [APP];\nCREATE TABLE u (id int);\n",
			qualified: "CREATE TABLE t (id int);\nCREATE TABLE u (id int);\n",
		},
		{
			name:      "two USE statements before any object",
			document:  "USE master;\nUSE app;\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE t (id int);\n",
		},
		{
			name:      "a USE of another database that no object follows",
			document:  "CREATE TABLE [dbo].[t] ([id] int NOT NULL PRIMARY KEY)\nGO\nUSE [master]\nGO\n",
			qualified: "CREATE TABLE [dbo].[t] ([id] int NOT NULL PRIMARY KEY);\n",
		},
		{
			name:      "a database created and then selected",
			document:  "USE [master];\nCREATE DATABASE [app];\nUSE [app];\nCREATE TABLE t (id int);\n",
			qualified: "CREATE DATABASE [app];\nCREATE TABLE t (id int);\n",
		},
		{
			name:      "a USE back to the selected database",
			document:  "USE app;\nCREATE TABLE t (id int);\nUSE other;\nUSE app;\nCREATE TABLE u (id int);\n",
			qualified: "CREATE TABLE t (id int);\nCREATE TABLE u (id int);\n",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			want, _, err := sqlschema.Read([]byte(row.qualified), platform.SQLServer)
			c.Assert(err, qt.IsNil)

			got, _, err := sqlschema.Read([]byte(row.document), platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, want)
			c.Assert(got.Tables, qt.HasLen, len(want.Tables))
		})
	}
}

// TestRead_UseSwitchingDatabase_FailurePath refuses a SQL Server USE that
// moves the objects after it into another database. Measured on SQL Server
// 2025: after `CREATE TABLE t (id int)`, `USE other` and `CREATE VIEW t AS
// SELECT 1 AS x` create the view in other, beside the table. Read as nothing,
// the USE put both in one schema.
func TestRead_UseSwitchingDatabase_FailurePath(t *testing.T) {
	rows := []struct {
		name     string
		document string
		wantErr  string
	}{
		{
			name:     "a USE after an object",
			document: "CREATE TABLE t (id int);\nUSE other;\nCREATE VIEW t AS SELECT 1 AS x;\n",
			wantErr:  `(?s).*USE other moves the objects after it into database "other".*`,
		},
		{
			name:     "a USE of another database",
			document: "USE app;\nCREATE TABLE t (id int);\nUSE [other db];\nCREATE TABLE u (id int);\n",
			wantErr:  `(?s).*USE \[other db\] moves the objects after it into database "other db".*`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, _, err := sqlschema.Read([]byte(row.document), platform.SQLServer)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(got.Tables, qt.HasLen, 0)
		})
	}
}

// TestRead_ClickHouseUseSelectsTheDatabase reads a ClickHouse USE as the
// database the names of one part after it are in. Measured on ClickHouse
// 26.11: after `USE srb_b_other`, `CREATE VIEW t AS SELECT 1 AS x` creates
// srb_b_other.t beside the table t of the database selected before. Read as
// nothing, the USE put the view and the table in one database.
func TestRead_ClickHouseUseSelectsTheDatabase(t *testing.T) {
	c := qt.New(t)
	const table = "CREATE TABLE t (id Int32) ENGINE = MergeTree ORDER BY id;\n"
	want, _, err := sqlschema.Read([]byte(table+"CREATE VIEW other.t AS SELECT 1 AS x;\n"), platform.ClickHouse)
	c.Assert(err, qt.IsNil)

	got, _, err := sqlschema.Read([]byte(table+"USE other;\nCREATE VIEW t AS SELECT 1 AS x;\n"), platform.ClickHouse)

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, want)
	c.Assert(got.Views, qt.HasLen, 1)
}
