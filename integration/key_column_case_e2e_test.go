//go:build integration

package integration_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// mysqlKeyColumnCaseSchemas spell the columns of a key in another case than
// their declaration, which MySQL and MariaDB accept and keep the declared
// spelling of. Read byte for byte, a one-column primary key was dropped and a
// composite one was planned again on every run (stokaro/ptah#7689).
var mysqlKeyColumnCaseSchemas = []struct{ name, sql string }{
	{name: "a one-column primary key", sql: "CREATE TABLE t (id int NOT NULL, PRIMARY KEY (ID));\n"},
	{
		name: "a composite key over an AUTO_INCREMENT column",
		sql:  "CREATE TABLE t (id int NOT NULL, Seq int NOT NULL AUTO_INCREMENT, PRIMARY KEY (seq, id));\n",
	},
	{name: "unique keys and indexes", sql: "CREATE TABLE t (Id int NOT NULL, v int, UNIQUE (ID), KEY k (V, id));\n"},
	{
		name: "a composite foreign key",
		sql: "CREATE TABLE p (a int, b int, PRIMARY KEY (A, B));\n" +
			"CREATE TABLE c (id int PRIMARY KEY, x int, y int, CONSTRAINT f FOREIGN KEY (X, Y) REFERENCES p (A, B));\n",
	},
	{
		name: "keys ALTER TABLE adds",
		sql:  "CREATE TABLE t (id int NOT NULL);\nALTER TABLE t ADD PRIMARY KEY (ID), ADD COLUMN V int, ADD UNIQUE (v);\n",
	},
	{
		name: "keys over a column the same ALTER TABLE renames",
		sql:  "CREATE TABLE t (a int NOT NULL);\nALTER TABLE t ADD PRIMARY KEY (B), RENAME COLUMN a TO b;\n",
	},
}

// mysqlKeysState prints the indexes and the key columns of the connected
// database, its own bookkeeping tables left out.
const mysqlKeysState = `SELECT concat_ws(' / ',
	(SELECT group_concat(concat_ws(' ', table_name, index_name, non_unique, column_name)
		ORDER BY table_name, index_name, seq_in_index SEPARATOR '; ')
	FROM information_schema.statistics WHERE table_schema = database() AND table_name NOT LIKE 'ptah%'),
	(SELECT group_concat(concat_ws(' ', table_name, constraint_name, column_name, referenced_table_name,
		referenced_column_name) ORDER BY table_name, constraint_name, ordinal_position SEPARATOR '; ')
	FROM information_schema.key_column_usage WHERE table_schema = database() AND table_name NOT LIKE 'ptah%'))`

// TestSchemaApplyKeyColumnCaseE2E_MySQLFamily builds a database from each file
// with the server, which the file then compares as synced, and applies the file
// to an empty database, which gets the same keys.
func TestSchemaApplyKeyColumnCaseE2E_MySQLFamily(t *testing.T) {
	engines := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "MySQL", engine: dbtarget.MySQLAdmin},
		{name: "MariaDB", engine: dbtarget.MariaDBAdmin},
	}
	for _, engine := range engines {
		for _, test := range mysqlKeyColumnCaseSchemas {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				built := mysqlFamilyBuiltDatabase(c, engine.engine, test.sql)
				empty := mysqlFamilyEmptyDatabase(c, engine.engine)

				synced := applySchemaFile(c, built, test.sql, "--auto-approve")
				applied := applySchemaFile(c, empty, test.sql, "--auto-approve")

				c.Assert(synced.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", synced.Stdout, synced.Stderr))
				c.Assert(synced.Stdout, qt.Contains, "Schema is synced")
				c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
				c.Assert(columnKeyString(c, empty, mysqlKeysState), qt.Equals, columnKeyString(c, built, mysqlKeysState))
			})
		}
	}
}

// TestSchemaApplyKeyColumnCaseE2E_SQLite compares files whose keys spell a
// column in another case with the database SQLite builds from them. An
// unchanged database got a plan that rebuilt its table without the key.
func TestSchemaApplyKeyColumnCaseE2E_SQLite(t *testing.T) {
	tests := []struct{ name, sql string }{
		{name: "a one-column primary key", sql: "CREATE TABLE t (id integer NOT NULL, PRIMARY KEY (ID));\n"},
		{
			name: "a composite key and an unnamed UNIQUE",
			sql:  "CREATE TABLE t (id integer, v integer, PRIMARY KEY (ID, V), UNIQUE (V));\n",
		},
		{
			name: "a composite key and a named UNIQUE",
			sql:  "CREATE TABLE t (id integer, v integer, PRIMARY KEY (ID, V), CONSTRAINT t_v UNIQUE (V));\n",
		},
		{
			name: "a composite foreign key",
			sql: "CREATE TABLE p (a int, b int, PRIMARY KEY (A, B));\n" +
				"CREATE TABLE c (x int, y int, CONSTRAINT f FOREIGN KEY (X, Y) REFERENCES p (A, B));\n",
		},
		{
			name: "a column's reference",
			sql:  "CREATE TABLE p (id integer PRIMARY KEY);\nCREATE TABLE c (pid integer REFERENCES p (ID));\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			built := "sqlite://" + filepath.Join(c.TempDir(), "built.db")
			_, err := connectDevDialect(c, built).ExecContext(c.Context(), test.sql)
			c.Assert(err, qt.IsNil)
			empty := "sqlite://" + filepath.Join(c.TempDir(), "empty.db")

			synced := applySchemaFile(c, built, test.sql, "--auto-approve")
			applied := applySchemaFile(c, empty, test.sql, "--auto-approve")
			again := applySchemaFile(c, empty, test.sql, "--auto-approve")

			c.Assert(synced.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", synced.Stdout, synced.Stderr))
			c.Assert(synced.Stdout, qt.Contains, "Schema is synced")
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced")
		})
	}
}

// TestSchemaApplyKeyColumnCaseE2E_SQLServer compares files whose primary key
// spells a column in another case with the database SQL Server builds from
// them under its default, case-insensitive collation.
func TestSchemaApplyKeyColumnCaseE2E_SQLServer(t *testing.T) {
	const keys = `SELECT STRING_AGG(CONCAT(t.name, ' ', i.is_primary_key, ' ', c.name), '; ')
		WITHIN GROUP (ORDER BY t.name, ic.key_ordinal)
	FROM sys.tables AS t
	JOIN sys.indexes AS i ON i.object_id = t.object_id AND i.is_primary_key = 1
	JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
	JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
	WHERE t.name NOT LIKE 'ptah%'`
	tests := []struct{ name, sql string }{
		{name: "a one-column primary key", sql: "CREATE TABLE t (id int NOT NULL, PRIMARY KEY (ID));\n"},
		{name: "a composite primary key", sql: "CREATE TABLE t (id int NOT NULL, v int NOT NULL, PRIMARY KEY ([V], [ID]));\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin := dbtarget.URL(c, dbtarget.SQLServer)
			drop := "ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s"
			built := createdDevDialectDatabase(c, admin, drop, replaceSQLServerDatabase)
			empty := createdDevDialectDatabase(c, admin, drop, replaceSQLServerDatabase)
			_, err := connectDevDialect(c, built).ExecContext(c.Context(), test.sql)
			c.Assert(err, qt.IsNil)

			synced := applySchemaFile(c, built, test.sql, "--auto-approve")
			applied := applySchemaFile(c, empty, test.sql, "--auto-approve")

			c.Assert(synced.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", synced.Stdout, synced.Stderr))
			c.Assert(synced.Stdout, qt.Contains, "Schema is synced")
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(columnKeyString(c, empty, keys), qt.Equals, columnKeyString(c, built, keys))
		})
	}
}
