//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

const sqlServerUsersColumns = "SELECT CONCAT(OBJECT_NAME(object_id), '.', name) FROM sys.columns " +
	"WHERE object_id IN (OBJECT_ID(N'dbo.users'), OBJECT_ID(N'dbo.nokey')) ORDER BY object_id, column_id"

// TestSQLServerAddedColumnRollbackE2E generates the migration that adds a column
// of each kind to a table with a row, applies it, rolls it back and applies it
// again. The rollback leaves the table and its row as they were. Without a
// rollback `migrations generate` failed and wrote no file, not even the up one.
func TestSQLServerAddedColumnRollbackE2E(t *testing.T) {
	c := qt.New(t)
	const held = "CREATE TABLE dbo.p (k INT NOT NULL PRIMARY KEY);\nCREATE TABLE dbo.users (id INT NOT NULL PRIMARY KEY);\nCREATE TABLE dbo.nokey (x INT NOT NULL);\n"
	database := sqlServerTableOf(c, held, "INSERT INTO dbo.users VALUES (1)")
	before := []string{"--schema-file", sqlServerSchemaFile(c, held)}
	desired := []string{"--schema-file", sqlServerSchemaFile(c, "CREATE TABLE dbo.p (k INT NOT NULL PRIMARY KEY);\n"+
		"CREATE TABLE dbo.users (id INT NOT NULL PRIMARY KEY, n INT, d INT NOT NULL DEFAULT 5, nd INT CONSTRAINT df_nd DEFAULT 7, "+
		"ck INT CHECK (ck > 0), u INT UNIQUE, un INT CONSTRAINT uq_un UNIQUE, f INT REFERENCES dbo.p (k), i INT, g AS (n * 2) PERSISTED, "+
		"m1 INT, m2 INT, CONSTRAINT ck_m CHECK (m1 < m2), CONSTRAINT uq_m UNIQUE (m1, m2));\n"+
		"CREATE INDEX ix_i ON dbo.users (i) INCLUDE (n);\nCREATE TABLE dbo.nokey (x INT NOT NULL, pk INT NOT NULL PRIMARY KEY);\n")}
	migrations := sqlServerGeneratedMigration(c, database, desired)

	sqlServerMigrationsUp(c, database, migrations)
	sqlServerSyncedWith(c, database, desired)
	c.Assert(sqlServerColumnTexts(c, database, "SELECT CONCAT(name, '') FROM sys.foreign_keys"), qt.DeepEquals, []string{"fk_users_f"})
	rolledBack := runPtahIn(c, "migrations", "down", "--db-url", database, "--migrations-dir", migrations, "--target", "0", "--confirm")
	c.Assert(rolledBack.ExitCode, qt.Equals, 0, historyComment(rolledBack))

	c.Assert(sqlServerColumnTexts(c, database, sqlServerUsersColumns), qt.DeepEquals, []string{"users.id", "nokey.x"})
	c.Assert(sqlServerColumnTexts(c, database, "SELECT CONCAT(id, '') FROM dbo.users"), qt.DeepEquals, []string{"1"})
	sqlServerSyncedWith(c, database, before)
	sqlServerMigrationsUp(c, database, migrations)
	sqlServerSyncedWith(c, database, desired)
}
