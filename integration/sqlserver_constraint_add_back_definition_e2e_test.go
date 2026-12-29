//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/sqlserverexec"
)

// sqlServerForeignKeyInit is the first version of the directories below: c
// references p with ON DELETE CASCADE, the example of stokaro/ptah#7484, q is
// another table a key could reference, g holds a CHECK the server names, k
// holds a CHECK on y beside a column x nothing reads, and n holds the primary
// key pk_n over two columns.
const sqlServerForeignKeyInit = "CREATE TABLE dbo.p (id int PRIMARY KEY);\n" +
	"CREATE TABLE dbo.q (id int PRIMARY KEY);\n" +
	"CREATE TABLE dbo.c (id int PRIMARY KEY, p_id int NULL, " +
	"CONSTRAINT fk_c_p FOREIGN KEY (p_id) REFERENCES dbo.p (id) ON DELETE CASCADE);\n" +
	"CREATE TABLE dbo.g (id int PRIMARY KEY, n int NULL CHECK (n > 0));\n" +
	"CREATE TABLE dbo.k (id int PRIMARY KEY, x int NULL, y int NULL, CONSTRAINT ck_y CHECK (y > 0));\n" +
	"CREATE TABLE dbo.n (id int NOT NULL, k int NOT NULL, CONSTRAINT pk_n PRIMARY KEY (id, k));\n"

// generatedDropOfG is the batch Ptah writes to drop the CHECK of dbo.g the
// server named, found by its definition when it runs.
var generatedDropOfG = sqlserverexec.GeneratedDrop{Table: []string{"dbo", "g"}, Definition: "([n]>(0))"}.Statement()

// sqlServerForeignKeyDirectory writes sqlServerForeignKeyInit as version 1 of
// a new directory and applies it to a new database, and answers both.
func sqlServerForeignKeyDirectory(c *qt.C) (dir, database string) {
	c.Helper()
	dir, database = c.TempDir(), sqlServerTableOf(c)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.up.sql"), []byte(sqlServerForeignKeyInit), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.down.sql"),
		[]byte("DROP TABLE dbo.n;\nDROP TABLE dbo.k;\nDROP TABLE dbo.g;\nDROP TABLE dbo.c;\nDROP TABLE dbo.q;\nDROP TABLE dbo.p;\n"), 0o600), qt.IsNil)
	first := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)
	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
	return dir, database
}

// sqlServerForeignKeys lists each foreign key of the database at url as its
// name, the table it references, its ON DELETE action and is_not_trusted.
func sqlServerForeignKeys(c *qt.C, url string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(), `
		SELECT CONCAT(name COLLATE DATABASE_DEFAULT, ' ', OBJECT_NAME(referenced_object_id) COLLATE DATABASE_DEFAULT, ' ',
			delete_referential_action_desc COLLATE DATABASE_DEFAULT, ' ', is_not_trusted)
		FROM sys.foreign_keys ORDER BY name`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var key string
		c.Assert(rows.Scan(&key), qt.IsNil)
		keys = append(keys, key)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return keys
}

// lintAndApplyPlannedAddBack writes change as version 2 of dir, a file
// written as Ptah plans it on SQL Server with every table qualified by dbo,
// and asserts that migrations lint with a dev database reports no constraint
// drop and that migrations up applies it to database without
// --allow-destructive. Both read a database without a schema, which writes
// dbo's tables without one, so both have to key [dbo].[t] and the state's t
// as one table (stokaro/ptah#7485).
func lintAndApplyPlannedAddBack(c *qt.C, dir, database, change string) {
	c.Helper()
	writeSQLServerChange(c, dir, change)

	lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", dir, "--dev-url", sqlServerTableOf(c))
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(lint.Stdout+lint.Stderr, qt.Not(qt.Contains), "integrity/drop-",
		qt.Commentf("stdout:\n%s\nstderr:\n%s", lint.Stdout, lint.Stderr))
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
}

// TestMigrationsAcceptASQLServerCheckAddBackWrittenAsPlanned_HappyPath drops
// ck_ab, widens n and adds ck_ab back, every table written [dbo].[t]. Lint and
// the gate find the CHECK restored, and the table holds it enabled and
// trusted after (stokaro/ptah#7485).
func TestMigrationsAcceptASQLServerCheckAddBackWrittenAsPlanned_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir, database := sqlServerAddedBackDirectory(c)

	lintAndApplyPlannedAddBack(c, dir, database, "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\n"+
		"ALTER TABLE [dbo].[t] ALTER COLUMN [n] bigint NULL;\n"+
		"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK (([n]<[b]));\n")

	c.Assert(sqlServerColumnType(c, database), qt.Equals, "bigint")
	c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_ab 0 0", "fk_orders_customer 0 0"})
}

// TestMigrationsAcceptASQLServerForeignKeyAddBack_HappyPath drops fk_c_p, a
// key with ON DELETE CASCADE, restates its column and adds it back with the
// same referenced table, columns and action. Lint and the gate compare it with
// the key the server holds and find it restored (stokaro/ptah#7484); the key
// is trusted and cascades after.
func TestMigrationsAcceptASQLServerForeignKeyAddBack_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir, database := sqlServerForeignKeyDirectory(c)

	lintAndApplyPlannedAddBack(c, dir, database, "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n"+
		"ALTER TABLE [dbo].[c] ALTER COLUMN [p_id] int NULL;\n"+
		"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id]) ON DELETE CASCADE;\n")

	c.Assert(sqlServerForeignKeys(c, database), qt.DeepEquals, []string{"fk_c_p p CASCADE 0"})
}

// TestMigrationsAcceptASQLServerPrimaryKeyDroppedByName_HappyPath drops pk_n
// by its name, widens k and adds pk_n back on the same columns. Lint and the
// gate find the key restored, and the table holds it on id and k after.
func TestMigrationsAcceptASQLServerPrimaryKeyDroppedByName_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir, database := sqlServerForeignKeyDirectory(c)

	lintAndApplyPlannedAddBack(c, dir, database, "ALTER TABLE [dbo].[n] DROP CONSTRAINT [pk_n];\n"+
		"ALTER TABLE [dbo].[n] ALTER COLUMN [k] bigint NOT NULL;\n"+
		"ALTER TABLE [dbo].[n] ADD CONSTRAINT [pk_n] PRIMARY KEY CLUSTERED ([id], [k]);\n")

	var key string
	c.Assert(connectDevDialect(c, database).QueryRowContext(c.Context(), `
		SELECT CONCAT(i.name COLLATE DATABASE_DEFAULT, ' ', STRING_AGG(col.name COLLATE DATABASE_DEFAULT, ',')
			WITHIN GROUP (ORDER BY ic.key_ordinal), ' ', TYPE_NAME(MAX(CASE WHEN col.name = N'k' THEN col.user_type_id END)))
		FROM sys.indexes AS i
		JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
		JOIN sys.columns AS col ON col.object_id = ic.object_id AND col.column_id = ic.column_id
		WHERE i.object_id = OBJECT_ID(N'dbo.n') AND i.is_primary_key = 1
		GROUP BY i.name`).Scan(&key), qt.IsNil)
	c.Assert(key, qt.Equals, "pk_n id,k bigint")
}

// TestMigrationsAcceptASQLServerServerNamedCheckAddBack_HappyPath drops the
// CHECK of dbo.g the server named with the batch that finds it by its
// definition, widens n and adds the CHECK back under the name the target
// declares, as a plan writes it. Lint and the gate match the add-back by the
// definition the batch carries and find the CHECK restored; the table holds
// g_n_check enabled and trusted after.
func TestMigrationsAcceptASQLServerServerNamedCheckAddBack_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir, database := sqlServerForeignKeyDirectory(c)

	lintAndApplyPlannedAddBack(c, dir, database, generatedDropOfG+"\n"+
		"ALTER TABLE [dbo].[g] ALTER COLUMN [n] bigint NULL;\n"+
		"ALTER TABLE [dbo].[g] ADD CONSTRAINT [g_n_check] CHECK (([n]>(0)));\n")

	c.Assert(sqlServerCheckRows(c, database), qt.DeepEquals, []string{"0 0 0 ([n]>(0))", "0 0 0 ([y]>(0))"})
}

// TestMigrationsRefuseASQLServerAddBackOfAnotherDefinition_FailurePath pins
// the add-backs the gate and the linter do not take for the constraint the
// file drops: a foreign key added back without the action it held, or to
// another table, a trusted one added back unchecked, and a CHECK the server
// named added back unchecked over a trusted one. migrations up refuses each
// after reading the target, migrations lint with a dev database reports each,
// and the refusal leaves the keys as they were (stokaro/ptah#7484).
func TestMigrationsRefuseASQLServerAddBackOfAnotherDefinition_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		change string
	}{
		{
			name: "a foreign key without its action",
			change: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id]);\n",
		},
		{
			name: "a foreign key to another table",
			change: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[q] ([id]) ON DELETE CASCADE;\n",
		},
		{
			name: "a trusted foreign key added back unchecked",
			change: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] WITH NOCHECK ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id]) " +
				"ON DELETE CASCADE;\n",
		},
		{
			name:   "a trusted CHECK the server named, added back unchecked",
			change: generatedDropOfG + "\nALTER TABLE [dbo].[g] WITH NOCHECK ADD CHECK (([n]>(0)));\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, database := sqlServerForeignKeyDirectory(c)
			writeSQLServerChange(c, dir, test.change)

			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)
			lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", dir, "--dev-url", sqlServerTableOf(c))

			c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
			c.Assert(up.Stdout+up.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
			c.Assert(lint.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", lint.Stdout))
			c.Assert(lint.Stdout+lint.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
			c.Assert(sqlServerForeignKeys(c, database), qt.DeepEquals, []string{"fk_c_p p CASCADE 0"})
			c.Assert(sqlServerCheckRows(c, database), qt.DeepEquals, []string{"1 0 0 ([n]>(0))", "0 0 0 ([y]>(0))"})
		})
	}
}

// TestMigrationsReadASQLServerDropListByKind_HappyPath applies files whose
// SQL Server DROP lists drop a constraint without the word CONSTRAINT in
// front of its name: `DROP ck_y`, `DROP COLUMN x, CONSTRAINT ck_y` and `DROP
// CONSTRAINT ck_y, COLUMN x`. The server drops what each item names, and
// migrations lint reports each constraint as a constraint drop and each
// column as a column drop, never `DROP ck_y` as a column drop
// (stokaro/ptah#7476).
func TestMigrationsReadASQLServerDropListByKind_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		change      string
		wantRules   []string
		absentRules []string
		wantShape   string
	}{
		{
			name:        "a bare name after DROP",
			change:      "ALTER TABLE dbo.k DROP ck_y;\n",
			wantRules:   []string{"integrity/drop-untyped-constraint"},
			absentRules: []string{"destructive/drop-column", "rollout/drop-column"},
			wantShape:   "3 0",
		},
		{
			name:      "a constraint after a column",
			change:    "ALTER TABLE dbo.k DROP COLUMN x, CONSTRAINT ck_y;\n",
			wantRules: []string{"integrity/drop-untyped-constraint", "destructive/drop-column"},
			wantShape: "2 0",
		},
		{
			name:      "a column after a constraint",
			change:    "ALTER TABLE dbo.k DROP CONSTRAINT ck_y, COLUMN x;\n",
			wantRules: []string{"integrity/drop-untyped-constraint", "destructive/drop-column"},
			wantShape: "2 0",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, database := sqlServerForeignKeyDirectory(c)
			writeSQLServerChange(c, dir, test.change)

			lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", dir, "--dev-url", sqlServerTableOf(c))
			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir,
				"--allow-destructive")

			for _, rule := range test.wantRules {
				c.Assert(lint.Stdout, qt.Contains, rule, qt.Commentf("stdout:\n%s\nstderr:\n%s", lint.Stdout, lint.Stderr))
			}
			for _, rule := range test.absentRules {
				c.Assert(lint.Stdout, qt.Not(qt.Contains), rule, qt.Commentf("stdout:\n%s", lint.Stdout))
			}
			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			c.Assert(sqlServerShapeOfK(c, database), qt.Equals, test.wantShape)
		})
	}
}

// sqlServerShapeOfK is the number of columns of dbo.k and the number of its
// CHECK constraints, separated by a space.
func sqlServerShapeOfK(c *qt.C, url string) string {
	c.Helper()
	var shape string
	c.Assert(connectDevDialect(c, url).QueryRowContext(c.Context(), `
		SELECT CONCAT(
			(SELECT COUNT(*) FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.k')), ' ',
			(SELECT COUNT(*) FROM sys.check_constraints WHERE parent_object_id = OBJECT_ID(N'dbo.k')))`).Scan(&shape), qt.IsNil)
	return shape
}
