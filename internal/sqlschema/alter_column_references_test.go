package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/sqlschema"
)

func TestColumnChangeRefusesReferencesItCannotRewrite(t *testing.T) {
	tests := []struct {
		name, dialect, sql, reference string
	}{
		{"own check", platform.Postgres,
			"CREATE TABLE t (a int CHECK (a > 0)); ALTER TABLE t RENAME COLUMN a TO b;", "check constraint on column a"},
		{"quoted space", platform.Postgres,
			`CREATE TABLE t ("unit price" int, CONSTRAINT c CHECK ("unit price" > 0)); ALTER TABLE t DROP COLUMN "unit price";`, "check constraint c"},
		{"Unicode", platform.Postgres,
			`CREATE TABLE t (größe int, CONSTRAINT c CHECK (größe > 0)); ALTER TABLE t RENAME COLUMN größe TO size;`, "check constraint c"},
		{"partition key", platform.Postgres,
			"CREATE TABLE t (created int) PARTITION BY RANGE (created); ALTER TABLE t RENAME COLUMN created TO made;", "table-partition of t"},
		{"policy", platform.Postgres,
			"CREATE TABLE t (a int); CREATE POLICY p ON t USING (a > 0); ALTER TABLE t RENAME COLUMN a TO b;", "policy.*p"},
		{"view", platform.SQLite,
			"CREATE TABLE t (a int); CREATE VIEW v AS SELECT a FROM t; ALTER TABLE t RENAME COLUMN a TO b;", "view v"},
		{"view star", platform.Postgres,
			"CREATE TABLE t (a int, b int); CREATE VIEW v AS SELECT t.* FROM t; ALTER TABLE t DROP COLUMN b;", "view v"},
		{"view CTE star", platform.Postgres,
			"CREATE TABLE t (a int, b int); CREATE VIEW v AS WITH q AS (SELECT * FROM t) SELECT q.a FROM q; ALTER TABLE t DROP COLUMN b;", "view v"},
		{"view TABLE projection", platform.Postgres,
			"CREATE TABLE t (a int, b int); CREATE VIEW v AS TABLE t; ALTER TABLE t DROP COLUMN b;", "view v"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := readFolded(c, test.dialect, test.sql, catalog.NameFoldingUnknown)
			c.Assert(err, qt.ErrorMatches, ".*"+test.reference+".*")
		})
	}
}

func TestColumnChangePreservesUniqueIdentityAndColumnGrants(t *testing.T) {
	for _, test := range []struct{ dialect, key string }{{platform.Postgres, "t_a_key"}, {platform.MySQL, "a"}} {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			db, _, err := sqlschema.Read([]byte("CREATE TABLE t (a int UNIQUE); ALTER TABLE t RENAME COLUMN a TO b;"), test.dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(db.Constraints, qt.HasLen, 1)
			c.Check(db.Constraints[0].Name, qt.Equals, test.key)
			c.Check(db.Constraints[0].Columns, qt.DeepEquals, []string{"b"})
		})
	}
	c := qt.New(t)
	database, _, err := sqlschema.Read([]byte(`
CREATE TABLE t (a int, b int, c int, n text CHECK (n <> 'b'));
GRANT SELECT (a, b) ON t TO PUBLIC;
GRANT UPDATE (b) ON t TO PUBLIC;
ALTER TABLE t RENAME COLUMN a TO d;
ALTER TABLE t DROP COLUMN b;
`), platform.Postgres)
	c.Assert(err, qt.IsNil)
	c.Assert(database.Grants, qt.HasLen, 1)
	c.Check(database.Grants[0].Columns, qt.DeepEquals, []string{"d"})
	c.Check(database.Grants[0].Privileges, qt.DeepEquals, []string{"SELECT"})
}

func TestReplacementUsesTheSourceObjectIdentity(t *testing.T) {
	tests := []struct {
		name, dialect, sql         string
		functions, triggers, views int
	}{
		{"SQL Server procedure", platform.SQLServer,
			"CREATE PROCEDURE p AS SELECT 1;\nGO\nCREATE OR ALTER PROCEDURE P AS SELECT 2;\nGO\n", 1, 0, 0},
		{"SQL Server trigger", platform.SQLServer,
			"CREATE TABLE t (id int);\nGO\nCREATE TRIGGER tr ON t AFTER INSERT AS SELECT 1;\nGO\n" +
				"CREATE OR ALTER TRIGGER TR ON t AFTER INSERT AS SELECT 2;\nGO\n", 0, 1, 0},
		{"MariaDB function", platform.MariaDB,
			"CREATE FUNCTION f() RETURNS int DETERMINISTIC RETURN 1; CREATE OR REPLACE FUNCTION F() RETURNS int DETERMINISTIC RETURN 2;", 1, 0, 0},
		{"Oracle view", platform.Oracle,
			"CREATE OR REPLACE VIEW v AS SELECT 1 FROM dual; CREATE OR REPLACE VIEW V AS SELECT 2 FROM dual;", 0, 0, 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, _, err := sqlschema.Read([]byte(test.sql), test.dialect)
			c.Assert(err, qt.IsNil)
			c.Check(db.Functions, qt.HasLen, test.functions)
			c.Check(db.Triggers, qt.HasLen, test.triggers)
			c.Check(db.Views, qt.HasLen, test.views)
			for _, function := range db.Functions {
				c.Check(function.Body, qt.Contains, "2")
			}
			for _, trigger := range db.Triggers {
				c.Check(trigger.Body, qt.Contains, "2")
			}
			for _, view := range db.Views {
				c.Check(view.Body, qt.Contains, "2")
			}
		})
	}
}

func TestReplacementPreservesQuotedOracleNames(t *testing.T) {
	c := qt.New(t)
	db, _, err := sqlschema.Read([]byte(
		`CREATE OR REPLACE VIEW "v" AS SELECT 1 FROM dual; CREATE OR REPLACE VIEW "V" AS SELECT 2 FROM dual;`), platform.Oracle)
	c.Assert(err, qt.IsNil)
	c.Assert(db.Views, qt.HasLen, 2)
}

func TestReplacementFollowsMariaDBTriggerNameFolding(t *testing.T) {
	c := qt.New(t)
	const sql = "CREATE TABLE t (id int); " +
		"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.id = 1; " +
		"CREATE OR REPLACE TRIGGER TR BEFORE INSERT ON t FOR EACH ROW SET NEW.id = 2;"
	exact, err := readFolded(c, platform.MariaDB, sql, catalog.NameFoldingExact)
	c.Assert(err, qt.IsNil)
	folded, err := readFolded(c, platform.MariaDB, sql, catalog.NameFoldingFolds)
	c.Assert(err, qt.IsNil)
	c.Check(exact.Triggers, qt.HasLen, 2)
	c.Assert(folded.Triggers, qt.HasLen, 1)
	c.Check(folded.Triggers[0].Body, qt.Contains, "2")
}
