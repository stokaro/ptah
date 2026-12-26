package migrationlintgate_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestAnalyze_RefusesADropInEverySpelling writes a drop with the words its
// engine takes around it: the plural TABLES, a word between ALTER and TABLE,
// an option after the table. `ptah migrations up` refuses each as it refuses
// the plain statement.
func TestAnalyze_RefusesADropInEverySpelling(t *testing.T) {
	table, column := []string{"destructive/drop-table"}, []string{"destructive/drop-column"}
	for _, test := range []struct {
		name, dialect, sql string
		want               []string
	}{
		{"the plural on MySQL", "mysql", "DROP TABLES users, orders;", table},
		{"the plural on MariaDB", "mariadb", "DROP TABLES users;", table},
		{"the plural with IF EXISTS", "mysql", "drop tables if exists users;", table},
		{"ONLINE", "mariadb", "ALTER ONLINE TABLE users DROP COLUMN email;", column},
		{"IGNORE", "mariadb", "ALTER IGNORE TABLE users DROP COLUMN email;", column},
		{"ONLINE IGNORE", "mariadb", "ALTER ONLINE IGNORE TABLE users DROP COLUMN email;", column},
		{"WAIT", "mariadb", "ALTER TABLE users WAIT 10 DROP COLUMN email;", column},
		{"NOWAIT", "mariadb", "ALTER TABLE users NOWAIT DROP COLUMN email;", column},
		{"a cluster", "clickhouse", "ALTER TABLE users ON CLUSTER main DROP COLUMN email;", column},
		{"a quoted cluster", "clickhouse", "ALTER TABLE db.users ON CLUSTER '{cluster}' DROP COLUMN email;", column},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(codesIn(gatePass(t, pendingDirectory(test.sql), test.dialect)), qt.DeepEquals, test.want)
		})
	}
}

// TestAnalyze_PassesTheSpellingsWithoutADrop is the control: the same words
// around a change that destroys nothing, and as names.
func TestAnalyze_PassesTheSpellingsWithoutADrop(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"a table the file created", "mysql", "CREATE TABLE scratch (id INT); DROP TABLES scratch;"},
		{"a temporary table", "mysql", "DROP TEMPORARY TABLES scratch;"},
		{"ONLINE", "mariadb", "ALTER ONLINE TABLE users ADD COLUMN nick TEXT;"},
		{"WAIT", "mariadb", "ALTER TABLE users WAIT 10 ADD COLUMN `DROP COLUMN email` TEXT;"},
		{"a cluster", "clickhouse", "ALTER TABLE users ON CLUSTER main ADD COLUMN nick String;"},
		{"WITH NOCHECK", "sqlserver", "ALTER TABLE dbo.users WITH NOCHECK ADD CONSTRAINT ck CHECK (id > 0);"},
		{"tables in a string", "mysql", "INSERT INTO notes VALUES ('DROP TABLES users');"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(gatePass(t, pendingDirectory(test.sql), test.dialect), qt.HasLen, 0)
		})
	}
}
