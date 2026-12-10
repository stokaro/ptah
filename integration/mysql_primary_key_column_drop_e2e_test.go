//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// primaryKeyColumnDropEngines are the servers the drop of a primary key column is
// applied on. MariaDB 11.8 is the release the defect was measured on.
var primaryKeyColumnDropEngines = []struct {
	name   string
	engine dbtarget.Engine
}{
	{name: "mysql", engine: dbtarget.MySQLAdmin},
	{name: "mariadb", engine: dbtarget.MariaDBAdmin},
	{name: "mariadb-11.8", engine: dbtarget.MariaDB118},
}

// primaryKeyColumnDrops drop a column the primary key of table t lists: the statement
// the plan drops it in, and the columns and primary key columns the server then holds.
var primaryKeyColumnDrops = []struct {
	name, built, declared string
	wantStatement         string
	want                  string
}{
	{name: "a key over two columns narrowed to the one the table keeps",
		built:         "CREATE TABLE t (id int NOT NULL, created date NOT NULL, PRIMARY KEY (id, created));",
		declared:      "CREATE TABLE t (id int NOT NULL, PRIMARY KEY (id));\n",
		wantStatement: "ALTER TABLE `t` DROP PRIMARY KEY, DROP COLUMN `created`, ADD PRIMARY KEY (`id`);",
		want:          "columns=id key=id"},
	{name: "a key over an AUTO_INCREMENT column narrowed to it",
		built:         "CREATE TABLE t (id int NOT NULL AUTO_INCREMENT, created date NOT NULL, PRIMARY KEY (id, created));",
		declared:      "CREATE TABLE t (id int NOT NULL AUTO_INCREMENT, PRIMARY KEY (id));\n",
		wantStatement: "ALTER TABLE `t` DROP PRIMARY KEY, DROP COLUMN `created`, ADD PRIMARY KEY (`id`);",
		want:          "columns=id key=id"},
	{name: "a key moved off the column the plan drops",
		built:         "CREATE TABLE t (id int NOT NULL, code int NOT NULL, PRIMARY KEY (id));",
		declared:      "CREATE TABLE t (code int NOT NULL, PRIMARY KEY (code));\n",
		wantStatement: "ALTER TABLE `t` DROP PRIMARY KEY, DROP COLUMN `id`, ADD PRIMARY KEY (`code`);",
		want:          "columns=code key=code"},
	{name: "a key dropped with its only column",
		built:         "CREATE TABLE t (id int NOT NULL, code int NULL, PRIMARY KEY (id));",
		declared:      "CREATE TABLE t (code int NULL);\n",
		wantStatement: "ALTER TABLE `t` DROP PRIMARY KEY, DROP COLUMN `id`;",
		want:          "columns=code key="},
	{name: "a key over two columns dropped with one of them",
		built:         "CREATE TABLE t (id int NOT NULL, created date NOT NULL, note int NULL, PRIMARY KEY (id, created));",
		declared:      "CREATE TABLE t (id int NOT NULL, note int NULL);\n",
		wantStatement: "ALTER TABLE `t` DROP PRIMARY KEY, DROP COLUMN `created`;",
		want:          "columns=id,note key="},
}

// TestSchemaApplyDropsAPrimaryKeyColumnWithTheKeyE2E applies, on MySQL and MariaDB, a
// declaration that drops a column the table's primary key lists. MariaDB refuses the
// column drop while the key lists the column beside another one (Error 1072), and both
// servers refuse a key drop after the drop of its only column (Error 1091). The plan
// drops the column in the statement that drops the key, the server holds the declared
// columns and key, and a second plan reports the schema synced.
func TestSchemaApplyDropsAPrimaryKeyColumnWithTheKeyE2E(t *testing.T) {
	for _, engine := range primaryKeyColumnDropEngines {
		for _, drop := range primaryKeyColumnDrops {
			t.Run(engine.name+"/"+drop.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.engine)
				name, database := scratch.builtAs(c, "pk_drop", drop.built)
				schema := writeDeclaredSchemaFile(c, "schema.sql", drop.declared)

				applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")
				planned := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--dry-run")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, drop.wantStatement, historyComment(applied))
				c.Assert(scratch.columnsAndKeyOf(c, name, "t"), qt.Equals, drop.want)
				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
			})
		}
	}
}

// columnsAndKeyOf answers the columns of table in database, in table order, and the
// columns of its primary key, in key order, as information_schema reports them.
func (s mysqlScratch) columnsAndKeyOf(c *qt.C, database, table string) string {
	c.Helper()
	var got string
	err := s.admin.QueryRowContext(c.Context(), `
		SELECT CONCAT('columns=',
			(SELECT COALESCE(GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION), '')
			 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?),
			' key=',
			(SELECT COALESCE(GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX), '')
			 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY'))`,
		database, table, database, table,
	).Scan(&got)
	c.Assert(err, qt.IsNil)
	return got
}
