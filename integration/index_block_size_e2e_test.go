//go:build integration

package integration_test

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// blockSizeSchema includes secondary, unique and primary indexes, so the
// primary key's separate comparison and planner paths are exercised too.
func blockSizeSchema(size int, comment, options string) string {
	return fmt.Sprintf("CREATE TABLE bt (id int NOT NULL, a int, b int, PRIMARY KEY(id) KEY_BLOCK_SIZE=%d COMMENT '%s', KEY k(a) KEY_BLOCK_SIZE=%d, UNIQUE KEY u(b) KEY_BLOCK_SIZE=%d)%s;", size, comment, size, size, options)
}

func blockSizeDDL(c *qt.C, dsn string) string {
	c.Helper()
	return showCreateTable(c, dsn, "bt")
}

// showCreateTable is SHOW CREATE TABLE of table in the database dsn names.
func showCreateTable(c *qt.C, dsn, table string) string {
	c.Helper()
	conn, err := sql.Open("mysql", dsn)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	var name, ddl string
	c.Assert(conn.QueryRowContext(c.Context(), "SHOW CREATE TABLE `"+table+"`").Scan(&name, &ddl), qt.IsNil)
	return ddl
}

// Compare with a database built directly from the requested SQL. Each apply
// must converge to the server's own representation, including MySQL dropping
// an uncompressed table's hints, and removing previously stored hints.
func TestSchemaApplyIndexBlockSizeE2E(t *testing.T) {
	for _, engine := range []struct {
		name    string
		engine  dbtarget.Engine
		options string
	}{
		{"MySQL compressed", dbtarget.MySQLAdmin, " ROW_FORMAT=COMPRESSED"},
		{"MySQL dynamic", dbtarget.MySQLAdmin, ""},
		{"MariaDB", dbtarget.MariaDBAdmin, ""},
	} {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, target := scratch.database(c, "block_target")
			for _, desired := range []struct {
				size    int
				comment string
			}{{8, "first"}, {4, "changed"}, {0, ""}} {
				file := blockSizeSchema(desired.size, desired.comment, engine.options)
				builtName, _ := scratch.builtFrom(c, file)
				schema := writeKeyFile(c, file)
				runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
				c.Assert(blockSizeDDL(c, mySQLDSNForDatabase(c, scratch.adminDSN, name)), qt.Equals,
					blockSizeDDL(c, mySQLDSNForDatabase(c, scratch.adminDSN, builtName)))
				c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run"), qt.Contains, "Schema is synced")
			}
		})
	}
}

// A DB read must preserve the hint and the compression that makes MySQL keep
// it. Replaying the SQL into another database must reproduce SHOW CREATE TABLE.
func TestDBReadIndexBlockSizeE2E(t *testing.T) {
	for _, engine := range []struct {
		name    string
		engine  dbtarget.Engine
		options string
	}{
		{"MySQL", dbtarget.MySQLAdmin, " ROW_FORMAT=COMPRESSED"},
		{"MariaDB", dbtarget.MariaDBAdmin, ""},
	} {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			sourceName, source := scratch.builtFrom(c, blockSizeSchema(8, "lookup", engine.options))
			targetName, target := scratch.database(c, "block_copy")
			read, stderr, err := runPtahSplitStreams(c.Context(), []string{"db", "read", "--db-url", source})
			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			c.Assert(strings.Count(read, "KEY_BLOCK_SIZE=8"), qt.Equals, 3)
			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", writeKeyFile(c, read), "--auto-approve")
			c.Assert(blockSizeDDL(c, mySQLDSNForDatabase(c, scratch.adminDSN, targetName)), qt.Equals,
				blockSizeDDL(c, mySQLDSNForDatabase(c, scratch.adminDSN, sourceName)))
		})
	}
}

// A primary-key option change must keep the key available to AUTO_INCREMENT
// and incoming foreign keys throughout the ALTER, including when removing it.
func TestSchemaApplyPrimaryKeyOptionsWithDependenciesE2E(t *testing.T) {
	for _, engine := range keyIndexDropEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			const schemaFormat = "CREATE TABLE bt (id int NOT NULL AUTO_INCREMENT, PRIMARY KEY(id) KEY_BLOCK_SIZE=%d COMMENT '%s') ROW_FORMAT=COMPRESSED; CREATE TABLE child (id int PRIMARY KEY, parent_id int, CONSTRAINT fk FOREIGN KEY(parent_id) REFERENCES bt(id));"
			const data = " INSERT INTO bt VALUES(1); INSERT INTO child VALUES(1,1);"
			name, target := scratch.builtFrom(c, fmt.Sprintf(schemaFormat, 8, "old")+data)
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, name))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			for _, desired := range []struct {
				size    int
				comment string
			}{{4, "new"}, {0, ""}} {
				schema := fmt.Sprintf(schemaFormat, desired.size, desired.comment)
				file := writeKeyFile(c, schema)
				built, _ := scratch.builtFrom(c, schema+data)
				runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
				c.Assert(blockSizeDDL(c, mySQLDSNForDatabase(c, scratch.adminDSN, name)), qt.Equals,
					blockSizeDDL(c, mySQLDSNForDatabase(c, scratch.adminDSN, built)))
				c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run"), qt.Contains, "Schema is synced")
				var count int
				c.Assert(conn.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM child JOIN bt ON child.parent_id=bt.id").Scan(&count), qt.IsNil)
				c.Assert(count, qt.Equals, 1)
				_, err = conn.ExecContext(c.Context(), "INSERT INTO child VALUES(2,999)")
				c.Assert(err, qt.ErrorMatches, `(?s)Error 1452 .*`)
			}
		})
	}
}

// TestIndexBlockSizeOwnerPlanE2E drives the MySQL owner's plan of a block-size
// change against each engine. A change of the hint alone replaces the index,
// on MySQL with the table copy, which the safety classification names, and
// the next plan is empty. On a MySQL row format that discards hints the same
// declaration plans nothing. Where the key changes too, the common
// replacement writes the hint and the owner adds no second statement; the
// server stores the hint, so the next plan is empty there as well.
func TestIndexBlockSizeOwnerPlanE2E(t *testing.T) {
	const tableFormat = "CREATE TABLE ob (id int NOT NULL PRIMARY KEY, a int, b int, KEY k(%s) KEY_BLOCK_SIZE=%d)%s;"
	for _, test := range []struct {
		name            string
		engine          dbtarget.Engine
		options         string
		current, wanted string
		size            int
		plan            string
		safety          string
	}{
		{name: "MySQL, the hint alone", engine: dbtarget.MySQLAdmin, options: " ROW_FORMAT=COMPRESSED", current: "a", wanted: "a", size: 8,
			plan:   "ALTER TABLE `ob` DROP INDEX `k`, ADD INDEX `k` (`a`) KEY_BLOCK_SIZE=8, ALGORITHM=COPY;",
			safety: "ALGORITHM=COPY rebuilds the whole table"},
		{name: "MySQL, the key changes too", engine: dbtarget.MySQLAdmin, options: " ROW_FORMAT=COMPRESSED", current: "a", wanted: "a,b", size: 8,
			plan:   "ALTER TABLE `ob` DROP INDEX `k`, ADD INDEX `k` (`a`, `b`) KEY_BLOCK_SIZE=8;",
			safety: "rebuilding an index can affect query plans and constraints"},
		{name: "MariaDB, the hint alone", engine: dbtarget.MariaDBAdmin, current: "a", wanted: "a", size: 8,
			plan:   "ALTER TABLE `ob` DROP INDEX `k`, ADD INDEX `k` (`a`) KEY_BLOCK_SIZE=8;",
			safety: "the index is dropped and built again from every row of the table"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, test.engine)
			name, target := scratch.builtFrom(c, fmt.Sprintf(tableFormat, test.current, 4, test.options))
			desired := fmt.Sprintf(tableFormat, test.wanted, test.size, test.options)
			builtName, _ := scratch.builtFrom(c, desired)
			schema := writeKeyFile(c, desired)

			planned := runPtahNative(c, "migrations", "plan", "--db-url", target, "--schema-file", schema)
			c.Assert(planned, qt.Contains, test.plan)
			c.Assert(strings.Count(planned, "DROP INDEX `k`"), qt.Equals, 1)
			c.Assert(planned, qt.Contains, test.safety)
			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")

			c.Assert(showCreateTable(c, mySQLDSNForDatabase(c, scratch.adminDSN, name), "ob"), qt.Equals,
				showCreateTable(c, mySQLDSNForDatabase(c, scratch.adminDSN, builtName), "ob"))
			c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run"), qt.Contains, "Schema is synced")
		})
	}
}

// TestIndexBlockSizeDiscardedByTheRowFormatE2E declares another hint for an
// index of a MySQL table whose row format discards hints. The server keeps
// none whatever is declared, so nothing is planned.
func TestIndexBlockSizeDiscardedByTheRowFormatE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	_, target := scratch.builtFrom(c, "CREATE TABLE ob (id int NOT NULL PRIMARY KEY, a int, KEY k(a) KEY_BLOCK_SIZE=4) ROW_FORMAT=DYNAMIC;")
	schema := writeKeyFile(c, "CREATE TABLE ob (id int NOT NULL PRIMARY KEY, a int, KEY k(a) KEY_BLOCK_SIZE=8) ROW_FORMAT=DYNAMIC;")

	c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run"), qt.Contains, "Schema is synced")
}

// TestPrimaryKeyBlockSizeOwnerPlanE2E drives the MySQL owner's plan of a
// primary key's block-size change against each engine, the key named PRIMARY
// by the server and declared on the table or as a constraint of that name,
// the one name a MySQL-family primary key can carry. MySQL
// keeps the old hint through an in-place replacement that changes nothing
// else, so a change of the hint alone asks for the table copy, which the
// safety classification names; without the copy the key was replaced on every
// run. MariaDB stores the hint in place. On a MySQL row format that discards
// hints, nothing is planned. Where the comment changes too, the common
// replacement writes the hint in place and the owner adds no second
// statement. Each plan converges: the next one is empty.
func TestPrimaryKeyBlockSizeOwnerPlanE2E(t *testing.T) {
	const tableFormat = "CREATE TABLE pk (id int NOT NULL, a int, %sPRIMARY KEY (id) KEY_BLOCK_SIZE=%d COMMENT '%s')%s;"
	for _, test := range []struct {
		name            string
		engine          dbtarget.Engine
		constraint      string
		options         string
		comment, wanted string
		size            int
		plan            string
		safety          string
		copies          int
	}{
		{name: "MySQL, the hint alone", engine: dbtarget.MySQLAdmin, options: " ROW_FORMAT=COMPRESSED", comment: "id", wanted: "id", size: 8,
			plan:   "ALTER TABLE `pk` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`) KEY_BLOCK_SIZE=8 COMMENT 'id', ALGORITHM=COPY;",
			safety: "ALGORITHM=COPY rebuilds the whole table to rebuild the primary key", copies: 1},
		{name: "MySQL, the hint removed", engine: dbtarget.MySQLAdmin, options: " ROW_FORMAT=COMPRESSED", comment: "id", wanted: "id", size: 0,
			plan:   "ALTER TABLE `pk` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`) COMMENT 'id', ALGORITHM=COPY;",
			safety: "ALGORITHM=COPY rebuilds the whole table to rebuild the primary key", copies: 1},
		{name: "MySQL, a named constraint", engine: dbtarget.MySQLAdmin, constraint: "CONSTRAINT `PRIMARY` ", options: " ROW_FORMAT=COMPRESSED",
			comment: "id", wanted: "id", size: 8,
			plan:   "ALTER TABLE `pk` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`) KEY_BLOCK_SIZE=8 COMMENT 'id', ALGORITHM=COPY;",
			safety: "ALGORITHM=COPY rebuilds the whole table to rebuild the primary key", copies: 1},
		{name: "MySQL, the comment changes too", engine: dbtarget.MySQLAdmin, options: " ROW_FORMAT=COMPRESSED", comment: "old", wanted: "new", size: 8,
			plan:   "ALTER TABLE `pk` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`) KEY_BLOCK_SIZE=8 COMMENT 'new';",
			safety: "DROP CONSTRAINT removes an existing data protection", copies: 0},
		{name: "MariaDB, the hint alone", engine: dbtarget.MariaDBAdmin, options: " ROW_FORMAT=COMPRESSED", comment: "id", wanted: "id", size: 8,
			plan:   "ALTER TABLE `pk` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`) KEY_BLOCK_SIZE=8 COMMENT 'id';",
			safety: "the primary key is dropped and built again from every row of the table", copies: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, test.engine)
			name, target := scratch.builtFrom(c, fmt.Sprintf(tableFormat, test.constraint, 4, test.comment, test.options))
			desired := fmt.Sprintf(tableFormat, test.constraint, test.size, test.wanted, test.options)
			builtName, _ := scratch.builtFrom(c, desired)
			schema := writeKeyFile(c, desired)

			planned := runPtahNative(c, "migrations", "plan", "--db-url", target, "--schema-file", schema)
			c.Assert(planned, qt.Contains, test.plan)
			c.Assert(strings.Count(planned, "DROP PRIMARY KEY"), qt.Equals, 1)
			c.Assert(strings.Count(planned, ", ALGORITHM=COPY;"), qt.Equals, test.copies)
			c.Assert(planned, qt.Contains, test.safety)
			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")

			c.Assert(showCreateTable(c, mySQLDSNForDatabase(c, scratch.adminDSN, name), "pk"), qt.Equals,
				showCreateTable(c, mySQLDSNForDatabase(c, scratch.adminDSN, builtName), "pk"))
			c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run"), qt.Contains, "Schema is synced")
		})
	}
}

// TestPrimaryKeyBlockSizeDiscardedByTheRowFormatE2E declares another hint for
// the primary key of a MySQL table whose row format discards hints. The server
// keeps none whatever is declared, so nothing is planned.
func TestPrimaryKeyBlockSizeDiscardedByTheRowFormatE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	_, target := scratch.builtFrom(c, "CREATE TABLE pk (id int NOT NULL, PRIMARY KEY (id) KEY_BLOCK_SIZE=4) ROW_FORMAT=DYNAMIC;")
	schema := writeKeyFile(c, "CREATE TABLE pk (id int NOT NULL, PRIMARY KEY (id) KEY_BLOCK_SIZE=8) ROW_FORMAT=DYNAMIC;")

	c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run"), qt.Contains, "Schema is synced")
}
