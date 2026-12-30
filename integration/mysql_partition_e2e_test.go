//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// partitionEngines are the engines whose partitioning the MySQL owner
// models, with the platform group a model names each by.
var partitionEngines = []struct {
	name     string
	engine   dbtarget.Engine
	platform string
}{
	{name: "mysql", engine: dbtarget.MySQLAdmin, platform: "mysql"},
	{name: "mariadb", engine: dbtarget.MariaDBAdmin, platform: "mariadb"},
}

// partitionedTables declare the table sales partitioned by each method and
// the COLUMNS forms, from each source that can state it and in the version
// guard mysqldump writes, with the partitions
// the server then holds, by name in order. {platform} is the platform group
// a model names the target by.
var partitionedTables = []struct {
	name, file, flag, content, want string
}{
	{name: "hcl range with partition comments", file: "schema.hcl", flag: "--schema-file",
		content: `table "sales" {
  column "id" {
   type = int
   null = false
  }
  primary_key { columns = [column.id] }
  partition {
   type = RANGE
   by { expr = "id" }
   partition "p0" {
    values_less_than = ["100"]
    comment = "year's first"
   }
   partition "p1" { values_less_than = ["MAXVALUE"] }
  }
 }`, want: "p0:100,p1:MAXVALUE"},
	{name: "sql range", file: "schema.sql", flag: "--schema-file",
		content: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) " +
			"(PARTITION p0 VALUES LESS THAN (100), PARTITION p1 VALUES LESS THAN MAXVALUE);\n",
		want: "p0:100,p1:MAXVALUE"},
	{name: "sql range with a zero-padded bound", file: "schema.sql", flag: "--schema-file",
		content: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) " +
			"(PARTITION p0 VALUES LESS THAN (010), PARTITION p1 VALUES LESS THAN MAXVALUE);\n",
		want: "p0:10,p1:MAXVALUE"},
	{name: "sql range with comments beside the bounds", file: "schema.sql", flag: "--schema-file",
		content: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id /* the key */) " +
			"(PARTITION p0 VALUES LESS THAN (10), -- year's first, archived)\nPARTITION p1 VALUES LESS THAN MAXVALUE);\n",
		want: "p0:10,p1:MAXVALUE"},
	{name: "sql hash with operators and function aliases", file: "schema.sql", flag: "--schema-file",
		content: "CREATE TABLE sales (d date NOT NULL) PARTITION BY HASH (YEAR(d) * 100 + MOD(DAY(d), 4)) PARTITIONS 4;\n",
		want:    "p0:,p1:,p2:,p3:"},
	{name: "sql list", file: "schema.sql", flag: "--schema-file",
		content: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY LIST (id) " +
			"(PARTITION odd VALUES IN (1, 3), PARTITION even VALUES IN (2, 4));\n",
		want: "odd:1,3,even:2,4"},
	{name: "sql hash", file: "schema.sql", flag: "--schema-file",
		content: "CREATE TABLE sales (id int NOT NULL, created date NOT NULL, PRIMARY KEY (id, created)) " +
			"PARTITION BY LINEAR HASH (YEAR(created)) PARTITIONS 3;\n",
		want: "p0:,p1:,p2:"},
	{name: "sql key", file: "schema.sql", flag: "--schema-file",
		content: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY KEY (id) PARTITIONS 2;\n",
		want:    "p0:,p1:"},
	{name: "sql range columns", file: "schema.sql", flag: "--schema-file",
		content: "CREATE TABLE sales (id int NOT NULL, region varchar(10) NOT NULL, PRIMARY KEY (id, region)) " +
			"PARTITION BY RANGE COLUMNS (region) (PARTITION a_m VALUES LESS THAN (\"n\"), PARTITION n_z VALUES LESS THAN (MAXVALUE));\n",
		want: "a_m:'n',n_z:MAXVALUE"},
	{name: "sql list columns", file: "schema.sql", flag: "--schema-file",
		content: "CREATE TABLE sales (id int NOT NULL, region varchar(10) NOT NULL, PRIMARY KEY (id, region)) " +
			"PARTITION BY LIST COLUMNS (region) (PARTITION p_east VALUES IN ('east'), PARTITION p_west VALUES IN ('west'));\n",
		want: "p_east:'east',p_west:'west'"},
	{name: "sql version guard", file: "schema.sql", flag: "--schema-file",
		content: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB\n" +
			"/*!50100 PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20)) */;\n",
		want: "p0:10,p1:20"},
	{name: "mysqldump", file: "schema.sql", flag: "--schema-file",
		content: "/*!40101 SET @saved_cs_client     = @@character_set_client */;\n" +
			"/*!50503 SET character_set_client = utf8mb4 */;\n" +
			"CREATE TABLE `sales` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4\n" +
			"/*!50100 PARTITION BY RANGE (`id`)\n(PARTITION p0 VALUES LESS THAN (10) ENGINE = InnoDB,\n" +
			" PARTITION p1 VALUES LESS THAN MAXVALUE ENGINE = InnoDB) */;\n" +
			"/*!40101 SET character_set_client = @saved_cs_client */;\n",
		want: "p0:10,p1:MAXVALUE"},
	{name: "go range", file: "sales.go", flag: "--root-dir",
		content: "package entities\n\n" +
			"//ptah:schema:table name=\"sales\" platform.{platform}.partition_by=\"RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))\"\n" +
			"type Sale struct {\n" +
			"\t//ptah:schema:field name=\"id\" type=\"INT\" primary=\"true\"\n" +
			"\tID int\n" +
			"}\n",
		want: "p0:10,p1:20"},
	{name: "yaml key", file: "schema.yaml", flag: "--schema-file",
		content: "tables:\n  sales:\n    platform:\n      {platform}:\n" +
			"        partition_by: \"KEY (id) PARTITIONS 2\"\n    columns:\n      id:\n        type: INT\n        primary: true\n",
		want: "p0:,p1:"},
}

// writePartitionSource writes source for the platform group named, and
// returns the path its flag takes: the file, or for a Go model its directory.
func writePartitionSource(c *qt.C, file, flag, content, platform string) string {
	c.Helper()
	dir := c.TempDir()
	content = strings.ReplaceAll(content, "{platform}", platform)
	c.Assert(os.WriteFile(filepath.Join(dir, file), []byte(content), 0o600), qt.IsNil)
	paths := map[string]string{"--root-dir": dir, "--schema-file": filepath.Join(dir, file)}
	return paths[flag]
}

// partitionsOf reads the partitions of table sales in database, in order, as
// "name:bound" separated by commas, the bound being what the server reports.
func (s mysqlScratch) partitionsOf(c *qt.C, database string) string {
	c.Helper()
	var partitions string
	c.Assert(s.admin.QueryRowContext(c.Context(), "SELECT COALESCE(GROUP_CONCAT(CONCAT(PARTITION_NAME, ':', COALESCE(PARTITION_DESCRIPTION, '')) "+
		"ORDER BY PARTITION_ORDINAL_POSITION SEPARATOR ','), '') FROM information_schema.PARTITIONS "+
		"WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'sales' AND PARTITION_NAME IS NOT NULL",
		database,
	).Scan(&partitions), qt.IsNil)
	return partitions
}

// TestSchemaApplyCreatesAMySQLPartitionedTableE2E applies, on MySQL and
// MariaDB, the table sales partitioned by each method from each source to an
// empty database. The server holds the declared partitions, a second plan
// reports the schema synced, and db read writes the partitioning back.
func TestSchemaApplyCreatesAMySQLPartitionedTableE2E(t *testing.T) {
	for _, engine := range partitionEngines {
		for _, table := range partitionedTables {
			t.Run(engine.name+"/"+table.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.engine)
				name, database := scratch.database(c, "partition")
				path := writePartitionSource(c, table.file, table.flag, table.content, engine.platform)

				applied := runPtahIn(c, "schema", "apply", "--db-url", database, table.flag, path, "--auto-approve")
				planned := runPtahIn(c, "schema", "apply", "--db-url", database, table.flag, path, "--dry-run")
				read := runPtahIn(c, "db", "read", "--db-url", database)

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, " PARTITION BY ", historyComment(applied))
				c.Assert(scratch.partitionsOf(c, name), qt.Equals, table.want)
				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
				c.Assert(read.ExitCode, qt.Equals, 0, historyComment(read))
				c.Assert(read.Stdout, qt.Contains, "PARTITION BY ", historyComment(read))
			})
		}
	}
}

// partitionChanges change the partitions of a table the database holds
// partitioned by RANGE or LIST: the statement the plan writes, and the
// partitions the server then holds.
var partitionChanges = []struct {
	name, built, declared, wantStatement, want string
}{
	{name: "change a range partition comment",
		built:         "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10) COMMENT 'old', PARTITION p1 VALUES LESS THAN MAXVALUE);",
		declared:      "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10) COMMENT 'new', PARTITION p1 VALUES LESS THAN MAXVALUE);",
		wantStatement: "REORGANIZE PARTITION `p0` INTO (PARTITION `p0` VALUES LESS THAN (10) COMMENT = 'new')", want: "p0:10,p1:MAXVALUE"},
	{name: "add a range partition",
		built: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) " +
			"(PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20));",
		declared: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) " +
			"(PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN (30));\n",
		wantStatement: "ALTER TABLE `sales` ADD PARTITION (PARTITION `p2` VALUES LESS THAN (30));", want: "p0:10,p1:20,p2:30"},
	{name: "drop a range partition",
		built: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) " +
			"(PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN (30));",
		declared: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) " +
			"(PARTITION p0 VALUES LESS THAN (10), PARTITION p2 VALUES LESS THAN (30));\n",
		wantStatement: "ALTER TABLE `sales` DROP PARTITION `p1`;", want: "p0:10,p2:30"},
	{name: "split the last range partition",
		built: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) " +
			"(PARTITION p0 VALUES LESS THAN (10), PARTITION pmax VALUES LESS THAN MAXVALUE);",
		declared: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) " +
			"(PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20), PARTITION pmax VALUES LESS THAN MAXVALUE);\n",
		wantStatement: "ALTER TABLE `sales` REORGANIZE PARTITION `pmax` INTO (PARTITION `p1` VALUES LESS THAN (20), PARTITION `pmax` VALUES LESS THAN MAXVALUE);",
		want:          "p0:10,p1:20,pmax:MAXVALUE"},
	{name: "add a list partition",
		built: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY LIST (id) (PARTITION a VALUES IN (1, 2));",
		declared: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY LIST (id) " +
			"(PARTITION a VALUES IN (1, 2), PARTITION b VALUES IN (3));\n",
		wantStatement: "ALTER TABLE `sales` ADD PARTITION (PARTITION `b` VALUES IN (3));", want: "a:1,2,b:3"},
	{name: "move values between list partitions",
		built: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY LIST (id) " +
			"(PARTITION a VALUES IN (1, 2), PARTITION b VALUES IN (3));",
		declared: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY LIST (id) " +
			"(PARTITION a VALUES IN (1), PARTITION b VALUES IN (2, 3));\n",
		wantStatement: "ALTER TABLE `sales` REORGANIZE PARTITION `a`, `b` INTO (PARTITION `a` VALUES IN (1), PARTITION `b` VALUES IN (2, 3));",
		want:          "a:1,b:2,3"},
	{name: "change the method",
		built:         "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY HASH (id) PARTITIONS 2;",
		declared:      "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY KEY (id) PARTITIONS 3;\n",
		wantStatement: "ALTER TABLE `sales` PARTITION BY KEY (`id`) PARTITIONS 3;", want: "p0:,p1:,p2:"},
	{name: "partition an ordinary table",
		built:         "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id));",
		declared:      "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY HASH (id) PARTITIONS 2;\n",
		wantStatement: "ALTER TABLE `sales` PARTITION BY HASH (id) PARTITIONS 2;", want: "p0:,p1:"},
	{name: "remove the partitioning",
		built:         "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY HASH (id) PARTITIONS 2;",
		declared:      "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id));\n",
		wantStatement: "ALTER TABLE `sales` REMOVE PARTITIONING;", want: ""},
}

// TestSchemaApplyChangesAMySQLTablePartitionsE2E applies, on MySQL and
// MariaDB, a declaration whose partitions differ from those of the table the
// database holds. The plan changes the partitions in place rather than
// rebuilding the table, the server holds the declared partitions, and a
// second plan reports the schema synced.
func TestSchemaApplyChangesAMySQLTablePartitionsE2E(t *testing.T) {
	for _, engine := range partitionEngines {
		for _, change := range partitionChanges {
			t.Run(engine.name+"/"+change.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.engine)
				name, database := scratch.builtFrom(c, change.built)
				schema := writeDeclaredSchemaFile(c, "schema.sql", change.declared)

				applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")
				planned := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--dry-run")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, change.wantStatement, historyComment(applied))
				c.Assert(applied.Stdout, qt.Not(qt.Contains), "CREATE TABLE", historyComment(applied))
				c.Assert(scratch.partitionsOf(c, name), qt.Equals, change.want)
				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
			})
		}
	}
}

func TestSchemaApplyRetainsRowsWhenRenamingAndMergingListPartitionsE2E(t *testing.T) {
	const prefix = "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY LIST (id) "
	for _, engine := range partitionEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, database := scratch.builtFrom(c, prefix+"(PARTITION a VALUES IN (1, 2), PARTITION b VALUES IN (3, 4));"+
				"INSERT INTO sales VALUES (1), (2), (3), (4)")

			renamed := writeDeclaredSchemaFile(c, "rename.sql", prefix+"(PARTITION aa VALUES IN (1, 2), PARTITION bb VALUES IN (3, 4));")
			result := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", renamed, "--auto-approve")
			c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
			c.Assert(result.Stdout, qt.Contains, "REORGANIZE PARTITION `a`, `b`", historyComment(result))
			c.Assert(scratch.partitionsOf(c, name), qt.Equals, "aa:1,2,bb:3,4")

			merged := writeDeclaredSchemaFile(c, "merge.sql", prefix+"(PARTITION bb VALUES IN (1, 2, 3, 4));")
			result = runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", merged, "--auto-approve")
			c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
			c.Assert(result.Stdout, qt.Contains, "REORGANIZE PARTITION `aa`, `bb`", historyComment(result))
			c.Assert(scratch.partitionsOf(c, name), qt.Equals, "bb:1,2,3,4")
			var values string
			c.Assert(scratch.admin.QueryRowContext(c.Context(),
				"SELECT GROUP_CONCAT(id ORDER BY id) FROM `"+name+"`.sales").Scan(&values), qt.IsNil)
			c.Assert(values, qt.Equals, "1,2,3,4")
		})
	}
}

// TestSchemaApplyRefusesAnUnmodeledMySQLPartitionFormE2E applies a table whose
// partitioning has subpartitions, a form the model does not hold, to an
// empty MySQL and MariaDB database. The apply refuses it by name, and the
// database gains no table.
func TestSchemaApplyRefusesAnUnmodeledMySQLPartitionFormE2E(t *testing.T) {
	const declared = "CREATE TABLE sales (id int NOT NULL, d date NOT NULL, PRIMARY KEY (id, d)) PARTITION BY RANGE (YEAR(d)) " +
		"SUBPARTITION BY HASH (id) SUBPARTITIONS 2 (PARTITION p0 VALUES LESS THAN (2000), PARTITION p1 VALUES LESS THAN MAXVALUE);\n"
	for _, engine := range partitionEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, database := scratch.database(c, "partition")

			applied := runPtahIn(c, "schema", "apply", "--db-url", database,
				"--schema-file", writeDeclaredSchemaFile(c, "schema.sql", declared), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, historyComment(applied))
			c.Assert(applied.Stderr, qt.Contains, "SUBPARTITION BY: Ptah does not model this form of MySQL or MariaDB partitioning", historyComment(applied))
			c.Assert(scratch.partitionsOf(c, name), qt.Equals, "")
		})
	}
}

// TestReadsNameAMySQLTableWithSubpartitionsE2E reads, on MySQL and MariaDB, a
// database whose table sales has subpartitions, created outside Ptah, against
// a schema file that declares the table without partitioning. The read names
// the form it does not model, leaves the partitioning undecided rather than
// remove it, and the table keeps its partitions.
func TestReadsNameAMySQLTableWithSubpartitionsE2E(t *testing.T) {
	const built = "CREATE TABLE sales (id int NOT NULL, d date NOT NULL, PRIMARY KEY (id, d)) PARTITION BY RANGE (YEAR(d)) " +
		"SUBPARTITION BY HASH (id) SUBPARTITIONS 2 (PARTITION p0 VALUES LESS THAN (2000), PARTITION p1 VALUES LESS THAN MAXVALUE);"
	for _, engine := range partitionEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, database := scratch.builtFrom(c, built)
			schema := writeDeclaredSchemaFile(c, "schema.sql", "CREATE TABLE sales (id int NOT NULL, d date NOT NULL, PRIMARY KEY (id, d));\n")

			planned := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--dry-run")

			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Not(qt.Contains), "REMOVE PARTITIONING", historyComment(planned))
			c.Assert(planned.Stderr, qt.Contains, `table partitioning "sales" in the database is left out: SUBPARTITION BY: `+
				"Ptah does not model this form of MySQL or MariaDB partitioning", historyComment(planned))
			c.Assert(scratch.partitionsOf(c, name), qt.Equals, "p0:2000,p0:2000,p1:MAXVALUE,p1:MAXVALUE")
		})
	}
}

// TestCompatSchemaInspectPrintsAMySQLPartitioningE2E inspects, with
// ptah-compat, a MySQL and MariaDB database whose table is partitioned, as
// SQL. The output writes the partitioning back.
func TestCompatSchemaInspectPrintsAMySQLPartitioningE2E(t *testing.T) {
	for _, engine := range partitionEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			_, database := scratch.builtFrom(c, "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY HASH (id) PARTITIONS 2;")

			inspected := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "inspect", "-u", database, "--format", "{{ sql . }}")

			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Contains, "PARTITION BY HASH (`id`) PARTITIONS 2", historyComment(inspected))
		})
	}
}
