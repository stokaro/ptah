//go:build integration

package integration_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// partitionOrders change the partitioning of table sales together with
// another change of it, or of a foreign key into it, that the old or the new
// partitioning stands in the way of: the statements the plan writes, in the
// order they must run, and the partitions the server then holds.
var partitionOrders = []struct {
	name, built, declared string
	wantInOrder           []string
	want                  string
}{
	{name: "a column added beside a new count of partitions",
		built:       "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY HASH (id) PARTITIONS 2;",
		declared:    "CREATE TABLE sales (id int NOT NULL, note int NULL, PRIMARY KEY (id)) PARTITION BY HASH (id) PARTITIONS 3;\n",
		wantInOrder: []string{"ALTER TABLE `sales` ADD COLUMN `note`", "ALTER TABLE `sales` PARTITION BY HASH (id) PARTITIONS 3;"},
		want:        "p0:,p1:,p2:"},
	{name: "a table partitioned by a column the plan adds to it and its primary key",
		built: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id));",
		declared: "CREATE TABLE sales (id int NOT NULL, created date NOT NULL, PRIMARY KEY (id, created)) PARTITION BY RANGE (YEAR(created)) " +
			"(PARTITION p0 VALUES LESS THAN (2020), PARTITION p1 VALUES LESS THAN MAXVALUE);\n",
		wantInOrder: []string{"ALTER TABLE `sales` ADD COLUMN `created`", "ADD PRIMARY KEY (`id`, `created`);",
			"ALTER TABLE `sales` PARTITION BY RANGE (YEAR(created))"},
		want: "p0:2020,p1:MAXVALUE"},
	{name: "the partitioning removed with the primary key column it uses",
		built: "CREATE TABLE sales (id int NOT NULL, created date NOT NULL, PRIMARY KEY (id, created)) PARTITION BY RANGE (YEAR(created)) " +
			"(PARTITION p0 VALUES LESS THAN (2020), PARTITION p1 VALUES LESS THAN MAXVALUE);",
		declared:    "CREATE TABLE sales (id int NOT NULL, created date NOT NULL, PRIMARY KEY (id));\n",
		wantInOrder: []string{"ALTER TABLE `sales` REMOVE PARTITIONING;", "ADD PRIMARY KEY (`id`);"},
		want:        ""},
	{name: "the partitioning removed with the column it uses",
		built: "CREATE TABLE sales (id int NOT NULL, created date NOT NULL) PARTITION BY RANGE (YEAR(created)) " +
			"(PARTITION p0 VALUES LESS THAN (2020), PARTITION p1 VALUES LESS THAN MAXVALUE);",
		declared:    "CREATE TABLE sales (id int NOT NULL);\n",
		wantInOrder: []string{"ALTER TABLE `sales` REMOVE PARTITIONING;", "ALTER TABLE `sales` DROP COLUMN `created`;"},
		want:        ""},
	{name: "the partitioning key moved to another column of a new primary key",
		built: "CREATE TABLE sales (id int NOT NULL, created date NOT NULL, region int NOT NULL, PRIMARY KEY (id, created)) " +
			"PARTITION BY HASH (YEAR(created)) PARTITIONS 2;",
		declared: "CREATE TABLE sales (id int NOT NULL, created date NOT NULL, region int NOT NULL, PRIMARY KEY (id, region)) " +
			"PARTITION BY HASH (region) PARTITIONS 2;\n",
		wantInOrder: []string{"ALTER TABLE `sales` REMOVE PARTITIONING;", "ADD PRIMARY KEY (`id`, `region`);",
			"ALTER TABLE `sales` PARTITION BY HASH (region) PARTITIONS 2;"},
		want: "p0:,p1:"},
	{name: "a table partitioned where a foreign key into it is dropped",
		built: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id));\n" +
			"CREATE TABLE refund (id int NOT NULL, sale int, PRIMARY KEY (id), CONSTRAINT refund_sale FOREIGN KEY (sale) REFERENCES sales (id));",
		declared: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY HASH (id) PARTITIONS 2;\n" +
			"CREATE TABLE refund (id int NOT NULL, sale int, PRIMARY KEY (id));\n",
		wantInOrder: []string{"ALTER TABLE `refund` DROP FOREIGN KEY `refund_sale`;", "ALTER TABLE `sales` PARTITION BY HASH (id) PARTITIONS 2;"},
		want:        "p0:,p1:"},
	{name: "the partitioning removed where a foreign key into the table is added",
		built: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY HASH (id) PARTITIONS 2;\n" +
			"CREATE TABLE refund (id int NOT NULL, sale int, PRIMARY KEY (id));",
		declared: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id));\n" +
			"CREATE TABLE refund (id int NOT NULL, sale int, PRIMARY KEY (id), CONSTRAINT refund_sale FOREIGN KEY (sale) REFERENCES sales (id));\n",
		wantInOrder: []string{"ALTER TABLE `sales` REMOVE PARTITIONING;", "ADD CONSTRAINT `refund_sale` FOREIGN KEY"},
		want:        ""},
}

// statementPositions returns where each of statements first stands in
// output, -1 for one it does not hold.
func statementPositions(output string, statements []string) []int {
	positions := make([]int, 0, len(statements))
	for _, statement := range statements {
		positions = append(positions, strings.Index(output, statement))
	}
	return positions
}

// TestSchemaApplyOrdersAMySQLPartitioningChangeE2E applies, on MySQL and
// MariaDB, a partitioning change beside another change the server refuses in
// the wrong order: a key or a column the old partitioning uses (ERROR 1503,
// ERROR 3855), a column or a key the new one needs, and a foreign key into
// the table (ERROR 1506). The plan writes the statements in an order the
// server takes, the server holds the declared partitions, and a second plan
// reports the schema synced.
func TestSchemaApplyOrdersAMySQLPartitioningChangeE2E(t *testing.T) {
	for _, engine := range partitionEngines {
		for _, change := range partitionOrders {
			t.Run(engine.name+"/"+change.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.engine)
				name, database := scratch.builtFrom(c, change.built)
				schema := writeDeclaredSchemaFile(c, "schema.sql", change.declared)

				applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")
				planned := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--dry-run")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				positions := statementPositions(applied.Stdout, change.wantInOrder)
				c.Assert(positions, qt.Not(qt.Contains), -1, historyComment(applied))
				c.Assert(slices.IsSorted(positions), qt.IsTrue, historyComment(applied))
				c.Assert(scratch.partitionsOf(c, name), qt.Equals, change.want)
				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
			})
		}
	}
}

// partitionSpellings are declarations a table the database holds compares
// equal to, though the server stores them in another spelling: a bound with
// leading zeros, which it stores as the number, and LIST values in another
// order, which it stores as written but which decide nothing.
var partitionSpellings = []struct{ name, built, declared string }{
	{name: "a range bound with leading zeros",
		built: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) " +
			"(PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN MAXVALUE);",
		declared: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) " +
			"(PARTITION p0 VALUES LESS THAN (010), PARTITION p1 VALUES LESS THAN MAXVALUE);\n"},
	{name: "list values in another order",
		built: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY LIST (id) " +
			"(PARTITION a VALUES IN (1, 2, 3), PARTITION b VALUES IN (4));",
		declared: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY LIST (id) " +
			"(PARTITION a VALUES IN (3, 1, 2), PARTITION b VALUES IN (4));\n"},
	{name: "list columns values in another order",
		built: "CREATE TABLE sales (id int NOT NULL, region varchar(10) NOT NULL, PRIMARY KEY (id, region)) PARTITION BY LIST COLUMNS (region) " +
			"(PARTITION p_east VALUES IN ('east', 'north'), PARTITION p_west VALUES IN ('west'));",
		declared: "CREATE TABLE sales (id int NOT NULL, region varchar(10) NOT NULL, PRIMARY KEY (id, region)) PARTITION BY LIST COLUMNS (region) " +
			"(PARTITION p_east VALUES IN ('north', 'east'), PARTITION p_west VALUES IN ('west'));\n"},
	{name: "a range columns bound with leading zeros",
		built: "CREATE TABLE sales (a int NOT NULL, d date NOT NULL, PRIMARY KEY (a, d)) PARTITION BY RANGE COLUMNS (a, d) " +
			"(PARTITION p0 VALUES LESS THAN (10, '2020-01-01'), PARTITION p1 VALUES LESS THAN (MAXVALUE, MAXVALUE));",
		declared: "CREATE TABLE sales (a int NOT NULL, d date NOT NULL, PRIMARY KEY (a, d)) PARTITION BY RANGE COLUMNS (a, d) " +
			"(PARTITION p0 VALUES LESS THAN (010, '2020-01-01'), PARTITION p1 VALUES LESS THAN (MAXVALUE, MAXVALUE));\n"},
	{name: "list columns tuples with leading zeros in another order",
		built: "CREATE TABLE sales (a int NOT NULL, r varchar(10) NOT NULL, PRIMARY KEY (a, r)) PARTITION BY LIST COLUMNS (a, r) " +
			"(PARTITION p0 VALUES IN ((1, 'x'), (2, 'y')), PARTITION p1 VALUES IN ((3, 'z')));",
		declared: "CREATE TABLE sales (a int NOT NULL, r varchar(10) NOT NULL, PRIMARY KEY (a, r)) PARTITION BY LIST COLUMNS (a, r) " +
			"(PARTITION p0 VALUES IN ((02, 'y'), (1, 'x')), PARTITION p1 VALUES IN ((3, 'z')));\n"},
}

// TestSchemaApplyReadsAMySQLPartitionSpellingAsDeclaredE2E plans, on MySQL
// and MariaDB, a declaration whose partitions the table the database holds
// already has, in the server's spelling. The plan reports the schema synced
// rather than reorganize the partitions.
func TestSchemaApplyReadsAMySQLPartitionSpellingAsDeclaredE2E(t *testing.T) {
	for _, engine := range partitionEngines {
		for _, spelling := range partitionSpellings {
			t.Run(engine.name+"/"+spelling.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.engine)
				_, database := scratch.builtFrom(c, spelling.built)
				schema := writeDeclaredSchemaFile(c, "schema.sql", spelling.declared)

				planned := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--dry-run")

				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
			})
		}
	}
}

// partitionEngineNamed is the engine of each name [partitionEngines] gives.
var partitionEngineNamed = map[string]dbtarget.Engine{"mysql": dbtarget.MySQLAdmin, "mariadb": dbtarget.MariaDBAdmin}

// unmodeledPartitionForms are tables created outside Ptah whose partitioning
// has a form the model does not hold, on the engines that create it, with a
// declaration of the table that the catalog alone would report synced or
// plan against, and the reason a read names the table by.
var unmodeledPartitionForms = []struct {
	name, built, declared, reason string
	engines                       []string
}{
	{name: "key algorithm", engines: []string{"mysql", "mariadb"},
		built:    "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY KEY ALGORITHM=1 (id) PARTITIONS 2;",
		declared: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY KEY (id) PARTITIONS 2;\n",
		reason:   "PARTITION BY KEY ALGORITHM: Ptah does not model this form of MySQL or MariaDB partitioning"},
	{name: "a partition's max rows", engines: []string{"mysql", "mariadb"},
		built: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) " +
			"(PARTITION p0 VALUES LESS THAN (10) MAX_ROWS = 100, PARTITION p1 VALUES LESS THAN MAXVALUE);",
		declared: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY RANGE (id) " +
			"(PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN MAXVALUE);\n",
		reason: "partition option MAX_ROWS on partition p0: Ptah does not model this form of MySQL or MariaDB partitioning"},
	{name: "a default list partition", engines: []string{"mariadb"},
		built:    "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY LIST (id) (PARTITION a VALUES IN (1, 2), PARTITION d DEFAULT);",
		declared: "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) PARTITION BY LIST (id) (PARTITION a VALUES IN (1, 2), PARTITION d VALUES IN (0));\n",
		reason:   "the DEFAULT partition d: Ptah does not model this form of MySQL or MariaDB partitioning"},
}

// TestReadsNameAnUnmodeledMySQLPartitionFormE2E reads, on each engine that
// creates it, a table whose partitioning has a form the catalog reports as
// one the model holds, or not at all: KEY ALGORITHM, a partition's MAX_ROWS,
// and MariaDB's DEFAULT partition, which information_schema.PARTITIONS
// reports with the bound 0. A plan against a declaration the catalog alone
// would read as the table names the form and plans nothing, compat schema
// inspect writes the table without its partitioning and names the form, and
// the table keeps its partitions.
func TestReadsNameAnUnmodeledMySQLPartitionFormE2E(t *testing.T) {
	for _, form := range unmodeledPartitionForms {
		for _, engine := range form.engines {
			t.Run(engine+"/"+form.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, partitionEngineNamed[engine])
				name, database := scratch.builtFrom(c, form.built)
				before := scratch.partitionsOf(c, name)
				schema := writeDeclaredSchemaFile(c, "schema.sql", form.declared)

				planned := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--dry-run")
				inspected := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "inspect", "-u", database, "--format", "{{ sql . }}")

				warning := `table partitioning "sales" in the database is left out: ` + form.reason
				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Not(qt.Contains), "PARTITION", historyComment(planned))
				c.Assert(planned.Stderr, qt.Contains, warning, historyComment(planned))
				c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
				c.Assert(inspected.Stdout, qt.Contains, "CREATE TABLE `sales`", historyComment(inspected))
				c.Assert(inspected.Stdout, qt.Not(qt.Contains), "PARTITION", historyComment(inspected))
				c.Assert(inspected.Stderr, qt.Contains, form.reason, historyComment(inspected))
				c.Assert(scratch.partitionsOf(c, name), qt.Equals, before)
			})
		}
	}
}
