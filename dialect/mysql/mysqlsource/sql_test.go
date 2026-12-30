package mysqlsource_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/dialect/mysql/mysqlsource"
	"ptah.run/internal/parser"
)

// parseMySQL parses sql in dialect with the MySQL owner's column options.
func parseMySQL(dialect, sql string) (*ast.StatementList, error) {
	return parser.NewParser(sql, parser.WithDialect(dialect), parser.WithSQL(must.Must(sqlext.NewSet(mysqlsource.SQL())))).Parse()
}

// columnSettings answers the settings of each column of a statement's table.
func columnSettings(c *qt.C, node ast.Node) []mysqlschema.ColumnSettings {
	c.Helper()
	var columns []*ast.ColumnNode
	switch typed := node.(type) {
	case *ast.CreateTableNode:
		columns = typed.Columns
	case *ast.AlterTableNode:
		for _, operation := range typed.Operations {
			columns = append(columns, operation.(*ast.ModifyColumnOperation).Column)
		}
	}
	settings := make([]mysqlschema.ColumnSettings, 0, len(columns))
	for _, column := range columns {
		value, _, err := mysqlschema.Settings(column.Facets)
		c.Assert(err, qt.IsNil)
		settings = append(settings, value)
	}
	return settings
}

// A column's character set and ON UPDATE clause are read into one facet,
// whatever order they come in and whatever host clauses stand between them;
// a clause written twice keeps the last, as MySQL does; and each column keeps
// its own.
func TestSQL_ReadsColumnSettings(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []mysqlschema.ColumnSettings
	}{
		{name: "both, around host clauses", dialect: platform.MySQL,
			sql:  "CREATE TABLE t (ts timestamp CHARSET utf8mb4 NOT NULL ON UPDATE CURRENT_TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP COMMENT 'x');",
			want: []mysqlschema.ColumnSettings{{Charset: "utf8mb4", OnUpdate: "CURRENT_TIMESTAMP(6)"}}},
		{name: "the last of two", dialect: platform.MariaDB,
			sql:  "CREATE TABLE t (v varchar(10) CHARACTER SET latin1 COLLATE latin1_bin CHARSET utf8mb4);",
			want: []mysqlschema.ColumnSettings{{Charset: "utf8mb4"}}},
		{name: "two options side by side", dialect: platform.MySQL,
			sql:  "CREATE TABLE t (b timestamp CHARSET latin1 ON UPDATE NOW() CHARACTER SET utf8mb4);",
			want: []mysqlschema.ColumnSettings{{Charset: "utf8mb4", OnUpdate: "NOW()"}}},
		{name: "each column its own", dialect: platform.MySQL,
			sql:  "CREATE TABLE t (a varchar(10) CHARSET latin1, b timestamp ON UPDATE NOW(), c int);",
			want: []mysqlschema.ColumnSettings{{Charset: "latin1"}, {OnUpdate: "NOW()"}, {}}},
		{name: "a modified column", dialect: platform.MySQL,
			sql:  "ALTER TABLE t MODIFY COLUMN ts timestamp ON UPDATE CURRENT_TIMESTAMP NOT NULL;",
			want: []mysqlschema.ColumnSettings{{OnUpdate: "CURRENT_TIMESTAMP"}}},
		{name: "a document that names no target", dialect: "",
			sql:  "CREATE TABLE t (v varchar(10) character set utf8mb4 not null);",
			want: []mysqlschema.ColumnSettings{{Charset: "utf8mb4"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseMySQL(test.dialect, test.sql)

			c.Assert(err, qt.IsNil)
			c.Assert(columnSettings(c, statements.Statements[0]), qt.DeepEquals, test.want)
		})
	}
}

// A malformed option is refused at its position, an option of another
// dialect's document is no column attribute the grammar reads, and a CHARACTER
// without SET opens no option.
func TestSQL_RefusesAMalformedOption(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{name: "no character set name", dialect: platform.MySQL, sql: "CREATE TABLE t (v text CHARACTER SET 'utf8');",
			wantErr: `line 1, column 38: expected a character set name after CHARACTER SET`},
		{name: "no charset name", dialect: platform.MySQL, sql: "CREATE TABLE t (v text CHARSET 'utf8');",
			wantErr: `line 1, column 32: expected charset name: expected identifier, got String`},
		{name: "words after the name", dialect: platform.MySQL, sql: "CREATE TABLE t (v text CHARSET utf8 BINARY);",
			wantErr: `line 1, column 37: unexpected "BINARY" after the character set`},
		{name: "no expression", dialect: platform.MySQL, sql: "CREATE TABLE t (ts timestamp ON UPDATE NOT NULL);",
			wantErr: `line 1, column 40: expected an expression after ON UPDATE`},
		{name: "CHARACTER without SET", dialect: platform.MySQL, sql: "CREATE TABLE t (v text CHARACTER utf8);",
			wantErr: `line 1, column 24: unsupported column attribute: CHARACTER`},
		{name: "another dialect", dialect: platform.Postgres, sql: "CREATE TABLE t (v text CHARSET utf8);",
			wantErr: `line 1, column 24: unsupported column attribute: CHARSET`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseMySQL(test.dialect, test.sql)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// An option ends where the next clause of the column begins, whichever
// clause the grammar reads there, so the clause is read by the grammar and
// not refused as part of the option.
func TestSQL_AnOptionEndsAtTheNextClause(t *testing.T) {
	for _, clause := range []string{
		"NOT NULL", "NULL", "PRIMARY KEY", "UNIQUE", "AUTO_INCREMENT", "DEFAULT 'x'", "CHECK (v <> '')",
		"CONSTRAINT v_set CHECK (v <> '')", "REFERENCES p (v)", "COLLATE utf8mb4_bin", "COMMENT 'x'",
		"AS (concat(v, 'x'))", "GENERATED ALWAYS AS (concat(v, 'x'))",
	} {
		t.Run(clause, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseMySQL("", "CREATE TABLE t (v varchar(10) CHARSET utf8mb4 "+clause+");")

			c.Assert(err, qt.IsNil)
			c.Assert(columnSettings(c, statements.Statements[0]), qt.DeepEquals, []mysqlschema.ColumnSettings{{Charset: "utf8mb4"}})
		})
	}
}

// The clauses the grammar reads only after a constraint end an option too, so
// the grammar, and not the owner, answers one written after an option.
func TestSQL_AnOptionEndsAtAClauseOfAConstraint(t *testing.T) {
	for _, test := range []struct {
		clause  string
		wantErr string
	}{
		{clause: "ENFORCED", wantErr: `line 1, column 47: misplaced ENFORCED clause: .*`},
		{clause: "DEFERRABLE", wantErr: `line 1, column 47: misplaced deferral clause: .*`},
		{clause: "INITIALLY DEFERRED", wantErr: `line 1, column 47: misplaced deferral clause: .*`},
	} {
		t.Run(test.clause, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseMySQL("", "CREATE TABLE t (v varchar(10) CHARSET utf8mb4 "+test.clause+");")

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// A table's PARTITION BY in a MySQL or MariaDB document is read as the
// table's declared partitioning.
func TestSQL_ReadsPartitionBy(t *testing.T) {
	const sql = "CREATE TABLE sales (id int NOT NULL, region varchar(10) NOT NULL, PRIMARY KEY (id, region)) " +
		"PARTITION BY LIST COLUMNS(region) (PARTITION p_east VALUES IN ('east'), PARTITION p_west VALUES IN ('west'));"
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseMySQL(dialect, sql)

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 1)
			table := statements.Statements[0].(*ast.CreateTableNode)
			declared, found, err := schemaext.FacetAs[*mysqlschema.DesiredPartition](table.Facets, mysqlschema.PartitionKind)
			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.IsTrue)
			c.Assert(declared, qt.DeepEquals, &mysqlschema.DesiredPartition{Method: "LIST", Columns: []string{"region"},
				Partitions: []mysqlschema.PartitionDefinition{{Name: "p_east", Values: "'east'"}, {Name: "p_west", Values: "'west'"}}})
			c.Assert(table.Options, qt.Not(qt.Contains), "PARTITION_BY")
		})
	}
}

// mysqldump and SHOW CREATE TABLE write a table's PARTITION BY in a version
// guard after its options. The server runs the guard, so the partitioning is
// read from it, and the options beside it are kept.
func TestSQL_ReadsAVersionGuardedPartitionBy(t *testing.T) {
	rows := []struct {
		name, sql, wantEngine string
		want                  *mysqlschema.DesiredPartition
	}{
		{name: "after the table options",
			sql: "CREATE TABLE `sales` (`id` int NOT NULL, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4\n" +
				"/*!50100 PARTITION BY RANGE (`id`)\n(PARTITION p0 VALUES LESS THAN (10),\n PARTITION p1 VALUES LESS THAN (20)) */;",
			wantEngine: "InnoDB",
			want: &mysqlschema.DesiredPartition{Method: "RANGE", Expr: "`id`",
				Partitions: []mysqlschema.PartitionDefinition{{Name: "p0", Values: "10"}, {Name: "p1", Values: "20"}}}},
		{name: "alone",
			sql:  "CREATE TABLE sales (id int NOT NULL, PRIMARY KEY (id)) /*!50100 PARTITION BY KEY (id) PARTITIONS 2 */;",
			want: &mysqlschema.DesiredPartition{Method: "KEY", Columns: []string{"id"}, Count: 2}},
		{name: "with the partition engine mysqldump writes",
			sql: "CREATE TABLE `sales` (`id` int NOT NULL, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4\n" +
				"/*!50100 PARTITION BY RANGE (`id`)\n(PARTITION p0 VALUES LESS THAN (10) ENGINE = InnoDB,\n" +
				" PARTITION p1 VALUES LESS THAN (20) STORAGE ENGINE innodb) */;",
			wantEngine: "InnoDB",
			want: &mysqlschema.DesiredPartition{Method: "RANGE", Expr: "`id`",
				Partitions: []mysqlschema.PartitionDefinition{{Name: "p0", Values: "10"}, {Name: "p1", Values: "20"}}}},
	}
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		for _, row := range rows {
			t.Run(dialect+"/"+row.name, func(t *testing.T) {
				c := qt.New(t)

				statements, err := parseMySQL(dialect, row.sql)

				c.Assert(err, qt.IsNil)
				c.Assert(statements.Statements, qt.HasLen, 1)
				table := statements.Statements[0].(*ast.CreateTableNode)
				declared, found, err := schemaext.FacetAs[*mysqlschema.DesiredPartition](table.Facets, mysqlschema.PartitionKind)
				c.Assert(err, qt.IsNil)
				c.Assert(found, qt.IsTrue)
				c.Assert(declared, qt.DeepEquals, row.want)
				c.Assert(table.Options["ENGINE"], qt.Equals, row.wantEngine)
			})
		}
	}
}

// A version-guarded PARTITION BY is refused, never stepped over, where it
// cannot be read: a partition engine other than the table's, or on a table
// that states none, decides the table's engine, another partition option is a
// form the model does not hold, a guard holding more than the partitioning
// holds what no option reads, and in a document that names no target the
// guard is a comment.
func TestSQL_RefusesAVersionGuardedPartitionBy(t *testing.T) {
	rows := []struct{ name, dialect, sql, wantErr string }{
		{name: "a partition engine other than the table's", dialect: platform.MariaDB,
			sql: "CREATE TABLE sales (id int NOT NULL) ENGINE=InnoDB /*!50100 PARTITION BY RANGE (id) " +
				"(PARTITION p0 VALUES LESS THAN (10) ENGINE = MyISAM) */;",
			wantErr: `line 1, column 121: PARTITION BY on table sales: unsupported feature: partition option ENGINE MyISAM on partition p0, ` +
				`which differs from the table's ENGINE InnoDB: Ptah does not model this form of MySQL or MariaDB partitioning`},
		{name: "a partition engine on a table that states none", dialect: platform.MySQL,
			sql: "CREATE TABLE sales (id int NOT NULL) /*!50100 PARTITION BY RANGE (id) " +
				"(PARTITION p0 VALUES LESS THAN (10) ENGINE = InnoDB) */;",
			wantErr: `line 1, column 107: PARTITION BY on table sales: unsupported feature: partition option ENGINE InnoDB on partition p0 ` +
				`of a table that states no ENGINE: Ptah does not model this form of MySQL or MariaDB partitioning`},
		{name: "another partition option", dialect: platform.MySQL,
			sql: "CREATE TABLE sales (id int NOT NULL) ENGINE=InnoDB /*!50100 PARTITION BY RANGE (id) " +
				"(PARTITION p0 VALUES LESS THAN (10) ENGINE = InnoDB MAX_ROWS = 100) */;",
			wantErr: `line 1, column 137: PARTITION BY on table sales: unsupported feature: partition option MAX_ROWS on partition p0: ` +
				`Ptah does not model this form of MySQL or MariaDB partitioning`},
		{name: "more than the partitioning", dialect: platform.MariaDB,
			sql:     "CREATE TABLE sales (id int NOT NULL) /*!50100 PARTITION BY KEY (id) PARTITIONS 2, ENGINE=InnoDB */;",
			wantErr: `line 1, column 81: table sales: ,: a version guard holding a table option holds only that option`},
		{name: "no target", dialect: "",
			sql: "CREATE TABLE sales (id int NOT NULL) /*!50100 PARTITION BY KEY (id) PARTITIONS 2 */;",
			wantErr: `line 1, column 47: unsupported feature: table sales: PARTITION BY in a version guard of a SQL document that names ` +
				`no target; name mysql or mariadb as the document's target so the partitioning is read`},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseMySQL(row.dialect, row.sql)

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// A form the model does not hold is refused by name, placed in the document.
func TestSQL_RefusesAnUnmodeledPartitionForm(t *testing.T) {
	rows := []struct{ name, clause, wantErr string }{
		{name: "subpartitions", clause: "PARTITION BY RANGE (id) SUBPARTITION BY HASH (id) SUBPARTITIONS 2 (PARTITION p0 VALUES LESS THAN (10))",
			wantErr: `line 1, column 62: PARTITION BY on table sales: unsupported feature: SUBPARTITION BY: Ptah does not model this form of MySQL or MariaDB partitioning`},
		{name: "system time", clause: "PARTITION BY SYSTEM_TIME INTERVAL 1 MONTH",
			wantErr: `line 1, column 51: PARTITION BY on table sales: unsupported feature: PARTITION BY SYSTEM_TIME: Ptah does not model this form of MySQL or MariaDB partitioning`},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseMySQL(platform.MariaDB, "CREATE TABLE sales (id int NOT NULL) "+row.clause+";")

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// An ALTER TABLE that opens with an operation on the table's partitions is
// refused, naming the operation and the table as the statement writes it: a
// schema document declares the partitioning in CREATE TABLE.
func TestSQL_RefusesAnAlterTableOfPartitions(t *testing.T) {
	const create = "CREATE TABLE app.sales (id int NOT NULL, PRIMARY KEY (id));\n"
	rows := []struct{ name, alter, wantErr string }{
		{name: "PARTITION BY", alter: "ALTER TABLE app.sales PARTITION BY HASH (id) PARTITIONS 2;", wantErr: `PARTITION BY in an ALTER TABLE statement of a schema document, on table app\.sales`},
		{name: "REMOVE PARTITIONING", alter: "ALTER TABLE app.sales REMOVE PARTITIONING;", wantErr: `REMOVE PARTITIONING in an ALTER TABLE statement of a schema document, on table app\.sales`},
		{name: "ADD PARTITION", alter: "ALTER TABLE app.sales ADD PARTITION (PARTITION p2);", wantErr: `ADD PARTITION in an ALTER TABLE statement of a schema document, on table app\.sales`},
		{name: "DROP PARTITION", alter: "ALTER TABLE `app`.`sales` DROP PARTITION p0;", wantErr: "DROP PARTITION in an ALTER TABLE statement of a schema document, on table `app`\\.`sales`"},
		{name: "a maintenance operation", alter: "ALTER TABLE app.sales OPTIMIZE PARTITION p0;", wantErr: `OPTIMIZE PARTITION in an ALTER TABLE statement of a schema document, on table app\.sales`},
		{name: "CONVERT TABLE", alter: "ALTER TABLE app.sales CONVERT TABLE old TO PARTITION p2 VALUES LESS THAN (40);", wantErr: `CONVERT TABLE in an ALTER TABLE statement of a schema document, on table app\.sales`},
	}
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		for _, row := range rows {
			t.Run(dialect+"/"+row.name, func(t *testing.T) {
				c := qt.New(t)

				statements, err := parseMySQL(dialect, create+row.alter)

				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(err, qt.ErrorMatches, `.*`+row.wantErr+`; declare the partitioning with PARTITION BY in its CREATE TABLE: Ptah does not model this form .*`)
				c.Assert(statements, qt.IsNil)
			})
		}
	}
}

// A document that names no target is read with every owner's syntax that is
// not bound to a target, and the PARTITION BY of a ClickHouse table is one, so
// the owner's refusal is bound to MySQL and MariaDB documents and leaves this
// one to the shared grammar.
func TestSQL_LeavesPartitionByOfADocumentWithoutATarget(t *testing.T) {
	c := qt.New(t)

	statements, err := parseMySQL("", "CREATE TABLE hits (d Date) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY d;")

	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 1)
	c.Assert(statements.Statements[0].(*ast.CreateTableNode).Options["PARTITION_BY"], qt.Equals, "toYYYYMM(d)")
}
