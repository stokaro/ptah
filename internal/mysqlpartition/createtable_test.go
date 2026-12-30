package mysqlpartition_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/mysqlpartition"
)

// SHOW CREATE TABLE output as MySQL 8.4.13 and MariaDB 11.8.10 print it.
const (
	mysqlRange = "CREATE TABLE `z` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci\n" +
		"/*!50100 PARTITION BY RANGE (`id`)\n(PARTITION p0 VALUES LESS THAN (10) ENGINE = InnoDB,\n PARTITION p1 VALUES LESS THAN MAXVALUE ENGINE = InnoDB) */"
	mariadbRangeColumns = "CREATE TABLE `rc` (\n  `id` int(11) NOT NULL,\n  `region` varchar(10) NOT NULL,\n  PRIMARY KEY (`id`,`region`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci\n PARTITION BY RANGE  COLUMNS(`region`)\n" +
		"(PARTITION `a_m` VALUES LESS THAN ('n') ENGINE = InnoDB,\n PARTITION `n_z` VALUES LESS THAN (MAXVALUE) ENGINE = InnoDB)"
	mysqlListWithComment = "CREATE TABLE `ok1` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='PARTITION BY HASH (x)'\n" +
		"/*!50100 PARTITION BY LIST (`id`)\n(PARTITION a VALUES IN (3,1,2) ENGINE = InnoDB,\n PARTITION b VALUES IN (NULL,4) ENGINE = InnoDB) */"
	mysqlLinearKey = "CREATE TABLE `lk` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci\n" +
		"/*!50100 PARTITION BY LINEAR KEY ()\nPARTITIONS 3 */"
	mysqlPlain = "CREATE TABLE `t (x)` (\n  `id` int NOT NULL COMMENT 'PARTITION BY',\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
)

// A clause the model holds reads as a declaration of it reads, from either
// server's spelling: in MySQL's version guard or bare, with each partition's
// ENGINE equal to the table's, and past a table comment that spells PARTITION
// BY. A table without the clause is not partitioned.
func TestFromCreateTable_HappyPath(t *testing.T) {
	rows := []struct {
		name, ddl string
		want      mysqlschema.Partitioning
		wantFound bool
	}{
		{name: "mysql partition comment", wantFound: true, want: mysqlschema.Partitioning{Method: "RANGE", Expr: "`id`", Partitions: []mysqlschema.PartitionDefinition{{Name: "p0", Values: "10", Comment: "hello"}, {Name: "p1", Values: "MAXVALUE"}}},
			ddl: "CREATE TABLE `cm` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci\n" +
				"/*!50100 PARTITION BY RANGE (`id`)\n(PARTITION p0 VALUES LESS THAN (10) COMMENT = 'hello' ENGINE = InnoDB,\n PARTITION p1 VALUES LESS THAN MAXVALUE ENGINE = InnoDB) */"},
		{name: "mysql range", ddl: mysqlRange, wantFound: true, want: mysqlschema.Partitioning{Method: "RANGE", Expr: "`id`",
			Partitions: []mysqlschema.PartitionDefinition{{Name: "p0", Values: "10"}, {Name: "p1", Values: "MAXVALUE"}}}},
		{name: "mariadb range columns", ddl: mariadbRangeColumns, wantFound: true, want: mysqlschema.Partitioning{Method: "RANGE", Columns: []string{"region"},
			Partitions: []mysqlschema.PartitionDefinition{{Name: "a_m", Values: "'n'"}, {Name: "n_z", Values: "MAXVALUE"}}}},
		{name: "a table comment that spells the clause", ddl: mysqlListWithComment, wantFound: true, want: mysqlschema.Partitioning{Method: "LIST", Expr: "`id`",
			Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "3,1,2"}, {Name: "b", Values: "NULL,4"}}}},
		{name: "linear key of the primary key", ddl: mysqlLinearKey, wantFound: true, want: mysqlschema.Partitioning{Method: "KEY", Linear: true, Count: 3}},
		{name: "no partitioning", ddl: mysqlPlain},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, found, err := mysqlpartition.FromCreateTable(row.ddl)

			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.Equals, row.wantFound)
			c.Assert(got, qt.DeepEquals, row.want)
		})
	}
}

// A form the model does not hold is refused by the name a declaration of it
// is refused by, on either server: MySQL splits its guard around KEY
// ALGORITHM, and MariaDB reports its DEFAULT partition in
// information_schema.PARTITIONS with a bound.
func TestFromCreateTable_FailurePath(t *testing.T) {
	rows := []struct{ name, ddl, wantForm string }{
		{name: "mysql key algorithm", wantForm: "PARTITION BY KEY ALGORITHM",
			ddl: "CREATE TABLE `k1` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci\n" +
				"/*!50100 PARTITION BY KEY */ /*!50611 ALGORITHM = 1 */ /*!50100 (id)\nPARTITIONS 2 */"},
		{name: "mariadb key algorithm", wantForm: "PARTITION BY KEY ALGORITHM",
			ddl: "CREATE TABLE `k1` (\n  `id` int(11) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci\n" +
				" PARTITION BY KEY ALGORITHM = 1 (`id`)\nPARTITIONS 2"},
		{name: "mysql max rows", wantForm: "partition option MAX_ROWS on partition p0",
			ddl: "CREATE TABLE `mr` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci\n" +
				"/*!50100 PARTITION BY RANGE (`id`)\n(PARTITION p0 VALUES LESS THAN (10) MAX_ROWS = 100 ENGINE = InnoDB,\n PARTITION p1 VALUES LESS THAN MAXVALUE ENGINE = InnoDB) */"},
		{name: "mariadb min rows on a hash partition", wantForm: "partition option MIN_ROWS on partition a",
			ddl: "CREATE TABLE `mn` (\n  `id` int(11) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci\n" +
				" PARTITION BY HASH (`id`)\n(PARTITION `a` MIN_ROWS = 5 ENGINE = InnoDB,\n PARTITION `b` ENGINE = InnoDB)"},

		{name: "mysql subpartitions", wantForm: "SUBPARTITION BY",
			ddl: "CREATE TABLE `sp` (\n  `id` int NOT NULL,\n  `d` date NOT NULL,\n  PRIMARY KEY (`id`,`d`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci\n" +
				"/*!50100 PARTITION BY RANGE (year(`d`))\nSUBPARTITION BY HASH (`id`)\nSUBPARTITIONS 2\n" +
				"(PARTITION p0 VALUES LESS THAN (2000) ENGINE = InnoDB,\n PARTITION p1 VALUES LESS THAN MAXVALUE ENGINE = InnoDB) */"},
		{name: "mariadb default list partition", wantForm: "the DEFAULT partition d",
			ddl: "CREATE TABLE `df` (\n  `id` int(11) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci\n" +
				" PARTITION BY LIST (`id`)\n(PARTITION `a` VALUES IN (1,2) ENGINE = InnoDB,\n PARTITION `d` DEFAULT ENGINE = InnoDB)"},
		{name: "mariadb default list columns partition", wantForm: "the DEFAULT partition d",
			ddl: "CREATE TABLE `lc` (\n  `id` int(11) NOT NULL,\n  `r` varchar(5) NOT NULL,\n  PRIMARY KEY (`id`,`r`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci\n PARTITION BY LIST  COLUMNS(`r`)\n" +
				"(PARTITION `a` VALUES IN ('x') ENGINE = InnoDB,\n PARTITION `d` DEFAULT ENGINE = InnoDB)"},
		{name: "mariadb system time", wantForm: "PARTITION BY SYSTEM_TIME",
			ddl: "CREATE TABLE `st` (\n  `id` int(11) NOT NULL,\n  PRIMARY KEY (`id`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci WITH SYSTEM VERSIONING\n PARTITION BY SYSTEM_TIME \n" +
				"(PARTITION `p_hist` HISTORY ENGINE = InnoDB,\n PARTITION `p_cur` CURRENT ENGINE = InnoDB)"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, found, err := mysqlpartition.FromCreateTable(row.ddl)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			form, refused := mysqlpartition.RefusedForm(err)
			c.Assert(refused, qt.IsTrue)
			c.Assert(form, qt.Equals, row.wantForm)
			c.Assert(found, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, mysqlschema.Partitioning{})
		})
	}
}

// A clause no server takes is an error, and not a refusal of a form.
func TestFromCreateTable_Malformed(t *testing.T) {
	c := qt.New(t)

	got, found, err := mysqlpartition.FromCreateTable("CREATE TABLE `t` (\n  `id` int NOT NULL\n) ENGINE=InnoDB PARTITION BY ROUND (id)")

	c.Assert(err, qt.ErrorMatches, `expected RANGE, LIST, HASH or KEY after PARTITION BY, got "ROUND"`)
	_, refused := mysqlpartition.RefusedForm(err)
	c.Assert(refused, qt.IsFalse)
	c.Assert(found, qt.IsTrue)
	c.Assert(got, qt.DeepEquals, mysqlschema.Partitioning{})
}

// A body that never closes is no SHOW CREATE TABLE output.
func TestFromCreateTable_NoBody(t *testing.T) {
	c := qt.New(t)

	got, found, err := mysqlpartition.FromCreateTable("CREATE TABLE `t` (`id` int")

	c.Assert(err, qt.ErrorMatches, `SHOW CREATE TABLE has no complete table body`)
	c.Assert(found, qt.IsFalse)
	c.Assert(got, qt.DeepEquals, mysqlschema.Partitioning{})
}
