package mysqlpartition_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/mysqlpartition"
)

// The refusal names the form, says Ptah does not model it, and wraps the
// unsupported-feature sentinel.
func TestRefusal(t *testing.T) {
	c := qt.New(t)

	err := mysqlpartition.Refusal("SUBPARTITION BY")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `unsupported feature: SUBPARTITION BY: Ptah does not model this form of MySQL or MariaDB partitioning`)
}

// Each method and form reads into the model, and Clause writes it back as
// the canonical clause, which reads back to the same model.
func TestParse_HappyPath(t *testing.T) {
	rows := []struct {
		name, clause, wantClause string
		want                     mysqlschema.Partitioning
	}{
		{name: "range", clause: "PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN MAXVALUE)",
			want:       mysqlschema.Partitioning{Method: "RANGE", Expr: "id", Partitions: []mysqlschema.PartitionDefinition{{Name: "p0", Values: "10"}, {Name: "p1", Values: "MAXVALUE"}}},
			wantClause: "RANGE (id) (PARTITION `p0` VALUES LESS THAN (10), PARTITION `p1` VALUES LESS THAN MAXVALUE)"},
		{name: "range columns", clause: "range columns(`d`, n) (partition `a` values less than ('2020-01-01', 5), partition b values less than (MAXVALUE, MAXVALUE))",
			want: mysqlschema.Partitioning{Method: "RANGE", Columns: []string{"d", "n"},
				Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "'2020-01-01', 5"}, {Name: "b", Values: "MAXVALUE, MAXVALUE"}}},
			wantClause: "RANGE COLUMNS (`d`, `n`) (PARTITION `a` VALUES LESS THAN ('2020-01-01', 5), PARTITION `b` VALUES LESS THAN (MAXVALUE, MAXVALUE))"},
		{name: "list", clause: "LIST (id) (PARTITION odd VALUES IN (1, 3), PARTITION even VALUES IN (2, 4, NULL))",
			want:       mysqlschema.Partitioning{Method: "LIST", Expr: "id", Partitions: []mysqlschema.PartitionDefinition{{Name: "odd", Values: "1, 3"}, {Name: "even", Values: "2, 4, NULL"}}},
			wantClause: "LIST (id) (PARTITION `odd` VALUES IN (1, 3), PARTITION `even` VALUES IN (2, 4, NULL))"},
		{name: "linear hash with a count", clause: "LINEAR HASH (YEAR(d)) PARTITIONS 4",
			want: mysqlschema.Partitioning{Method: "HASH", Linear: true, Expr: "YEAR(d)", Count: 4}, wantClause: "LINEAR HASH (YEAR(d)) PARTITIONS 4"},
		{name: "a line comment with punctuation", clause: "RANGE (id) (PARTITION p0 VALUES LESS THAN (10), -- year's cold, archived)\nPARTITION p1 VALUES LESS THAN MAXVALUE)",
			want:       mysqlschema.Partitioning{Method: "RANGE", Expr: "id", Partitions: []mysqlschema.PartitionDefinition{{Name: "p0", Values: "10"}, {Name: "p1", Values: "MAXVALUE"}}},
			wantClause: "RANGE (id) (PARTITION `p0` VALUES LESS THAN (10), PARTITION `p1` VALUES LESS THAN MAXVALUE)"},
		{name: "a block comment inside the expression", clause: "HASH (id /* ) ' , */) PARTITIONS 2",
			want: mysqlschema.Partitioning{Method: "HASH", Expr: "id", Count: 2}, wantClause: "HASH (id) PARTITIONS 2"},
		{name: "key with named partitions", clause: "KEY (a, b) PARTITIONS 2 (PARTITION x, PARTITION y)",
			want:       mysqlschema.Partitioning{Method: "KEY", Columns: []string{"a", "b"}, Partitions: []mysqlschema.PartitionDefinition{{Name: "x"}, {Name: "y"}}},
			wantClause: "KEY (`a`, `b`) (PARTITION `x`, PARTITION `y`)"},
		{name: "key of the primary key", clause: "KEY () PARTITIONS 3",
			want: mysqlschema.Partitioning{Method: "KEY", Count: 3}, wantClause: "KEY () PARTITIONS 3"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := mysqlpartition.Parse(row.clause)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, row.want)
			c.Assert(mysqlpartition.Clause(got), qt.Equals, row.wantClause)
			again, err := mysqlpartition.Parse(mysqlpartition.Clause(got))
			c.Assert(err, qt.IsNil)
			c.Assert(again, qt.DeepEquals, row.want)
		})
	}
}

// A form the model does not hold is refused by name where it stands, and a
// clause no server takes is refused with what is wrong.
func TestParse_FailurePath(t *testing.T) {
	rows := []struct {
		name, clause, wantErr string
		wantOffset            int
	}{
		{name: "subpartitions", clause: "RANGE (id) SUBPARTITION BY HASH (id) (PARTITION p0 VALUES LESS THAN (1))",
			wantErr: `unsupported feature: SUBPARTITION BY: Ptah does not model .*`, wantOffset: 11},
		{name: "system time", clause: "SYSTEM_TIME INTERVAL 1 MONTH", wantErr: `unsupported feature: PARTITION BY SYSTEM_TIME: .*`},
		{name: "key algorithm", clause: "KEY ALGORITHM=2 (id) PARTITIONS 2", wantErr: `unsupported feature: PARTITION BY KEY ALGORITHM: .*`, wantOffset: 4},
		{name: "a partition option", clause: "RANGE (id) (PARTITION p0 VALUES LESS THAN (1) ENGINE = InnoDB)",
			wantErr: `unsupported feature: partition option ENGINE on partition p0: .*`, wantOffset: 46},
		{name: "a version guard", clause: "HASH (id /*!50100 + 1 */)", wantErr: `unsupported feature: a version-guarded comment inside PARTITION BY: .*`, wantOffset: 9},
		{name: "a MariaDB version guard", clause: "HASH (id /*M! + 1 */)", wantErr: `unsupported feature: a version-guarded comment inside PARTITION BY: .*`, wantOffset: 9},
		{name: "an expression bound", clause: "RANGE (id) (PARTITION p0 VALUES LESS THAN (TO_DAYS('2020-01-01')))",
			wantErr: `the bound "TO_DAYS\('2020-01-01'\)" of a RANGE partition is not a whole number; .*`, wantOffset: 42},
		{name: "a range without partitions", clause: "RANGE (id)", wantErr: `invalid feature value: MySQL partitioning RANGE needs at least one partition definition`},
		{name: "a list bound on range", clause: "RANGE (id) (PARTITION p0 VALUES IN (1))", wantErr: `a RANGE partition is bounded with VALUES LESS THAN`, wantOffset: 25},
		{name: "a count that disagrees", clause: "HASH (id) PARTITIONS 3 (PARTITION a, PARTITION b)", wantErr: `PARTITIONS 3 does not match the 2 partitions defined`},
		{name: "an unknown method", clause: "ROUND (id)", wantErr: `expected RANGE, LIST, HASH or KEY after PARTITION BY, got "ROUND"`},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := mysqlpartition.Parse(row.clause)

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			var located *mysqlpartition.Error
			c.Assert(err, qt.ErrorAs, &located)
			c.Assert(located.Offset, qt.Equals, row.wantOffset)
			c.Assert(got, qt.DeepEquals, mysqlschema.Partitioning{})
		})
	}
}

// A partition engine that names the table's engine says nothing the table
// does not, so it is read as absent, whatever its spelling.
func TestParseForEngine_HappyPath(t *testing.T) {
	want := mysqlschema.Partitioning{Method: "RANGE", Expr: "id",
		Partitions: []mysqlschema.PartitionDefinition{{Name: "p0", Values: "1"}, {Name: "p1", Values: "MAXVALUE"}}}
	rows := []struct{ name, clause, engine string }{
		{name: "mysqldump's spelling", engine: "InnoDB",
			clause: "RANGE (id) (PARTITION p0 VALUES LESS THAN (1) ENGINE = InnoDB, PARTITION p1 VALUES LESS THAN MAXVALUE ENGINE = InnoDB)"},
		{name: "STORAGE, no equals sign, other letter case", engine: "`InnoDB`",
			clause: "RANGE (id) (PARTITION p0 VALUES LESS THAN (1) STORAGE ENGINE innodb, PARTITION p1 VALUES LESS THAN MAXVALUE)"},
		{name: "no partition engine", engine: "",
			clause: "RANGE (id) (PARTITION p0 VALUES LESS THAN (1), PARTITION p1 VALUES LESS THAN MAXVALUE)"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := mysqlpartition.ParseForEngine(row.clause, row.engine)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, want)
		})
	}
}

// A partition engine that decides the table's engine is refused by name, and
// so is any other partition option.
func TestParseForEngine_FailurePath(t *testing.T) {
	rows := []struct {
		name, clause, engine, wantErr string
		wantOffset                    int
	}{
		{name: "another engine", engine: "InnoDB", clause: "RANGE (id) (PARTITION p0 VALUES LESS THAN (1) ENGINE = MyISAM)",
			wantErr: `unsupported feature: partition option ENGINE MyISAM on partition p0, which differs from the table's ENGINE InnoDB: .*`, wantOffset: 46},
		{name: "a table that states no engine", engine: "", clause: "RANGE (id) (PARTITION p0 VALUES LESS THAN (1) ENGINE = InnoDB)",
			wantErr: `unsupported feature: partition option ENGINE InnoDB on partition p0 of a table that states no ENGINE: .*`, wantOffset: 46},
		{name: "another option after the engine", engine: "InnoDB",
			clause:  "RANGE (id) (PARTITION p0 VALUES LESS THAN (1) ENGINE = InnoDB MAX_ROWS = 100)",
			wantErr: `unsupported feature: partition option MAX_ROWS on partition p0: .*`, wantOffset: 62},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := mysqlpartition.ParseForEngine(row.clause, row.engine)

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			var located *mysqlpartition.Error
			c.Assert(err, qt.ErrorAs, &located)
			c.Assert(located.Offset, qt.Equals, row.wantOffset)
			c.Assert(got, qt.DeepEquals, mysqlschema.Partitioning{})
		})
	}
}

// The server's spelling of what a declaration states compares equal to it,
// and a real difference does not.
func TestEquivalent(t *testing.T) {
	rows := []struct {
		name     string
		declared mysqlschema.Partitioning
		read     mysqlschema.Partitioning
		want     bool
	}{
		{name: "an expression in the server's spelling",
			declared: mysqlschema.Partitioning{Method: "HASH", Expr: "YEAR(created_at)", Count: 2},
			read:     mysqlschema.Partitioning{Method: "HASH", Expr: "year(`created_at`)", Count: 2}, want: true},
		{name: "hash partitions named by the server",
			declared: mysqlschema.Partitioning{Method: "HASH", Expr: "id", Count: 2},
			read:     mysqlschema.Partitioning{Method: "HASH", Expr: "`id`", Partitions: []mysqlschema.PartitionDefinition{{Name: "p0"}, {Name: "p1"}}}, want: true},
		{name: "list partitions in another order",
			declared: mysqlschema.Partitioning{Method: "LIST", Expr: "id", Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "1, 2"}, {Name: "b", Values: "3"}}},
			read:     mysqlschema.Partitioning{Method: "LIST", Expr: "`id`", Partitions: []mysqlschema.PartitionDefinition{{Name: "b", Values: "3"}, {Name: "a", Values: "1,2"}}}, want: true},
		{name: "a quoted literal keeps its case",
			declared: mysqlschema.Partitioning{Method: "LIST", Columns: []string{"r"}, Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "'East'"}}},
			read:     mysqlschema.Partitioning{Method: "LIST", Columns: []string{"r"}, Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "'east'"}}}, want: false},
		{name: "a range bound that differs",
			declared: mysqlschema.Partitioning{Method: "RANGE", Expr: "id", Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "10"}}},
			read:     mysqlschema.Partitioning{Method: "RANGE", Expr: "id", Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "20"}}}, want: false},
		{name: "linear against plain",
			declared: mysqlschema.Partitioning{Method: "KEY", Linear: true, Columns: []string{"id"}, Count: 2},
			read:     mysqlschema.Partitioning{Method: "KEY", Columns: []string{"id"}, Count: 2}, want: false},
		{name: "a range bound with leading zeros",
			declared: mysqlschema.Partitioning{Method: "RANGE", Expr: "id", Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "010"}, {Name: "b", Values: "MAXVALUE"}}},
			read:     mysqlschema.Partitioning{Method: "RANGE", Expr: "`id`", Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "10"}, {Name: "b", Values: "MAXVALUE"}}}, want: true},
		{name: "list values in another order",
			declared: mysqlschema.Partitioning{Method: "LIST", Expr: "id", Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "3, 1, - 02"}}},
			read:     mysqlschema.Partitioning{Method: "LIST", Expr: "`id`", Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "-2,1,3"}}}, want: true},
		{name: "operators and server-inserted parentheses",
			declared: mysqlschema.Partitioning{Method: "HASH", Expr: "YEAR(d) * 100 + MONTH(d)", Count: 4},
			read:     mysqlschema.Partitioning{Method: "HASH", Expr: "((year(`d`) * 100) + month(`d`))", Count: 4}, want: true},
		{name: "MOD and DAY as the server writes them",
			declared: mysqlschema.Partitioning{Method: "HASH", Expr: "MOD(DAY(d), 4)", Count: 4},
			read:     mysqlschema.Partitioning{Method: "HASH", Expr: "(dayofmonth(`d`) % 4)", Count: 4}, want: true},
		{name: "grouping changes the expression",
			declared: mysqlschema.Partitioning{Method: "HASH", Expr: "(a + b) * 2", Count: 4},
			read:     mysqlschema.Partitioning{Method: "HASH", Expr: "a + b * 2", Count: 4}, want: false},
		{name: "list columns values in another order",
			declared: mysqlschema.Partitioning{Method: "LIST", Columns: []string{"r"}, Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "'west', 'east'"}}},
			read:     mysqlschema.Partitioning{Method: "LIST", Columns: []string{"r"}, Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "'east','west'"}}}, want: true},
		{name: "range columns values in another order",
			declared: mysqlschema.Partitioning{Method: "RANGE", Columns: []string{"a", "b"}, Partitions: []mysqlschema.PartitionDefinition{{Name: "p", Values: "1, 2"}}},
			read:     mysqlschema.Partitioning{Method: "RANGE", Columns: []string{"a", "b"}, Partitions: []mysqlschema.PartitionDefinition{{Name: "p", Values: "2,1"}}}, want: false},
		{name: "a list value moved to another partition",
			declared: mysqlschema.Partitioning{Method: "LIST", Expr: "id", Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "1"}, {Name: "b", Values: "2, 3"}}},
			read:     mysqlschema.Partitioning{Method: "LIST", Expr: "id", Partitions: []mysqlschema.PartitionDefinition{{Name: "a", Values: "1,2"}, {Name: "b", Values: "3"}}}, want: false},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlpartition.Equivalent(row.declared, row.read), qt.Equals, row.want)
		})
	}
}

// A bound is compared as the server stores it: a whole number without
// leading zeros or a plus sign, a COLUMNS literal as written, and the values
// of a LIST partition as a set.
func TestComparableBound(t *testing.T) {
	rangeOfID := mysqlschema.Partitioning{Method: "RANGE", Expr: "id"}
	listOfID := mysqlschema.Partitioning{Method: "LIST", Expr: "id"}
	rangeColumns := mysqlschema.Partitioning{Method: "RANGE", Columns: []string{"n"}}
	rows := []struct {
		name   string
		p      mysqlschema.Partitioning
		values string
		want   string
	}{
		{name: "leading zeros", p: rangeOfID, values: "010", want: "10"},
		{name: "a negative number with a space", p: rangeOfID, values: "- 007", want: "-7"},
		{name: "a plus sign", p: rangeOfID, values: "+5", want: "5"},
		{name: "zero with a sign", p: rangeOfID, values: "-000", want: "0"},
		{name: "maxvalue", p: rangeOfID, values: "MAXVALUE", want: "maxvalue"},
		{name: "a list sorted", p: listOfID, values: "3, NULL, 01, 2", want: "1,2,3,null"},
		{name: "a columns literal keeps its zeros", p: rangeColumns, values: "'010'", want: "'010'"},
		{name: "a double quoted bound", p: rangeColumns, values: `"it's"`, want: `'it''s'`},
		{name: "a bound with a backslash escape", p: rangeColumns, values: `'it\'s'`, want: `'it''s'`},
		{name: "a range columns tuple keeps its order", p: mysqlschema.Partitioning{Method: "RANGE", Columns: []string{"a", "b"}}, values: "5, 1", want: "5,1"},
		{name: "a range columns number loses its zeros", p: mysqlschema.Partitioning{Method: "RANGE", Columns: []string{"a", "d"}},
			values: "010, '2020-1-1'", want: "10,'2020-1-1'"},
		{name: "a list columns tuple loses its zeros and is sorted", p: mysqlschema.Partitioning{Method: "LIST", Columns: []string{"a", "r"}},
			values: "(02, 'b'), (1, '01')", want: "(1,'01'),(2,'b')"},
		{name: "a hash partition has none", p: mysqlschema.Partitioning{Method: "HASH", Expr: "id"}, values: "", want: ""},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlpartition.ComparableBound(row.p, row.values), qt.Equals, row.want)
		})
	}
}
