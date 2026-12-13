package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// TestCompareColumn_RoundingAsTheEngineReadsIt holds the comparison's answer to which
// type changes keep fewer digits after the point, for each engine that converts such a
// column without an error, and the type the read reports against the declared one. A
// type that declares no size means what the engine says it means.
func TestCompareColumn_RoundingAsTheEngineReadsIt(t *testing.T) {
	tests := []struct {
		name         string
		dialect      string
		held         string
		declared     string
		temporal     bool
		wantDeclared string
	}{
		{"PostgreSQL a numeric's scale", "postgres", "numeric(8,3)", "numeric(8,1)", false, "numeric(8,1)"},
		{"PostgreSQL a numeric under an integer", "postgres", "numeric(8,3)", "integer", false, "integer"},
		{"PostgreSQL money under one digit", "postgres", "money", "numeric(12,1)", false, "numeric(12,1)"},
		{"PostgreSQL bare timestamp to fewer", "postgres", "timestamp without time zone", "timestamp(0)", true, "timestamp(0)"},
		{"PostgreSQL an interval's digits", "postgres", "interval(6)", "interval(0)", true, "interval(0)"},
		{"PostgreSQL an interval to whole hours", "postgres", "interval", "interval hour", true, "interval hour"},
		{"CockroachDB a decimal's scale", "cockroachdb", "DECIMAL(8,3)", "decimal(8,1)", false, "decimal(8,1)"},
		{"CockroachDB six to three", "cockroachdb", "TIMESTAMP(6)", "timestamp(3)", true, "timestamp(3)"},
		{"MySQL a decimal's scale", "mysql", "decimal(8,3)", "decimal(8,1)", false, "decimal(8,1)"},
		{"MySQL a decimal under an integer", "mysql", "decimal(8,3)", "int", false, "int"},
		{"MySQL six to bare", "mysql", "datetime(6)", "datetime", true, "datetime"},
		{"MariaDB a time", "mariadb", "time(6)", "time(3)", true, "time(3)"},
		{"SQL Server a decimal's scale", "sqlserver", "DECIMAL(5,2)", "decimal(5,1)", false, "decimal(5,1)"},
		{"SQL Server bare to fewer", "sqlserver", "DATETIME2", "datetime2(3)", true, "datetime2(3)"},
		{"SQL Server datetime2 under datetime", "sqlserver", "DATETIME2(7)", "datetime", true, "datetime"},
		{"SQL Server to whole minutes", "sqlserver", "DATETIME2(0)", "smalldatetime", true, "smalldatetime"},
		{"ClickHouse a decimal's scale", "clickhouse", "Decimal(8, 3)", "Decimal(8, 1)", false, "Decimal(8, 1)"},
		{"ClickHouse down", "clickhouse", "DateTime64(6)", "DateTime64(3)", true, "DateTime64(3)"},
		{"Oracle down", "oracle", "TIMESTAMP(6)", "TIMESTAMP(0)", true, "TIMESTAMP(0)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDialect(c.Context(), temporalDeclaration(test.declared),
				heldTemporalColumn(test.held), test.dialect, builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			column := diff.TablesModified[0].ColumnsModified[0]
			c.Assert(column.TypeNarrows, qt.IsTrue)
			c.Assert(column.Rounding, qt.DeepEquals, &difftypes.Rounding{
				Temporal: test.temporal, HeldType: test.held, DeclaredType: test.wantDeclared,
			})
			c.Assert(column.ReverseRounding, qt.IsNil)
		})
	}
}

// TestCompareColumn_LossOfAnotherKindAsTheEngineReadsIt holds the changes that keep
// their digits after the point and still change a value without an error, and whose
// rollback changes none: a timestamp under a date, and on PostgreSQL an array. A
// record carries no kind; the scan reads it from the two types.
func TestCompareColumn_LossOfAnotherKindAsTheEngineReadsIt(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		held     string
		declared string
		temporal bool
	}{
		{"PostgreSQL a timestamp under a date", "postgres", "timestamp(6) without time zone", "date", true},
		{"PostgreSQL a zoned timestamp under a date", "postgres", "timestamp with time zone", "date", true},
		{"PostgreSQL an array's scale", "postgres", "numeric(8,3)[]", "numeric(8,1)[]", false},
		{"PostgreSQL an array's zone", "postgres", "timestamp with time zone[]", "timestamp[]", true},
		{"MySQL a datetime under a date", "mysql", "datetime(6)", "date", true},
		{"SQL Server a datetime2 under a date", "sqlserver", "DATETIME2(7)", "date", true},
		{"ClickHouse a DateTime64 under a date", "clickhouse", "DateTime64(6)", "Date", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDialect(c.Context(), temporalDeclaration(test.declared),
				heldTemporalColumn(test.held), test.dialect, builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			column := diff.TablesModified[0].ColumnsModified[0]
			c.Assert(column.Rounding, qt.DeepEquals, &difftypes.Rounding{
				Temporal: test.temporal, HeldType: test.held, DeclaredType: test.declared,
			})
			c.Assert(column.ReverseRounding, qt.IsNil)
		})
	}
}

// TestCompareColumn_FloatAndFixedPointLoseInBothDirections holds a number with more
// significant digits than a float keeps, put under that float. The float keeps fewer
// of its digits, and the rollback puts a float under a fixed scale, which keeps fewer
// digits after the point, so each direction carries a record.
func TestCompareColumn_FloatAndFixedPointLoseInBothDirections(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		held     string
		declared string
	}{
		{"PostgreSQL a numeric under double precision", "postgres", "numeric(20,9)", "double precision"},
		{"PostgreSQL a bigint under real", "postgres", "bigint", "real"},
		{"MySQL a decimal under a double", "mysql", "decimal(20,9)", "double"},
		{"SQL Server a decimal under float", "sqlserver", "DECIMAL(20,9)", "float"},
		{"ClickHouse a decimal under Float64", "clickhouse", "Decimal(20, 9)", "Float64"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDialect(c.Context(), temporalDeclaration(test.declared),
				heldTemporalColumn(test.held), test.dialect, builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			column := diff.TablesModified[0].ColumnsModified[0]
			c.Assert(column.Rounding, qt.DeepEquals, &difftypes.Rounding{HeldType: test.held, DeclaredType: test.declared})
			c.Assert(column.ReverseRounding, qt.DeepEquals, &difftypes.Rounding{HeldType: test.declared, DeclaredType: test.held})
		})
	}
}

// A widening can admit values its rollback would round. The reverse metadata
// must keep the engine's raw type spellings, including implicit precision.
func TestCompareColumn_ReverseRoundingAsTheEngineReadsIt(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		held     string
		declared string
		temporal bool
	}{
		{"PostgreSQL numeric scale", "postgres", "numeric(8,1)", "numeric(8,3)", false},
		{"PostgreSQL explicit to bare timestamp", "postgres", "timestamp(0) without time zone", "timestamp", true},
		{"PostgreSQL interval precision", "postgres", "interval(0)", "interval(6)", true},
		{"CockroachDB decimal scale", "cockroachdb", "DECIMAL(8,1)", "decimal(8,3)", false},
		{"MySQL decimal scale", "mysql", "decimal(8,1)", "decimal(8,3)", false},
		{"MySQL bare to explicit datetime", "mysql", "datetime", "datetime(6)", true},
		{"MariaDB time precision", "mariadb", "time(0)", "time(3)", true},
		{"SQL Server explicit to bare datetime2", "sqlserver", "DATETIME2(0)", "datetime2", true},
		{"ClickHouse decimal scale", "clickhouse", "Decimal(8, 1)", "Decimal(8, 3)", false},
		{"Oracle timestamp precision", "oracle", "TIMESTAMP(0)", "TIMESTAMP(6)", true},
		{"PostgreSQL a date to a timestamp", "postgres", "date", "timestamp(6)", true},
		{"PostgreSQL a short numeric to a double", "postgres", "numeric(6,3)", "double precision", false},
		{"PostgreSQL an array's scale", "postgres", "numeric(8,1)[]", "numeric(8,3)[]", false},
		{"MySQL a date to a datetime", "mysql", "date", "datetime(6)", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDialect(c.Context(), temporalDeclaration(test.declared),
				heldTemporalColumn(test.held), test.dialect, builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			column := diff.TablesModified[0].ColumnsModified[0]
			c.Assert(column.Rounding, qt.IsNil)
			c.Assert(column.ReverseRounding, qt.DeepEquals, &difftypes.Rounding{
				Temporal: test.temporal, HeldType: test.declared, DeclaredType: test.held,
			})
		})
	}
}

func TestCompareColumn_SameScaleNeedsNoRoundingCheckInEitherDirection(t *testing.T) {
	c := qt.New(t)

	diff, err := schemadiff.CompareWithDialect(c.Context(), temporalDeclaration("numeric(10,3)"),
		heldTemporalColumn("numeric(8,3)"), "postgres", builtintest.Runtime())

	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified[0].Rounding, qt.IsNil)
	c.Assert(diff.TablesModified[0].ColumnsModified[0].ReverseRounding, qt.IsNil)
}

// TestCompareColumn_NoRoundingWhereEveryDigitStays holds the changes that keep every
// digit after the point: a wider type, fewer digits before the point, and a type of
// another kind, which loses more than digits and is a narrowing alone.
func TestCompareColumn_NoRoundingWhereEveryDigitStays(t *testing.T) {
	tests := []struct {
		name        string
		dialect     string
		held        string
		declared    string
		wantNarrows bool
	}{
		{"a higher scale", "mysql", "decimal(8,1)", "decimal(10,3)", false},
		{"fewer digits before the point", "postgres", "numeric(8,3)", "numeric(6,3)", true},
		{"a higher precision", "postgres", "timestamp(3) without time zone", "timestamp(6)", false},
		{"a date to a timestamp", "mysql", "date", "datetime(6)", false},
		{"a decimal to a double that holds its digits", "postgres", "numeric(15,2)", "double precision", false},
		{"a whole decimal to an integer", "mysql", "decimal(8,0)", "int", false},
		{"a decimal to a float", "mysql", "decimal(8,3)", "double", false},
		{"money under its own digits", "postgres", "money", "numeric(12,3)", true},
		{"a string", "postgres", "character varying(10)", "varchar(3)", true},
		{"an integer under bigserial", "postgres", "integer", "bigserial", false},
		{"a smallint under serial", "postgres", "smallint", "serial", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDialect(c.Context(), temporalDeclaration(test.declared),
				heldTemporalColumn(test.held), test.dialect, builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			column := diff.TablesModified[0].ColumnsModified[0]
			c.Assert(column.TypeNarrows, qt.Equals, test.wantNarrows)
			c.Assert(column.Rounding, qt.IsNil)
		})
	}
}

// TestCompareColumn_SQLServerTimeTextAsTheSessionWritesIt holds a datetime and a
// smalldatetime put under a char or varchar declared for SQL Server. The server
// writes each value in the session's language, and the column holds bytes of the
// database's code page, so the change is marked for the plan's read of the rows,
// whatever its length. Measured on SQL Server 2025 with a Bulgarian login, a UTF-8
// collation keeps 16 characters of 2020-09-01 12:34 under varchar(25). A portable
// varchar renders as nvarchar, which counts characters, and carries no record.
func TestCompareColumn_SQLServerTimeTextAsTheSessionWritesIt(t *testing.T) {
	tests := []struct {
		held     string
		declared string
		verbatim bool
		want     *difftypes.Rounding
	}{
		{"DATETIME", "varchar(34)", true, &difftypes.Rounding{HeldType: "DATETIME", DeclaredType: "varchar(34)"}},
		{"SMALLDATETIME", "char(25)", true, &difftypes.Rounding{HeldType: "SMALLDATETIME", DeclaredType: "char(25)"}},
		{"DATETIME", "nvarchar(25)", true, nil},
		{"DATETIME", "varchar(34)", false, nil},
	}
	for _, test := range tests {
		t.Run(test.held+" under "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			declaration := temporalDeclaration(test.declared)
			declaration.Fields[0].TypeIsDeclaredText = test.verbatim

			diff, err := schemadiff.CompareWithDialect(c.Context(), declaration, heldTemporalColumn(test.held), "sqlserver",
				builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified[0].Rounding, qt.DeepEquals, test.want)
		})
	}
}

// TestCompareColumn_SQLServerUnalterableReadsNoValues holds the changes SQL
// Server refuses with Msg 4927 or 4928, each read from a server. The planner
// refuses each by name, so the comparison marks none for a read of the rows,
// whose cast would fail first: a rowversion read as a time is Msg 529.
func TestCompareColumn_SQLServerUnalterableReadsNoValues(t *testing.T) {
	tests := []struct{ held, declared string }{
		{"timestamp", "datetime2(6)"},
		{"timestamp", "int"},
		{"int", "rowversion"},
		{"text", "image"},
		{"ntext", "text"},
	}
	for _, test := range tests {
		t.Run(test.held+" to "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			declaration := temporalDeclaration(test.declared)
			declaration.Fields[0].TypeIsDeclaredText = true
			served := heldTemporalColumn(test.held)
			served.Tables[0].Columns[0].TypeIsDeclaredText = true

			diff, err := schemadiff.CompareWithDialect(c.Context(), declaration, served, "sqlserver", builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			column := diff.TablesModified[0].ColumnsModified[0]
			c.Assert(column.Changes["type"], qt.Not(qt.Equals), "")
			c.Assert(column.Rounding, qt.IsNil)
			c.Assert(column.ReverseRounding, qt.IsNil)
		})
	}
}

// TestCompareColumn_SQLServerPortableTimestampReadsValues is the control: in a
// comparison of two files a portable timestamp declares a DATETIME2, which
// datetime2(3) rounds, so the change is marked for a read of the rows.
func TestCompareColumn_SQLServerPortableTimestampReadsValues(t *testing.T) {
	c := qt.New(t)
	declaration := temporalDeclaration("datetime2(3)")
	declaration.Fields[0].TypeIsDeclaredText = true

	diff, err := schemadiff.CompareWithDialect(c.Context(), declaration, heldTemporalColumn("timestamp"), "sqlserver",
		builtintest.Runtime())

	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified[0].Rounding, qt.Not(qt.IsNil))
}
