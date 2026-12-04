package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// TestColumns_ADefaultIsNormalizedUnderOneType pins that a default is compared
// in the terms of the type the column will have, not one in each.
//
// A default's meaning depends on the column's type -- `0` is `false` on a
// boolean and `0` on an integer -- so normalizing each side under its own type
// could answer "changed" for two spellings of one value. On SQLite a hand-made
// `b NUMERIC DEFAULT 0` compared against a declared `boolean`, whose rendered
// type is `integer`, would report `default_expr: 0 -> 0` beside the type change
// that is real (stokaro/ptah#2041).
func TestColumns_ADefaultIsNormalizedUnderOneType(t *testing.T) {
	tests := []struct {
		name    string
		genCol  schemamodel.Field
		dbCol   catalog.Column
		want    map[string]string
		dialect string
	}{
		{
			// The row the issue is about. The type change is real and stays;
			// the default did not change and must not be reported.
			name:    "a boolean column whose declaration renders as integer",
			dialect: platform.SQLite,
			genCol:  schemamodel.Field{Name: "b", Type: "boolean", Nullable: true, DefaultExpr: "0"},
			dbCol:   catalog.Column{Name: "b", DataType: "NUMERIC", IsNullable: "YES", ColumnDefault: new("0")},
			want:    map[string]string{"type": "NUMERIC -> boolean"},
		},
		{
			// The control that keeps the fix from being a blanket silence: a
			// default that really did change is still reported.
			name:    "a default that changed",
			dialect: platform.SQLite,
			genCol:  schemamodel.Field{Name: "b", Type: "boolean", Nullable: true, DefaultExpr: "1"},
			dbCol:   catalog.Column{Name: "b", DataType: "NUMERIC", IsNullable: "YES", ColumnDefault: new("0")},
			want:    map[string]string{"type": "NUMERIC -> boolean", "default_expr": "0 -> 1"},
		},
		{
			// The other control: with the types agreeing, boolean
			// normalization still folds the two spellings of true.
			name:    "one value spelled two ways under one type",
			dialect: platform.Postgres,
			genCol:  schemamodel.Field{Name: "b", Type: "boolean", Nullable: true, DefaultExpr: "true"},
			dbCol:   catalog.Column{Name: "b", DataType: "boolean", IsNullable: "YES", ColumnDefault: new("1")},
			want:    make(map[string]string),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result := compare.ColumnsWithDialect(test.genCol, test.dbCol, test.dialect)

			c.Assert(result.Changes, qt.DeepEquals, test.want)
		})
	}
}

// TestColumns_AParenthesizedExpressionDefaultIsTheExpression pins that the
// parentheses around a whole expression default are not part of it. SQLite
// reports `DEFAULT (datetime('now'))` as `datetime('now')`, and a comparison
// that kept them reported the table it built as changed on every run.
func TestColumns_AParenthesizedExpressionDefaultIsTheExpression(t *testing.T) {
	tests := []struct {
		name     string
		genCol   schemamodel.Field
		reported string
		want     map[string]string
	}{
		{
			name:     "a call",
			genCol:   schemamodel.Field{Name: "d", Type: "text", Nullable: true, DefaultExpr: "(datetime('now'))"},
			reported: "datetime('now')",
			want:     make(map[string]string),
		},
		{
			name:     "an operator",
			genCol:   schemamodel.Field{Name: "n", Type: "integer", Nullable: true, DefaultExpr: "(5 - 2)"},
			reported: "5 - 2",
			want:     make(map[string]string),
		},
		{
			name:     "a concatenation",
			genCol:   schemamodel.Field{Name: "s", Type: "text", Nullable: true, DefaultExpr: "('a' || 'b')"},
			reported: "'a' || 'b'",
			want:     make(map[string]string),
		},
		{
			name:     "two groups",
			genCol:   schemamodel.Field{Name: "n", Type: "integer", Nullable: true, DefaultExpr: "((0))"},
			reported: "0",
			want:     make(map[string]string),
		},
		{
			// Two groups side by side are not one group around the whole.
			name:     "groups that do not enclose the whole",
			genCol:   schemamodel.Field{Name: "n", Type: "integer", Nullable: true, DefaultExpr: "(5) - (2)"},
			reported: "5 - 2",
			want:     map[string]string{"default_expr": "5 - 2 -> (5) - (2)"},
		},
		{
			name:     "an expression that changed",
			genCol:   schemamodel.Field{Name: "n", Type: "integer", Nullable: true, DefaultExpr: "(5 - 3)"},
			reported: "5 - 2",
			want:     map[string]string{"default_expr": "5 - 2 -> (5 - 3)"},
		},
		{
			// A literal is a value, and its text is the value.
			name:     "a string literal",
			genCol:   schemamodel.Field{Name: "s", Type: "text", Nullable: true, Default: "(x)", DefaultSet: true},
			reported: "'x'",
			want:     map[string]string{"default": "'x' -> (x)"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbCol := catalog.Column{Name: test.genCol.Name, DataType: test.genCol.Type, IsNullable: "YES", ColumnDefault: new(test.reported)}

			result := compare.ColumnsWithDialect(test.genCol, dbCol, platform.SQLite)

			c.Assert(result.Changes, qt.DeepEquals, test.want)
		})
	}
}

// TestColumns_AnExpressionDefaultIsComparedByPrecedence pins that a dialect
// whose descriptor names an operator precedence compares an expression default
// as the operations it groups. Each reported spelling is what MySQL 26.10 or
// MariaDB 12.3 stored for the declared one, and without the reading every
// apply plans the column again.
func TestColumns_AnExpressionDefaultIsComparedByPrecedence(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		declared string
		reported string
		want     map[string]string
	}{
		{
			name:     "MySQL writes the multiplication's parentheses",
			dialect:  platform.MySQL,
			declared: "(2 * 3 + 1)",
			reported: "((2 * 3) + 1)",
			want:     make(map[string]string),
		},
		{
			name:     "MySQL writes the right operand's parentheses",
			dialect:  platform.MySQL,
			declared: "(1 + 2 * 3)",
			reported: "(1 + (2 * 3))",
			want:     make(map[string]string),
		},
		{
			name:     "MySQL quotes and groups column references",
			dialect:  platform.MySQL,
			declared: "(a + b * 2)",
			reported: "(`a` + (`b` * 2))",
			want:     make(map[string]string),
		},
		{
			name:     "MySQL wraps a negated literal",
			dialect:  platform.MySQL,
			declared: "(-1 + 2)",
			reported: "(-(1) + 2)",
			want:     make(map[string]string),
		},
		{
			name:     "MariaDB writes % as MOD",
			dialect:  platform.MariaDB,
			declared: "(7 % 4 * 2)",
			reported: "(7 MOD 4 * 2)",
			want:     make(map[string]string),
		},
		{
			name:     "MariaDB quotes a column reference",
			dialect:  platform.MariaDB,
			declared: "(a + b * 2)",
			reported: "(`a` + `b` * 2)",
			want:     make(map[string]string),
		},
		{
			// The parentheses precedence needs are the expression.
			name:     "a group that changes the grouping",
			dialect:  platform.MySQL,
			declared: "(1 + 2 * 3)",
			reported: "((1 + 2) * 3)",
			want:     map[string]string{"default_expr": "((1 + 2) * 3) -> (1 + 2 * 3)"},
		},
		{
			name:     "a right-hand group of one precedence",
			dialect:  platform.MySQL,
			declared: "(1 - 2 - 3)",
			reported: "(1 - (2 - 3))",
			want:     map[string]string{"default_expr": "(1 - (2 - 3)) -> (1 - 2 - 3)"},
		},
		{
			name:     "MySQL writes NOT over a number as a comparison with 0",
			dialect:  platform.MySQL,
			declared: "(NOT 1 + 1)",
			reported: "(0 = (1 + 1))",
			want:     make(map[string]string),
		},
		{
			// CASE is outside the table, so the text is compared as written.
			name:     "an expression the precedence does not read",
			dialect:  platform.MySQL,
			declared: "(CASE WHEN 1 > 0 THEN 2 ELSE 3 END + 1)",
			reported: "((case when (1 > 0) then 2 else 3 end) + 1)",
			want:     map[string]string{"default_expr": "((case when (1 > 0) then 2 else 3 end) + 1) -> (CASE WHEN 1 > 0 THEN 2 ELSE 3 END + 1)"},
		},
		{
			// SQLite stores a default as written, and its descriptor names no
			// precedence.
			name:     "a dialect without a precedence",
			dialect:  platform.SQLite,
			declared: "(2 * 3 + 1)",
			reported: "(2 * 3) + 1",
			want:     map[string]string{"default_expr": "(2 * 3) + 1 -> (2 * 3 + 1)"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			genCol := schemamodel.Field{Name: "n", Type: "int", Nullable: true, DefaultExpr: test.declared}
			dbCol := catalog.Column{Name: "n", DataType: "int", IsNullable: "YES", ColumnDefault: new(test.reported)}

			result := compare.ColumnsWithDialect(genCol, dbCol, test.dialect)

			c.Assert(result.Changes, qt.DeepEquals, test.want)
		})
	}
}

// TestColumns_AClickHouseIntervalDefaultIsItsCall pins that a ClickHouse
// default holding an INTERVAL compares with the call the server stores it as.
// Each reported spelling is what ClickHouse 24.10 and 26.11 stored for the
// declared one in system.columns, and without the reading every apply
// modifies the column again.
func TestColumns_AClickHouseIntervalDefaultIsItsCall(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		reported string
		want     map[string]string
	}{
		{name: "an INTERVAL", declared: "now() + INTERVAL 1 DAY", reported: "now() + toIntervalDay(1)", want: make(map[string]string)},
		{name: "a plural unit in lower case", declared: "now() + interval 2 hours", reported: "now() + toIntervalHour(2)", want: make(map[string]string)},
		{
			name:     "a string of two amounts",
			declared: "now() + INTERVAL '1 day 2 hour'",
			reported: "now() + (toIntervalDay(1), toIntervalHour(2))",
			want:     make(map[string]string),
		},
		{
			name:     "a string of two amounts in another order",
			declared: "now() + INTERVAL '2 hour 1 day'",
			reported: "now() + (toIntervalDay(1), toIntervalHour(2))",
			want:     map[string]string{"default_expr": "now() + (toIntervalDay(1), toIntervalHour(2)) -> now() + INTERVAL '2 hour 1 day'"},
		},
		{
			name:     "another unit",
			declared: "now() + INTERVAL 1 DAY",
			reported: "now() + toIntervalHour(1)",
			want:     map[string]string{"default_expr": "now() + toIntervalHour(1) -> now() + INTERVAL 1 DAY"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			genCol := schemamodel.Field{Name: "d", Type: "DateTime", DefaultExpr: test.declared}
			dbCol := catalog.Column{Name: "d", DataType: "DateTime", IsNullable: "NO", ColumnDefault: new(test.reported)}

			result := compare.ColumnsWithDialect(genCol, dbCol, platform.ClickHouse)

			c.Assert(result.Changes, qt.DeepEquals, test.want)
		})
	}
}

// TestColumns_AClickHouseArrayDefaultIsItsStoredSpelling pins that a ClickHouse
// default written as an array compares with the spelling the server stores.
// Each reported spelling is what ClickHouse 24.10 and 26.11 stored for the
// declared one in system.columns, except array(1, 2), which 24.10 stores as
// [1, 2] and 26.11 as written. Without the reading every apply modifies the
// column again.
func TestColumns_AClickHouseArrayDefaultIsItsStoredSpelling(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		reported string
		want     map[string]string
	}{
		{name: "an array without spaces", declared: "['a','b']", reported: "['a', 'b']", want: make(map[string]string)},
		{name: "arrays inside an array", declared: "[[1,2],[3]]", reported: "[[1, 2], [3]]", want: make(map[string]string)},
		{name: "operations inside an array", declared: "[1+1, 2*3+1]", reported: "[1 + 1, (2 * 3) + 1]", want: make(map[string]string)},
		{name: "a call of array", declared: "array(1, 2)", reported: "[1, 2]", want: make(map[string]string)},
		{
			name:     "another element",
			declared: "['a','b']",
			reported: "['a', 'c']",
			want:     map[string]string{"default_expr": "['a', 'c'] -> ['a','b']"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			genCol := schemamodel.Field{Name: "tags", Type: "Array(String)", DefaultExpr: test.declared}
			dbCol := catalog.Column{Name: "tags", DataType: "Array(String)", IsNullable: "NO", ColumnDefault: new(test.reported)}

			result := compare.ColumnsWithDialect(genCol, dbCol, platform.ClickHouse)

			c.Assert(result.Changes, qt.DeepEquals, test.want)
		})
	}
}

// TestColumns_AClickHouseTupleDefaultIsItsStoredSpelling pins that a ClickHouse
// default written as a tuple compares with the spelling the server stores.
// Each reported spelling is what ClickHouse 24.10, 26.3 and 26.11 stored for
// the declared one in system.columns, except tuple(1, 'x'), which 24.10 stores
// as (1, 'x') and the later lines as written. ClickHouse 24.10 stores
// ((1, 'x')) as tuple((1, 'x')), a tuple holding the pair, which the later
// lines store as the pair, so that spelling keeps its change.
func TestColumns_AClickHouseTupleDefaultIsItsStoredSpelling(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		reported string
		want     map[string]string
	}{
		{name: "a tuple without spaces", declared: "(1,'x')", reported: "(1, 'x')", want: make(map[string]string)},
		{name: "a call of tuple", declared: "tuple(1, 'x')", reported: "(1, 'x')", want: make(map[string]string)},
		{
			name:     "another element",
			declared: "(1,'x')",
			reported: "(1, 'y')",
			want:     map[string]string{"default_expr": "(1, 'y') -> (1,'x')"},
		},
		{
			name:     "a tuple holding the pair",
			declared: "tuple((1, 'x'))",
			reported: "(1, 'x')",
			want:     map[string]string{"default_expr": "(1, 'x') -> tuple((1, 'x'))"},
		},
		{
			name:     "a group around a tuple",
			declared: "((1, 'x'))",
			reported: "tuple((1, 'x'))",
			want:     map[string]string{"default_expr": "tuple((1, 'x')) -> ((1, 'x'))"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			genCol := schemamodel.Field{Name: "p", Type: "Tuple(UInt8, String)", DefaultExpr: test.declared}
			dbCol := catalog.Column{Name: "p", DataType: "Tuple(UInt8, String)", IsNullable: "NO", ColumnDefault: new(test.reported)}

			result := compare.ColumnsWithDialect(genCol, dbCol, platform.ClickHouse)

			c.Assert(result.Changes, qt.DeepEquals, test.want)
		})
	}
}
