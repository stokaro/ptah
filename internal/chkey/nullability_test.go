package chkey_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chkey"
)

// A key element ClickHouse checks for Nullable is a column on its own; a
// column read inside an expression is the server's to judge, and
// allow_nullable_key lifts the rule for the whole table (measured on 26.3).
func TestKeyNotNullColumns_HappyPath(t *testing.T) {
	columns := []string{"id", "d", "n", `a\b`}
	tests := []struct {
		name       string
		orderBy    string
		primaryKey string
		settings   string
		want       map[string]bool
	}{
		{name: "one bare column", orderBy: "id", want: map[string]bool{"id": true}},
		{name: "a parenthesized list", orderBy: "(id, d)", want: map[string]bool{"id": true, "d": true}},
		{name: "a tuple", orderBy: "tuple(id, d)", want: map[string]bool{"id": true, "d": true}},
		{name: "an empty tuple", orderBy: "tuple()", want: make(map[string]bool)},
		{name: "a column inside ifNull", orderBy: "(id, ifNull(d, toDate('1970-01-01')))", want: map[string]bool{"id": true}},
		{name: "a column inside a function returning Nullable", orderBy: "(id, toYYYYMM(d))", want: map[string]bool{"id": true}},
		{name: "a column in an arithmetic element", orderBy: "id, n + 1", want: map[string]bool{"id": true}},
		{name: "a direction after a column", orderBy: "(id DESC, d ASC)", want: map[string]bool{"id": true, "d": true}},
		{name: "a column in extra parentheses", orderBy: "((d)), id", want: map[string]bool{"id": true, "d": true}},
		{name: "a list in two parentheses", orderBy: "((id, d))", want: map[string]bool{"id": true, "d": true}},
		{name: "a parenthesized list in a tuple", orderBy: "tuple((id, d))", want: map[string]bool{"id": true, "d": true}},
		{name: "quoted names", orderBy: "(`id`, \"d\")", want: map[string]bool{"id": true, "d": true}},
		{name: "a quoted name with an escape", orderBy: "(id, `a\\\\b`)", want: map[string]bool{"id": true, `a\b`: true}},
		{name: "a name that is no column", orderBy: "(id, other)", want: map[string]bool{"id": true}},
		{name: "PRIMARY KEY adds its elements", orderBy: "(id, ifNull(d, 0))", primaryKey: "(id, n)", want: map[string]bool{"id": true, "n": true}},
		{name: "allow_nullable_key on", orderBy: "(id, d)", settings: "index_granularity = 8192, allow_nullable_key = 1", want: make(map[string]bool)},
		{name: "allow_nullable_key true in quotes", orderBy: "(id, d)", settings: "allow_nullable_key = 'True'", want: make(map[string]bool)},
		{name: "allow_nullable_key off", orderBy: "(id, d)", settings: "allow_nullable_key = 0", want: map[string]bool{"id": true, "d": true}},
		{name: "an unrelated setting", orderBy: "(id, d)", settings: "index_granularity = 8192", want: map[string]bool{"id": true, "d": true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := chkey.KeyNotNullColumns(test.orderBy, test.primaryKey, test.settings, columns)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// An entry that does not read as `name = value` leaves the setting at the
// server's default, which is off. Measured on 26.3, the server reads the value
// in any case and quoted, and refuses the name in another case as an unknown
// setting.
func TestAllowsNullableKey_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		settings string
		want     bool
	}{
		{name: "empty", settings: "", want: false},
		{name: "one", settings: "allow_nullable_key = 1", want: true},
		{name: "the name in another case", settings: "ALLOW_NULLABLE_KEY = 1", want: false},
		{name: "true", settings: "allow_nullable_key = true", want: true},
		{name: "true in another case", settings: "allow_nullable_key = TRUE", want: true},
		{name: "quoted name", settings: "`allow_nullable_key` = 1", want: true},
		{name: "zero", settings: "allow_nullable_key = 0", want: false},
		{name: "a function value", settings: "allow_nullable_key = toUInt8(1)", want: false},
		{name: "after another setting", settings: "index_granularity = 8192, allow_nullable_key = 1", want: true},
		{name: "a leading zero", settings: "allow_nullable_key = 01", want: true},
		{name: "a sign", settings: "allow_nullable_key = +1", want: true},
		{name: "hexadecimal", settings: "allow_nullable_key = 0x1", want: true},
		{name: "hexadecimal zero", settings: "allow_nullable_key = 0x0", want: false},
		{name: "a decimal point", settings: "allow_nullable_key = 1.0", want: true},
		{name: "the stored decimal", settings: "allow_nullable_key = 1., index_granularity = 8192", want: true},
		{name: "a fraction", settings: "allow_nullable_key = 0.5", want: true},
		{name: "quoted one", settings: "allow_nullable_key = '1'", want: true},
		{name: "quoted true in capitals", settings: "allow_nullable_key = 'TRUE'", want: true},
		{name: "a quoted leading zero", settings: "allow_nullable_key = '01'", want: false},
		{name: "quoted yes", settings: "allow_nullable_key = 'yes'", want: false},
		{name: "the last of two entries on", settings: "allow_nullable_key = 0, allow_nullable_key = 1", want: true},
		{name: "the last of two entries off", settings: "allow_nullable_key = 1, allow_nullable_key = 0", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chkey.AllowsNullableKey(test.settings), qt.Equals, test.want)
		})
	}
}

// Nullability answers as the CREATE TABLE renderer writes each column, and
// names only the columns whose created nullability differs from the
// declaration.
func TestNullability_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		fields     []schemamodel.Field
		primaryKey []string
		orderBy    string
		settings   string
		want       map[string]bool
	}{
		{
			name:    "a nullable column under ifNull keeps its nullability",
			fields:  []schemamodel.Field{{Name: "id", Type: "Int32"}, {Name: "d", Type: "Date", Nullable: true}},
			orderBy: "(id, ifNull(d, toDate('1970-01-01')))",
			want:    make(map[string]bool),
		},
		{
			name:    "a nullable bare key column is NOT NULL",
			fields:  []schemamodel.Field{{Name: "id", Type: "Int32", Nullable: true}, {Name: "d", Type: "Date"}},
			orderBy: "(id, d)",
			want:    map[string]bool{"id": false},
		},
		{
			name:     "allow_nullable_key keeps a bare key column nullable",
			fields:   []schemamodel.Field{{Name: "id", Type: "Int32"}, {Name: "d", Type: "Date", Nullable: true}},
			orderBy:  "(id, d)",
			settings: "allow_nullable_key = 1",
			want:     make(map[string]bool),
		},
		{
			name: "a raw Nullable type holds NULL without null = true",
			fields: []schemamodel.Field{
				{Name: "id", Type: "Int32"},
				{Name: "d", Type: "Nullable(Date)", TypeRawSQL: true},
			},
			orderBy: "(id, ifNull(d, toDate('1970-01-01')))",
			want:    map[string]bool{"d": true},
		},
		{
			name: "a LowCardinality Nullable type holds NULL",
			fields: []schemamodel.Field{
				{Name: "id", Type: "Int32"},
				{Name: "s", Type: "LowCardinality(Nullable(String))", TypeRawSQL: true},
			},
			orderBy: "id",
			want:    map[string]bool{"s": true},
		},
		{
			name:    "a column-level primary key column is NOT NULL outside the key",
			fields:  []schemamodel.Field{{Name: "id", Type: "Int32", Nullable: true, Primary: true}, {Name: "d", Type: "Date"}},
			orderBy: "d",
			want:    map[string]bool{"id": false},
		},
		{
			// A composite key lowers as a table constraint, so its members are
			// not column-level primary, and only the key decides.
			name: "a composite key member under ifNull keeps its nullability",
			fields: []schemamodel.Field{
				{Name: "id", Type: "Int32", Primary: true},
				{Name: "d", Type: "Date", Nullable: true, Primary: true},
			},
			primaryKey: []string{"id", "d"},
			orderBy:    "(id, ifNull(d, toDate('1970-01-01')))",
			want:       make(map[string]bool),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declaration := schemacapture.TableDeclaration{
				Table:  schemamodel.Table{Name: "t", PrimaryKey: test.primaryKey},
				Fields: test.fields,
			}

			got := chkey.Nullability(declaration, test.orderBy, "", test.settings)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// A column is returned when its NULL can reach a key element: read on its
// own, inside a tuple, or through a function that passes NULL on. The
// argument of isNull, isNotNull and assumeNotNull absorbs NULL, and so does
// every argument of ifNull and coalesce but the last. Each row is a sorting
// key measured on 26.3 over Nullable columns d, n and m.
func TestNullableReadColumns_HappyPath(t *testing.T) {
	columns := []string{"id", "d", "n", "m"}
	tests := []struct {
		name     string
		clause   string
		settings string
		want     map[string]bool
	}{
		{name: "on its own, refused", clause: "id, d", want: map[string]bool{"id": true, "d": true}},
		{name: "a quoted name, refused", clause: "`d`", want: map[string]bool{"d": true}},
		{name: "a function, refused", clause: "id, toYYYYMM(d)", want: map[string]bool{"id": true, "d": true}},
		{name: "arithmetic, refused", clause: "n + 1", want: map[string]bool{"n": true}},
		{name: "a tuple element, refused", clause: "(d, n)", want: map[string]bool{"d": true, "n": true}},
		{name: "ifNull beside the column, refused", clause: "ifNull(n, 0) + n", want: map[string]bool{"n": true}},
		{name: "the last argument of ifNull, refused", clause: "ifNull(n, m)", want: map[string]bool{"m": true}},
		{name: "the last argument of ifNull inside a function, refused", clause: "ifNull(n, toInt32(m))", want: map[string]bool{"m": true}},
		{name: "ifNull, accepted", clause: "ifNull(n, 0) + 1", want: make(map[string]bool)},
		{name: "ifNull in another case, accepted", clause: "IFNULL(n, 0)", want: make(map[string]bool)},
		{name: "a function over ifNull, accepted", clause: "toYYYYMM(ifNull(d, toDate(0)))", want: make(map[string]bool)},
		{name: "coalesce, accepted", clause: "coalesce(n, m, 0)", want: make(map[string]bool)},
		{name: "isNull, accepted", clause: "isNull(d)", want: make(map[string]bool)},
		{name: "isNotNull, accepted", clause: "isNotNull(d)", want: make(map[string]bool)},
		{name: "assumeNotNull, accepted", clause: "assumeNotNull(d)", want: make(map[string]bool)},
		{name: "allow_nullable_key, accepted", clause: "id, d", settings: "allow_nullable_key = 1", want: make(map[string]bool)},
		{name: "a column nested in an absorbed argument", clause: "ifNull(toInt32(m) + n, 0)", want: make(map[string]bool)},
		{name: "a call with no arguments", clause: "ifNull(), coalesce()", want: make(map[string]bool)},
		{name: "IS NULL, accepted", clause: "id, d IS NULL", want: map[string]bool{"id": true}},
		{name: "IS NOT NULL, accepted", clause: "d is not null", want: make(map[string]bool)},
		{name: "IS NULL after a call, accepted", clause: "toYYYYMM(d) IS NULL", want: make(map[string]bool)},
		{name: "IS NULL after a group, accepted", clause: "(n + m) IS NOT NULL", want: make(map[string]bool)},
		{name: "IS DISTINCT FROM beside a column, accepted", clause: "n, m IS DISTINCT FROM 1", want: map[string]bool{"n": true}},
		{name: "IS NOT DISTINCT FROM, accepted", clause: "n IS NOT DISTINCT FROM 1", want: make(map[string]bool)},
		{name: "the condition of if, accepted", clause: "if(n > 0, 1, 0)", want: make(map[string]bool)},
		{name: "a branch of if, refused", clause: "if(n > 0, n, 0)", want: map[string]bool{"n": true}},
		{name: "the else of if, refused", clause: "if(id > 0, 1, n)", want: map[string]bool{"n": true}},
		{name: "the conditions of multiIf, accepted", clause: "multiIf(n > 0, 1, m = 1, 2, 0)", want: make(map[string]bool)},
		{name: "a result of multiIf, refused", clause: "multiIf(n > 0, n, 0)", want: map[string]bool{"n": true}},
		{name: "the else of multiIf, refused", clause: "multiIf(n > 0, 1, n)", want: map[string]bool{"n": true}},
		{name: "a CASE condition, accepted", clause: "CASE WHEN n > 0 THEN 1 ELSE 0 END", want: make(map[string]bool)},
		{name: "a CASE result, refused", clause: "CASE WHEN n > 0 THEN n ELSE 0 END", want: map[string]bool{"n": true}},
		{name: "a CASE operand, accepted", clause: "CASE n WHEN 1 THEN 1 ELSE 0 END", want: make(map[string]bool)},
		{name: "a CASE WHEN value, accepted", clause: "case id when n then 1 else 0 end", want: make(map[string]bool)},
		{name: "a CASE else, refused", clause: "CASE id WHEN 1 THEN 1 ELSE m END", want: map[string]bool{"m": true}},
		{name: "a CASE inside a CASE result, refused", clause: "CASE WHEN n > 0 THEN CASE WHEN m > 0 THEN 1 ELSE n END END", want: map[string]bool{"n": true}},
		{name: "the operand of caseWithExpression, accepted", clause: "caseWithExpression(n, m, 1, 0)", want: make(map[string]bool)},
		{name: "a result of caseWithExpression, refused", clause: "caseWithExpression(id, 1, n, 0)", want: map[string]bool{"n": true}},
		{name: "a cast AS a type without NULL, accepted", clause: "CAST(n AS Int32)", want: make(map[string]bool)},
		{name: "a cast to a string type without NULL, accepted", clause: "CAST(n, 'Int32')", want: make(map[string]bool)},
		{name: "a cast to a Nullable type, its operand left out", clause: "CAST(n AS Nullable(Int32))", want: make(map[string]bool)},
		{name: "a cast operator, accepted", clause: "n::Int32", want: make(map[string]bool)},
		{name: "a cast operator over a group, accepted", clause: "(n + 1)::Int32", want: make(map[string]bool)},
		{name: "a cast operator beside a column, refused", clause: "n::Int32 + m", want: map[string]bool{"m": true}},
		{name: "a cast operator and IS NULL, accepted", clause: "n::Nullable(Int32) IS NULL", want: make(map[string]bool)},
		{name: "isNotDistinctFrom, accepted", clause: "isNotDistinctFrom(n, 1)", want: make(map[string]bool)},
		{name: "isDistinctFrom, accepted", clause: "isDistinctFrom(n, m)", want: make(map[string]bool)},
		{name: "a NULL-safe comparison, accepted", clause: "n <=> 1", want: make(map[string]bool)},
		{name: "a NULL-safe comparison of a sum, accepted", clause: "id + n <=> 1", want: make(map[string]bool)},
		{name: "a NULL-safe comparison and a column, refused", clause: "(n <=> 1) AND m", want: map[string]bool{"m": true}},
		{name: "a NULL-safe comparison joined by AND, refused", clause: "n <=> 1 AND m", want: map[string]bool{"m": true}},
		{name: "a NULL-safe comparison joined by OR, accepted", clause: "m OR n IS NOT DISTINCT FROM 1", want: map[string]bool{"m": true}},
		{name: "a NULL-safe comparison in a CASE result, accepted", clause: "CASE WHEN id > 0 THEN n <=> 1 ELSE m END", want: map[string]bool{"m": true}},
		{name: "has, accepted", clause: "has([1], n)", want: make(map[string]bool)},
		{name: "isZeroOrNull, accepted", clause: "isZeroOrNull(n)", want: make(map[string]bool)},
		{name: "a comparison, refused", clause: "n = 1", want: map[string]bool{"n": true}},
		{name: "IN, refused", clause: "n IN (1, 2)", want: map[string]bool{"n": true}},
		{name: "AND, refused", clause: "n AND 1", want: map[string]bool{"n": true}},
		{name: "a call of tuple, refused", clause: "tuple(n, 1)", want: map[string]bool{"n": true}},
		{name: "an array literal, refused", clause: "[n]", want: map[string]bool{"n": true}},
		{name: "<=> under a comparison, refused", clause: "n <=> 0 = m", want: map[string]bool{"m": true}},
		{name: "a comparison under IS NOT DISTINCT FROM, accepted", clause: "n IS NOT DISTINCT FROM 0 = m", want: make(map[string]bool)},
		{name: "a comparison under <=>, accepted", clause: "n = 0 <=> m", want: make(map[string]bool)},
		{name: "IS NULL over a sum, accepted", clause: "n + 1 IS NULL", want: make(map[string]bool)},
		{name: "IS NULL under a comparison, refused", clause: "n IS NULL = m", want: map[string]bool{"m": true}},
		{name: "NOT over <=>, accepted", clause: "NOT n <=> m", want: make(map[string]bool)},
		{name: "<=> as the condition of a ternary, refused", clause: "n <=> 0 ? m : 0", want: map[string]bool{"m": true}},
		{name: "IS NULL as the condition of a ternary, refused", clause: "n IS NULL ? m : 0", want: map[string]bool{"m": true}},
		{name: "OR as the condition of a ternary, accepted", clause: "n OR m ? 1 : 0", want: make(map[string]bool)},
		{name: "the else of a ternary, refused", clause: "id > 0 ? 1 : n", want: map[string]bool{"n": true}},
		{name: "a cast operator in a ternary branch, accepted", clause: "id > 0 ? n::Int32 : 0", want: make(map[string]bool)},
		{name: "a ternary in a ternary branch, accepted", clause: "id > 0 ? 1 : (n > 0 ? 1 : 0)", want: make(map[string]bool)},
		{name: "<=> as a ternary branch, accepted", clause: "id > 0 ? n <=> 1 : 0", want: make(map[string]bool)},
		{name: "<=> as an operand of BETWEEN, refused", clause: "n <=> 1 BETWEEN m AND 2", want: map[string]bool{"m": true}},
		{name: "BETWEEN under IS NULL, accepted", clause: "n BETWEEN 1 AND m IS NULL", want: make(map[string]bool)},
		{name: "BETWEEN, refused", clause: "n BETWEEN 1 AND 2", want: map[string]bool{"n": true}},
		{name: "AND after BETWEEN, refused", clause: "id BETWEEN 1 AND 2 AND m", want: map[string]bool{"id": true, "m": true}},
		{name: "IN under a comparison, refused", clause: "id IN (1, 2) = n", want: map[string]bool{"id": true, "n": true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := chkey.NullableReadColumns(test.clause, test.settings, columns)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// A key element that introduces NULL itself is Nullable whatever the columns
// it reads. Each row is a sorting key over an Int32 column k measured on 26.3:
// the server refuses the elements whose source the row names and accepts the
// rest.
func TestNullSources_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		clause   string
		settings string
		want     []string
	}{
		{name: "nullIf, refused", clause: "id, nullIf(k, 0)", want: []string{"nullIf"}},
		{name: "toNullable, refused", clause: "toNullable(k)", want: []string{"toNullable"}},
		{name: "an OrNull conversion, refused", clause: "toInt32OrNull(toString(k))", want: []string{"toInt32OrNull"}},
		{name: "accurateCastOrNull, refused", clause: "accurateCastOrNull(k, 'Int8')", want: []string{"accurateCastOrNull"}},
		{name: "CAST AS Nullable, refused", clause: "CAST(k AS Nullable(Int32))", want: []string{"Nullable(Int32)"}},
		{name: "CAST to a Nullable string type, refused", clause: "CAST(k, 'Nullable(Int32)')", want: []string{"Nullable(Int32)"}},
		{name: "a cast operator to Nullable, refused", clause: "k::Nullable(Int32)", want: []string{"Nullable(Int32)"}},
		{name: "a cast to an array that holds NULL, refused", clause: "CAST(k, 'Array(Nullable(Int32))')", want: []string{"Array(Nullable(Int32))"}},
		{name: "NULL in a CASE result, refused", clause: "CASE WHEN k > 0 THEN k ELSE NULL END", want: []string{"NULL"}},
		{name: "a cast operator to Nullable under IS NULL, accepted", clause: "k::Nullable(Int32) IS NULL"},
		{name: "NULL in a CASE condition, accepted", clause: "CASE WHEN k IS NULL THEN 1 ELSE 0 END"},
		{name: "NULL in a branch, refused", clause: "if(k > 0, k, NULL)", want: []string{"NULL"}},
		{name: "NULL in a multiIf branch, refused", clause: "multiIf(k > 0, k, NULL)", want: []string{"NULL"}},
		{name: "a bare NULL, refused", clause: "id, NULL", want: []string{"NULL"}},
		{name: "nullIf under ifNull, accepted", clause: "ifNull(nullIf(k, 0), 0)"},
		{name: "nullIf under IS NULL, accepted", clause: "nullIf(k, 0) IS NULL"},
		{name: "an OrZero conversion, accepted", clause: "toInt32OrZero(toString(k))"},
		{name: "a cast to a type without NULL, accepted", clause: "CAST(k AS Int64)"},
		{name: "NULL in a string, accepted", clause: "concat(toString(k), 'NULL')"},
		{name: "allow_nullable_key, accepted", clause: "nullIf(k, 0)", settings: "allow_nullable_key = 1"},
		{name: "accurateCast to a Nullable type, refused", clause: "accurateCast(k, 'Nullable(Int32)')", want: []string{"Nullable(Int32)"}},
		{name: "JSONExtract to a Nullable type, refused", clause: "JSONExtract(s, 'Nullable(Int32)')", want: []string{"Nullable(Int32)"}},
		{name: "JSONExtract to a type without NULL, accepted", clause: "JSONExtract(s, 'Int32')"},
		{name: "a NULL-safe comparison as the condition of a ternary, refused", clause: "k <=> 0 ? NULL : 0", want: []string{"NULL"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := chkey.NullSources(test.clause, test.settings)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// A MergeTree table depends on the server's default for allow_nullable_key
// where it states no value of its own and its key holds an element that can be
// NULL: a Nullable column as an element, read under a function that passes its
// NULL, a function that introduces NULL, or an array that holds NULL. One
// whose key absorbs NULL, holds no Nullable column, or that states the setting
// either way does not.
func TestDependsOnServerNullableKey(t *testing.T) {
	types := map[string]string{"id": "Int32", "d": "Nullable(Date)", "n": "Nullable(Int32)", "arr": "Array(Nullable(Int32))"}
	tests := []struct {
		name, settings, orderBy string
		want                    bool
	}{
		{name: "an array that holds NULL as an element", settings: "index_granularity = 8192", orderBy: "id, arr", want: true},
		{name: "the length of an array that holds NULL", settings: "index_granularity = 8192", orderBy: "id, length(arr)", want: false},
		{name: "a Nullable column as an element", settings: "index_granularity = 8192", orderBy: "id, d", want: true},
		{name: "a Nullable column under a function", settings: "index_granularity = 8192", orderBy: "id, toYYYYMM(d)", want: true},
		{name: "an element that introduces NULL", settings: "index_granularity = 8192", orderBy: "id, nullIf(id, 0)", want: true},
		{name: "no setting at all", orderBy: "id, d", want: true},
		{name: "NULL absorbed", settings: "index_granularity = 8192", orderBy: "id, ifNull(n, 0)", want: false},
		{name: "no Nullable column in the key", settings: "index_granularity = 8192", orderBy: "id", want: false},
		{name: "the table states it on", settings: "allow_nullable_key = 1", orderBy: "id, d", want: false},
		{name: "the table states it off", settings: "allow_nullable_key = 0", orderBy: "id, d", want: false},
		{name: "an element of an array in a sum", settings: "index_granularity = 8192", orderBy: "id, arr[1] + 1", want: true},
		{name: "a NULL-safe comparison under a comparison", settings: "index_granularity = 8192", orderBy: "id, n <=> 0 = n", want: true},
		{name: "a comparison under IS NOT DISTINCT FROM", settings: "index_granularity = 8192", orderBy: "id, n IS NOT DISTINCT FROM 0 = n", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := chkey.DependsOnServerNullableKey(test.settings, test.orderBy, types)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// The setting is appended after the ones the table states, and stands alone
// where the table states none.
func TestWithNullableKey(t *testing.T) {
	tests := []struct{ name, settings, want string }{
		{name: "after other settings", settings: "index_granularity = 8192", want: "index_granularity = 8192, allow_nullable_key = 1"},
		{name: "no other setting", settings: "", want: "allow_nullable_key = 1"},
		{name: "blank settings", settings: "  ", want: "allow_nullable_key = 1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chkey.WithNullableKey(test.settings), qt.Equals, test.want)
		})
	}
}

// A key element whose value holds NULL inside an array, a map or a tuple is
// refused like a Nullable one, and so is an element taken out of a column
// where the element holds NULL. Each row is a sorting key measured on 26.3:
// the server refuses the elements the row names and accepts the rest.
func TestElementNullSources_HappyPath(t *testing.T) {
	types := map[string]string{
		"id": "Int32", "n": "Nullable(Int32)", "arr": "Array(Nullable(Int32))", "ints": "Array(Int32)",
		"t": "Tuple(a Nullable(Int32), b Int32)", "m": "Map(String, Nullable(Int32))", "an": "Array(Array(Nullable(Int8)))",
	}
	tests := []struct {
		name     string
		clause   string
		settings string
		want     []string
	}{
		{name: "an array that holds NULL, refused", clause: "id, arr", want: []string{"arr"}},
		{name: "an element of it, refused", clause: "(id, arr[1])", want: []string{"arr[1]"}},
		{name: "an element read by arrayElement, refused", clause: "arrayElement(arr, 1)", want: []string{"arrayElement(arr, 1)"}},
		{name: "its length, accepted", clause: "length(arr)"},
		{name: "has over it, accepted", clause: "has(arr, 1)"},
		{name: "a tuple that holds NULL, refused", clause: "t", want: []string{"t"}},
		{name: "its Nullable element by position, refused", clause: "t.1", want: []string{"t.1"}},
		{name: "its Nullable element by name, refused", clause: "t.a", want: []string{"t.a"}},
		{name: "its Nullable element read by tupleElement, refused", clause: "tupleElement(t, 1)", want: []string{"tupleElement(t, 1)"}},
		{name: "its other element, accepted", clause: "t.2, t.b, tupleElement(t, 'b')"},
		{name: "a map that holds NULL, refused", clause: "m", want: []string{"m"}},
		{name: "a value of it, refused", clause: "m['k']", want: []string{"m['k']"}},
		{name: "its length, accepted too", clause: "length(m)"},
		{name: "arrays of arrays, refused", clause: "an, an[1], an[1][2]", want: []string{"an", "an[1]", "an[1][2]"}},
		{name: "an element in descending order, refused", clause: "arr[1] DESC", want: []string{"arr[1]"}},
		{name: "an array that holds no NULL, accepted", clause: "ints, ints[1]"},
		{name: "a Nullable column alone, left to the key element rule", clause: "n"},
		{name: "allow_nullable_key, accepted", clause: "arr", settings: "allow_nullable_key = 1"},
		{name: "an element in a sum, refused", clause: "arr[1] + 1", want: []string{"arr[1]"}},
		{name: "an element negated, refused", clause: "-arr[1]", want: []string{"arr[1]"}},
		{name: "an element under toString, refused", clause: "toString(arr[1])", want: []string{"arr[1]"}},
		{name: "a tuple element in a sum, refused", clause: "t.1 + 0", want: []string{"t.1"}},
		{name: "a map value in a sum, refused", clause: "m['k'] + 1", want: []string{"m['k']"}},
		{name: "an array a function returns sorted, refused", clause: "arraySort(arr)", want: []string{"arr"}},
		{name: "the values of a map, refused", clause: "mapValues(m)", want: []string{"m"}},
		{name: "an element under ifNull, accepted", clause: "ifNull(arr[1], 0), ifNull(m['k'], 0)"},
		{name: "an element under isNull, accepted", clause: "isNull(arr[1])"},
		{name: "an element under <=>, accepted", clause: "arr[1] <=> 0"},
		{name: "functions that return no value holding the NULL, accepted", clause: "toString(arr), empty(arr), notEmpty(arr), indexOf(arr, 1), countEqual(arr, 1), hasAny(arr, [1]), arrayStringConcat(arr), toString(t), mapKeys(m)"},
		{name: "the length of a sorted array, accepted", clause: "length(arraySort(arr))"},
		{name: "an array after its length, refused", clause: "length(arr), arr", want: []string{"arr"}},
		{name: "hashes over values that hold NULL, accepted", clause: "cityHash64(arr), sipHash64(m), cityHash64(t), cityHash64(id, arr), xxh3(arr), halfMD5(arr)"},
		{name: "arrayUniq and arrayDistinct, accepted", clause: "arrayUniq(arr), arrayDistinct(arr)"},
		{name: "an array function that keeps the NULL, refused", clause: "arrayCompact(arr)", want: []string{"arr"}},
		{name: "an element as a subscript, refused", clause: "ints[arr[1]]", want: []string{"arr[1]"}},
		{name: "an element as the index of arrayElement, refused", clause: "arrayElement(ints, arr[1])", want: []string{"arr[1]"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := chkey.ElementNullSources(test.clause, test.settings, types)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
