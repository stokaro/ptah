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
		{name: "IS beside a column, refused", clause: "n, m IS DISTINCT FROM 1", want: map[string]bool{"n": true, "m": true}},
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
		{name: "CAST AS Nullable, refused", clause: "CAST(k AS Nullable(Int32))", want: []string{"Nullable"}},
		{name: "CAST to a Nullable string type, refused", clause: "CAST(k, 'Nullable(Int32)')", want: []string{"'Nullable(Int32)'"}},
		{name: "a cast operator to Nullable, refused", clause: "k::Nullable(Int32)", want: []string{"Nullable"}},
		{name: "NULL in a branch, refused", clause: "if(k > 0, k, NULL)", want: []string{"NULL"}},
		{name: "NULL in a multiIf branch, refused", clause: "multiIf(k > 0, k, NULL)", want: []string{"NULL"}},
		{name: "a bare NULL, refused", clause: "id, NULL", want: []string{"NULL"}},
		{name: "nullIf under ifNull, accepted", clause: "ifNull(nullIf(k, 0), 0)"},
		{name: "nullIf under IS NULL, accepted", clause: "nullIf(k, 0) IS NULL"},
		{name: "an OrZero conversion, accepted", clause: "toInt32OrZero(toString(k))"},
		{name: "a cast to a type without NULL, accepted", clause: "CAST(k AS Int64)"},
		{name: "NULL in a string, accepted", clause: "concat(toString(k), 'NULL')"},
		{name: "allow_nullable_key, accepted", clause: "nullIf(k, 0)", settings: "allow_nullable_key = 1"},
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
// NULL, or a function that introduces NULL. One whose key absorbs NULL, holds
// no Nullable column, or that states the setting either way does not.
func TestDependsOnServerNullableKey(t *testing.T) {
	nullable := map[string]bool{"id": false, "d": true, "n": true}
	tests := []struct {
		name, settings, orderBy string
		want                    bool
	}{
		{name: "a Nullable column as an element", settings: "index_granularity = 8192", orderBy: "id, d", want: true},
		{name: "a Nullable column under a function", settings: "index_granularity = 8192", orderBy: "id, toYYYYMM(d)", want: true},
		{name: "an element that introduces NULL", settings: "index_granularity = 8192", orderBy: "id, nullIf(id, 0)", want: true},
		{name: "no setting at all", orderBy: "id, d", want: true},
		{name: "NULL absorbed", settings: "index_granularity = 8192", orderBy: "id, ifNull(n, 0)", want: false},
		{name: "no Nullable column in the key", settings: "index_granularity = 8192", orderBy: "id", want: false},
		{name: "the table states it on", settings: "allow_nullable_key = 1", orderBy: "id, d", want: false},
		{name: "the table states it off", settings: "allow_nullable_key = 0", orderBy: "id, d", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := chkey.DependsOnServerNullableKey(test.settings, test.orderBy, nullable)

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
