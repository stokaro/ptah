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
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := chkey.NullableReadColumns(test.clause, test.settings, columns)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
