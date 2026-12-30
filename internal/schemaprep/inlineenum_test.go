package schemaprep_test

import (
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/modelast"
	"ptah.run/internal/schemaprep"
)

// TestLowerInlineEnums covers what each dialect without standalone enums
// builds for an enum column, and that a column naming a declared enum by type
// lowers like one carrying its values inline.
func TestLowerInlineEnums(t *testing.T) {
	enums := []schemamodel.Enum{{Name: "status", Values: []string{"a", "b"}}}
	tests := []struct {
		name      string
		dialect   string
		field     schemamodel.Field
		wantDDL   string
		wantType  string
		wantCheck string
	}{
		{
			name: "mysql inline values", dialect: "mysql",
			field:    schemamodel.Field{Name: "s", Type: "ENUM", Enum: []string{"a", "it's"}},
			wantType: "enum('a','it''s')", wantDDL: "ENUM('a', 'it''s')",
		},
		{
			name: "mysql, a backslash, which escapes", dialect: "mysql",
			field:    schemamodel.Field{Name: "s", Type: "ENUM", Enum: []string{`e\f`, "it's"}},
			wantType: `enum('e\\f','it''s')`, wantDDL: `ENUM('e\\f', 'it''s')`,
		},
		{
			name: "sqlite, a backslash, which is a character", dialect: "sqlite",
			field:    schemamodel.Field{Name: "s", Type: "ENUM", Enum: []string{`e\f`}},
			wantType: "TEXT", wantCheck: `"s" IN ('e\f')`,
		},
		{
			name: "mariadb named enum", dialect: "mariadb",
			field:    schemamodel.Field{Name: "s", Type: "status"},
			wantType: "enum('a','b')", wantDDL: "ENUM('a', 'b')",
		},
		{
			name: "sqlite beside its own check", dialect: "sqlite",
			field:    schemamodel.Field{Name: "s", Type: "ENUM", Enum: []string{"a"}, Check: "s <> ''"},
			wantType: "TEXT", wantCheck: `(s <> '') AND "s" IN ('a')`,
		},
		{
			name: "sqlserver", dialect: "sqlserver",
			field:    schemamodel.Field{Name: "s]x", Type: "ENUM", Enum: []string{"a", "b"}},
			wantType: "NVARCHAR(255)", wantCheck: "[s]]x] IN ('a', 'b')",
		},
		{
			name: "oracle", dialect: "oracle",
			field:    schemamodel.Field{Name: "s", Type: "status"},
			wantType: "VARCHAR2(255)", wantCheck: "s IN ('a', 'b')",
		},
		{
			name: "clickhouse", dialect: "clickhouse",
			field:    schemamodel.Field{Name: "s", Type: "status"},
			wantType: "Enum8('a' = 1, 'b' = 2)",
		},
		{
			name: "a standalone-enum dialect", dialect: "postgres",
			field:    schemamodel.Field{Name: "s", Type: "status"},
			wantType: "status",
		},
		{
			name: "a column without values", dialect: "mysql",
			field:    schemamodel.Field{Name: "s", Type: "VARCHAR(8)"},
			wantType: "VARCHAR(8)",
		},
		{
			name: "values beside another type", dialect: "mysql",
			field:    schemamodel.Field{Name: "s", Type: "VARCHAR(8)", Enum: []string{"a"}},
			wantType: "VARCHAR(8)",
		},
		{
			name: "a lowered column", dialect: "sqlite",
			field:    schemamodel.Field{Name: "s", Type: "TEXT", Enum: []string{"a"}, Check: "s IN ('a')"},
			wantType: "TEXT", wantCheck: "s IN ('a')",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fields := []schemamodel.Field{test.field}

			lowered := schemaprep.LowerInlineEnums(fields, enums, test.dialect)

			c.Assert(lowered, qt.HasLen, 1)
			c.Assert(lowered[0].Type, qt.Equals, test.wantType)
			c.Assert(lowered[0].Check, qt.Equals, test.wantCheck)
			c.Assert(fields[0], qt.DeepEquals, test.field)

			rendered := modelast.FromField(test.field, enums, test.dialect)
			wantDDL := test.wantDDL
			if wantDDL == "" {
				wantDDL = test.wantType
			}
			c.Assert(rendered.Type, qt.Equals, wantDDL)
			c.Assert(rendered.Check, qt.Equals, test.wantCheck)
		})
	}
}

// TestLowerEnumColumns covers each form a target without a descriptor states,
// as an executable provider's engine does: the form decides the column, never
// a dialect name.
func TestLowerEnumColumns(t *testing.T) {
	enums := []schemamodel.Enum{{Name: "status", Values: []string{"a", "b"}}}
	tests := []struct {
		name      string
		form      schemaprep.EnumForm
		field     schemamodel.Field
		wantType  string
		wantCheck string
	}{
		{
			name: "a type that lists the values", form: schemaprep.EnumForm{Style: descriptor.EnumColumnType},
			field:    schemamodel.Field{Name: "kind", Type: "ENUM", Enum: []string{"a", "it's"}},
			wantType: "enum('a','it''s')",
		},
		{
			name: "a text column under a CHECK", form: schemaprep.EnumForm{Style: descriptor.EnumCheck, CheckType: "TEXT"},
			field:    schemamodel.Field{Name: "kind", Type: "status"},
			wantType: "TEXT", wantCheck: "kind IN ('a', 'b')",
		},
		{
			name: "a CHECK beside the column's own", form: schemaprep.EnumForm{Style: descriptor.EnumCheck, CheckType: "TEXT"},
			field:    schemamodel.Field{Name: "kind", Type: "ENUM", Enum: []string{"a"}, Check: "kind <> ''"},
			wantType: "TEXT", wantCheck: "(kind <> '') AND kind IN ('a')",
		},
		{
			name: "a CHECK that spells the column", form: schemaprep.EnumForm{Style: descriptor.EnumCheck, CheckType: "TEXT",
				CheckColumn: strconv.Quote},
			field:    schemamodel.Field{Name: "kind", Type: "status"},
			wantType: "TEXT", wantCheck: `"kind" IN ('a', 'b')`,
		},
		{
			name: "no form", form: schemaprep.EnumForm{},
			field:    schemamodel.Field{Name: "kind", Type: "status"},
			wantType: "status",
		},
		{
			name: "a lowered column", form: schemaprep.EnumForm{Style: descriptor.EnumCheck, CheckType: "TEXT"},
			field:    schemamodel.Field{Name: "kind", Type: "TEXT", Enum: []string{"a"}, Check: "kind IN ('a')"},
			wantType: "TEXT", wantCheck: "kind IN ('a')",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fields := []schemamodel.Field{test.field}

			lowered := schemaprep.LowerEnumColumns(fields, enums, test.form)

			c.Assert(lowered, qt.HasLen, 1)
			c.Assert(lowered[0].Type, qt.Equals, test.wantType)
			c.Assert(lowered[0].Check, qt.Equals, test.wantCheck)
			c.Assert(fields[0], qt.DeepEquals, test.field)
		})
	}
}

// TestInlineEnumValues covers which columns an inline-enum dialect builds as
// enums, and from which values. The renderer and LowerInlineEnums both ask it,
// so a column the one builds is the column the other describes.
func TestInlineEnumValues(t *testing.T) {
	enums := []schemamodel.Enum{{Name: "status", Values: []string{"a", "b"}}}
	tests := []struct {
		name    string
		dialect string
		field   schemamodel.Field
		want    []string
	}{
		{
			name: "values on the column", dialect: "mysql",
			field: schemamodel.Field{Name: "s", Type: "ENUM", Enum: []string{"draft", "live"}},
			want:  []string{"draft", "live"},
		},
		{
			name: "a declared enum named by type", dialect: "sqlite",
			field: schemamodel.Field{Name: "s", Type: "status"},
			want:  []string{"a", "b"},
		},
		{
			name: "values on the column beside a declared enum", dialect: "oracle",
			field: schemamodel.Field{Name: "s", Type: "status", Enum: []string{"c"}},
			want:  []string{"a", "b"},
		},
		{
			name: "a standalone-enum dialect", dialect: "postgres",
			field: schemamodel.Field{Name: "s", Type: "ENUM", Enum: []string{"draft", "live"}},
			want:  nil,
		},
		{
			name: "a column without values", dialect: "mariadb",
			field: schemamodel.Field{Name: "s", Type: "VARCHAR(8)"},
			want:  nil,
		},
		{
			name: "values beside another type", dialect: "mysql",
			field: schemamodel.Field{Name: "s", Type: "VARCHAR(8)", Enum: []string{"a"}},
			want:  nil,
		},
		{
			name: "a lowered column", dialect: "mysql",
			field: schemamodel.Field{Name: "s", Type: "enum('draft','live')", Enum: []string{"draft", "live"}},
			want:  nil,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			values := schemaprep.InlineEnumValues(test.field, enums, test.dialect)

			c.Assert(values, qt.DeepEquals, test.want)
		})
	}
}

// TestEnumColumnValues covers which columns are enum columns on any target,
// with which values, and whether the column names a declared enum. A column
// with values and no declaration is the shape a target without inline enums
// refuses.
func TestEnumColumnValues(t *testing.T) {
	enums := []schemamodel.Enum{{Name: "status", Values: []string{"a", "b"}}}
	tests := []struct {
		name         string
		field        schemamodel.Field
		wantValues   []string
		wantDeclared bool
	}{
		{
			name:       "values on a column typed ENUM",
			field:      schemamodel.Field{Name: "s", Type: "ENUM", Enum: []string{"draft", "live"}},
			wantValues: []string{"draft", "live"},
		},
		{
			name:       "values on a column typed enum in lower case",
			field:      schemamodel.Field{Name: "s", Type: "enum", Enum: []string{"draft"}},
			wantValues: []string{"draft"},
		},
		{
			name:         "a declared enum named by type",
			field:        schemamodel.Field{Name: "s", Type: "status"},
			wantValues:   []string{"a", "b"},
			wantDeclared: true,
		},
		{
			name:         "values on the column beside a declared enum",
			field:        schemamodel.Field{Name: "s", Type: "status", Enum: []string{"c"}},
			wantValues:   []string{"a", "b"},
			wantDeclared: true,
		},
		{
			name:  "a column typed ENUM without values",
			field: schemamodel.Field{Name: "s", Type: "ENUM"},
		},
		{
			name:  "values beside another type",
			field: schemamodel.Field{Name: "s", Type: "VARCHAR(8)", Enum: []string{"a"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			values, declared := schemaprep.EnumColumnValues(test.field, enums)

			c.Assert(values, qt.DeepEquals, test.wantValues)
			c.Assert(declared, qt.Equals, test.wantDeclared)
		})
	}
}

// TestClickHouseEnumType pins the column type a ClickHouse enum is built as,
// which has to be what the server reports for the column: values numbered
// from 1 in declaration order, with a quote and a backslash escaped.
func TestClickHouseEnumType(t *testing.T) {
	tests := []struct {
		name   string
		values []string
		want   string
	}{
		{name: "two values", values: []string{"draft", "live"}, want: "Enum8('draft' = 1, 'live' = 2)"},
		{name: "a quote and a backslash", values: []string{"it's", `a\b`}, want: `Enum8('it\'s' = 1, 'a\\b' = 2)`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(schemaprep.ClickHouseEnumType(test.values), qt.Equals, test.want)
		})
	}
}

// TestClickHouseEnumType_Width pins Enum16 from the 128th value, which an Enum8
// cannot number.
func TestClickHouseEnumType_Width(t *testing.T) {
	values := make([]string, 128)
	for i := range values {
		values[i] = strconv.Itoa(i)
	}
	tests := []struct {
		name  string
		count int
		want  string
	}{
		{name: "127 values", count: 127, want: `Enum8\('0' = 1, .*, '126' = 127\)`},
		{name: "128 values", count: 128, want: `Enum16\('0' = 1, .*, '127' = 128\)`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(schemaprep.ClickHouseEnumType(values[:test.count]), qt.Matches, test.want)
		})
	}
}
