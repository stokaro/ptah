package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

func TestNamesOwnType(t *testing.T) {
	tests := []struct {
		dialect  string
		typeName string
		want     bool
	}{
		{dialect: platform.ClickHouse, typeName: "JSON", want: true},
		{dialect: platform.ClickHouse, typeName: " json ( a UInt32 ) ", want: true},
		{dialect: platform.ClickHouse, typeName: "Time", want: true},
		{dialect: platform.ClickHouse, typeName: "Time(3)", want: true},
		{dialect: platform.ClickHouse, typeName: "JSONB", want: false},
		{dialect: platform.ClickHouse, typeName: "DATETIME", want: false},
		{dialect: platform.ClickHouse, typeName: "Array(JSON)", want: false},
		{dialect: platform.ClickHouse, typeName: "", want: false},
		{dialect: platform.MySQL, typeName: "JSON", want: false},
		{dialect: platform.SQLServer, typeName: "TIME", want: false},
		{dialect: "", typeName: "JSON", want: false},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.typeName, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemaprep.NamesOwnType(test.dialect, test.typeName), qt.Equals, test.want)
		})
	}
}

// A type override replaces the declared type and the marks that described its
// text. The new type is kept verbatim only under a name of the target's own.
func TestEffectiveFieldForPlatform_ATypeOverrideDecidesTheMarks(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		declared schemamodel.Field
		override string
		verbatim bool
	}{
		{name: "ClickHouse's own JSON", dialect: platform.ClickHouse, declared: schemamodel.Field{Type: "JSONB"}, override: "JSON", verbatim: true},
		{name: "ClickHouse's own JSON over the portable one", dialect: platform.ClickHouse, declared: schemamodel.Field{Type: "JSON"}, override: "JSON", verbatim: true},
		{name: "a portable name", dialect: platform.ClickHouse, declared: schemamodel.Field{Type: "TEXT"}, override: "DATETIME"},
		{name: "a portable name over sql()", dialect: platform.SQLServer, declared: schemamodel.Field{Type: "TEXT", TypeRawSQL: true}, override: "VARCHAR"},
		{name: "a portable name over a catalog type", dialect: platform.SQLServer, declared: schemamodel.Field{Type: "TEXT", TypeIsDeclaredText: true}, override: "VARCHAR"},
		{name: "JSON where it is no name of the engine's own", dialect: platform.MySQL, declared: schemamodel.Field{Type: "TEXT"}, override: "JSON"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.declared.Overrides = map[string]map[string]string{test.dialect: {"type": test.override}}

			got := schemaprep.EffectiveFieldForPlatform(test.declared, test.dialect)

			c.Assert(got.Type, qt.Equals, test.override)
			c.Assert(got.TypeRawSQL, qt.IsFalse)
			c.Assert(got.TypeIsDeclaredText, qt.Equals, test.verbatim)
		})
	}
}

// FieldsWithOverrides applies the overrides and leaves the portable type map to
// the renderer, for the dialect that is asked about alone. Applying it twice
// changes nothing, since a compared field goes to the renderer with its
// overrides.
func TestFieldsWithOverrides(t *testing.T) {
	c := qt.New(t)
	fields := []schemamodel.Field{
		{Name: "plain", Type: "SERIAL"},
		{
			Name: "overridden", Type: "TEXT", Check: "a", CheckName: "b", Comment: "c", Collate: "d", Default: "e", DefaultSet: true,
			Overrides: map[string]map[string]string{"mysql": {
				"type": "INTEGER", "check": "A", "check_name": "B", "comment": "C", "collate": "D", "default_expr": "E",
			}},
		},
	}

	got := schemaprep.FieldsWithOverrides(fields, platform.MySQL)

	want := schemamodel.Field{
		Name: "overridden", Type: "INTEGER", Check: "A", CheckName: "B", Comment: "C", Collate: "D", DefaultExpr: "E",
		Overrides: fields[1].Overrides,
	}
	c.Assert(got, qt.DeepEquals, []schemamodel.Field{fields[0], want})
	c.Assert(schemaprep.FieldsWithOverrides(got, platform.MySQL), qt.DeepEquals, got)
	c.Assert(schemaprep.EffectiveFieldForPlatform(got[1], platform.MySQL), qt.DeepEquals, want)
	c.Assert(fields[1].Type, qt.Equals, "TEXT")
	c.Assert(schemaprep.FieldsWithOverrides(fields, platform.Postgres), qt.DeepEquals, fields)
}
