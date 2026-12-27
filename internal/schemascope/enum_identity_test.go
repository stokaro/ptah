package schemascope_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/internal/schemascope"
)

// scopedEnumSchema declares one enum of the given name and one qualified table
// whose column is typed with it. The table carries schema="public" on purpose:
// scoping an unqualified table with --schema refuses for either spelling, so a
// fixture without the qualifier coincides instead of discriminating.
func scopedEnumSchema(enumName string) *schemamodel.Database {
	return &schemamodel.Database{
		Enums:  []schemamodel.Enum{{Name: enumName, Values: []string{"active", "archived"}}},
		Tables: []schemamodel.Table{{StructName: "User", Schema: "public", Name: "users"}},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "BIGINT", Primary: true},
			{StructName: "User", Name: "s", Type: enumName},
		},
	}
}

// TestFilterGeneratedWithDefaultSchema_KeepsAnEnumWhateverItIsCalled pins that a
// scoped desired schema keeps the enum a kept column references.
//
// A scope that keeps only types spelled "enum_*" drops an enum called
// "status_kind" while the column that names it stays. The CREATE TYPE is then
// never emitted and the run stops, rather than merely under-generating:
//
//	ptah schema test --root-dir . --dir tests --schema public --db-url postgres://...
//	error: apply desired schema: ERROR: type "status_kind" does not exist
//	(SQLSTATE 42704)   TRUE_EXIT=2
//
// The two rows are the discriminating pair: identical schemas whose enum names
// differ only by the historical prefix (stokaro/ptah#931 item 1).
func TestFilterGeneratedWithDefaultSchema_KeepsAnEnumWhateverItIsCalled(t *testing.T) {
	tests := []struct {
		name string
		enum string
	}{
		{name: "no prefix", enum: "status_kind"},
		{name: "historical prefix", enum: "enum_status"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := schemascope.FilterGeneratedWithDefaultSchema(t.Context(), selectext.None(), scopedEnumSchema(test.enum), []string{"public"}, "public")
			c.Assert(err, qt.IsNil)

			c.Assert(got.Enums, qt.HasLen, 1)
			c.Assert(got.Enums[0].Name, qt.Equals, test.enum)
		})
	}
}

// TestFilterGeneratedWithDefaultSchema_KeepsAnEnumInEverySpelling pins that the
// scope reads the name a kept column or routine writes rather than its text: an
// array, a schema or quotes name the same enum, and a routine needs its type as
// a column does.
func TestFilterGeneratedWithDefaultSchema_KeepsAnEnumInEverySpelling(t *testing.T) {
	tests := []struct {
		name       string
		enum       string
		columnType string
		functions  []schemamodel.Function
	}{
		{name: "an array", enum: "mood", columnType: "mood[]"},
		{name: "a schema", enum: "mood", columnType: "public.mood"},
		{name: "quotes", enum: "Tag", columnType: `"Tag"`},
		{name: "a schema and quotes on an array", enum: "Tag", columnType: `"public"."Tag"[]`},
		{name: "a routine alone", enum: "lone", columnType: "text",
			functions: []schemamodel.Function{{Name: "public.f", Parameters: "x lone", Returns: "integer"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := scopedEnumSchema(test.enum)
			db.Fields[1].Type = test.columnType
			db.Functions = test.functions

			got, err := schemascope.FilterGeneratedWithDefaultSchema(t.Context(), selectext.None(), db, []string{"public"}, "public")

			c.Assert(err, qt.IsNil)
			c.Assert(got.Enums, qt.HasLen, 1)
			c.Assert(got.Enums[0].Name, qt.Equals, test.enum)
		})
	}
}

// A column can name the schema of its type, as one read from a database does
// beside a type of the same name in another schema. The name after the schema
// is the enum's.
func TestFilterGeneratedWithDefaultSchema_KeepsAnEnumAColumnNamesWithItsSchema(t *testing.T) {
	tests := []struct {
		name       string
		enumSchema string
	}{
		{name: "an enum of the default schema"},
		{name: "an enum that names the schema", enumSchema: "public"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := scopedEnumSchema("status_kind")
			db.Enums[0].Schema = test.enumSchema
			db.Fields[1].Type = "public.status_kind"

			got, err := schemascope.FilterGeneratedWithDefaultSchema(t.Context(), selectext.None(), db, []string{"public"}, "public")

			c.Assert(err, qt.IsNil)
			c.Assert(got.Enums, qt.HasLen, 1)
			c.Assert(got.Enums[0].Name, qt.Equals, "status_kind")
		})
	}
}

// TestFilterGeneratedWithDefaultSchema_DropsAnUnreferencedEnum is the inverse
// control. Without it, "keep every enum" would satisfy the test above while
// undoing the scoping this function exists to perform.
func TestFilterGeneratedWithDefaultSchema_DropsAnUnreferencedEnum(t *testing.T) {
	c := qt.New(t)

	db := scopedEnumSchema("status_kind")
	db.Enums = append(db.Enums, schemamodel.Enum{Name: "unused_kind", Values: []string{"a"}})

	got, err := schemascope.FilterGeneratedWithDefaultSchema(t.Context(), selectext.None(), db, []string{"public"}, "public")
	c.Assert(err, qt.IsNil)

	c.Assert(got.Enums, qt.HasLen, 1)
	c.Assert(got.Enums[0].Name, qt.Equals, "status_kind")
}
