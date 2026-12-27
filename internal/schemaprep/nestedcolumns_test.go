package schemaprep_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

// nestedSchema declares the table events with a Nested column between two
// plain ones.
func nestedSchema(tags schemamodel.Field) *schemamodel.Database {
	tags.StructName, tags.Name = "Event", "tags"
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Event", Name: "events"}},
		Fields: []schemamodel.Field{
			{StructName: "Event", Name: "id", Type: "UInt64"},
			tags,
			{StructName: "Event", Name: "at", Type: "DateTime"},
		},
	}
}

// heldParts answers for the column tags with parts, and with none for any other.
func heldParts(parts ...string) func(schemamodel.Field) []string {
	return func(field schemamodel.Field) []string {
		return map[string][]string{"tags": parts}[field.Name]
	}
}

// Each part stands in the place of the column with its other values, and the
// declaration the caller passed keeps its own.
func TestNestedColumnsApart_HappyPath(t *testing.T) {
	c := qt.New(t)
	overrides := map[string]map[string]string{platform.ClickHouse: {"type": "Nested(name String, value UInt32)", "comment": "pairs"}}
	desired := nestedSchema(schemamodel.Field{Type: "JSONB", Overrides: overrides})

	apart := schemaprep.NestedColumnsApart(desired, platform.ClickHouse, nil)

	kept := map[string]map[string]string{platform.ClickHouse: {"comment": "pairs"}}
	c.Assert(apart.Fields, qt.DeepEquals, []schemamodel.Field{
		{StructName: "Event", Name: "id", Type: "UInt64"},
		{StructName: "Event", Name: "tags.name", Type: "Array(String)", Comment: "pairs", Overrides: kept},
		{StructName: "Event", Name: "tags.value", Type: "Array(UInt32)", Comment: "pairs", Overrides: kept},
		{StructName: "Event", Name: "at", Type: "DateTime"},
	})
	c.Assert(desired.Fields[1].Type, qt.Equals, "JSONB")
	c.Assert(overrides[platform.ClickHouse]["type"], qt.Equals, "Nested(name String, value UInt32)")
	c.Assert(schemaprep.NestedColumnsApart(apart, platform.ClickHouse, nil), qt.Equals, apart)
}

// A Nested column that a struct declares and a table embeds is split once, and a
// later expansion of the embedded fields does not add the whole column back.
func TestNestedColumnsApart_ExpandsEmbeddedFields(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Tables:         []schemamodel.Table{{StructName: "Event", Name: "events"}},
		Fields:         []schemamodel.Field{{StructName: "Tagged", FieldName: "Tags", Name: "tags", Type: "Nested(name String)", Check: "length(tags.name) < 5"}},
		EmbeddedFields: []schemamodel.EmbeddedField{{StructName: "Event", Mode: "inline", EmbeddedTypeName: "Tagged"}},
	}

	heldOf := map[string][]string{"Event": {"tags.name"}}
	apart := schemaprep.NestedColumnsApart(desired, platform.ClickHouse, func(field schemamodel.Field) []string { return heldOf[field.StructName] })

	c.Assert(schemamodel.ValidateFieldHosts(apart), qt.IsNil)
	owned := schemamodel.ProcessEmbeddedFields(apart.EmbeddedFields, apart.Fields)
	c.Assert(owned, qt.HasLen, 1)
	c.Assert(owned[0].StructName, qt.Equals, "Event")
	c.Assert(owned[0].Name, qt.Equals, "tags.name")
	c.Assert(owned[0].CheckName, qt.Equals, "events_tags_check")
	c.Assert(desired.EmbeddedFields, qt.HasLen, 1)
}

func TestNestedColumnsApart_PreservesOtherFieldHostsAndOrphanDiagnostics(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Tables:      []schemamodel.Table{{StructName: "Event", Name: "events"}},
		Views:       []schemamodel.View{{StructName: "Tagged", Name: "tag_snapshot"}},
		ManagedData: []schemamodel.ManagedData{{StructName: "Reference", Table: "reference"}},
		Fields: []schemamodel.Field{
			{StructName: "Tagged", Name: "tags", Type: "Nested(name String)"},
			{StructName: "Reference", Name: "code", Type: "String"},
			{StructName: "Orphan", Name: "label", Type: "String"},
		},
		EmbeddedFields: []schemamodel.EmbeddedField{{StructName: "Event", Mode: "inline", EmbeddedTypeName: "Tagged"}},
	}
	heldOf := map[string][]string{"Event": {"tags.name"}}
	apart := schemaprep.NestedColumnsApart(desired, platform.ClickHouse, func(field schemamodel.Field) []string { return heldOf[field.StructName] })

	c.Assert(apart.Fields, qt.HasLen, 4)
	c.Check(apart.Fields[0].StructName, qt.Equals, "Tagged")
	c.Check(apart.Fields[1].StructName, qt.Equals, "Reference")
	c.Check(apart.Fields[3].Name, qt.Equals, "tags.name")
	err := schemamodel.ValidateFieldHosts(apart)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Check(err.Error(), qt.Contains, `column "label" on struct "Orphan"`)
}

// A column the database holds whole or not at all stays as it is declared, and
// so does every column on a server that splits none.
func TestNestedColumnsApart_KeepsTheColumn(t *testing.T) {
	tests := []struct {
		name, dialect, typ string
		held               func(schemamodel.Field) []string
	}{
		{name: "no part is held", dialect: platform.ClickHouse, typ: "Nested(name String)", held: heldParts()},
		{name: "a type that is not Nested", dialect: platform.ClickHouse, typ: "Array(Tuple(name String))", held: heldParts("tags.name")},
		{name: "another engine", dialect: platform.Postgres, typ: "Nested(name String)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := nestedSchema(schemamodel.Field{Type: test.typ})

			c.Assert(schemaprep.NestedColumnsApart(desired, test.dialect, test.held), qt.Equals, desired)
		})
	}
}

// The CHECK of the column is one constraint, so one part the database holds
// carries it, under the name the whole column gives it.
func TestNestedColumnsApart_OnePartCarriesTheCheck(t *testing.T) {
	tests := []struct {
		name, checkName string
		held            func(schemamodel.Field) []string
		wantPart        string
		wantName        string
		wantDerived     bool
	}{
		{name: "every part is held", held: heldParts("tags.name", "tags.value"), wantPart: "tags.name", wantName: "events_tags_check", wantDerived: true},
		{name: "the first part is new", held: heldParts("tags.value"), wantPart: "tags.value", wantName: "events_tags_check", wantDerived: true},
		{name: "no database", wantPart: "tags.name", wantName: "events_tags_check", wantDerived: true},
		{name: "a declared name", checkName: "short", held: heldParts("tags.name"), wantPart: "tags.name", wantName: "short"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := nestedSchema(schemamodel.Field{
				Type: "Nested(name String, value UInt32)", Check: "length(tags.name) < 5", CheckName: test.checkName,
				Overrides: map[string]map[string]string{platform.ClickHouse: {"check": "length(tags.name) < 5"}},
			})

			apart := schemaprep.NestedColumnsApart(desired, platform.ClickHouse, test.held)
			checked := slices.DeleteFunc(
				schemaprep.FieldsWithOverrides(apart.Fields, platform.ClickHouse),
				func(field schemamodel.Field) bool { return field.Check == "" },
			)

			c.Assert(checked, qt.HasLen, 1)
			c.Assert(checked[0].Name, qt.Equals, test.wantPart)
			c.Assert(checked[0].CheckName, qt.Equals, test.wantName)
			c.Assert(checked[0].CheckNameDerived, qt.Equals, test.wantDerived)
		})
	}
}

// A part is named after the column that holds it, and an index reports its key
// in quotes.
func TestNestedColumnHolders(t *testing.T) {
	tests := []struct {
		name, column, dialect string
		want                  []string
	}{
		{name: "a part", column: "tags.name", dialect: platform.ClickHouse, want: []string{"tags"}},
		{name: "a part of a column with a dot", column: "a.tags.name", dialect: platform.ClickHouse, want: []string{"a", "a.tags"}},
		{name: "a part in quotes", column: "`tags.a b`", dialect: platform.ClickHouse, want: []string{"tags", "tags.a b"}},
		{name: "a column of its own", column: "tags", dialect: platform.ClickHouse},
		{name: "an expression", column: "lower(`tags`)", dialect: platform.ClickHouse},
		{name: "another engine", column: "tags.name", dialect: platform.Postgres},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(schemaprep.NestedColumnHolders(test.column, test.dialect), qt.DeepEquals, test.want)
		})
	}
}

// A statement reads a Nested column by its own name and by the name of each part.
func TestReadableColumns(t *testing.T) {
	desired := nestedSchema(schemamodel.Field{
		Type: "JSONB", Overrides: map[string]map[string]string{platform.ClickHouse: {"type": "Nested(name String, `a b` UInt32)"}},
	})
	tests := []struct {
		dialect string
		want    []string
	}{
		{dialect: platform.ClickHouse, want: []string{"id", "tags", "tags.name", "tags.a b", "at"}},
		{dialect: platform.Postgres, want: []string{"id", "tags", "at"}},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(schemaprep.ReadableColumns(desired.Fields, test.dialect), qt.DeepEquals, test.want)
		})
	}
}
