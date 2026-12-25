package schemadiff_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/planext"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// nestedSource declares the table events with a Nested column.
func nestedSource(tags schemamodel.Field) *schemamodel.Database {
	tags.StructName, tags.Name = "Event", "tags"
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "events", StructName: "Event"}},
		Fields: []schemamodel.Field{{Name: "id", StructName: "Event", Type: "UInt64", Primary: true}, tags},
	}
}

// nestedDatabase holds the table events with columns beside its key, read in
// full.
func nestedDatabase(c *qt.C, columns []catalog.Column) *catalog.Database {
	models := must.Must(builtin.New()).Codecs().Definitions()
	model := models[slices.IndexFunc(models, func(v schemaext.CodecIdentity) bool {
		return v.Kind == chschema.TableKind && v.Representation == schemaext.Observed
	})]
	coverage, err := schemaext.NewCoverage(schemaext.Observed, []schemaext.KindCoverage{{
		Model: model, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete}),
	}}, nil)
	c.Assert(err, qt.IsNil)
	facets, err := schemaext.NewFacets(&chschema.ObservedTable{Engine: "MergeTree", OrderBy: "id", PrimaryKey: "id"})
	c.Assert(err, qt.IsNil)
	key := catalog.Column{Name: "id", DataType: "UInt64", ColumnType: "UInt64", IsNullable: "NO", IsPrimaryKey: true}
	return &catalog.Database{FeatureCoverage: coverage, Tables: []catalog.Table{{
		Name: "events", Type: "TABLE", Facets: facets, Columns: append([]catalog.Column{key}, columns...),
	}}}
}

func nestedPart(name, typ string) catalog.Column {
	return catalog.Column{Name: name, DataType: typ, ColumnType: typ, IsNullable: "NO"}
}

// A declared Nested column is compared in the shape the table holds it in:
// split into a column for each element, which is what ClickHouse stores by
// default, or whole, under flatten_nested = 0. Each statement is the one
// ClickHouse 24.10 and 26.12 accept for a table in that shape.
func TestClickHouseNestedColumn(t *testing.T) {
	const pairs = "Nested(name String, value UInt32)"
	split := []catalog.Column{nestedPart("tags.name", "Array(String)"), nestedPart("tags.value", "Array(UInt32)")}
	whole := []catalog.Column{nestedPart("tags", pairs)}
	tests := []struct {
		name string
		tags schemamodel.Field
		held []catalog.Column
		want []string
	}{
		{name: "held in parts", tags: schemamodel.Field{Type: pairs}, held: split, want: make([]string, 0)},
		{name: "held whole", tags: schemamodel.Field{Type: pairs}, held: whole, want: make([]string, 0)},
		{
			name: "declared for ClickHouse alone", held: split, want: make([]string, 0),
			tags: schemamodel.Field{Type: "JSONB", Overrides: map[string]map[string]string{"clickhouse": {"type": pairs}}},
		},
		{
			name: "one more element of a column held in parts", tags: schemamodel.Field{Type: "Nested(name String, value UInt32, extra String)"},
			held: split, want: []string{"ALTER TABLE `events` ADD COLUMN `tags.extra` Array(String)"},
		},
		{
			name: "one element less", tags: schemamodel.Field{Type: "Nested(name String)"},
			held: split, want: []string{"ALTER TABLE `events` DROP COLUMN `tags.value`"},
		},
		{
			name: "another type of an element", tags: schemamodel.Field{Type: "Nested(name String, value UInt64)"},
			held: split, want: []string{"ALTER TABLE `events` MODIFY COLUMN `tags.value` Array(UInt64)"},
		},
		{
			name: "one more element of a column held whole", tags: schemamodel.Field{Type: "Nested(name String, value UInt32, extra String)"},
			held: whole, want: []string{"ALTER TABLE `events` MODIFY COLUMN `tags` Nested(name String, value UInt32, extra String)"},
		},
		{
			name: "a column held whole beside one named like a part", tags: schemamodel.Field{Type: pairs},
			held: slices.Concat(whole, []catalog.Column{nestedPart("tags.extra", "Array(String)")}),
			want: []string{"ALTER TABLE `events` DROP COLUMN `tags.extra`"},
		},
		{
			name: "a column the table lacks", tags: schemamodel.Field{Type: pairs},
			want: []string{"ALTER TABLE `events` ADD COLUMN `tags` Nested(name String, value UInt32)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			desired := nestedSource(test.tags)

			diff, err := schemadiff.CompareWithDialect(t.Context(), desired, nestedDatabase(c, test.held), "clickhouse", runtime)
			c.Assert(err, qt.IsNil)
			statements, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(t.Context(), runtime, diff, "clickhouse", planext.Options{})

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, test.want)
			c.Assert(desired.Fields[1].Name, qt.Equals, "tags")
		})
	}
}

// Tables of one name in two databases each keep the shape they have.
func TestClickHouseNestedColumn_ReadsTheTableOfItsDatabase(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	const pairs = "Nested(name String, value UInt32)"
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{Schema: "a", Name: "events", StructName: "A"}, {Schema: "b", Name: "events", StructName: "B"}},
		Fields: []schemamodel.Field{
			{Name: "id", StructName: "A", Type: "UInt64", Primary: true}, {Name: "tags", StructName: "A", Type: pairs},
			{Name: "id", StructName: "B", Type: "UInt64", Primary: true}, {Name: "tags", StructName: "B", Type: pairs},
		},
	}
	held := nestedDatabase(c, []catalog.Column{nestedPart("tags.name", "Array(String)"), nestedPart("tags.value", "Array(UInt32)")})
	held.Tables = append(held.Tables, nestedDatabase(c, []catalog.Column{nestedPart("tags", pairs)}).Tables...)
	held.Tables[0].Schema, held.Tables[1].Schema = "a", "b"

	diff, err := schemadiff.CompareWithDialect(t.Context(), desired, held, "clickhouse", runtime)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesModified, qt.HasLen, 0)
}
