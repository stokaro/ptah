package schemadiff_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// keyNullabilityCase is a ClickHouse table sorted by orderBy with settings,
// declared with the column d as given, and read back with d of type
// currentType, whose nullability the type gives. A read reports
// is_in_primary_key for every column the key uses, inside an expression too.
type keyNullabilityCase struct {
	orderBy     string
	settings    string
	declared    schemamodel.Field
	currentType string
}

// readNullability is the is_nullable a read reports for a column of the type
// given, as internal/dbschema/clickhouse derives it.
var readNullability = map[string]string{"Date": "NO", "Nullable(Date)": "YES"}

func (k keyNullabilityCase) compare(c *qt.C) *difftypes.SchemaDiff {
	runtime := builtintest.Runtime()
	models := runtime.Codecs().Definitions()
	model := models[slices.IndexFunc(models, func(v schemaext.CodecIdentity) bool {
		return v.Kind == chschema.TableKind && v.Representation == schemaext.Observed
	})]
	coverage := must.Must(schemaext.NewCoverage(schemaext.Observed, []schemaext.KindCoverage{{
		Model: model, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete}),
	}}, nil))
	observed := &chschema.ObservedTable{Engine: "MergeTree", OrderBy: k.orderBy, PrimaryKey: k.orderBy, Settings: k.settings}
	current := &catalog.Database{FeatureCoverage: coverage, Tables: []catalog.Table{{Name: "events",
		Facets: must.Must(schemaext.NewFacets(observed)), Columns: []catalog.Column{
			{Name: "id", DataType: "Int32", ColumnType: "Int32", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "d", DataType: k.currentType, ColumnType: k.currentType, IsNullable: readNullability[k.currentType], IsPrimaryKey: true},
		},
	}}}
	declared := k.declared
	declared.Name, declared.StructName = "d", "Event"
	source := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "events", StructName: "Event", Facets: must.Must(schemaext.NewFacets(observed.Desired()))}},
		Fields: []schemamodel.Field{{Name: "id", StructName: "Event", Type: "Int32"}, declared},
	}
	diff, err := schemadiff.CompareWithDialect(c.Context(), source, current, "clickhouse", runtime)
	c.Assert(err, qt.IsNil)
	return diff
}

// A table read back is accepted as it is: a column the key reads inside an
// expression holds the nullability its type gives it, and only a key element
// of its own on a table without allow_nullable_key is NOT NULL (#6954). A raw
// Nullable(T) type holds NULL without null = true, as the renderer creates it
// (#7002).
func TestClickHouseKeyNullability_HappyPath(t *testing.T) {
	ifNullKey := "id, ifNull(d, toDate('1970-01-01'))"
	for _, test := range []struct {
		name string
		keyNullabilityCase
	}{
		{name: "a raw Nullable type inside ifNull, declared nullable", keyNullabilityCase: keyNullabilityCase{
			orderBy: ifNullKey, declared: schemamodel.Field{Type: "Nullable(Date)", TypeRawSQL: true, Nullable: true}, currentType: "Nullable(Date)",
		}},
		{name: "a raw Nullable type inside ifNull, not declared nullable", keyNullabilityCase: keyNullabilityCase{
			orderBy: ifNullKey, declared: schemamodel.Field{Type: "Nullable(Date)", TypeRawSQL: true}, currentType: "Nullable(Date)",
		}},
		{name: "a nullable Date inside ifNull", keyNullabilityCase: keyNullabilityCase{
			orderBy: ifNullKey, declared: schemamodel.Field{Type: "Date", Nullable: true}, currentType: "Nullable(Date)",
		}},
		{name: "a nullable key element with allow_nullable_key", keyNullabilityCase: keyNullabilityCase{
			orderBy: "id, d", settings: "allow_nullable_key = 1, index_granularity = 8192",
			declared: schemamodel.Field{Type: "Date", Nullable: true}, currentType: "Nullable(Date)",
		}},
		{name: "a key element declared nullable is NOT NULL", keyNullabilityCase: keyNullabilityCase{
			orderBy: "id, d", declared: schemamodel.Field{Type: "Date", Nullable: true}, currentType: "Date",
		}},
		{name: "a key element in two parentheses declared nullable is NOT NULL", keyNullabilityCase: keyNullabilityCase{
			orderBy: "((id, d))", declared: schemamodel.Field{Type: "Date", Nullable: true}, currentType: "Date",
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := test.compare(c)

			c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("%+v", diff.TablesModified))
		})
	}
}

// A column inside ifNull declared NOT NULL against one read back Nullable is
// a real difference, and the comparison still reports it.
func TestClickHouseKeyNullability_ReportsADeclaredChange(t *testing.T) {
	c := qt.New(t)

	diff := keyNullabilityCase{
		orderBy: "id, ifNull(d, toDate('1970-01-01'))", declared: schemamodel.Field{Type: "Date"}, currentType: "Nullable(Date)",
	}.compare(c)

	c.Assert(diff.TablesModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified[0].ColumnName, qt.Equals, "d")
}
