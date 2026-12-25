package goschematodb_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/goschematodb"
)

// TestToDBSchema_HoldsTheClickHouseKeyNullability converts a ClickHouse table
// as a read of the table it creates reports it. Every column the sorting key
// uses is a key column. The column d it reads inside ifNull holds NULL as
// declared, the key element n declared nullable is NOT NULL, and the column r
// of the raw type Nullable(String) holds NULL without declaring it.
func TestToDBSchema_HoldsTheClickHouseKeyNullability(t *testing.T) {
	c := qt.New(t)
	desired := &chschema.DesiredTable{
		Engine:  chschema.Setting{State: chschema.Explicit, Value: "MergeTree"},
		OrderBy: chschema.Setting{State: chschema.Explicit, Value: "(id, ifNull(d, toDate('1970-01-01')), n)"},
	}
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "E", Name: "events", Facets: must.Must(schemaext.NewFacets(desired))}},
		Fields: []schemamodel.Field{
			{StructName: "E", Name: "id", Type: "Int32"},
			{StructName: "E", Name: "d", Type: "Date", Nullable: true},
			{StructName: "E", Name: "n", Type: "Int32", Nullable: true},
			{StructName: "E", Name: "r", Type: "Nullable(String)", TypeRawSQL: true},
		},
	}

	converted, err := goschematodb.ToDBSchema(c.Context(), db, "clickhouse", must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(converted.Tables, qt.HasLen, 1)
	columns := converted.Tables[0].Columns
	c.Assert(columns, qt.HasLen, 4)
	c.Assert([]string{columns[0].IsNullable, columns[1].IsNullable, columns[2].IsNullable, columns[3].IsNullable},
		qt.DeepEquals, []string{"NO", "YES", "NO", "YES"})
	c.Assert([]bool{columns[0].IsPrimaryKey, columns[1].IsPrimaryKey, columns[2].IsPrimaryKey, columns[3].IsPrimaryKey},
		qt.DeepEquals, []bool{true, true, true, false})
}

// TestToDBSchema_HoldsAClickHouseNestedColumnInParts converts a Nested column as
// a server with its default settings stores it: one array column for each
// element, each a key column where the key names it.
func TestToDBSchema_HoldsAClickHouseNestedColumnInParts(t *testing.T) {
	c := qt.New(t)
	desired := &chschema.DesiredTable{
		Engine:  chschema.Setting{State: chschema.Explicit, Value: "MergeTree"},
		OrderBy: chschema.Setting{State: chschema.Explicit, Value: "(id, tags.value)"},
	}
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "E", Name: "events", Facets: must.Must(schemaext.NewFacets(desired))}},
		Fields: []schemamodel.Field{
			{StructName: "E", Name: "id", Type: "Int32"},
			{StructName: "E", Name: "tags", Type: "JSONB", Overrides: map[string]map[string]string{
				"clickhouse": {"type": "Nested(name String, value UInt32)"},
			}},
		},
	}

	converted, err := goschematodb.ToDBSchema(c.Context(), db, "clickhouse", must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(converted.Tables, qt.HasLen, 1)
	columns := converted.Tables[0].Columns
	c.Assert(columns, qt.HasLen, 3)
	c.Assert([]string{columns[1].Name, columns[1].ColumnType, columns[2].Name, columns[2].ColumnType},
		qt.DeepEquals, []string{"tags.name", "Array(String)", "tags.value", "Array(UInt32)"})
	c.Assert([]bool{columns[0].IsPrimaryKey, columns[1].IsPrimaryKey, columns[2].IsPrimaryKey},
		qt.DeepEquals, []bool{true, false, true})
}
