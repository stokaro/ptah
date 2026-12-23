package dbmlrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/dbmlrender"
)

func TestRender_EmptyOptionalStorageSettingsDoNotWarn(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables:  []schemamodel.Table{{StructName: "T", Name: "t"}},
		Indexes: []schemamodel.Index{{StructName: "T", Name: "idx"}},
	}

	result, err := renderDBML(c, db, dbmlrender.Options{})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Omitted, qt.HasLen, 0)
}

// TestRender_NamesTheOwnTypesItLoses reports a column whose type is the
// target's own under a name DBML reads as a portable one: ClickHouse's JSON
// comes back as a String. JSON with arguments keeps its meaning, and on another
// target JSON is the portable type.
func TestRender_NamesTheOwnTypesItLoses(t *testing.T) {
	tests := []struct {
		target string
		want   []string
	}{
		{target: "clickhouse", want: []string{"the engine's own types under a portable name (1)"}},
		{target: "mysql", want: make([]string, 0)},
	}
	for _, test := range tests {
		t.Run(test.target, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
				Fields: []schemamodel.Field{
					{StructName: "T", Name: "own", Type: "JSON", TypeIsDeclaredText: true},
					{StructName: "T", Name: "portable", Type: "JSON"},
					{StructName: "T", Name: "typed", Type: "JSON(a UInt32)", TypeIsDeclaredText: true},
				},
			}

			result, err := renderDBML(c, db, dbmlrender.Options{Target: test.target})

			c.Assert(err, qt.IsNil)
			c.Assert(result.Omitted, qt.DeepEquals, test.want)
		})
	}
}
