package goschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
)

// temporalSchema is a table with a WITHOUT OVERLAPS primary key and a child
// table with a WITHOUT OVERLAPS unique constraint and a PERIOD foreign key.

func TestRender_PostgresProcedureSettings(t *testing.T) {
	c := qt.New(t)
	procedure := schemamodel.Function{Name: "pr", Kind: schemamodel.FunctionKindProcedure, Language: "plpgsql", Body: "begin perform 1; end", Security: "DEFINER", Settings: []string{"search_path='pg_catalog'"}}
	files, err := goschematogo.Render(c.Context(), &schemamodel.Database{Functions: []schemamodel.Function{procedure}},
		goschematogo.Options{Annotations: builtintest.Annotations(), SingleFile: true, Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	parsed, err := goschema.ParseSource(builtintest.Annotations(), "schema.go", files[0].Data)
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Functions, qt.HasLen, 1)
	c.Assert(parsed.Functions[0].IsProcedure(), qt.IsTrue)
	c.Assert(parsed.Functions[0].Settings, qt.DeepEquals, procedure.Settings)
}
