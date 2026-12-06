package goschematogo_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
)

// A routine's and a trigger's sql_mode survive an export to Go annotations
// and back, the empty mode among them: it names no mode, which is a mode the
// object runs with, and an export that dropped it would create the object
// under the session's mode. A declaration that states none stays without one.
func TestRender_SQLModeRoundTrip(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "id", Type: "int", Primary: true}},
		Functions: []schemamodel.Function{
			{StructName: "Fns", Name: "f_loose", Returns: "tinyint", Volatility: "IMMUTABLE", Body: "RETURN 200", SQLMode: new("NO_ENGINE_SUBSTITUTION")},
			{StructName: "Fns", Name: "p_empty", Kind: schemamodel.FunctionKindProcedure, Body: "SELECT 1", SQLMode: new("")},
			{StructName: "Fns", Name: "f_session", Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN 1"},
		},
		Triggers: []schemamodel.Trigger{
			{StructName: "T", Name: "t_bi", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "SET NEW.id = 1", SQLMode: new("STRICT_ALL_TABLES")},
			{StructName: "T", Name: "t_bu", Table: "t", Timing: "BEFORE", Event: "UPDATE", ForEach: "ROW", Body: "SET NEW.id = 1"},
		},
	}

	files, err := goschematogo.Render(c.Context(), database, goschematogo.Options{Annotations: builtintest.Annotations(), SingleFile: true})
	c.Assert(err, qt.IsNil)
	var source strings.Builder
	for _, file := range files {
		source.Write(file.Data)
	}
	parsed, err := goschema.ParseSource(builtintest.Annotations(), "schema.go", source.String())

	c.Assert(err, qt.IsNil, qt.Commentf("the exported source does not parse:\n%s", source.String()))
	functionModes := make(map[string]*string)
	for _, function := range parsed.Functions {
		functionModes[function.Name] = function.SQLMode
	}
	triggerModes := make(map[string]*string)
	for _, trigger := range parsed.Triggers {
		triggerModes[trigger.Name] = trigger.SQLMode
	}
	c.Assert(functionModes, qt.DeepEquals, map[string]*string{
		"f_loose": new("NO_ENGINE_SUBSTITUTION"), "p_empty": new(""), "f_session": nil,
	})
	c.Assert(triggerModes, qt.DeepEquals, map[string]*string{"t_bi": new("STRICT_ALL_TABLES"), "t_bu": nil})
}
