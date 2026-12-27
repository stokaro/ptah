package goschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
)

func TestRender_RelationObjectsAndTriggerBindingsRoundTrip(t *testing.T) {
	tests := []struct {
		name       string
		singleFile bool
	}{
		{name: "per-table files"},
		{name: "one file", singleFile: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			arguments := []string{"", "a,b", "a\"b", "c\\d", "f\ng"}
			database := &schemamodel.Database{
				Tables:            []schemamodel.Table{{StructName: "Record", Schema: "app", Name: "records"}},
				Fields:            []schemamodel.Field{{StructName: "Record", Name: "id", Type: "INTEGER"}},
				Views:             []schemamodel.View{{Name: "app.v", Body: "SELECT id FROM app.records"}},
				MaterializedViews: []schemamodel.MaterializedView{{Name: "app.mv", Body: "SELECT id FROM app.records"}},
				Indexes:           []schemamodel.Index{{Name: "mv_id", TableName: "app.mv", Fields: []string{"id"}, Unique: true}},
				Triggers: []schemamodel.Trigger{
					{Name: "view_ins", Table: "app.v", Timing: "INSTEAD OF", Event: "INSERT",
						ExecuteFunction: "app.write_view", FunctionArguments: arguments},
					{Name: "normalize", Table: "app.records", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.id = NEW.id + 1"},
					{Name: "ordered", Table: "app.records", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.id = NEW.id * 10", Follows: "normalize"},
				},
			}
			annotations := builtintest.Annotations()
			files, err := goschematogo.Render(c.Context(), database, goschematogo.Options{Annotations: annotations, SingleFile: test.singleFile})
			c.Assert(err, qt.IsNil)
			root := c.TempDir()
			c.Assert(goschematogo.WriteDir(root, files), qt.IsNil)
			parsed, err := goschema.ParseDir(annotations, root)

			c.Assert(err, qt.IsNil)
			c.Assert(parsed.Indexes, qt.HasLen, 1)
			c.Assert(parsed.Indexes[0].Name, qt.Equals, "mv_id")
			c.Assert(parsed.Indexes[0].TableName, qt.Equals, "app.mv")
			c.Assert(parsed.Indexes[0].Unique, qt.IsTrue)
			triggers := make(map[string]schemamodel.Trigger)
			for _, trigger := range parsed.Triggers {
				triggers[trigger.Name] = trigger
			}
			c.Assert(triggers, qt.HasLen, 3)
			c.Assert(triggers["view_ins"].Table, qt.Equals, "app.v")
			c.Assert(triggers["view_ins"].ExecuteFunction, qt.Equals, "app.write_view")
			c.Assert(triggers["view_ins"].FunctionArguments, qt.DeepEquals, arguments)
			c.Assert(triggers["ordered"].Follows, qt.Equals, "normalize")
		})
	}
}

func TestRender_RelationObjects_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		db   schemamodel.Database
		want string
	}{
		{"index with no owner", schemamodel.Database{Indexes: []schemamodel.Index{{Name: "idx", TableName: "missing"}}}, `index "idx" has no declared relation for "missing"`},
		{"trigger with no owner", schemamodel.Database{Triggers: []schemamodel.Trigger{{Name: "trg", Table: "missing"}}}, `trigger "trg" has no declared relation for "missing"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			files, err := goschematogo.Render(c.Context(), &test.db, goschematogo.Options{Annotations: builtintest.Annotations()})
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err.Error(), qt.Contains, test.want)
			c.Assert(files, qt.IsNil)
		})
	}
}

func TestRender_TriggerBindingsReadBack(t *testing.T) {
	c := qt.New(t)
	arguments := []string{"", "a,b", "a\"b", "c\\d", "f\ng"}
	model := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Record", Schema: "app", Name: "records"}},
		Triggers: []schemamodel.Trigger{
			{Name: "audit", Table: "app.records", Timing: "AFTER", Event: "INSERT",
				ExecuteFunction: "app.write_audit", FunctionArguments: arguments},
			{Name: "scale", Table: "app.records", Timing: "BEFORE", Event: "UPDATE", Body: "SET NEW.id = NEW.id * 10"},
			{Name: "add", Table: "app.records", Timing: "BEFORE", Event: "UPDATE", Body: "SET NEW.id = NEW.id + 1", Follows: "scale"},
		},
	}
	annotations := builtintest.Annotations()
	files, err := goschematogo.Render(c.Context(), model, goschematogo.Options{Annotations: annotations, SingleFile: true})
	c.Assert(err, qt.IsNil)
	parsed, err := goschema.ParseSource(annotations, files[0].Name, files[0].Data)

	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Triggers, qt.HasLen, 3)
	c.Assert(parsed.Triggers[0].ExecuteFunction, qt.Equals, "app.write_audit")
	c.Assert(parsed.Triggers[0].FunctionArguments, qt.DeepEquals, arguments)
	c.Assert(parsed.Triggers[2].Follows, qt.Equals, "scale")
}
