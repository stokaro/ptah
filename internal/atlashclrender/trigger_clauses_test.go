package atlashclrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

// TestRender_LeavesOutATriggerItCannotSpell reports a trigger whose clauses the
// HCL trigger block has no attribute for, and writes no block for it. Written
// without the clause, the block would describe a trigger that fires on every
// UPDATE rather than one of named columns, fires on other rows, fires while
// disabled, or whose body reads rows or transition tables that do not exist.
func TestRender_LeavesOutATriggerItCannotSpell(t *testing.T) {
	tests := []struct {
		name    string
		trigger schemamodel.Trigger
		want    atlashclrender.Diagnostic
	}{
		{
			name:    "no event",
			trigger: schemamodel.Trigger{Event: ""},
			want: atlashclrender.Diagnostic{
				Severity: atlashclrender.SeverityWarning, Path: `triggers["t"]["trg"]`,
				Message: "trigger event cannot be represented in HCL schema output",
			},
		},
		{
			name:    "an update column list",
			trigger: schemamodel.Trigger{Event: "INSERT OR UPDATE OF id"},
			want: atlashclrender.Diagnostic{
				Severity: atlashclrender.SeverityWarning, Path: `triggers["t"]["trg"]`,
				Message: "trigger event cannot be represented in HCL schema output",
			},
		},
		{
			name:    "a WHEN condition",
			trigger: schemamodel.Trigger{Event: "UPDATE", When: "NEW.a > 0"},
			want: atlashclrender.Diagnostic{
				Severity: atlashclrender.SeverityWarning, Path: `triggers["t"]["trg"]`,
				Message: "trigger WHEN condition cannot be represented in HCL schema output",
			},
		},
		{
			name:    "a transition table",
			trigger: schemamodel.Trigger{Event: "UPDATE", ForEach: "STATEMENT", NewTable: "n"},
			want: atlashclrender.Diagnostic{
				Severity: atlashclrender.SeverityWarning, Path: `triggers["t"]["trg"]`,
				Message: "trigger transition tables cannot be represented in HCL schema output",
			},
		},
		{
			name:    "an Oracle row alias",
			trigger: schemamodel.Trigger{Event: "UPDATE", ForEach: "ROW", OldAlias: "o"},
			want: atlashclrender.Diagnostic{
				Severity: atlashclrender.SeverityWarning, Path: `triggers["t"]["trg"]`,
				Message: "trigger row aliases cannot be represented in HCL schema output",
			},
		},
		{
			name:    "a disabled trigger",
			trigger: schemamodel.Trigger{Event: "UPDATE", ForEach: "ROW", Disabled: true},
			want: atlashclrender.Diagnostic{
				Severity: atlashclrender.SeverityWarning, Path: `triggers["t"]["trg"]`,
				Message: "a disabled trigger cannot be represented in HCL schema output",
			},
		},
		{
			name:    "an argument on a trigger with a body",
			trigger: schemamodel.Trigger{Event: "UPDATE", ExecuteFunction: "app.audit", FunctionArguments: []string{"x"}},
			want: atlashclrender.Diagnostic{
				Severity: atlashclrender.SeverityWarning, Path: `triggers["t"]["trg"]`,
				Message: "trigger function arguments require an execute block in HCL schema output",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			trigger := test.trigger
			trigger.Name, trigger.Table, trigger.Timing, trigger.Body = "trg", "t", "AFTER", "BEGIN RETURN NULL; END;"
			db := &schemamodel.Database{
				Tables:   []schemamodel.Table{{Name: "t", StructName: "T"}},
				Triggers: []schemamodel.Trigger{trigger},
			}

			result, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

			c.Assert(err, qt.IsNil)
			c.Assert(result.Diagnostics, qt.DeepEquals, []atlashclrender.Diagnostic{test.want})
			c.Assert(string(result.Data), qt.Not(qt.Contains), `trigger "trg"`)
			c.Assert(result.NotDescribed.Objects, qt.DeepEquals, []coverage.Object{{
				Kind: coverage.Trigger, Name: "t.trg", Reason: coverage.Unsupported, Provenance: coverage.DerivedFromFact,
			}})
			c.Assert(string(result.Data), qt.Contains, `// ptah:not-described trigger reason=unsupported provenance=derived-from-fact "t.trg"`)
		})
	}
}

func TestRenderInspected_TriggerFunctionBinding(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "t", StructName: "T"}},
		Triggers: []schemamodel.Trigger{{
			Name: "trg", Table: "t", Timing: "AFTER", Event: "INSERT", ExecuteFunction: "app.audit", FunctionArguments: []string{"updated_at", "it\x27s", ""},
		}},
	}
	result, err := atlashclrender.RenderInspected(db, "public", atlashclrender.Options{
		Dialect: platform.Postgres, HCL: builtintest.Runtime().HCL(),
	})
	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	c.Assert(string(result.Data), qt.Contains, `function = "app.audit"`)
	read, err := atlashcl.Parse(t.Context(), result.Data, "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(read.Triggers, qt.HasLen, 1)
	c.Assert(read.Triggers[0].ExecuteFunction, qt.Equals, "app.audit")
	c.Assert(read.Triggers[0].FunctionArguments, qt.DeepEquals, db.Triggers[0].FunctionArguments)
}
