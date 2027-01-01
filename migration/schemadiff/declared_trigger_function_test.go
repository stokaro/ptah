package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/migration/schemadiff"
)

// TestCompareAReadWithADocumentNamingTheTriggerFunction_HappyPath compares a
// CockroachDB read, as the desired side, with a document that declares the
// same trigger, as the current side. The read names the function the trigger
// runs and keeps its source; the document names the function as its author
// wrote it. Converted to a catalog, the document names it too, so the two
// name one function and nothing is planned for the trigger: without the
// function the document's trigger states neither a function nor a body, and
// the read's source is compared with nothing (stokaro/ptah#7354).
func TestCompareAReadWithADocumentNamingTheTriggerFunction_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		caps capability.Capabilities
		read catalog.Trigger
	}{
		{name: "a CockroachDB 25.4 read", caps: capability.CockroachDB25(), read: catalog.Trigger{
			Name: "touch_orders", Schema: "public", Table: "orders", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW",
			ExecuteFunction: "touch", Body: "BEGIN\nnew.touched := now();\nRETURN new;\nEND;", WhenUnread: true,
		}},
		{name: "a CockroachDB 26.x read", caps: capability.Capabilities{}, read: catalog.Trigger{
			Name: "touch_orders", Schema: "public", Table: "orders", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW",
			ExecuteFunction: "touch", Body: "BEGIN\nnew.touched := now();\nRETURN new;\nEND;",
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			read := &catalog.Database{
				Tables: []catalog.Table{{Name: "orders", Schema: "public", Columns: []catalog.Column{
					{Name: "id", DataType: "INT8", IsPrimaryKey: true},
				}}},
				Triggers: []catalog.Trigger{test.read},
			}
			desired := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(c.Context(), read, platform.CockroachDB, runtime))
			document := &schemamodel.Database{
				Tables: []schemamodel.Table{{Name: "orders", StructName: "Order"}},
				Fields: []schemamodel.Field{{Name: "id", StructName: "Order", Type: "INT8", Primary: true}},
				Triggers: []schemamodel.Trigger{{
					StructName: "Order", Name: "touch_orders", Table: "orders", Timing: "BEFORE", Event: "INSERT",
					ForEach: "ROW", ExecuteFunction: "touch",
				}},
			}
			schemamodel.Finalize(document)
			current := must.Must(goschematodb.ToDBSchema(c.Context(), document, platform.CockroachDB, runtime))

			diff, _, err := schemadiff.CompareReportingUndecidedAdditionsFor(c.Context(), desired, current,
				&config.CompareOptions{Dialect: platform.CockroachDB}, test.caps, runtime)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TriggersModified, qt.HasLen, 0)
			c.Assert(diff.TriggersAdded, qt.HasLen, 0)
		})
	}
}
