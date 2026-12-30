package schemaops

import (
	qt "github.com/frankban/quicktest"
	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"testing"
)

func TestIgnoreTables_PairedEnumsAndTriggers(t *testing.T) {
	for _, test := range []struct {
		name                 string
		declared, live, used bool
		want                 int
	}{
		{"ignored table on the server", false, true, false, 1},
		{"ignored table in the source", true, false, false, 1},
		{"only ignored tables need the enum", true, true, false, 0},
		{"kept array needs the enum", true, true, true, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := &schemamodel.Database{Enums: []schemamodel.Enum{{Name: "status"}}, Tables: []schemamodel.Table{{Name: "orders", StructName: "Order"}}, Triggers: []schemamodel.Trigger{{Name: "keep", Table: "orders"}}}
			live := &catalog.Database{Enums: []catalog.Enum{{Name: "status"}}, Tables: []catalog.Table{{Name: "orders"}}, Triggers: []catalog.Trigger{{Name: "keep", Table: "orders"}}}
			if test.used {
				declared.Fields = []schemamodel.Field{{StructName: "Order", Name: "st", Type: "status[]"}}
				live.Tables[0].Columns = []catalog.Column{{Name: "st", DataType: "ARRAY", UDTName: "_status"}}
			}
			if test.declared {
				declared.Tables = append(declared.Tables, schemamodel.Table{Name: "log", StructName: "Log"})
				declared.Fields = append(declared.Fields, schemamodel.Field{StructName: "Log", Name: "st", Type: "status"})
				declared.Triggers = append(declared.Triggers, schemamodel.Trigger{Name: "ignored", StructName: "Log"})
			}
			if test.live {
				live.Tables = append(live.Tables, catalog.Table{Name: "log", Columns: []catalog.Column{{Name: "st", DataType: "USER-DEFINED", UDTName: "status"}}})
				live.Triggers = append(live.Triggers, catalog.Trigger{Name: "ignored", Table: "log"})
			}
			got, read := filterIgnoredTables(declared, live, []string{"log"})
			c.Assert(got.Enums, qt.HasLen, test.want)
			c.Assert(read.Enums, qt.HasLen, test.want)
			c.Assert(got.Triggers, qt.DeepEquals, declared.Triggers[:1])
			c.Assert(read.Triggers, qt.DeepEquals, live.Triggers[:1])
		})
	}
}
