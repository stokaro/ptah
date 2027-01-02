package chprofile_test

import (
	"fmt"

	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
)

// ExampleFormatSettings writes the list after SETTINGS. The inherited profiles
// stand first, since a setting of the profile itself wins over them.
func ExampleFormatSettings() {
	definition := chprofile.Definition{
		Inherit: []string{"default"},
		Settings: []chprofile.Setting{
			{Name: "max_memory_usage", Value: "10000000000", Max: "20000000000"},
			{Name: "readonly", Value: "2", Writability: chprofile.Const},
		},
		To: chschema.RoleSelection{Names: []string{"analyst"}},
	}

	fmt.Println(chprofile.FormatSettings(definition))
	fmt.Println(chprofile.FormatTargets(definition.To))

	// Output:
	// INHERIT default, max_memory_usage = 10000000000 MAX 20000000000, readonly = 2 CONST
	// analyst
}
