package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

// modeBool is a setting written as value.
func modeBool(value bool) projectconfig.ConfigBool {
	return projectconfig.ConfigBool{Value: value, Set: true}
}

// settingNames names each setting of settings.
func settingNames(settings []projectconfig.SchemaModeSetting) []string {
	names := make([]string, 0, len(settings))
	for _, setting := range settings {
		names = append(names, setting.Name)
	}
	return names
}

// TestSchemaModeConfig_UndecidedSchemaObjects names the settings a roles-only
// block leaves out, and none for a block that decides about the schemas or
// manages something else.
func TestSchemaModeConfig_UndecidedSchemaObjects(t *testing.T) {
	tests := []struct {
		name string
		mode projectconfig.SchemaModeConfig
		want []string
	}{
		{
			name: "roles without the settings for a schema",
			mode: projectconfig.SchemaModeConfig{Roles: modeBool(true), Objects: modeBool(false)},
			want: []string{"schemas", "tables", "views", "triggers", "funcs", "types"},
		},
		{
			name: "roles and permissions",
			mode: projectconfig.SchemaModeConfig{Roles: modeBool(true), Permissions: modeBool(true), Objects: modeBool(false)},
			want: []string{"schemas", "tables", "views", "triggers", "funcs", "types"},
		},
		{
			name: "a setting written for some of them",
			mode: projectconfig.SchemaModeConfig{Roles: modeBool(true), Objects: modeBool(false), Tables: modeBool(false), Views: modeBool(true)},
			want: []string{"schemas", "triggers", "funcs", "types"},
		},
		{name: "schemas left out", mode: projectconfig.SchemaModeConfig{Roles: modeBool(true), Objects: modeBool(false), Schemas: modeBool(false)}, want: []string{}},
		{name: "schemas managed", mode: projectconfig.SchemaModeConfig{Roles: modeBool(true), Objects: modeBool(false), Schemas: modeBool(true)}, want: []string{}},
		{name: "objects alone", mode: projectconfig.SchemaModeConfig{Objects: modeBool(false)}, want: []string{}},
		{name: "roles alone", mode: projectconfig.SchemaModeConfig{Roles: modeBool(true)}, want: []string{}},
		{name: "neither roles nor objects", mode: projectconfig.SchemaModeConfig{Roles: modeBool(false), Objects: modeBool(false)}, want: []string{}},
		{name: "roles and objects", mode: projectconfig.SchemaModeConfig{Roles: modeBool(true), Objects: modeBool(true)}, want: []string{}},
		{name: "no block", want: []string{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(settingNames(test.mode.UndecidedSchemaObjects()), qt.DeepEquals, test.want)
		})
	}
}

// TestSchemaModeConfig_AnUndecidedSettingNamesWhatItsFalseLeavesOut holds the
// types of each undecided setting to the exclusion a false value of it writes,
// so a refusal that advises a setting names the one that covers the object.
func TestSchemaModeConfig_AnUndecidedSettingNamesWhatItsFalseLeavesOut(t *testing.T) {
	c := qt.New(t)
	undecided := projectconfig.SchemaModeConfig{Roles: modeBool(true), Objects: modeBool(false)}.UndecidedSchemaObjects()

	c.Assert(undecided, qt.DeepEquals, []projectconfig.SchemaModeSetting{
		{Name: "schemas", Types: []string{"schema"}},
		{Name: "tables", Types: []string{"table"}},
		{Name: "views", Types: []string{"view", "materialized_view", "continuous_aggregate"}},
		{Name: "triggers", Types: []string{"trigger"}},
		{Name: "funcs", Types: []string{"function"}},
		{Name: "types", Types: []string{"enum", "domain", "composite_type", "range", "type"}},
	})
	c.Assert(projectconfig.SchemaModeConfig{
		Schemas: modeBool(false), Tables: modeBool(false), Views: modeBool(false),
		Triggers: modeBool(false), Funcs: modeBool(false), Types: modeBool(false),
	}.ExcludePatterns(), qt.DeepEquals, []string{
		"*[type=schema]",
		"*[type=table]",
		"*[type=view|materialized_view|continuous_aggregate]",
		"*[type=trigger]",
		"*[type=function]",
		"*[type=enum|domain|composite_type|range|type]",
	})
	c.Assert(projectconfig.SchemaObjectTypes(), qt.DeepEquals, []string{
		"table", "view", "materialized_view", "continuous_aggregate", "trigger", "function",
		"enum", "domain", "composite_type", "range", "type",
	})
}
