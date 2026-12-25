package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

// The selectors schema.mode stands for, by the attribute that owns them.
const (
	modeTables   = "*[type=table]"
	modeViews    = "*[type=view|materialized_view|continuous_aggregate]"
	modeTriggers = "*[type=trigger]"
	modeFuncs    = "*[type=function]"
	modeTypes    = "*[type=enum|domain|composite_type|range]"
	modeGrants   = "*[type=grant]"
	modeObjects  = "*[type=sequence|extension|synonym|publication|workload_entity|" +
		"extended_property|filegroup|partition_function|partition_scheme]"
	modeSchemas = "*[type=schema]"
)

func schemaModeProject(body string) []byte {
	return []byte("env \"local\" {\n  url = \"sqlite://s.db\"\n  schema {\n    mode {\n" + body + "    }\n  }\n}\n")
}

// TestParseAtlas_SchemaMode_HappyPath reads what each setting leaves out. An
// env that sets objects = false beside roles = true, or schemas = false, leaves
// out everything but roles. objects = false without roles = true leaves out only
// what it names, so the tables stay managed.
func TestParseAtlas_SchemaMode_HappyPath(t *testing.T) {
	rolesOnly := []string{
		modeTables, modeViews, modeTriggers, modeFuncs, modeTypes, modeGrants, modeObjects, modeSchemas,
	}
	tests := []struct {
		name string
		body string
		want []string
	}{
		{name: "objects off", body: "objects = false\nroles = true\n", want: rolesOnly},
		{name: "schemas and objects off", body: "schemas = false\nobjects = false\nroles = true\n", want: rolesOnly},
		{name: "schemas and objects off without roles", body: "schemas = false\nobjects = false\n", want: rolesOnly},
		{name: "objects off alone", body: "objects = false\n", want: []string{modeObjects}},
		{name: "objects off with roles off", body: "objects = false\nroles = false\n",
			want: []string{"*[type=role]", modeObjects}},
		{name: "objects off with each kind off", body: "objects = false\ntables = false\nviews = false\n" +
			"types = false\nfuncs = false\ntriggers = false\n", want: rolesOnly},
		{name: "schemas off", body: "schemas = false\n",
			want: []string{modeTables, modeViews, modeTriggers, modeFuncs, modeTypes, modeSchemas}},
		{name: "types off", body: "types = false\n", want: []string{modeTypes}},
		{name: "views off", body: "views = false\n", want: []string{modeViews}},
		{name: "objects off with tables kept", body: "objects = false\nroles = true\ntables = true\n",
			want: []string{modeObjects}},
		{name: "objects off with schemas and permissions kept",
			body: "objects = false\nroles = true\nschemas = true\npermissions = true\n",
			want: []string{modeTables, modeViews, modeTriggers, modeFuncs, modeTypes, modeObjects}},
		{name: "schemas off with permissions kept", body: "schemas = false\npermissions = true\n",
			want: []string{modeTables, modeViews, modeTriggers, modeFuncs, modeTypes, modeSchemas}},
		{name: "everything asked for", body: "objects = true\nschemas = true\n", want: make([]string, 0)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			cfg, err := projectconfig.ParseAtlas(schemaModeProject(test.body), "atlas.hcl", "local")

			c.Assert(err, qt.IsNil)
			c.Assert(cfg.Schema.Mode.ExcludePatterns(), qt.DeepEquals, test.want)
			c.Assert(cfg.IgnoredConstructs, qt.HasLen, 0)
		})
	}
}

// TestParseAtlas_SchemaMode_FailurePath refuses a schemas = false Ptah cannot
// carry out, by name, instead of dropping it: beside a true attribute for what a
// schema holds, and in a block for one engine.
func TestParseAtlas_SchemaMode_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "schemas off with tables on",
			body: "schemas = false\ntables = true\n",
			want: `atlas\.hcl env\.schema\.mode at atlas\.hcl:4 sets schemas = false and tables = true: .*`,
		},
		{
			name: "schemas off with views on",
			body: "schemas = false\nviews = true\n",
			want: `atlas\.hcl env\.schema\.mode at atlas\.hcl:4 sets schemas = false and views = true: .*`,
		},
		{
			name: "schemas not a bool",
			body: "schemas = \"no\"\n",
			want: `.*"schemas" at atlas\.hcl:5.*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := projectconfig.ParseAtlas(schemaModeProject(test.body), "atlas.hcl", "local")

			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// TestParseAtlas_SchemaMode_EngineBlockRefusesSchemas keeps a labeled block
// from dropping the setting for one engine.
func TestParseAtlas_SchemaMode_EngineBlockRefusesSchemas(t *testing.T) {
	c := qt.New(t)
	raw := []byte("env \"local\" {\n  url = \"sqlite://s.db\"\n  schema {\n    mode \"postgres\" {\n      schemas = false\n    }\n  }\n}\n")

	_, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.ErrorMatches, `unsupported atlas\.hcl construct "schemas" at atlas\.hcl:5: `+
		`Ptah cannot leave schemas out of postgres alone; .*`)
}
