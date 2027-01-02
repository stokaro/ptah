package projectconfig_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

// engineModeProject is an atlas.hcl whose env "tables" carries the schema
// block body.
func engineModeProject(body string) []byte {
	return []byte("env \"tables\" {\n  url = \"clickhouse://localhost:9000/app\"\n  schema {\n" + body + "  }\n}\n")
}

// TestParseAtlas_EngineMode_HappyPath reads a `mode "clickhouse"` block. A
// false policies leaves the ClickHouse row policies out through the selector
// that names them alone; a true one, and a block beside the unlabeled one,
// add what each says and nothing else. An attribute Ptah does not carry out
// for the engine is reported as ignored.
func TestParseAtlas_EngineMode_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		body      string
		exclude   []string
		ignored   []string
		unmanaged []string
	}{
		{
			name:    "policies left out",
			body:    "    mode \"clickhouse\" {\n      policies = false\n    }\n",
			exclude: []string{"*[type=row_policy]"},
		},
		{
			name: "policies asked for, as Ptah reads them anyway",
			body: "    mode \"clickhouse\" {\n      policies = true\n    }\n",
		},
		{
			name:    "beside the unlabeled block",
			body:    "    mode {\n      views = false\n    }\n    mode \"clickhouse\" {\n      policies = false\n    }\n",
			exclude: []string{"*[type=view|materialized_view|continuous_aggregate]", "*[type=row_policy]"},
		},
		{
			name:    "the objects of the server left out",
			body:    "    mode \"clickhouse\" {\n      settings_profiles = false\n      named_collections = false\n    }\n",
			exclude: []string{"*[type=named_collection]", "*[type=settings_profile]"},
		},
		{
			name:      "an engine kind Ptah does not manage",
			body:      "    mode \"clickhouse\" {\n      wasm_modules = true\n      workloads = true\n    }\n",
			ignored:   []string{"wasm_modules", "workloads"},
			unmanaged: []string{"wasm_modules"},
		},
		{
			name:    "an engine kind Ptah does not manage, left out",
			body:    "    mode \"clickhouse\" {\n      wasm_modules = false\n    }\n",
			ignored: []string{"wasm_modules"},
		},
		{
			name:    "an engine kind Ptah does not model",
			body:    "    mode \"clickhouse\" {\n      policies = false\n      dictionaries = true\n    }\n",
			exclude: []string{"*[type=row_policy]"},
			ignored: []string{"dictionaries"},
		},
		{
			name:    "a shared kind asked for",
			body:    "    mode \"clickhouse\" {\n      tables = true\n      sensitive = DENY\n    }\n",
			ignored: []string{"tables"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			cfg, err := projectconfig.ParseAtlas(engineModeProject(test.body), "atlas.hcl", "tables")
			c.Assert(err, qt.IsNil)
			c.Assert(cfg.Schema.Mode.ExcludePatterns(), qt.DeepEquals, append(make([]string, 0), test.exclude...))
			var ignored []string
			for _, construct := range cfg.IgnoredConstructs {
				ignored = append(ignored, construct.Name)
			}
			c.Assert(ignored, qt.DeepEquals, test.ignored)
			unmanaged := slices.DeleteFunc(cfg.IgnoredConstructs, func(construct projectconfig.IgnoredAtlasConstruct) bool { return !construct.UnmanagedObjects })
			c.Assert(unmanaged, qt.HasLen, len(test.unmanaged))
			for i, construct := range unmanaged {
				c.Assert(construct.Name, qt.Equals, test.unmanaged[i])
			}
		})
	}
}

// TestParseAtlas_EngineMode_FailurePath refuses an engine block Ptah cannot
// carry out: a false value of a kind the unlabeled block leaves out for every
// engine, which Ptah cannot leave out of one alone, a label that names no
// engine, a value that is not a boolean, and the same block written twice.
func TestParseAtlas_EngineMode_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "a shared kind left out",
			body: "    mode \"clickhouse\" {\n      tables = false\n    }\n",
			want: `unsupported atlas.hcl construct "tables" at atlas.hcl:5: Ptah cannot leave tables out of clickhouse alone; .*`,
		},
		{
			name: "the schemas left out",
			body: "    mode \"clickhouse\" {\n      schemas = false\n    }\n",
			want: `unsupported atlas.hcl construct "schemas" at atlas.hcl:5: Ptah cannot leave schemas out of clickhouse alone; .*`,
		},
		{
			name: "an unknown engine",
			body: "    mode \"nosuch\" {\n      policies = false\n    }\n",
			want: `unsupported atlas.hcl construct "mode" at atlas.hcl:4`,
		},
		{
			name: "a value that is not a boolean",
			body: "    mode \"clickhouse\" {\n      policies = \"no\"\n    }\n",
			want: `.*policies.*`,
		},
		{
			name: "the same block twice",
			body: "    mode \"clickhouse\" {\n      policies = false\n    }\n    mode \"clickhouse\" {\n      policies = true\n    }\n",
			want: `duplicate mode "clickhouse" at atlas.hcl:7`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			cfg, err := projectconfig.ParseAtlas(engineModeProject(test.body), "atlas.hcl", "tables")
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(cfg.Schema.Mode.Engines, qt.HasLen, 0)
		})
	}
}
