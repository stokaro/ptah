package projectconfig_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

type atlasProjectConfigGolden struct {
	EnvName       string                     `json:"env_name"`
	DatabaseURL   string                     `json:"database_url"`
	DevURL        string                     `json:"dev_url"`
	SchemaSources []string                   `json:"schema_sources"`
	Exclude       []string                   `json:"exclude"`
	Migration     atlasMigrationConfigGolden `json:"migration"`
	Lint          atlasLintConfigGolden      `json:"lint"`
}

type atlasMigrationConfigGolden struct {
	Dir             string `json:"dir"`
	Format          string `json:"format"`
	RevisionFormat  string `json:"revision_format"`
	RevisionsSchema string `json:"revisions_schema"`
	LockTimeout     string `json:"lock_timeout"`
	ExecOrder       string `json:"exec_order"`
	TxMode          string `json:"tx_mode"`
}

type atlasLintConfigGolden struct {
	Latest *int `json:"latest"`
}

func TestParseAtlasProjectConfig(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`env "local" {
  url = "postgres://app@localhost:5432/app?sslmode=disable"
  dev = "docker://postgres/16/dev"
  src = ["file://schema.hcl", "schema.sql"]
  exclude = ["tmp_*"]
  migration {
    dir              = "file://migrations"
    format           = "atlas"
    revisions_schema = "atlas"
    lock_timeout     = "3s"
    exec_order       = "linear"
    tx_mode          = "none"
  }
  lint {
    latest = 5
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.EnvName, qt.Equals, "local")
	c.Assert(cfg.DatabaseURL, qt.Equals, "postgres://app@localhost:5432/app?sslmode=disable")
	c.Assert(cfg.DevURL, qt.Equals, "docker://postgres/16/dev")
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://schema.hcl", "schema.sql"})
	c.Assert(cfg.Exclude, qt.DeepEquals, []string{"tmp_*"})
	c.Assert(cfg.Migration.Dir, qt.Equals, "migrations")
	c.Assert(cfg.Migration.Format, qt.Equals, "atlas")
	c.Assert(cfg.Migration.RevisionsSchema, qt.Equals, "atlas")
	c.Assert(cfg.Migration.RevisionFormat, qt.Equals, "atlas")
	c.Assert(cfg.Migration.LockTimeout, qt.Equals, "3s")
	c.Assert(cfg.Migration.ExecOrder, qt.Equals, "linear")
	c.Assert(cfg.Migration.TxMode, qt.Equals, "none")
	c.Assert(cfg.Lint.Latest, qt.IsNotNil)
	c.Assert(*cfg.Lint.Latest, qt.Equals, 5)
}

func TestParseAtlasProjectConfigGolden_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		golden  string
		envName string
	}{
		{
			name:    "complete local environment",
			input:   "complete.hcl",
			golden:  "complete.golden.json",
			envName: "local",
		},
		{
			name:    "selected production environment",
			input:   "multiple-envs.hcl",
			golden:  "production.golden.json",
			envName: "production",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			raw := readAtlasProjectConfigFixture(c, tt.input)

			cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", tt.envName)
			c.Assert(err, qt.IsNil)

			got, err := json.MarshalIndent(newAtlasProjectConfigGolden(cfg), "", "  ")
			c.Assert(err, qt.IsNil)
			got = append(got, '\n')

			want := readAtlasProjectConfigFixture(c, tt.golden)
			c.Assert(string(got), qt.Equals, string(want))
		})
	}
}

// The unsupported-attribute fixture is not a failure path: `project` is a name
// the community binary parses and ignores, so refusing it is stricter than
// Atlas. The fixture is asserted from the tolerant side.
func TestParseAtlasProjectConfigGoldenUnknownAttributeIsIgnored(t *testing.T) {
	c := qt.New(t)
	raw := readAtlasProjectConfigFixture(c, "unsupported-attribute.hcl")

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "")

	c.Assert(err, qt.IsNil)
	names := make([]string, 0, len(cfg.IgnoredConstructs))
	for _, ignored := range cfg.IgnoredConstructs {
		names = append(names, ignored.Name)
	}
	c.Assert(names, qt.Contains, "project")
}

func TestParseAtlasProjectConfigGolden_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr string
	}{
		{
			name:    "hosted service block",
			input:   "unsupported-cloud.hcl",
			wantErr: `atlas block is not supported by the community version of Atlas`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			raw := readAtlasProjectConfigFixture(c, tt.input)

			_, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "")
			c.Assert(err, qt.ErrorMatches, tt.wantErr)
		})
	}
}

func readAtlasProjectConfigFixture(c *qt.C, name string) []byte {
	c.Helper()

	data, err := os.ReadFile(filepath.Join("testdata", "atlas", name))
	c.Assert(err, qt.IsNil)
	return data
}

func newAtlasProjectConfigGolden(cfg projectconfig.Config) atlasProjectConfigGolden {
	return atlasProjectConfigGolden{
		EnvName:       cfg.EnvName,
		DatabaseURL:   cfg.DatabaseURL,
		DevURL:        cfg.DevURL,
		SchemaSources: cfg.SchemaSources,
		Exclude:       cfg.Exclude,
		Migration: atlasMigrationConfigGolden{
			Dir:             cfg.Migration.Dir,
			Format:          cfg.Migration.Format,
			RevisionFormat:  cfg.Migration.RevisionFormat,
			RevisionsSchema: cfg.Migration.RevisionsSchema,
			LockTimeout:     cfg.Migration.LockTimeout,
			ExecOrder:       cfg.Migration.ExecOrder,
			TxMode:          cfg.Migration.TxMode,
		},
		Lint: atlasLintConfigGolden{
			Latest: cfg.Lint.Latest,
		},
	}
}

func TestParseAtlasProjectConfigPreservesMigrationDirURLSemantics(t *testing.T) {
	tests := []struct {
		name string
		dir  string
		want string
	}{
		{
			name: "file URL query",
			dir:  "file://migrations?format=atlas",
			want: "file://migrations?format=atlas",
		},
		{
			name: "encoded file URL path",
			dir:  "file://migration%20files",
			want: "file://migration%20files",
		},
		{
			name: "plain query-like path",
			dir:  "migrations?format=atlas",
			want: "migrations?format=atlas",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			raw := fmt.Appendf(nil, `env "local" {
  migration {
    dir = %q
  }
}
`, tt.dir)

			cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

			c.Assert(err, qt.IsNil)
			c.Assert(cfg.Migration.Dir, qt.Equals, tt.want)
		})
	}
}

func TestParseAtlasProjectConfigMigrationEnumIdentifiers(t *testing.T) {
	tests := []struct {
		name          string
		format        string
		execOrder     string
		wantFormat    string
		wantExecOrder string
	}{
		{
			name:          "atlas linear",
			format:        "atlas",
			execOrder:     "LINEAR",
			wantFormat:    "atlas",
			wantExecOrder: "linear",
		},
		{
			name:          "golang migrate linear skip",
			format:        "golang-migrate",
			execOrder:     "LINEAR_SKIP",
			wantFormat:    "golang-migrate",
			wantExecOrder: "linear-skip",
		},
		{
			name:          "goose non linear",
			format:        "goose",
			execOrder:     "NON_LINEAR",
			wantFormat:    "goose",
			wantExecOrder: "non-linear",
		},
		{
			name:          "flyway",
			format:        "flyway",
			execOrder:     "LINEAR",
			wantFormat:    "flyway",
			wantExecOrder: "linear",
		},
		{
			name:          "liquibase",
			format:        "liquibase",
			execOrder:     "LINEAR",
			wantFormat:    "liquibase",
			wantExecOrder: "linear",
		},
		{
			name:          "dbmate",
			format:        "dbmate",
			execOrder:     "LINEAR",
			wantFormat:    "dbmate",
			wantExecOrder: "linear",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			raw := fmt.Appendf(nil, `env "local" {
  migration {
    dir        = "file://migrations"
    format     = %s
    exec_order = %s
    tx_mode    = "file"
  }
}
`, tt.format, tt.execOrder)

			cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

			c.Assert(err, qt.IsNil)
			c.Assert(cfg.Migration.Dir, qt.Equals, "migrations")
			c.Assert(cfg.Migration.Format, qt.Equals, tt.wantFormat)
			c.Assert(cfg.Migration.ExecOrder, qt.Equals, tt.wantExecOrder)
			c.Assert(cfg.Migration.TxMode, qt.Equals, "file")
		})
	}
}

func TestParseAtlasProjectConfigMigrationEnumIdentifiersFailurePath(t *testing.T) {
	tests := []struct {
		name    string
		attr    string
		wantErr string
	}{
		{
			name:    "unknown format",
			attr:    "format = atals",
			wantErr: `atlas\.hcl "format" at atlas\.hcl:3 must be one of .*`,
		},
		{
			name:    "unknown execution order",
			attr:    "exec_order = LINER",
			wantErr: `atlas\.hcl "exec_order" at atlas\.hcl:3 must be one of .*`,
		},
		{
			name:    "unknown transaction mode",
			attr:    "tx_mode = files",
			wantErr: `cannot evaluate atlas\.hcl "tx_mode" at atlas\.hcl:3: .*Unknown variable.*`,
		},
		{
			name:    "enum traversal",
			attr:    "format = local.format",
			wantErr: `atlas\.hcl "format" at atlas\.hcl:3 must be one of .*`,
		},
		{
			name:    "uppercase format identifier",
			attr:    "format = ATLAS",
			wantErr: `atlas\.hcl "format" at atlas\.hcl:3 must be one of .*`,
		},
		{
			name:    "lowercase linear identifier",
			attr:    "exec_order = linear",
			wantErr: `atlas\.hcl "exec_order" at atlas\.hcl:3 must be one of .*`,
		},
		{
			name:    "lowercase linear skip identifier",
			attr:    "exec_order = linear_skip",
			wantErr: `atlas\.hcl "exec_order" at atlas\.hcl:3 must be one of .*`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			raw := fmt.Appendf(nil, `env "local" {
  migration {
    %s
  }
}
`, tt.attr)

			_, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

			c.Assert(err, qt.ErrorMatches, tt.wantErr)
		})
	}
}

func TestParseAtlasProjectConfigBareTxMode_HappyPath(t *testing.T) {
	for _, word := range []string{"none", "file", "all"} {
		t.Run(word, func(t *testing.T) {
			c := qt.New(t)
			raw := fmt.Appendf(nil, `env "local" {
  migration {
    tx_mode = %s
  }
}
`, word)

			cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

			c.Assert(err, qt.IsNil)
			c.Assert(cfg.StringValue(projectconfig.StringMigrationTxMode), qt.Equals,
				projectconfig.Value[string]{Value: word, Present: true})
		})
	}
}

func TestParseAtlasProjectConfigBareTxMode_FailurePath(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`env "local" {
  migration {
    tx_mode = none
  }
}
`)

	_, err := projectconfig.ParseAtlasWithOptions(raw, "atlas.hcl", projectconfig.AtlasLoadOptions{
		EnvName: "local", RejectBareTxMode: true,
	})

	c.Assert(err, qt.ErrorMatches, `cannot evaluate atlas\.hcl "tx_mode" at atlas\.hcl:3: .*Unknown variable.*`)
}

// The down template is read and merged like the template of every other migrate
// command.
func TestParseAtlasProjectConfigFormatMigrateDown(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`env "own" {
  format {
    migrate {
      down = "{{ .Target }}"
    }
  }
}
env "plain" {
}
`)

	own, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "own")
	c.Assert(err, qt.IsNil)
	plain, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "plain")
	c.Assert(err, qt.IsNil)

	template := projectconfig.Value[string]{Value: "{{ .Target }}", Present: true}
	c.Assert(own.StringValue(projectconfig.StringFormatMigrateDown), qt.Equals, template)
	c.Assert(plain.StringValue(projectconfig.StringFormatMigrateDown), qt.Equals, projectconfig.Value[string]{})
	c.Assert(projectconfig.Merge(own, plain).StringValue(projectconfig.StringFormatMigrateDown), qt.Equals, template)
	c.Assert(projectconfig.Merge(plain, own).StringValue(projectconfig.StringFormatMigrateDown), qt.Equals, template)
}

func TestParseAtlasProjectConfigEnvLintGit(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`env "ci" {
  lint {
    git {
      base = "master"
      dir  = "."
    }
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "ci")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Lint.GitBase, qt.Equals, "master")
	c.Assert(cfg.Lint.GitDir, qt.Equals, ".")
}

func TestParseAtlasProjectConfigGlobalLint(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`lint {
  git {
    base = "origin/master"
    dir  = "repo"
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Lint.GitBase, qt.Equals, "origin/master")
	c.Assert(cfg.Lint.GitDir, qt.Equals, "repo")
}

func TestParseAtlasProjectConfigLintPolicyBlocks(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`lint {
  destructive {
    error = false
  }
  concurrent_index {
    error = true
  }
  data_depend {
    error = false
  }
  incompatible {
    error = true
  }
  nestedtx {
    error = true
  }
}
env "ci" {
  lint {
    destructive {
      error = true
    }
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "ci")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Lint.RuleConfigs["destructive/drop-table"].Severity, qt.Equals, "error")
	c.Assert(cfg.Lint.RuleConfigs["locking/create-index"].Severity, qt.Equals, "")
	c.Assert(cfg.Lint.RuleConfigs["transaction/concurrent-index"].Severity, qt.Equals, "")
	c.Assert(cfg.Lint.RuleConfigs["data-dependent/add-not-null-column"].Severity, qt.Equals, "")
	c.Assert(cfg.Lint.RuleConfigs["rollout/rename"].Severity, qt.Equals, "")
	c.Assert(cfg.Lint.RuleConfigs["transaction/explicit-transaction"].Severity, qt.Equals, "")
}

func TestParseAtlasProjectConfigEnvOnlyLintPolicyBlocks(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`env "ci" {
  lint {
    destructive {
      error = false
    }
    concurrent_index {
      error = true
    }
    data_depend {
      error = false
    }
    incompatible {
      error = true
    }
    nestedtx {
      error = true
    }
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "ci")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Lint.RuleConfigs["destructive/drop-table"].Severity, qt.Equals, "warning")
	c.Assert(cfg.Lint.RuleConfigs["locking/create-index"].Severity, qt.Equals, "error")
	c.Assert(cfg.Lint.RuleConfigs["transaction/concurrent-index"].Severity, qt.Equals, "error")
	c.Assert(cfg.Lint.RuleConfigs["data-dependent/add-not-null-column"].Severity, qt.Equals, "warning")
	c.Assert(cfg.Lint.RuleConfigs["rollout/rename"].Severity, qt.Equals, "error")
	c.Assert(cfg.Lint.RuleConfigs["transaction/explicit-transaction"].Severity, qt.Equals, "error")
}

func TestParseAtlasProjectConfigEnvSchemaFormatAndDiffBlocks(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`env "local" {
  schema {
    src = ["file://schema.hcl"]
    mode {
      funcs       = false
      objects     = false
      tables      = false
      triggers    = false
      types       = false
      views       = false
      roles       = true
      schemas     = false
      permissions = false
      sensitive   = DENY
    }
  }
  format {
    schema {
      apply   = "{{ sql . }}"
      clean   = "{{ json . }}"
      diff    = "{{ len .Changes }}"
      inspect = "{{ json . }}"
    }
    migrate {
      apply  = "{{ json . }}"
      diff   = format("{{ json . | json_merge %q }}", jsonencode({ EnvName = "local" }))
      lint   = "{{ json .Files }}"
      status = "{{ json .Pending }}"
    }
  }
  diff {
    skip {
      drop_table = true
    }
    concurrent_index {
      create = true
      drop   = false
    }
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://schema.hcl"})
	c.Assert(cfg.Schema.Mode.Tables, qt.DeepEquals, projectconfig.ConfigBool{Value: false, Set: true})
	c.Assert(cfg.Schema.Mode.Funcs, qt.DeepEquals, projectconfig.ConfigBool{Value: false, Set: true})
	c.Assert(cfg.Schema.Mode.Objects, qt.DeepEquals, projectconfig.ConfigBool{Value: false, Set: true})
	c.Assert(cfg.Schema.Mode.Triggers, qt.DeepEquals, projectconfig.ConfigBool{Value: false, Set: true})
	c.Assert(cfg.Schema.Mode.Types, qt.DeepEquals, projectconfig.ConfigBool{Value: false, Set: true})
	c.Assert(cfg.Schema.Mode.Views, qt.DeepEquals, projectconfig.ConfigBool{Value: false, Set: true})
	c.Assert(cfg.Schema.Mode.Roles, qt.DeepEquals, projectconfig.ConfigBool{Value: true, Set: true})
	c.Assert(cfg.Schema.Mode.Permissions, qt.DeepEquals, projectconfig.ConfigBool{Value: false, Set: true})
	c.Assert(cfg.Schema.Mode.Schemas, qt.DeepEquals, projectconfig.ConfigBool{Value: false, Set: true})
	c.Assert(cfg.IgnoredConstructs, qt.HasLen, 1)
	c.Assert(cfg.IgnoredConstructs[0].Name, qt.Equals, "sensitive")
	c.Assert(cfg.Schema.Mode.ExcludePatterns(), qt.DeepEquals, []string{
		"*[type=schema]",
		"*[type=table]",
		"*[type=view|materialized_view|continuous_aggregate]",
		"*[type=trigger]",
		"*[type=function|aggregate]",
		"*[type=enum|domain|composite_type|range|type]",
		"*[type=grant|default_privilege]",
		"*[type=extension|sequence|publication|synonym|extended_property|filegroup|partition_function|partition_scheme|workload_entity|settings_profile|named_collection|" +
			"collation|dictionary|event|operator|operator_class|operator_family|cast|conversion|text_search_configuration|" +
			"text_search_dictionary|text_search_parser|text_search_template|database_object]",
	})
	c.Assert(cfg.Format.Schema.Apply, qt.Equals, "{{ sql . }}")
	c.Assert(cfg.Format.Schema.Clean, qt.Equals, "{{ json . }}")
	c.Assert(cfg.Format.Schema.Diff, qt.Equals, "{{ len .Changes }}")
	c.Assert(cfg.Format.Schema.Inspect, qt.Equals, "{{ json . }}")
	c.Assert(cfg.Format.Migrate.Apply, qt.Equals, "{{ json . }}")
	c.Assert(cfg.Format.Migrate.Diff, qt.Equals, `{{ json . | json_merge "{\"EnvName\":\"local\"}" }}`)
	c.Assert(cfg.Format.Migrate.Lint, qt.Equals, "{{ json .Files }}")
	c.Assert(cfg.Format.Migrate.Status, qt.Equals, "{{ json .Pending }}")
	c.Assert(cfg.Diff.Skip.DropTable, qt.DeepEquals, projectconfig.ConfigBool{Value: true, Set: true})
	c.Assert(cfg.Diff.ConcurrentIndex.Create, qt.DeepEquals, projectconfig.ConfigBool{Value: true, Set: true})
	c.Assert(cfg.Diff.ConcurrentIndex.Drop, qt.DeepEquals, projectconfig.ConfigBool{Value: false, Set: true})
}

// An env's skip block replaces the top-level one, and its diff block replaces
// the top-level concurrent_index block, as the community binary v1.4.0 reads
// them; atlas_env_diff_test.go holds the other measured shapes.
func TestParseAtlasProjectConfigEnvDiffOverridesGlobalDiff(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`diff {
  skip {
    drop_table = true
  }
  concurrent_index {
    create = true
  }
}
env "local" {
  diff {
    skip {
      drop_table = false
    }
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Diff.Skip.DropTable, qt.DeepEquals, projectconfig.ConfigBool{Value: false, Set: true})
	c.Assert(cfg.Diff.ConcurrentIndex.Create, qt.DeepEquals, projectconfig.ConfigBool{})
}

func TestParseAtlasProjectConfigEnvInheritsGlobalLint(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`lint {
  latest = 2
}
env "ci" {
  url = "sqlite://app.db"
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "ci")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.EnvName, qt.Equals, "ci")
	c.Assert(cfg.Lint.Latest, qt.IsNotNil)
	c.Assert(*cfg.Lint.Latest, qt.Equals, 2)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://app.db")
}

func TestParseAtlasProjectConfigEnvLintGitOverridesGlobalLatest(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`lint {
  latest = 2
}
env "ci" {
  lint {
    git {
      base = "main"
    }
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "ci")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Lint.Latest, qt.IsNil)
	c.Assert(cfg.Lint.GitBase, qt.Equals, "main")
}

func TestParseAtlasProjectConfigEnvLintLatestOverridesGlobalGit(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`lint {
  git {
    base = "main"
    dir  = "."
  }
}
env "ci" {
  lint {
    latest = 2
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "ci")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Lint.Latest, qt.IsNotNil)
	c.Assert(*cfg.Lint.Latest, qt.Equals, 2)
	c.Assert(cfg.Lint.GitBase, qt.Equals, "")
	c.Assert(cfg.Lint.GitDir, qt.Equals, "")
}

func TestParseAtlasProjectConfigAcceptsSingleSource(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`env "local" {
  src = "file://schema.hcl"
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://schema.hcl"})
}

func TestParseAtlasProjectConfigEvaluatesVariablesLocalsAndFunctions(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_TEST_DATABASE_URL", "sqlite://env.db")
	raw := []byte(`variable "schema_name" {
  description = "Schema file stem."
  default     = "app"
}

locals {
  schema_source = "file://${var.schema_name}.hcl"
  dev_url       = local.z_dev_url
  z_dev_url     = "${getenv("PTAH_TEST_DATABASE_URL")}?mode=dev"
}

env "local" {
  url = getenv("PTAH_TEST_DATABASE_URL")
  dev = local.dev_url
  src = local.schema_source
  lint {
    latest = 3
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://env.db")
	c.Assert(cfg.DevURL, qt.Equals, "sqlite://env.db?mode=dev")
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://app.hcl"})
	c.Assert(cfg.Lint.Latest, qt.IsNotNil)
	c.Assert(*cfg.Lint.Latest, qt.Equals, 3)
}

func TestParseAtlasProjectConfigVariableOverrideWinsOverDefault(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`variable "schema_name" {
  default = "app"
}

env "local" {
  src = "file://${var.schema_name}.hcl"
}
`)

	cfg, err := projectconfig.ParseAtlasWithOptions(raw, "atlas.hcl", projectconfig.AtlasLoadOptions{
		EnvName: "local",
		Vars:    []string{"schema_name=tenant"},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://tenant.hcl"})
}

// TestParseAtlasProjectConfigOverrideSkipsDefaultEvaluation pins the lazy
// default: a default expression that cannot evaluate in this environment (for
// example file() on a machine-specific path) must not fail an invocation that
// overrides the variable.
func TestParseAtlasProjectConfigOverrideSkipsDefaultEvaluation(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`variable "schema" {
  default = file("missing.txt")
}

env "local" {
  src = var.schema
}
`)

	cfg, err := projectconfig.ParseAtlasWithOptions(raw, "atlas.hcl", projectconfig.AtlasLoadOptions{
		EnvName: "local",
		Vars:    []string{"schema=file://override.hcl"},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://override.hcl"})
}

// TestParseAtlasProjectConfigErroringDefaultWithoutOverrideFails is the other
// direction of the lazy default: without an override the erroring default
// still fails loudly.
func TestParseAtlasProjectConfigErroringDefaultWithoutOverrideFails(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`variable "schema" {
  default = file("missing.txt")
}

env "local" {
  src = var.schema
}
`)

	_, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.ErrorMatches,
		`cannot evaluate atlas\.hcl "default" at atlas\.hcl:2: atlas\.hcl:2,.*missing\.txt.*`)
}

func TestParseAtlasProjectConfigRepeatedVariableOverrideBecomesList(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`variable "schema" {}

env "local" {
  src = var.schema
}
`)

	cfg, err := projectconfig.ParseAtlasWithOptions(raw, "atlas.hcl", projectconfig.AtlasLoadOptions{
		EnvName: "local",
		Vars: []string{
			"schema=file://a.hcl",
			"schema=file://b.hcl",
		},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://a.hcl", "file://b.hcl"})
}

// The refusal of an override says which one and by what rule, and holds no part
// of the text, which can be a password or the rest of one after a comma.
func TestParseAtlasProjectConfigRejectsMalformedVariableOverride(t *testing.T) {
	const rule = `an override is a CSV record of name=value fields, so a field that holds a comma or a double quote has to be quoted: "name=a,b"`
	tests := []struct {
		name string
		vars []string
		want string
	}{
		{name: "no value", vars: []string{"Zq7K"}, want: `field 1 of variable override 1 is not name=value; ` + rule},
		{name: "a comma in the value", vars: []string{"stage=dev", "login=Zq7K,k9L%m@/x y"}, want: `field 2 of variable override 2 is not name=value; ` + rule},
		{name: "a double quote in the value", vars: []string{`login=Zq7K"k9L%m`}, want: `parse the override of variable "login": parse error on line 1, column 11: bare " in non-quoted-field; ` + rule},
		{name: "a quoted field that does not end", vars: []string{`"login=Zq7K,k9L`}, want: `parse the override of variable "login": .*; ` + rule},
		{name: "a double quote before the name ends", vars: []string{`Zq7K"k9L=`}, want: `parse variable override 1: .*; ` + rule},
		{name: "no name", vars: []string{"=Zq7Kk9L"}, want: `field 1 of variable override 1 has an empty name; ` + rule},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := projectconfig.ParseAtlasWithOptions([]byte(`variable "login" {
  type      = string
  sensitive = true
}
`), "atlas.hcl", projectconfig.AtlasLoadOptions{Vars: test.vars})

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err.Error(), qt.Not(qt.Contains), "Zq7K")
			c.Assert(err.Error(), qt.Not(qt.Contains), "k9L")
		})
	}
}

// typedVariableConsumerHCL routes each typed variable into a config field that
// demands the declared cty type: lint.latest requires a number,
// diff.concurrent_index.create requires a bool, and src accepts a string list.
// A string that merely looked converted would fail those attribute parsers.
const typedVariableConsumerHCL = `env "local" {
  src     = var.sources
  exclude = ["${var.stem}_*"]
  lint {
    latest = var.latest
  }
  diff {
    concurrent_index {
      create = var.concurrent
    }
  }
}
`

func assertTypedVariableConfig(c *qt.C, cfg projectconfig.Config) {
	c.Helper()
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://a.hcl", "file://b.hcl"})
	c.Assert(cfg.Exclude, qt.DeepEquals, []string{"app_*"})
	c.Assert(cfg.Lint.Latest, qt.IsNotNil)
	c.Assert(*cfg.Lint.Latest, qt.Equals, 3)
	c.Assert(cfg.Diff.ConcurrentIndex.Create.Set, qt.IsTrue)
	c.Assert(cfg.Diff.ConcurrentIndex.Create.Value, qt.IsTrue)
}

func TestParseAtlasProjectConfigTypedVariableDefaults(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`variable "stem" {
  type    = string
  default = "app"
}

variable "latest" {
  type    = number
  default = 3
}

variable "concurrent" {
  type    = bool
  default = true
}

variable "sources" {
  type    = list(string)
  default = ["file://a.hcl", "file://b.hcl"]
}

` + typedVariableConsumerHCL)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	assertTypedVariableConfig(c, cfg)
}

func TestParseAtlasProjectConfigTypedVariableConvertsCompatibleDefault(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`variable "latest" {
  type    = number
  default = "3"
}

env "local" {
  lint {
    latest = var.latest
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Lint.Latest, qt.IsNotNil)
	c.Assert(*cfg.Lint.Latest, qt.Equals, 3)
}

func TestParseAtlasProjectConfigTypedVariableOverridesConvert(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`variable "stem" {
  type = string
}

variable "latest" {
  type = number
}

variable "concurrent" {
  type = bool
}

variable "sources" {
  type = list(string)
}

` + typedVariableConsumerHCL)

	cfg, err := projectconfig.ParseAtlasWithOptions(raw, "atlas.hcl", projectconfig.AtlasLoadOptions{
		EnvName: "local",
		Vars: []string{
			"stem=app",
			"latest=3",
			"concurrent=true",
			"sources=file://a.hcl",
			"sources=file://b.hcl",
		},
	})

	c.Assert(err, qt.IsNil)
	assertTypedVariableConfig(c, cfg)
}

func TestParseAtlasProjectConfigTypedListVariableSingleOverride(t *testing.T) {
	c := qt.New(t)
	// url = jsonencode(var.sources) is shape-revealing: src accepts a bare
	// string as well as a list, so only the JSON rendering proves the single
	// override became a one-element list rather than staying a scalar.
	raw := []byte(`variable "sources" {
  type = list(string)
}

env "local" {
  src = var.sources
  url = jsonencode(var.sources)
}
`)

	cfg, err := projectconfig.ParseAtlasWithOptions(raw, "atlas.hcl", projectconfig.AtlasLoadOptions{
		EnvName: "local",
		Vars:    []string{"sources=file://only.hcl"},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://only.hcl"})
	c.Assert(cfg.DatabaseURL, qt.Equals, `["file://only.hcl"]`)
}

// TestParseAtlasProjectConfigTypedVariableOverrideWrongShape covers the
// override shape boundary, including the rejecting side of cty's
// bool-conversion asymmetry: "True" and "yes" are wrong-shape errors while
// "1" converts (pinned by
// TestParseAtlasProjectConfigBoolOverrideNumericString below).
func TestParseAtlasProjectConfigTypedVariableOverrideWrongShape(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		vars []string
		err  string
	}{
		{
			name: "number rejects non-numeric override",
			raw: `variable "latest" {
  type = number
}
`,
			vars: []string{"latest=abc"},
			err:  `atlas\.hcl variable "latest" expects number, got --var value "abc"`,
		},
		{
			name: "bool rejects non-bool override",
			raw: `variable "concurrent" {
  type = bool
}
`,
			vars: []string{"concurrent=maybe"},
			err:  `atlas\.hcl variable "concurrent" expects bool, got --var value "maybe"`,
		},
		{
			name: "bool rejects capitalized True override",
			raw: `variable "concurrent" {
  type = bool
}
`,
			vars: []string{"concurrent=True"},
			err:  `atlas\.hcl variable "concurrent" expects bool, got --var value "True"`,
		},
		{
			name: "string rejects repeated overrides",
			raw: `variable "url" {
  type = string
}
`,
			vars: []string{"url=sqlite://a.db", "url=sqlite://b.db"},
			err:  `atlas\.hcl variable "url" expects string, got 2 --var values`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := projectconfig.ParseAtlasWithOptions([]byte(tt.raw), "atlas.hcl", projectconfig.AtlasLoadOptions{
				Vars: tt.vars,
			})

			c.Assert(err, qt.ErrorMatches, tt.err)
		})
	}
}

// TestParseAtlasProjectConfigBoolOverrideNumericString pins the accepted side
// of cty's bool-conversion asymmetry: "1" converts to true. Routing the value
// into diff.concurrent_index.create, which demands a real cty bool, proves
// the conversion happened rather than a string passing through.
func TestParseAtlasProjectConfigBoolOverrideNumericString(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`variable "concurrent" {
  type = bool
}

env "local" {
  diff {
    concurrent_index {
      create = var.concurrent
    }
  }
}
`)

	cfg, err := projectconfig.ParseAtlasWithOptions(raw, "atlas.hcl", projectconfig.AtlasLoadOptions{
		EnvName: "local",
		Vars:    []string{"concurrent=1"},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Diff.ConcurrentIndex.Create.Set, qt.IsTrue)
	c.Assert(cfg.Diff.ConcurrentIndex.Create.Value, qt.IsTrue)
}

func TestParseAtlasProjectConfigSensitiveVariableEvaluates(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`variable "url" {
  type      = string
  sensitive = true
  default   = "sqlite://secret.db"
}

env "local" {
  url = var.url
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://secret.db")
}

func TestParseAtlasProjectConfigSensitiveVariableRedactsOverrideError(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`variable "token" {
  type      = number
  sensitive = true
}

env "local" {
  lint {
    latest = var.token
  }
}
`)

	_, err := projectconfig.ParseAtlasWithOptions(raw, "atlas.hcl", projectconfig.AtlasLoadOptions{
		EnvName: "local",
		Vars:    []string{"token=hunter2-secret"},
	})

	c.Assert(err, qt.ErrorMatches, `atlas\.hcl variable "token" expects number, got --var value \(sensitive value\)`)
	c.Assert(err.Error(), qt.Not(qt.Contains), "hunter2-secret")
}

// TestParseAtlasProjectConfigTypedVariableWithoutDefaultRequiresVar pins the
// native-binary path: the native ptah CLI has no --var flag, so a typed
// variable without a default must fail with the existing named error.
func TestParseAtlasProjectConfigTypedVariableWithoutDefaultRequiresVar(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`variable "schema_file" {
  type        = string
  description = "Path to the SQL schema file used as the desired state"
}

env "dev" {
  src = "file://${var.schema_file}"
  dev = "sqlite://dev?mode=memory"
}
`)

	_, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "dev")

	c.Assert(err, qt.ErrorMatches, `atlas\.hcl variable "schema_file" requires a default or --var schema_file=value`)
}

// TestLoadAtlasProjectConfigTypedVariableDefault pins the other half of the
// native-binary path: loading atlas.hcl without variable overrides must
// evaluate a typed variable through its default.
func TestLoadAtlasProjectConfigTypedVariableDefault(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	atlasPath := filepath.Join(dir, "atlas.hcl")
	c.Assert(os.WriteFile(atlasPath, []byte(`variable "schema_file" {
  type    = string
  default = "schema.sql"
}

env "dev" {
  src = "file://${var.schema_file}"
  dev = "sqlite://dev?mode=memory"
}
`), 0o600), qt.IsNil)

	cfg, err := projectconfig.LoadAtlasFile(atlasPath, "dev")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://schema.sql"})
}

func TestLoadAtlasProjectConfigEvaluatesFileFunction(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	atlasPath := filepath.Join(dir, "atlas.hcl")
	c.Assert(os.WriteFile(filepath.Join(dir, "database-url.txt"), []byte(`sqlite://file-function.db`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(atlasPath, []byte(`locals {
  database_url = file("database-url.txt")
}

env "local" {
  url = local.database_url
}
`), 0o600), qt.IsNil)

	cfg, err := projectconfig.LoadAtlasFile(atlasPath, "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://file-function.db")
}

func TestLoadAtlasProjectConfigEvaluatesHCLSchemaDataSourcePath(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	atlasPath := filepath.Join(dir, "atlas.hcl")
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.hcl"), []byte(`schema "main" {}`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(atlasPath, []byte(`data "hcl_schema" "app" {
  path = "schema.hcl"
}

env "local" {
  src = data.hcl_schema.app.url
}
`), 0o600), qt.IsNil)

	cfg, err := projectconfig.LoadAtlasFile(atlasPath, "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://schema.hcl"})
}

func TestLoadAtlasProjectConfigEvaluatesFilesetHCLSchemaDataSource(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	schemaDir := filepath.Join(dir, "schema")
	c.Assert(os.Mkdir(schemaDir, 0o700), qt.IsNil)
	c.Assert(os.Mkdir(filepath.Join(schemaDir, "nested"), 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(schemaDir, "b.hcl"), []byte(`schema "main" {}`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(schemaDir, "a.hcl"), []byte(`schema "main" {}`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(schemaDir, "nested", "c.hcl"), []byte(`schema "main" {}`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "ignored.sql"), []byte(`CREATE TABLE ignored (id int);`), 0o600), qt.IsNil)
	atlasPath := filepath.Join(dir, "atlas.hcl")
	c.Assert(os.WriteFile(atlasPath, []byte(`data "hcl_schema" "app" {
  paths = fileset("schema/**/*.hcl")
}

env "local" {
  src = data.hcl_schema.app.url
}
`), 0o600), qt.IsNil)

	cfg, err := projectconfig.LoadAtlasFile(atlasPath, "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{
		"file://schema/a.hcl",
		"file://schema/b.hcl",
		"file://schema/nested/c.hcl",
	})
}

func TestParseAtlasFSWithOptionsEvaluatesFunctionsThroughProvidedFS(t *testing.T) {
	c := qt.New(t)
	projectFS := fstest.MapFS{
		"database-url.txt":  {Data: []byte("sqlite://rooted.db")},
		"schema/a.hcl":      {Data: []byte(`schema "main" {}`)},
		"schema/nested.hcl": {Data: []byte(`schema "main" {}`)},
	}
	raw := []byte(`locals {
  database_url = file("database-url.txt")
}

data "hcl_schema" "app" {
  paths = fileset("schema/**/*.hcl")
}

env "local" {
  url = local.database_url
  src = data.hcl_schema.app.url
}
`)

	cfg, err := projectconfig.ParseAtlasFSWithOptions(
		raw,
		"/path/that/must/not/be-read/atlas.hcl",
		projectFS,
		projectconfig.AtlasLoadOptions{EnvName: "local"},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://rooted.db")
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{
		"file://schema/a.hcl",
		"file://schema/nested.hcl",
	})
}

func TestParseAtlasProjectConfigSelectsEnv(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`env "dev" {
  url = "postgres://dev/db"
}
env "prod" {
  url = "postgres://prod/db"
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "prod")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.EnvName, qt.Equals, "prod")
	c.Assert(cfg.DatabaseURL, qt.Equals, "postgres://prod/db")

	cfg, err = projectconfig.ParseAtlas(raw, "atlas.hcl", "")
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.EnvName, qt.Equals, "")
	c.Assert(cfg.DatabaseURL, qt.Equals, "")
}

func TestParseAtlasProjectConfigSkipsUnselectedEnvEvaluation(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`env "dev" {
  url = "sqlite://dev.db"
}
env "prod" {
  url = missing.value
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "dev")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://dev.db")

	_, err = projectconfig.ParseAtlas(raw, "atlas.hcl", "prod")
	c.Assert(err, qt.ErrorMatches, `cannot evaluate atlas\.hcl "url" at atlas\.hcl:5: .*Unknown variable.*`)
}

// Label arity and duplicate blocks are the two positions still refused in an
// unselected env; the community binary accepts both. They are tracked as known
// remaining divergences rather than folded into the unknown-name tolerance.
// The community binary never decodes an env it was not asked for, so an unknown
// name there is accepted -- measured: `--env dev` with an unresolvable reference
// in `prod` exits 0.
func TestParseAtlasProjectConfigAcceptsUnknownNamesInUnselectedEnv(t *testing.T) {
	tests := []struct {
		name string
		raw  string
	}{
		{
			name: "environment attribute",
			raw: `env "dev" {
  url = "sqlite://dev.db"
}
env "prod" {
  url     = missing.value
  project = "production"
}
`,
		},
		{
			name: "environment block",
			raw: `env "dev" {
  url = "sqlite://dev.db"
}
env "prod" {
  url = missing.value
  cloud {}
}
`,
		},
		{
			name: "nested migration attribute",
			raw: `env "dev" {
  url = "sqlite://dev.db"
}
env "prod" {
  url = missing.value
  migration {
    dir        = "file://migrations"
    remote_dir = "atlas://team/project"
  }
}
`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := projectconfig.ParseAtlas([]byte(test.raw), "atlas.hcl", "dev")

			c.Assert(err, qt.IsNil)
		})
	}
}

func TestParseAtlasProjectConfigUnsupportedConstructsInUnselectedEnv(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		wantErr string
	}{
		{
			name: "labeled nested block",
			raw: `env "dev" {
  url = "sqlite://dev.db"
}
env "prod" {
  url = missing.value
  migration "remote" {
    dir = "file://migrations"
  }
}
`,
			wantErr: `unsupported atlas\.hcl construct "migration" at atlas\.hcl:6`,
		},
		{
			name: "duplicate nested block",
			raw: `env "dev" {
  url = "sqlite://dev.db"
}
env "prod" {
  url = missing.value
  migration {
    dir = "file://migrations"
  }
  migration {
    dir = "file://other"
  }
}
`,
			wantErr: `unsupported atlas\.hcl construct "migration" at atlas\.hcl:9`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := projectconfig.ParseAtlas([]byte(test.raw), "atlas.hcl", "dev")

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

func TestLoadAtlasProjectConfigEmptyEnvURLOverridesPtahFallback(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	atlasPath := filepath.Join(dir, "atlas.hcl")
	ptahPath := filepath.Join(dir, "ptah.yaml")
	c.Assert(os.WriteFile(ptahPath, []byte(`url: sqlite://ptah-fallback.db
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(atlasPath, []byte(`env "local" {
  url = getenv("PTAH_TEST_UNSET_DATABASE_URL")
}
`), 0o600), qt.IsNil)

	cfg, err := projectconfig.Load(projectconfig.LoadOptions{
		PtahPath:  ptahPath,
		AtlasPath: atlasPath,
		EnvName:   "local",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "")
}

// TestParseAtlasProjectConfigSelectsUnlabeledEnvByName holds that an unlabeled
// env whose name reads atlas.env is reached by naming it, as a labeled one is.
func TestParseAtlasProjectConfigSelectsUnlabeledEnvByName(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`env {
  name = atlas.env
  url  = "postgres://default/db"
  migration {
    dir = "file://migrations"
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.EnvName, qt.Equals, "local")
	c.Assert(cfg.DatabaseURL, qt.Equals, "postgres://default/db")
	c.Assert(cfg.Migration.Dir, qt.Equals, "migrations")
	c.Assert(cfg.Migration.Format, qt.Equals, "atlas")
	c.Assert(cfg.Migration.RevisionFormat, qt.Equals, "atlas")
}

// TestParseAtlasProjectConfigSelectsNoEnvWithoutAName holds that an unlabeled
// env block is not a default either: with no name, neither it nor the labeled
// block beside it is selected.
func TestParseAtlasProjectConfigSelectsNoEnvWithoutAName(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`env {
  url = "postgres://default/db"
}
env "prod" {
  url = "postgres://prod/db"
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.EnvName, qt.Equals, "")
	c.Assert(cfg.DatabaseURL, qt.Equals, "")
}

// TestParseAtlasProjectConfigToleratesConstructsCEIgnores covers atlas.hcl names
// that are real Atlas constructs but that the community binary parses and never
// acts on. Refusing them would be stricter than Atlas; each was measured by
// planting a value the field cannot hold and confirming the community binary
// reports no decode failure, with a name it does decode used as the control in
// the same command.
//
// Names the community binary DOES decode stay out of the tolerance --
// sweeping those in would accept a policy and silently not enforce it. The
// handling is by scope-qualified path, not by bare name: `repo` under
// env.schema is the construct the community binary type-checks, so it is
// decoded into the IR, while `repo` anywhere else is an unknown name and is
// tolerated. Without the scope qualification one arm would swallow the other.
func TestParseAtlasProjectConfigEnforcedNamesAreScopeQualified(t *testing.T) {
	c := qt.New(t)

	decoded := `env "local" {
  url = "sqlite://s.db"
  schema {
    repo {
      name = "app"
    }
  }
}
`
	cfg, err := projectconfig.ParseAtlas([]byte(decoded), "atlas.hcl", "local")
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Schema.Repo.Name, qt.Equals, "app")
	decodedNames := make([]string, 0, len(cfg.IgnoredConstructs))
	for _, ignored := range cfg.IgnoredConstructs {
		decodedNames = append(decodedNames, ignored.Name)
	}
	c.Assert(decodedNames, qt.Not(qt.Contains), "repo")

	// `diff`, not `migration`. Both env.schema and env.migration decode `repo`
	// into a struct on the pinned community binary -- `migration { repo =
	// "x" }` exits 1 there -- so `migration` does not separate the scopes.
	// `env.diff` does: `diff { repo = "x" }` exits 0 on that binary.
	elsewhere := `env "local" {
  url = "sqlite://s.db"
  diff {
    repo = "x"
  }
}
`
	cfg, err = projectconfig.ParseAtlas([]byte(elsewhere), "atlas.hcl", "local")
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Schema.Repo.Name, qt.Equals, "")
	names := make([]string, 0, len(cfg.IgnoredConstructs))
	for _, ignored := range cfg.IgnoredConstructs {
		names = append(names, ignored.Name)
	}
	c.Assert(names, qt.Contains, "repo")
}

func TestParseAtlasProjectConfigToleratesConstructsCEIgnores(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		ignored string
	}{
		{
			name: "schema mode sensitive allow",
			raw: `env "local" {
  schema {
    mode {
      sensitive = "ALLOW"
    }
  }
}
`,
			ignored: "sensitive",
		},
		{
			name: "lint format attr",
			raw: `lint {
  format = "{{ json . }}"
}
`,
			ignored: "format",
		},
		{
			name: "lint destructive force",
			raw: `lint {
  destructive {
    force = true
  }
}
`,
			ignored: "force",
		},
		{
			name: "lint custom rule",
			raw: `lint {
  rule "hcl" "custom" {
    src = ["schema.rule.hcl"]
  }
}
`,
			ignored: "rule",
		},
		{
			name: "lint ownership block",
			raw: `lint {
  ownership "github" {
    repo = "stokaro/ptah"
  }
}
`,
			ignored: "ownership",
		},
		{
			name: "unknown migration attribute",
			raw: `env "local" {
  migration {
    remote_dir = "atlas://example"
  }
}
`,
			ignored: "remote_dir",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			cfg, err := projectconfig.ParseAtlas([]byte(tt.raw), "atlas.hcl", "local")

			c.Assert(err, qt.IsNil)
			names := make([]string, 0, len(cfg.IgnoredConstructs))
			for _, ignored := range cfg.IgnoredConstructs {
				names = append(names, ignored.Name)
			}
			c.Assert(names, qt.Contains, tt.ignored)
		})
	}
}

func TestParseAtlasProjectConfigRejectsUnsupportedConstructs(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		err  string
	}{
		{
			name: "unknown lint analyzer child",
			raw: `lint {
  destructive {
    invalid_child {
      match = "deprecated_.+"
    }
  }
}
`,
			err: `unsupported atlas\.hcl construct "invalid_child" at atlas\.hcl:3`,
		},
		{
			name: "lint duplicate destructive block",
			raw: `lint {
  destructive {
    error = true
  }
  destructive {
    error = false
  }
}
`,
			err: `unsupported atlas\.hcl construct "destructive" at atlas\.hcl:5`,
		},
		{
			// Same duplicate-block policy the `destructive` row above pins,
			// applied to the analyzer stokaro/ptah#1048 added. The community
			// binary accepts the duplicate and honors the first block --
			// measured, `condrop { error = true }` followed by
			// `condrop { error = false }` still exits 1 -- so Ptah is stricter
			// here. That is the safe direction, and it is a parser-wide rule
			// rather than anything specific to condrop.
			name: "lint duplicate constraint drop block",
			raw: `lint {
  condrop {
    error = true
  }
  condrop {
    error = false
  }
}
`,
			err: `unsupported atlas\.hcl construct "condrop" at atlas\.hcl:5`,
		},
		{
			name: "cloud block",
			raw: `atlas {
  cloud {}
}
`,
			err: `atlas block is not supported by the community version of Atlas`,
		},
		{
			// A name Atlas itself does not define is refused where it is
			// written: there is no declaration shape to validate and no value
			// to postpone. That is a different rule from a name Atlas defines
			// and Ptah cannot resolve, which stays lazy until something reads
			// it -- see TestParseAtlasProjectConfigToleratesAnUnreadDataSource
			// for the tolerance and
			// TestParseAtlas_ReferencedUnimplementedRemoteDataSourceStillRefuses
			// for the refusal at the reference.
			name: "unsupported data source",
			raw: `data "definitely_unknown" "app" {
	}
	`,
			err: `unsupported atlas\.hcl construct "data.definitely_unknown" at atlas\.hcl:1`,
		},
		{
			name: "unsupported hcl schema data attribute",
			raw: `data "hcl_schema" "app" {
	  path  = "schema.hcl"
	  query = "table.users"
	}
	env "local" {
	  src = data.hcl_schema.app.url
	}
	`,
			err: `unsupported atlas\.hcl construct "query" at atlas\.hcl:3`,
		},
		{
			name: "variable without default",
			raw: `variable "url" {}
env "local" {
  url = var.url
}
`,
			err: `atlas\.hcl variable "url" requires a default or --var url=value`,
		},
		{
			name: "variable object type is unsupported",
			raw: `variable "conn" {
  type = object({ url = unknown })
}
`,
			err: `atlas\.hcl variable "conn" type at atlas\.hcl:2 is not supported: supported types are bool, int, number, string, list, map, set, object and tuple`,
		},
		{
			name: "variable map element type is unsupported",
			raw: `variable "labels" {
  type = map(bogus)
}
`,
			err: `atlas\.hcl variable "labels" type at atlas\.hcl:2 is not supported: supported types are bool, int, number, string, list, map, set, object and tuple`,
		},
		{
			name: "variable tuple type is unsupported",
			raw: `variable "pair" {
  type = tuple([string, unknown])
}
`,
			err: `atlas\.hcl variable "pair" type at atlas\.hcl:2 is not supported: supported types are bool, int, number, string, list, map, set, object and tuple`,
		},
		{
			name: "variable list of unknown type is unsupported",
			raw: `variable "ports" {
  type = list(wrong)
}
`,
			err: `atlas\.hcl variable "ports" type at atlas\.hcl:2 is not supported: supported types are bool, int, number, string, list, map, set, object and tuple`,
		},
		{
			name: "variable default does not match type",
			raw: `variable "latest" {
  type    = number
  default = ["nope"]
}
`,
			err: `atlas\.hcl variable "latest" default does not match type number at atlas\.hcl:3`,
		},
		{
			name: "variable sensitive requires a bool",
			raw: `variable "url" {
  sensitive = "yes"
  default   = "sqlite://typed.db"
}
`,
			err: `atlas\.hcl "sensitive" at atlas\.hcl:2 must be a bool`,
		},
		{
			name: "variable validation blocks invalid defaults",
			raw: `variable "url" {
  type    = string
  default = "sqlite://typed.db"
  validation {
    condition     = false
    error_message = "incorrect default"
  }
}
`,
			err: `variable "url" validation at atlas\.hcl:4,.*: incorrect default`,
		},
		{
			name: "duplicate local",
			raw: `locals {
  url = "sqlite://first.db"
}
locals {
  url = "sqlite://second.db"
}
`,
			err: `duplicate atlas\.hcl local "url" at atlas\.hcl:5`,
		},
		{
			name: "file function rejects parent traversal",
			raw: `env "local" {
  url = file("../secret.txt")
}
`,
			err: `cannot evaluate atlas\.hcl "url" at atlas\.hcl:2: .*path escapes atlas\.hcl directory.*`,
		},
		{
			name: "file function rejects absolute paths",
			raw: `env "local" {
  url = file("/tmp/secret.txt")
}
`,
			err: `cannot evaluate atlas\.hcl "url" at atlas\.hcl:2: .*absolute paths are not supported.*`,
		},
		{
			name: "hcl schema data source rejects remote path",
			raw: `data "hcl_schema" "app" {
	  path = "https://example.com/schema.hcl"
	}
	env "local" {
	  src = data.hcl_schema.app.url
	}
	`,
			err: `atlas\.hcl "path" at atlas\.hcl:2: unsupported URL scheme: https://example\.com/schema\.hcl`,
		},
		{
			name: "fileset rejects parent traversal",
			raw: `data "hcl_schema" "app" {
	  paths = fileset("../*.hcl")
	}
	env "local" {
	  src = data.hcl_schema.app.url
	}
	`,
			err: `cannot evaluate atlas\.hcl "paths" at atlas\.hcl:2: .*`,
		},
		{
			name: "duplicate migration block",
			raw: `env "local" {
  migration {}
  migration {}
}
`,
			err: `unsupported atlas\.hcl construct "migration" at atlas\.hcl:3`,
		},
		{
			name: "exclude object",
			raw: `env "local" {
  exclude = { tmp = "tmp_*" }
}
`,
			err: `atlas\.hcl "exclude" at atlas\.hcl:2 must be a list of strings`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := projectconfig.ParseAtlas([]byte(tt.raw), "atlas.hcl", "local")

			c.Assert(err, qt.ErrorMatches, tt.err)
		})
	}
}

func TestLoadMergesAtlasOverPtah(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	ptahPath := filepath.Join(dir, "ptah.yaml")
	atlasPath := filepath.Join(dir, "atlas.hcl")
	c.Assert(os.WriteFile(ptahPath, []byte(`url: postgres://ptah/db
exclude: [tmp_*]
migration:
  dir: ./ptah-migrations
  revisions_schema: revisions
  lock_timeout: 1s
  exec_order: non-linear
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(atlasPath, []byte(`env "local" {
  url = "postgres://atlas/db"
  src = []
  exclude = []
  migration {
    dir              = "file://atlas-migrations"
    revisions_schema = ""
    lock_timeout     = ""
  }
}
`), 0o600), qt.IsNil)

	cfg, err := projectconfig.Load(projectconfig.LoadOptions{
		PtahPath:  ptahPath,
		AtlasPath: atlasPath,
		EnvName:   "local",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "postgres://atlas/db")
	c.Assert(cfg.SchemaSources, qt.DeepEquals, make([]string, 0))
	c.Assert(cfg.Exclude, qt.DeepEquals, make([]string, 0))
	c.Assert(cfg.Migration.Dir, qt.Equals, "atlas-migrations")
	c.Assert(cfg.Migration.RevisionsSchema, qt.Equals, "")
	c.Assert(cfg.Migration.LockTimeout, qt.Equals, "")
	c.Assert(cfg.Migration.ExecOrder, qt.Equals, "non-linear")
	c.Assert(cfg.Migration.Format, qt.Equals, "atlas")
	c.Assert(cfg.Migration.RevisionFormat, qt.Equals, "atlas")
}

func TestParseAtlasProjectConfigGlobalLintLogFeedsFormat(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`lint {
  latest = 1
  destructive {
    error = false
  }
  log = "{{ range .Files }}{{ println .Name }}{{ end }}"
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "")

	c.Assert(err, qt.IsNil)
	// lint.log feeds the same format IR as format.migrate.lint.
	c.Assert(cfg.Format.Migrate.Lint, qt.Equals, "{{ range .Files }}{{ println .Name }}{{ end }}")
	// The analysis parts of the lint block remain intact alongside log.
	c.Assert(cfg.Lint.Latest, qt.IsNotNil)
	c.Assert(*cfg.Lint.Latest, qt.Equals, 1)
	c.Assert(cfg.Lint.RuleConfigs["destructive/drop-table"].Severity, qt.Equals, "warning")
}

func TestParseAtlasProjectConfigEnvLintLogOverridesGlobal(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`lint {
  latest = 1
  log = "GLOBAL"
}
env "ci" {
  lint {
    latest = 2
    log = "{{ len .Files | println }}"
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "ci")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Format.Migrate.Lint, qt.Equals, "{{ len .Files | println }}")
	c.Assert(cfg.Lint.Latest, qt.IsNotNil)
	c.Assert(*cfg.Lint.Latest, qt.Equals, 2)
}

func TestParseAtlasProjectConfigEnvInheritsGlobalLintLog(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`lint {
  log = "GLOBAL"
}
env "ci" {
  lint {
    latest = 3
  }
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "ci")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Format.Migrate.Lint, qt.Equals, "GLOBAL")
	c.Assert(cfg.Lint.Latest, qt.IsNotNil)
	c.Assert(*cfg.Lint.Latest, qt.Equals, 3)
}

func TestParseAtlasProjectConfigLintLogRejectsEmpty(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`lint {
  log = ""
}
`)

	_, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "")

	c.Assert(err, qt.IsNotNil)
}

// TestAtlasParserDistinguishesFailureClasses pins that an unknown NAME, a bad
// VALUE on a known key, and an expression that cannot be evaluated produce
// three different errors.
//
// Collapsing them into one message is the specific regression this test exists
// to catch. The distinction is
// load-bearing: Atlas CE tolerates an unknown name while still failing on the
// other two, so an accept-and-ignore change has to relax exactly one branch.
// While the three share a message, no test can tell whether a refusal came from
// the branch meant to relax or from one meant to stay, and a relaxation would
// silently turn real agreements with CE into coincidental ones.
func TestAtlasParserDistinguishesFailureClasses(t *testing.T) {
	c := qt.New(t)

	const envBody = `
  dev = "sqlite://dev.db?mode=memory&_fk=1"
}
`
	tests := []struct {
		name    string
		urlExpr string
		wantErr string
	}{
		{
			name:    "evaluation failure on a known key",
			urlExpr: "var.nope",
			wantErr: `cannot evaluate atlas\.hcl "url" .*`,
		},
		{
			name:    "wrong value type on a known key",
			urlExpr: "42",
			wantErr: `atlas\.hcl "url" .* must be a string`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			body := "env \"local\" {\n  url = " + tt.urlExpr + envBody
			_, err := projectconfig.ParseAtlas([]byte(body), "atlas.hcl", "local")
			c.Assert(err, qt.IsNotNil)
			c.Assert(err, qt.ErrorMatches, tt.wantErr)
		})
	}

	// The third class, for contrast: an unknown NAME still has its own message
	// and must not be reported as either of the two above.
	//
	// A misspelled analyzer option remains unsupported.
	unknown := "env \"local\" {\n  lint {\n    destructive {\n      invalid_child {\n        match = \"x\"\n      }\n    }\n  }\n  url = \"sqlite://m.db\"" + envBody
	_, err := projectconfig.ParseAtlas([]byte(unknown), "atlas.hcl", "local")
	c.Assert(err, qt.IsNotNil)
	c.Assert(err, qt.ErrorMatches, `unsupported atlas\.hcl construct "invalid_child" .*`)
}

// TestAtlasHCLSchemaPathNamesTheRuleItBreaks pins the fourth failure class:
// a supported key given a value that breaks a rule of this parser.
//
// `path` and `paths` are supported keys, so reporting either refusal as
// `unsupported atlas.hcl construct "path"` names the key, which is the one
// thing here that is not the problem, and collapses two unrelated rules onto
// one string so that neither a reader nor a test can tell an absolute path from
// a scheme ptah does not fetch. The reasons exist already: atlasLocalFSPath
// returns them intact, and atlasLocalFileURL four lines away must not produce
// them and then replace them -- see the file() rows in
// TestParseAtlasProjectConfigRejectsUnsupportedConstructs.
//
// This is stokaro/ptah#935 item 4b. Exit codes do not move; only the message
// does.
func TestAtlasHCLSchemaPathNamesTheRuleItBreaks(t *testing.T) {
	const envBody = `
env "local" {
  url = "sqlite://file.db"
  src = data.hcl_schema.s.url
}
`
	tests := []struct {
		name       string
		dataBody   string
		wantErr    string
		wantAbsent []string
	}{
		{
			name:     "absolute path names the absolute-path rule",
			dataBody: `  path = "/etc/absolute.hcl"`,
			wantErr: `atlas\.hcl "path" at atlas\.hcl:2: absolute paths are not supported: ` +
				`/etc/absolute\.hcl: give a path relative to the directory holding atlas\.hcl`,
			// The scheme reason must not appear here, or the two rules would be
			// telling the user the same thing again under a longer message.
			wantAbsent: []string{`unsupported atlas.hcl construct`, `unsupported URL scheme`},
		},
		{
			name:     "absolute path in a paths list names the same rule and the list key",
			dataBody: `  paths = ["/etc/absolute.hcl"]`,
			wantErr: `atlas\.hcl "paths" at atlas\.hcl:2: absolute paths are not supported: ` +
				`/etc/absolute\.hcl: give a path relative to the directory holding atlas\.hcl`,
			wantAbsent: []string{`unsupported atlas.hcl construct`, `unsupported URL scheme`},
		},
		{
			name:       "unfetchable scheme names the scheme rule, not the absolute-path one",
			dataBody:   `  path = "s3://bucket/x.hcl"`,
			wantErr:    `atlas\.hcl "path" at atlas\.hcl:2: unsupported URL scheme: s3://bucket/x\.hcl`,
			wantAbsent: []string{`unsupported atlas.hcl construct`, `absolute paths are not supported`},
		},
		{
			// The non-interference control. An unknown NAME is still a
			// construct refusal, so this change relaxed nothing: without this
			// row, deleting the unsupported-name branch outright would leave
			// every row above green.
			name: "an unknown key is still an unsupported construct",
			dataBody: `  path  = "rel.hcl"
  query = "table.users"`,
			wantErr:    `unsupported atlas\.hcl construct "query" at atlas\.hcl:3`,
			wantAbsent: []string{`absolute paths are not supported`, `unsupported URL scheme`},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			raw := "data \"hcl_schema\" \"s\" {\n" + tt.dataBody + "\n}\n" + envBody

			_, err := projectconfig.ParseAtlas([]byte(raw), "atlas.hcl", "local")

			c.Assert(err, qt.IsNotNil)
			c.Assert(err, qt.ErrorMatches, tt.wantErr)
			for _, absent := range tt.wantAbsent {
				c.Assert(err.Error(), qt.Not(qt.Contains), absent)
			}
		})
	}

	// The two controls that keep the change a rewording rather than a
	// relaxation. Without them, deleting the rule altogether would satisfy
	// every row above.
	c := qt.New(t)

	// A relative path still parses -- including one that leaves the atlas.hcl
	// directory, which is why this route must not borrow the file() sandbox
	// hint: no sandbox is enforced here, so promising one would be false.
	cfg, err := projectconfig.ParseAtlas(
		[]byte("data \"hcl_schema\" \"s\" {\n  path = \"../sibling.hcl\"\n}\n"+envBody),
		"atlas.hcl", "local",
	)
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://../sibling.hcl"})

	// file() keeps its own reason and its own hint, unchanged: the two routes
	// share the rule, not the wording.
	_, err = projectconfig.ParseAtlas(
		[]byte("env \"local\" {\n  url = file(\"/etc/absolute.txt\")\n}\n"), "atlas.hcl", "local",
	)
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "absolute paths are not supported: /etc/absolute.txt")
	c.Assert(err.Error(), qt.Contains, "atlas.hcl file() and fileset() read only inside the directory holding atlas.hcl")
}

// TestAtlasHCLSchemaPathRuleScrubsSensitiveValues covers the leak the reworded
// message opens up. The old text named only the attribute, so it could not
// publish anything; the new one quotes the offending value, and that value can
// come from a `sensitive = true` variable.
func TestAtlasHCLSchemaPathRuleScrubsSensitiveValues(t *testing.T) {
	c := qt.New(t)

	const hiddenPath = "/var/run/SUPERSECRET_MOUNT_12345/schema.hcl"
	raw := []byte(`
variable "secret" {
  type      = string
  default   = "` + hiddenPath + `"
  sensitive = true
}

data "hcl_schema" "s" {
  path = var.secret
}

env "local" {
  url = "sqlite://file.db"
  src = data.hcl_schema.s.url
}
`)

	_, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Not(qt.Contains), hiddenPath)
	c.Assert(err.Error(), qt.Contains, "(sensitive value)")
	c.Assert(err.Error(), qt.Contains, "absolute paths are not supported")

	// The control: a non-sensitive variable keeps its value, because quoting it
	// is what makes the message actionable. A scrubber that redacted every
	// value would pass the half above and destroy the diagnostic.
	rawOpen := []byte(`
variable "path" {
  type    = string
  default = "/etc/VISIBLE_PATH_VALUE.hcl"
}

data "hcl_schema" "s" {
  path = var.path
}

env "local" {
  url = "sqlite://file.db"
  src = data.hcl_schema.s.url
}
`)
	_, err = projectconfig.ParseAtlas(rawOpen, "atlas.hcl", "local")
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "/etc/VISIBLE_PATH_VALUE.hcl")
}

// TestAtlasParserScrubsSensitiveValuesFromDiagnostics is a regression test for
// a leak this package's own error-class split introduced.
//
// Carrying the HCL diagnostic through is what makes an evaluation failure
// readable — it names the offending sub-expression, and for file()/fileset() it
// reports the sandbox violation. But HCL renders *evaluated arguments* into its
// text: `file(var.secret)` fails with `openat <the secret>: no such file`. So
// passing the diagnostic through verbatim publishes exactly the value that
// `sensitive = true` exists to hide, on stderr, where it lands in CI logs.
//
// The rest of this parser already refuses to put variable values in messages
// (see redactedAtlasVariableValue and the default-mismatch error). This keeps
// that invariant when the text comes from HCL rather than from us.
func TestAtlasParserScrubsSensitiveValuesFromDiagnostics(t *testing.T) {
	c := qt.New(t)

	const secret = "SUPERSECRET_TOKEN_12345"
	raw := []byte(`
variable "secret" {
  type      = string
  default   = "` + secret + `"
  sensitive = true
}
env "local" {
  url = file(var.secret)
  dev = "sqlite://dev.db?mode=memory&_fk=1"
}
`)

	_, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Not(qt.Contains), secret)
	c.Assert(err.Error(), qt.Contains, `reads the sensitive variable "secret"`)

	// The control: a NON-sensitive variable keeps its value in the diagnostic,
	// because that is what makes the message actionable. Without this half, a
	// scrubber that redacted everything would pass the test above while
	// destroying every diagnostic in the package.
	rawOpen := []byte(`
variable "path" {
  type    = string
  default = "VISIBLE_PATH_VALUE"
}
env "local" {
  url = file(var.path)
  dev = "sqlite://dev.db?mode=memory&_fk=1"
}
`)
	_, err = projectconfig.ParseAtlas(rawOpen, "atlas.hcl", "local")
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "VISIBLE_PATH_VALUE")
}

// TestAtlasToleratesUnknownTopLevelNames pins Atlas CE's unknown-name policy at
// the top level of atlas.hcl, measured on the pinned CE v1.3.0 binary.
//
// Every position here was measured rather than assumed, and three of them
// contradict the obvious reading:
//
//   - unknown ATTRIBUTES are tolerated too, not only blocks;
//   - the body of a tolerated construct is still EVALUATED, so a bad reference
//     inside one is fatal -- tolerance is name-level, not subtree-level;
//   - `atlas` is the one top-level name CE knows and refuses, so it must not
//     be folded into the tolerated path.
func TestAtlasToleratesUnknownTopLevelNames(t *testing.T) {
	const env = `
env "local" {
  url = "sqlite://m.db"
  dev = "sqlite://d.db"
}
`
	tolerated := []struct{ name, construct string }{
		{"unknown block with one label", "check \"migrate_apply\" {\n  drift {\n    on_error = \"FAIL\"\n  }\n}"},
		{"nonsense control, same shape", "frobnicate_nonsense \"zzz\" {\n  totally_made_up = \"yes\"\n}"},
		{"unknown block with no label", "frobnicate {\n  x = 1\n}"},
		{"unknown block with two labels", "frobnicate \"a\" \"b\" {\n  x = 1\n}"},
		{"unknown attribute", "frobnicate = \"yes\""},
	}
	for _, tt := range tolerated {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			cfg, err := projectconfig.ParseAtlas([]byte(tt.construct+env), "atlas.hcl", "local")
			c.Assert(err, qt.IsNil)
			// Tolerated means recorded, not invisible: the caller must be able
			// to say something, because CE's silence is the footgun.
			c.Assert(len(cfg.IgnoredConstructs) > 0, qt.IsTrue)
		})
	}

	refused := []struct{ name, construct, wantErr string }{
		{
			// The discriminator for the whole rule. Same block as the
			// tolerated rows, only the value differs.
			name:      "bad reference inside a tolerated block",
			construct: "frobnicate \"z\" {\n  v = var.undefined_ref\n}",
			wantErr:   `cannot evaluate atlas\.hcl "v" .*`,
		},
		{
			name:      "atlas block is known and gated, not unknown",
			construct: "atlas {\n  cloud {\n    token = \"t\"\n  }\n}",
			wantErr:   `atlas block is not supported by the community version of Atlas`,
		},
		{
			name:      "atlas block with a label",
			construct: "atlas \"x\" {\n  k = \"v\"\n}",
			wantErr:   `init block "atlas" cannot have labels`,
		},
	}
	for _, tt := range refused {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := projectconfig.ParseAtlas([]byte(tt.construct+env), "atlas.hcl", "local")
			c.Assert(err, qt.IsNotNil)
			c.Assert(err, qt.ErrorMatches, tt.wantErr)
		})
	}
}

// Declaring a data source Ptah cannot resolve is not itself a failure. The
// refusal belongs at the reference, which is where the run genuinely cannot
// continue.
//
// Measured on the pinned Atlas community binary v1.3.0 with
// `schema inspect --env <name>` against a project declaring `data "sql"`, exit
// codes read from unpiped invocations:
//
//	declared, read by nobody                            -> 0
//	read by env "other", run with --env local           -> 0
//	read by env "other", run with --env other           -> 0  (it resolves it)
//
// Ptah refused all three with `unsupported atlas.hcl construct "data.sql"`, so
// a project file could not be used at all for mentioning a name. It now
// matches the first two. The third stays refused until the resolvers land
// (stokaro/ptah#1511), which is a missing capability rather than this defect.
func TestParseAtlasProjectConfigToleratesAnUnreadDataSource(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`data "sql" "counts" {
  url   = "sqlite://app.db"
  query = "SELECT 1"
}

env "local" {
  url = "sqlite://app.db"
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://app.db")
}

func TestParseAtlasProjectConfigToleratesADataSourceReadByAnotherEnv(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`data "sql" "counts" {
  url   = "sqlite://app.db"
  query = "SELECT 1"
}

env "local" {
  url = "sqlite://app.db"
}

env "other" {
  url = data.sql.counts.url
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://app.db")
}

func TestAtlasSensitiveAllow(t *testing.T) {
	for _, mode := range []string{"mode", `mode "clickhouse"`} {
		t.Run(mode, func(t *testing.T) {
			c := qt.New(t)
			cfg, err := projectconfig.ParseAtlas([]byte("env \"local\" {\n schema {\n "+mode+" {\n sensitive = ALLOW\n }\n }\n}"), "atlas.hcl", "local")
			c.Assert(err, qt.IsNil)
			c.Assert(cfg.IgnoredConstructs, qt.HasLen, 1)
			c.Assert(cfg.IgnoredConstructs[0].Name, qt.Equals, "sensitive")
		})
	}
}

func TestAtlasSensitiveAllowStrict(t *testing.T) {
	c := qt.New(t)
	_, err := projectconfig.ParseAtlasWithOptions([]byte("env \"local\" {\n schema {\n mode {\n sensitive = ALLOW\n }\n }\n}"), "atlas.hcl", projectconfig.AtlasLoadOptions{Context: t.Context(), EnvName: "local", StrictSensitiveMode: true})
	c.Assert(err, qt.ErrorMatches, `.*There is no variable named "ALLOW".*`)
}

func TestCloudDatabasesIsLazy(t *testing.T) {
	c := qt.New(t)
	const src = `data "cloud_databases" "staging" {
 repo="payments"
 env="staging"
}
env "dev" {
 url="sqlite://p.db"
}
env "prod" {
 migration {
 to_version=data.cloud_databases.staging.targets[0].current_version
 }
}`
	_, err := projectconfig.ParseAtlas([]byte(src), "atlas.hcl", "dev")
	c.Assert(err, qt.IsNil)
	_, err = projectconfig.ParseAtlas([]byte(src), "atlas.hcl", "prod")
	c.Assert(err, qt.ErrorMatches, "(?s).*Atlas Cloud.*data.sql.*")
	_, err = projectconfig.ParseAtlasWithOptions([]byte(src), "atlas.hcl", projectconfig.AtlasLoadOptions{EnvName: "dev", RejectCloudDatabases: true})
	c.Assert(err, qt.ErrorMatches, `unsupported atlas\.hcl construct "data.cloud_databases" .*`)
}
