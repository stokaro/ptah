package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp/cmpopts"

	"ptah.run/config/projectconfig"
)

func TestParsePtahPresence_ExplicitZeroValuesOverrideRoot(t *testing.T) {
	c := qt.New(t)

	cfg, err := projectconfig.ParsePtah([]byte(`
url: postgres://root/db
dev: postgres://root/dev
schemas: [public]
exclude: [audit]
migration:
  dir: migrations
  format: ptah
  revisions_schema: revisions
  revisions_table: schema_migrations
  revision_format: ptah
  lock_timeout: 1s
  statement_timeout: 2s
  connect_timeout: 3s
  migration_lock_timeout: 4s
  migration_lock_name: root-lock
  exec_order: linear
  tx_mode: all
  pre_up_hook: backup
  pre_down_hook: verify
  pg_dump_to: pg.sql
  mysqldump_to: mysql.sql
  webhook: https://example.test/hook
online_ddl:
  tool: ghost
  threshold_rows: 100
  args: [--assume-rbr]
  fallback: plain
lint:
  dialect: postgres
  disabled-rules: [DS101]
  latest: 5
external_schema:
  program: [schema-loader]
  format: sql
  working_dir: ./schema
  env: [MODE=root]
diff:
  skip: [drop_table]
  concurrent_index: true
env:
  prod:
    url: ""
    dev: ""
    schemas: []
    exclude: []
    migrate:
      generate:
        shadow_db: postgres://ignored/dev
    migration:
      dir: ""
      format: ""
      revisions_schema: ""
      revisions_table: ""
      revision_format: ""
      lock_timeout: ""
      statement_timeout: ""
      connect_timeout: ""
      migration_lock_timeout: ""
      migration_lock_name: ""
      exec_order: ""
      tx_mode: ""
      pre_up_hook: ""
      pre_down_hook: ""
      pg_dump_to: ""
      mysqldump_to: ""
      webhook: ""
    online_ddl:
      tool: ""
      threshold_rows: 0
      args: []
      fallback: ""
    lint:
      dialect: ""
      disabled-rules: []
      latest: 0
    external_schema:
      program: []
      format: ""
      working_dir: ""
      env: []
    diff:
      skip: []
      concurrent_index: false
`), "ptah.yaml", "prod")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.EnvName, qt.Equals, "prod")
	c.Assert(cfg.DatabaseURL, qt.Equals, "")
	c.Assert(cfg.DevURL, qt.Equals, "")
	c.Assert(cfg.Schemas, qt.HasLen, 0)
	c.Assert(cfg.Exclude, qt.HasLen, 0)
	c.Assert(cfg.Migration, qt.DeepEquals, projectconfig.MigrationConfig{})
	c.Assert(cfg.OnlineDDL.Tool, qt.Equals, "")
	c.Assert(cfg.OnlineDDL.ThresholdRows, qt.Equals, int64(0))
	c.Assert(cfg.OnlineDDL.Args, qt.HasLen, 0)
	c.Assert(cfg.OnlineDDL.Fallback, qt.Equals, "")
	c.Assert(cfg.Lint.Dialect, qt.Equals, "")
	c.Assert(cfg.Lint.DisabledRules, qt.HasLen, 0)
	c.Assert(cfg.Lint.Latest, qt.IsNotNil)
	c.Assert(*cfg.Lint.Latest, qt.Equals, 0)
	c.Assert(cfg.ExternalSchema.Program, qt.HasLen, 0)
	c.Assert(cfg.ExternalSchema.Format, qt.Equals, "")
	c.Assert(cfg.ExternalSchema.WorkingDir, qt.Equals, "")
	c.Assert(cfg.ExternalSchema.Env, qt.HasLen, 0)
	c.Assert(cfg.Diff.Skip.DropTable, qt.DeepEquals, projectconfig.ConfigBool{Set: true})
	c.Assert(cfg.Diff.Skip.DropColumn, qt.DeepEquals, projectconfig.ConfigBool{Set: true})
	c.Assert(cfg.Diff.Skip.DropIndex, qt.DeepEquals, projectconfig.ConfigBool{Set: true})
	c.Assert(cfg.Diff.Skip.DropEnum, qt.DeepEquals, projectconfig.ConfigBool{Set: true})
	c.Assert(cfg.Diff.ConcurrentIndex.Create, qt.DeepEquals, projectconfig.ConfigBool{Set: true})
}

func TestMergePresence_AtlasEmptyMigrationOverridesPtah(t *testing.T) {
	c := qt.New(t)

	base, err := projectconfig.ParsePtah([]byte(`
url: postgres://root/db
dev: postgres://root/dev
exclude: [audit]
migration:
  dir: migrations
  format: ptah
  revisions_schema: revisions
  revisions_table: schema_migrations
  revision_format: ptah
  lock_timeout: 1s
  exec_order: linear
  tx_mode: all
`), "ptah.yaml", "")
	c.Assert(err, qt.IsNil)

	override, err := projectconfig.ParseAtlas([]byte(`
env "prod" {
  url     = ""
  dev     = ""
  src     = []
  exclude = []

  migration {
    dir              = ""
    revisions_schema = ""
    lock_timeout     = ""
    exec_order       = ""
    tx_mode          = ""
  }
}
`), "atlas.hcl", "prod")
	c.Assert(err, qt.IsNil)

	cfg := projectconfig.Merge(base, override)

	c.Assert(cfg.DatabaseURL, qt.Equals, "")
	c.Assert(cfg.DevURL, qt.Equals, "")
	c.Assert(cfg.SchemaSources, qt.HasLen, 0)
	c.Assert(cfg.Exclude, qt.HasLen, 0)
	c.Assert(cfg.Migration.Dir, qt.Equals, "")
	// atlas.hcl writes neither layout, so ptah.yaml's stay in effect
	// (stokaro/ptah#8413).
	c.Assert(cfg.Migration.Format, qt.Equals, "ptah")
	c.Assert(cfg.Migration.RevisionsSchema, qt.Equals, "")
	c.Assert(cfg.Migration.RevisionsTable, qt.Equals, "schema_migrations")
	c.Assert(cfg.Migration.RevisionFormat, qt.Equals, "ptah")
	c.Assert(cfg.Migration.LockTimeout, qt.Equals, "")
	c.Assert(cfg.Migration.ExecOrder, qt.Equals, "")
	c.Assert(cfg.Migration.TxMode, qt.Equals, "")
}

func TestMergePresence_PersistsForFormatAndLintRuleFields(t *testing.T) {
	c := qt.New(t)

	parsed, err := projectconfig.ParseAtlas([]byte(`
lint {
  destructive {
    error = true
  }
}

env "prod" {
  format {
    migrate {
      apply  = "apply"
      diff   = "diff"
      lint   = "lint"
      status = "status"
    }
    schema {
      apply   = "apply"
      clean   = "clean"
      diff    = "diff"
      inspect = "inspect"
    }
  }
}
`), "atlas.hcl", "prod")
	c.Assert(err, qt.IsNil)

	fields := projectconfig.Merge(projectconfig.Config{}, parsed)
	rule := fields.Lint.RuleConfigs["destructive/drop-table"]
	rule.Severity = ""
	fields.Lint.RuleConfigs["destructive/drop-table"] = rule
	fields.Format = projectconfig.FormatConfig{}

	base := projectconfig.Config{
		Lint: projectconfig.LintConfig{
			RuleConfigs: map[string]projectconfig.LintRuleConfig{
				"destructive/drop-table": {
					Severity: "warning",
					Exclude:  []string{"legacy/**"},
				},
			},
		},
		Format: projectconfig.FormatConfig{
			Migrate: projectconfig.MigrateFormatConfig{
				Apply:  "base-apply",
				Diff:   "base-diff",
				Lint:   "base-lint",
				Status: "base-status",
			},
			Schema: projectconfig.SchemaFormatConfig{
				Apply:   "base-apply",
				Clean:   "base-clean",
				Diff:    "base-diff",
				Inspect: "base-inspect",
			},
		},
	}
	cfg := projectconfig.Merge(base, fields)

	c.Assert(cfg.Format, qt.DeepEquals, projectconfig.FormatConfig{})
	c.Assert(cfg.Lint.RuleConfigs["destructive/drop-table"].Severity, qt.Equals, "")
	c.Assert(cfg.Lint.RuleConfigs["destructive/drop-table"].Exclude, qt.DeepEquals, []string{"legacy/**"})

	rules := projectconfig.Merge(projectconfig.Config{}, parsed)
	rules.Lint.RuleConfigs = make(map[string]projectconfig.LintRuleConfig)
	cfg = projectconfig.Merge(base, rules)

	c.Assert(cfg.Lint.RuleConfigs, qt.HasLen, 0)
}

func TestMergeProgrammaticNonZeroValuesOverrideEverySection(t *testing.T) {
	c := qt.New(t)
	baseLatest := 1
	overrideLatest := 2
	base := projectconfig.Config{
		EnvName:       "base",
		DatabaseURL:   "postgres://base/db",
		DevURL:        "postgres://base/dev",
		SchemaSources: []string{"file://base.hcl"},
		Schemas:       []string{"base"},
		Exclude:       []string{"base"},
		Schema: projectconfig.SchemaConfig{
			Mode: projectconfig.SchemaModeConfig{
				Tables: projectconfig.ConfigBool{Value: true, Set: true},
			},
		},
		Migration: projectconfig.MigrationConfig{Dir: "base"},
		OnlineDDL: projectconfig.OnlineDDLConfig{Tool: projectconfig.OnlineDDLToolGhost, ThresholdRows: 1},
		Lint: projectconfig.LintConfig{
			Dialect: "postgres",
			RuleConfigs: map[string]projectconfig.LintRuleConfig{
				"DS": {Severity: "warning"},
			},
			Latest: &baseLatest,
		},
		Format: projectconfig.FormatConfig{
			Migrate: projectconfig.MigrateFormatConfig{Apply: "base"},
		},
		Diff: projectconfig.DiffConfig{
			ConcurrentIndex: projectconfig.DiffConcurrentIndexConfig{
				Create: projectconfig.ConfigBool{Value: true, Set: true},
			},
		},
		ExternalSchema: projectconfig.ExternalSchemaConfig{Program: []string{"base"}},
	}
	override := projectconfig.Config{
		EnvName:       "override",
		DatabaseURL:   "postgres://override/db",
		DevURL:        "postgres://override/dev",
		SchemaSources: []string{"file://override.hcl"},
		Schemas:       []string{"override"},
		Exclude:       []string{"override"},
		Schema: projectconfig.SchemaConfig{
			Mode: projectconfig.SchemaModeConfig{
				Tables: projectconfig.ConfigBool{Set: true},
			},
		},
		Migration: projectconfig.MigrationConfig{
			Dir:                  "override",
			Format:               "atlas",
			RevisionsSchema:      "override",
			RevisionsTable:       "override",
			RevisionFormat:       "atlas",
			LockTimeout:          "1s",
			StatementTimeout:     "2s",
			ConnectTimeout:       "3s",
			MigrationLockTimeout: "4s",
			MigrationLockName:    "override-lock",
			ExecOrder:            "non-linear",
			TxMode:               "none",
			PreUpHook:            "up",
			PreDownHook:          "down",
			PostgresDumpTo:       "pg.sql",
			MySQLDumpTo:          "mysql.sql",
			Webhook:              "https://example.test/hook",
		},
		OnlineDDL: projectconfig.OnlineDDLConfig{
			Tool:          projectconfig.OnlineDDLToolPTOSC,
			ThresholdRows: 2,
			Args:          []string{"--alter-foreign-keys-method=auto"},
			Fallback:      projectconfig.OnlineDDLFallbackPlain,
		},
		Lint: projectconfig.LintConfig{
			Dialect:       "mysql",
			DisabledRules: []string{"DS101"},
			RuleConfigs: map[string]projectconfig.LintRuleConfig{
				"DS": {
					Severity: "error",
					Exclude:  []string{"generated/**"},
				},
			},
			Latest: &overrideLatest,
		},
		Format: projectconfig.FormatConfig{
			Migrate: projectconfig.MigrateFormatConfig{
				Apply:  "apply",
				Diff:   "diff",
				Lint:   "lint",
				Status: "status",
			},
			Schema: projectconfig.SchemaFormatConfig{
				Apply:   "apply",
				Clean:   "clean",
				Diff:    "diff",
				Inspect: "inspect",
			},
		},
		Diff: projectconfig.DiffConfig{
			ConcurrentIndex: projectconfig.DiffConcurrentIndexConfig{
				Create: projectconfig.ConfigBool{Set: true},
			},
		},
		ExternalSchema: projectconfig.ExternalSchemaConfig{
			Program:    []string{"override"},
			Format:     "hcl",
			WorkingDir: "./override",
			Env:        []string{"MODE=override"},
		},
	}

	cfg := projectconfig.Merge(base, override)

	c.Assert(cfg.EnvName, qt.Equals, override.EnvName)
	c.Assert(cfg.DatabaseURL, qt.Equals, override.DatabaseURL)
	c.Assert(cfg.DevURL, qt.Equals, override.DevURL)
	c.Assert(cfg.SchemaSources, qt.DeepEquals, override.SchemaSources)
	c.Assert(cfg.Schemas, qt.DeepEquals, override.Schemas)
	c.Assert(cfg.Exclude, qt.DeepEquals, override.Exclude)
	c.Assert(cfg.Schema, qt.DeepEquals, override.Schema)
	c.Assert(cfg.Migration, qt.DeepEquals, override.Migration)
	c.Assert(cfg.OnlineDDL, qt.DeepEquals, override.OnlineDDL)
	c.Assert(cfg.Lint, qt.DeepEquals, override.Lint)
	c.Assert(cfg.Format, qt.DeepEquals, override.Format)
	c.Assert(cfg.Diff, qt.CmpEquals(cmpopts.EquateComparable(projectconfig.DiffSkipConfig{})), override.Diff)
	c.Assert(cfg.ExternalSchema, qt.DeepEquals, override.ExternalSchema)
}

func TestMergeClonesBaseLintLatest(t *testing.T) {
	c := qt.New(t)
	latest := 3
	base := projectconfig.Config{
		Lint: projectconfig.LintConfig{
			Latest: &latest,
		},
	}

	merged := projectconfig.Merge(base, projectconfig.Config{})
	*base.Lint.Latest = 9

	c.Assert(merged.Lint.Latest, qt.IsNotNil)
	c.Assert(*merged.Lint.Latest, qt.Equals, 3)
}

func TestParseAtlasRejectsConflictingLintSelectors(t *testing.T) {
	c := qt.New(t)

	_, err := projectconfig.ParseAtlas([]byte(`
env "ci" {
  lint {
    latest = 1
    git {
      base = "main"
    }
  }
}
`), "atlas.hcl", "ci")

	c.Assert(
		err,
		qt.ErrorMatches,
		`atlas\.hcl lint\.latest and lint\.git\.base are mutually exclusive at atlas\.hcl:3`,
	)
}

func TestParseAtlasEmptyGitBasePreservesLatest(t *testing.T) {
	c := qt.New(t)

	cfg, err := projectconfig.ParseAtlas([]byte(`
lint {
  latest = 2
}
env "ci" {
  lint {
    git {
      base = ""
    }
  }
}
`), "atlas.hcl", "ci")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Lint.Latest, qt.IsNotNil)
	c.Assert(*cfg.Lint.Latest, qt.Equals, 2)
	c.Assert(cfg.Lint.GitBase, qt.Equals, "")
}

// TestMergeAtlasWithoutEnvKeepsPtahEnvName holds that an atlas.hcl declaring
// no env leaves the env ptah.yaml selected in place: the name is present on
// one side only, so the merge has nothing to override it with.
func TestMergeAtlasWithoutEnvKeepsPtahEnvName(t *testing.T) {
	c := qt.New(t)
	ptah, err := projectconfig.ParsePtah([]byte(`
env:
  prod:
    url: postgres://prod/db
`), "ptah.yaml", "prod")
	c.Assert(err, qt.IsNil)
	atlas, err := projectconfig.ParseAtlas([]byte(`
lint {
  latest = 1
}
`), "atlas.hcl", "prod")
	c.Assert(err, qt.IsNil)

	cfg := projectconfig.Merge(ptah, atlas)

	c.Assert(cfg.EnvName, qt.Equals, "prod")
	c.Assert(cfg.DatabaseURL, qt.Equals, "postgres://prod/db")
	c.Assert(
		cfg.StringValue(projectconfig.StringEnvName),
		qt.DeepEquals,
		projectconfig.Value[string]{Value: "prod", Present: true},
	)
}

func TestConfigValuePresenceDistinguishesAbsentAndExplicitZeroValues(t *testing.T) {
	c := qt.New(t)
	explicit, err := projectconfig.ParsePtah([]byte(`
migration:
  dir: ""
schemas: []
lint:
  latest: 0
`), "ptah.yaml", "")
	c.Assert(err, qt.IsNil)

	c.Assert(
		explicit.StringValue(projectconfig.StringMigrationDir),
		qt.DeepEquals,
		projectconfig.Value[string]{Present: true},
	)
	c.Assert(
		explicit.SchemasValue(),
		qt.DeepEquals,
		projectconfig.Value[[]string]{Value: make([]string, 0), Present: true},
	)
	c.Assert(
		explicit.LintLatestValue(),
		qt.DeepEquals,
		projectconfig.Value[int]{Present: true},
	)
	c.Assert(
		(projectconfig.Config{}).StringValue(projectconfig.StringMigrationDir),
		qt.DeepEquals,
		projectconfig.Value[string]{},
	)
}

func TestConfigValuePresenceTreatsProgrammaticNonZeroAsPresent(t *testing.T) {
	c := qt.New(t)
	cfg := projectconfig.Config{
		Migration: projectconfig.MigrationConfig{Dir: "migrations"},
	}

	c.Assert(
		cfg.StringValue(projectconfig.StringMigrationDir),
		qt.DeepEquals,
		projectconfig.Value[string]{Value: "migrations", Present: true},
	)
}

func TestConfigStringValueUnknownFieldIsAbsent(t *testing.T) {
	c := qt.New(t)

	got := (projectconfig.Config{}).StringValue(projectconfig.StringField(255))

	c.Assert(got, qt.DeepEquals, projectconfig.Value[string]{})
}

func TestMergeClonesEveryCollection(t *testing.T) {
	c := qt.New(t)
	base := projectconfig.Config{
		SchemaSources: []string{"file://base.hcl"},
		Lint: projectconfig.LintConfig{
			DisabledRules: []string{"MF103"},
		},
		ExternalSchema: projectconfig.ExternalSchemaConfig{
			Program: []string{"base-loader"},
		},
	}
	override := projectconfig.Config{
		Schemas: []string{"tenant"},
		Exclude: []string{"audit"},
		OnlineDDL: projectconfig.OnlineDDLConfig{
			Args: []string{"--assume-rbr"},
		},
		Lint: projectconfig.LintConfig{
			RuleConfigs: map[string]projectconfig.LintRuleConfig{
				"DS": {
					Severity: "error",
					Exclude:  []string{"generated/**"},
				},
			},
		},
		ExternalSchema: projectconfig.ExternalSchemaConfig{
			Env: []string{"MODE=override"},
		},
	}

	merged := projectconfig.Merge(base, override)
	base.SchemaSources[0] = "file://mutated.hcl"
	base.Lint.DisabledRules[0] = "DS102"
	base.ExternalSchema.Program[0] = "mutated-loader"
	override.Schemas[0] = "mutated"
	override.Exclude[0] = "mutated"
	override.OnlineDDL.Args[0] = "--mutated"
	rule := override.Lint.RuleConfigs["DS"]
	rule.Severity = "warning"
	rule.Exclude[0] = "mutated/**"
	override.Lint.RuleConfigs["DS"] = rule
	override.ExternalSchema.Env[0] = "MODE=mutated"

	c.Assert(merged.SchemaSources, qt.DeepEquals, []string{"file://base.hcl"})
	c.Assert(merged.Schemas, qt.DeepEquals, []string{"tenant"})
	c.Assert(merged.Exclude, qt.DeepEquals, []string{"audit"})
	c.Assert(merged.OnlineDDL.Args, qt.DeepEquals, []string{"--assume-rbr"})
	c.Assert(merged.Lint.DisabledRules, qt.DeepEquals, []string{"MF103"})
	c.Assert(
		merged.Lint.RuleConfigs,
		qt.DeepEquals,
		map[string]projectconfig.LintRuleConfig{
			"DS": {
				Severity: "error",
				Exclude:  []string{"generated/**"},
			},
		},
	)
	c.Assert(merged.ExternalSchema.Program, qt.DeepEquals, []string{"base-loader"})
	c.Assert(merged.ExternalSchema.Env, qt.DeepEquals, []string{"MODE=override"})
}

// TestMerge_AtlasMigrationBlockDefaults holds the two layouts a migration block
// implies to a value the other file writes (stokaro/ptah#8413). ptah.yaml is
// the only place revision_format can be written, and a run that lost it read
// an empty history and applied every migration again.
func TestMerge_AtlasMigrationBlockDefaults(t *testing.T) {
	const block = "env \"prod\" {\n  migration {\n    exec_order = \"LINEAR\"\n  }\n}\n"
	tests := []struct {
		name               string
		ptah               string
		atlas              string
		wantFormat         string
		wantRevisionFormat string
	}{
		{
			name:               "ptah.yaml writes both",
			ptah:               "migration:\n  format: ptah\n  revision_format: ptah\n",
			atlas:              block,
			wantFormat:         "ptah",
			wantRevisionFormat: "ptah",
		},
		{
			name:               "the ptah.yaml env writes both",
			ptah:               "env:\n  prod:\n    migration:\n      format: ptah\n      revision_format: ptah\n",
			atlas:              block,
			wantFormat:         "ptah",
			wantRevisionFormat: "ptah",
		},
		{
			name:               "ptah.yaml writes neither",
			ptah:               "migration:\n  dir: migrations\n",
			atlas:              block,
			wantFormat:         "atlas",
			wantRevisionFormat: "atlas",
		},
		{
			name:               "an empty value names no layout",
			ptah:               "migration:\n  format: \"\"\n  revision_format: \"\"\n",
			atlas:              block,
			wantFormat:         "atlas",
			wantRevisionFormat: "atlas",
		},
		{
			name:               "atlas.hcl writes its format",
			ptah:               "migration:\n  format: ptah\n  revision_format: ptah\n",
			atlas:              "env \"prod\" {\n  migration {\n    format = goose\n  }\n}\n",
			wantFormat:         "goose",
			wantRevisionFormat: "ptah",
		},
		{
			name:               "no migration block",
			ptah:               "url: sqlite://x.db\n",
			atlas:              "env \"prod\" {\n}\n",
			wantFormat:         "",
			wantRevisionFormat: "",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			base, err := projectconfig.ParsePtah([]byte(test.ptah), "ptah.yaml", "prod")
			c.Assert(err, qt.IsNil)
			override, err := projectconfig.ParseAtlas([]byte(test.atlas), "atlas.hcl", "prod")
			c.Assert(err, qt.IsNil)

			cfg := projectconfig.Merge(base, override)

			c.Assert(cfg.Migration.Format, qt.Equals, test.wantFormat)
			c.Assert(cfg.Migration.RevisionFormat, qt.Equals, test.wantRevisionFormat)
		})
	}
}

// TestMerge_AtlasMigrationBlockDefaultSurvivesACopy keeps the default a default
// through the merges a command makes before ptah.yaml is applied: a config
// copied over an empty one still gives way to a written value.
func TestMerge_AtlasMigrationBlockDefaultSurvivesACopy(t *testing.T) {
	c := qt.New(t)
	atlas, err := projectconfig.ParseAtlas([]byte("env \"prod\" {\n  migration {\n  }\n}\n"), "atlas.hcl", "prod")
	c.Assert(err, qt.IsNil)
	copied := projectconfig.Merge(projectconfig.Config{}, atlas)
	written := projectconfig.Config{Migration: projectconfig.MigrationConfig{RevisionFormat: "ptah"}}

	cfg := projectconfig.Merge(written, copied)

	c.Assert(copied.StringValue(projectconfig.StringMigrationRevisionFormat), qt.DeepEquals,
		projectconfig.Value[string]{Value: "atlas", Present: true})
	c.Assert(cfg.Migration.RevisionFormat, qt.Equals, "ptah")
	c.Assert(cfg.Migration.Format, qt.Equals, "atlas")
}
