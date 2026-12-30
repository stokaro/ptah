package dbcli_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/chreplayprofile"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/execpolicy"
	"ptah.run/internal/pathguard"
)

func TestEffectiveStringPrefersExplicitCLIFlag(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String("db-url", "builtin", "")
	c.Assert(cmd.Flags().Set("db-url", "cli"), qt.IsNil)

	got := dbcli.EffectiveString(cmd, "db-url", "cli", projectconfig.Value[string]{
		Value:   "config",
		Present: true,
	})

	c.Assert(got, qt.Equals, "cli")
}

func TestEffectiveStringUsesConfigWhenFlagIsDefault(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String("migrations-dir", "./migrations", "")

	got := dbcli.EffectiveString(cmd, "migrations-dir", "./migrations", projectconfig.Value[string]{
		Value:   "atlas-migrations",
		Present: true,
	})

	c.Assert(got, qt.Equals, "atlas-migrations")
}

func TestEffectiveStringUsesExplicitEmptyConfigValue(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String("migrations-dir", "./migrations", "")

	got := dbcli.EffectiveString(cmd, "migrations-dir", "./migrations", projectconfig.Value[string]{
		Present: true,
	})

	c.Assert(got, qt.Equals, "")
}

func TestEffectiveStringUsesDefaultWhenConfigValueIsAbsent(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String("migrations-dir", "./migrations", "")

	got := dbcli.EffectiveString(
		cmd,
		"migrations-dir",
		"./migrations",
		projectconfig.Value[string]{},
	)

	c.Assert(got, qt.Equals, "./migrations")
}

// TestLoadProjectConfigReadsAtlasEnvAndPtahFallback holds both halves of the
// selection rule: --env merges the atlas.hcl env over ptah.yaml, and a run with
// no --env leaves the env alone and keeps the ptah.yaml top-level settings.
func TestLoadProjectConfigReadsAtlasEnvAndPtahFallback(t *testing.T) {
	tests := []struct {
		name               string
		args               []string
		wantURL            string
		wantDir            string
		wantFormat         string
		wantRevisionFormat string
	}{
		{
			name:               "--env names the env",
			args:               []string{"--env", "local"},
			wantURL:            "postgres://atlas/db",
			wantDir:            "atlas-migrations",
			wantFormat:         "atlas",
			wantRevisionFormat: "atlas",
		},
		{
			name:    "no --env",
			wantURL: "postgres://ptah/db",
			wantDir: "./ptah-migrations",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.WriteFile(projectconfig.PtahFileName, []byte(`url: postgres://ptah/db
migration:
  dir: ./ptah-migrations
`), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(projectconfig.AtlasFileName, []byte(`env "local" {
  url = "postgres://atlas/db"
  migration {
    dir = "file://atlas-migrations"
  }
}
`), 0o600), qt.IsNil)

			cmd := &cobra.Command{Use: "test"}
			cmd.Flags().String(dbcli.EnvFlagName, "", "")
			c.Assert(cmd.Flags().Parse(test.args), qt.IsNil)
			cfg, err := dbcli.LoadProjectConfig(cmd, "")

			c.Assert(err, qt.IsNil)
			c.Assert(cfg.DatabaseURL, qt.Equals, test.wantURL)
			c.Assert(cfg.Migration.Dir, qt.Equals, test.wantDir)
			c.Assert(cfg.Migration.Format, qt.Equals, test.wantFormat)
			c.Assert(cfg.Migration.RevisionFormat, qt.Equals, test.wantRevisionFormat)
		})
	}
}

func TestLoadProjectConfigReportsIgnoredAtlasConstructs(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	c.Assert(os.WriteFile(projectconfig.AtlasFileName, []byte(`env "local" {
  project = "ignored"
}
`), 0o600), qt.IsNil)

	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String(dbcli.EnvFlagName, "local", "")
	var stderr bytes.Buffer
	cmd.SetErr(&stderr)
	cfg, err := dbcli.LoadProjectConfig(cmd, "")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.IgnoredConstructs, qt.HasLen, 1)
	c.Assert(
		stderr.String(),
		qt.Equals,
		"warning: atlas.hcl attribute \"project\" at atlas.hcl:2 is ignored for Atlas compatibility and has no effect\n",
	)
}

func TestReportIgnoredAtlasConstructsReturnsWriterError(t *testing.T) {
	c := qt.New(t)
	writeErr := errors.New("diagnostics unavailable")

	err := dbcli.ReportIgnoredAtlasConstructs(
		context.Background(),
		failingDiagnosticsWriter{err: writeErr},
		projectconfig.Config{IgnoredConstructs: []projectconfig.IgnoredAtlasConstruct{
			{Name: "project", Kind: "attribute", Filename: "atlas.hcl", Line: 2},
		}},
	)

	c.Assert(err, qt.ErrorIs, writeErr)
}

type failingDiagnosticsWriter struct {
	err error
}

func (w failingDiagnosticsWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestLoadProjectConfigReadsInternalAtlasProjectFlags(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "custom.hcl"), []byte(`variable "dir" {}

env "local" {
  migration {
    dir = "file://${var.dir}"
  }
  schema {
    src = var.schema
  }
}
`), 0o600), qt.IsNil)
	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String(dbcli.EnvFlagName, "", "")
	dbcli.RegisterAtlasProjectInternalFlags(cmd.Flags())
	c.Assert(cmd.Flags().Set(dbcli.EnvFlagName, "local"), qt.IsNil)
	c.Assert(cmd.Flags().Set(dbcli.AtlasProjectConfigFlagName, "custom.hcl"), qt.IsNil)
	c.Assert(cmd.Flags().Set(dbcli.AtlasProjectVarFlagName, "dir=migrations"), qt.IsNil)
	c.Assert(cmd.Flags().Set(dbcli.AtlasProjectVarFlagName, "schema=file://a.hcl"), qt.IsNil)
	c.Assert(cmd.Flags().Set(dbcli.AtlasProjectVarFlagName, "schema=file://b.hcl"), qt.IsNil)

	cfg, err := dbcli.LoadProjectConfig(cmd, "")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Migration.Dir, qt.Equals, "migrations")
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://a.hcl", "file://b.hcl"})
}

func TestLoadProjectConfigReadsNamedPtahEnvRuntimeDefaults(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, projectconfig.PtahFileName), []byte(`env:
  prod:
    url: postgres://prod/db
    dev: postgres://prod/shadow
    schemas: [public, tenant]
    migration:
      dir: ./migrations
      format: atlas
      revisions_schema: atlas
      revisions_table: atlas_schema_revisions
      revision_format: atlas
      lock_timeout: 3s
      statement_timeout: 30s
      connect_timeout: 10s
      migration_lock_timeout: 15s
      exec_order: non-linear
    online_ddl:
      tool: ghost
      threshold_rows: 500000
      args: [--allow-on-master]
      fallback: error
    lint:
      dialect: postgres
      disabled-rules: [file-form/file-name]
`), 0o600), qt.IsNil)
	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String(dbcli.EnvFlagName, "", "")
	c.Assert(cmd.Flags().Set(dbcli.EnvFlagName, "prod"), qt.IsNil)

	cfg, err := dbcli.LoadProjectConfig(cmd, "")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.EnvName, qt.Equals, "prod")
	c.Assert(cfg.DatabaseURL, qt.Equals, "postgres://prod/db")
	c.Assert(cfg.DevURL, qt.Equals, "postgres://prod/shadow")
	c.Assert(cfg.Schemas, qt.DeepEquals, []string{"public", "tenant"})
	c.Assert(cfg.Migration.Dir, qt.Equals, "./migrations")
	c.Assert(cfg.Migration.Format, qt.Equals, "atlas")
	c.Assert(cfg.Migration.RevisionsSchema, qt.Equals, "atlas")
	c.Assert(cfg.Migration.RevisionsTable, qt.Equals, "atlas_schema_revisions")
	c.Assert(cfg.Migration.RevisionFormat, qt.Equals, "atlas")
	c.Assert(cfg.Migration.LockTimeout, qt.Equals, "3s")
	c.Assert(cfg.Migration.StatementTimeout, qt.Equals, "30s")
	c.Assert(cfg.Migration.ConnectTimeout, qt.Equals, "10s")
	c.Assert(cfg.Migration.MigrationLockTimeout, qt.Equals, "15s")
	c.Assert(cfg.Migration.ExecOrder, qt.Equals, "non-linear")
	c.Assert(cfg.OnlineDDL.Tool, qt.Equals, projectconfig.OnlineDDLToolGhost)
	c.Assert(cfg.OnlineDDL.ThresholdRows, qt.Equals, int64(500000))
	c.Assert(cfg.OnlineDDL.Args, qt.DeepEquals, []string{"--allow-on-master"})
	c.Assert(cfg.OnlineDDL.Fallback, qt.Equals, projectconfig.OnlineDDLFallbackError)
	c.Assert(cfg.Lint.Dialect, qt.Equals, "postgres")
	c.Assert(cfg.Lint.DisabledRules, qt.DeepEquals, []string{"file-form/file-name"})
}

func TestLoadProjectConfigUsesImmutableContextSnapshot(t *testing.T) {
	c := qt.New(t)
	snapshot, err := projectconfig.ParsePtah([]byte(`url: postgres://snapshot/db
schemas: [public]
`), "snapshot.yaml", "")
	c.Assert(err, qt.IsNil)
	latest := 3
	snapshot.Lint.Latest = &latest
	snapshot.Lint.RuleConfigs = map[string]projectconfig.LintRuleConfig{
		"DS": {
			Severity: "warning",
			Exclude:  []string{"migrations/legacy/*"},
		},
	}
	snapshot.IgnoredConstructs = []projectconfig.IgnoredAtlasConstruct{
		{Name: "project", Kind: "attribute", Filename: "atlas.hcl", Line: 2},
	}
	cmd := &cobra.Command{Use: "test"}
	cmd.SetContext(dbcli.WithProjectConfig(cmd.Context(), snapshot))
	snapshot.DatabaseURL = "postgres://mutated/db"
	snapshot.Schemas[0] = "mutated"
	latest = 9
	snapshot.Lint.RuleConfigs["DS"] = projectconfig.LintRuleConfig{
		Severity: "error",
		Exclude:  []string{"mutated/*"},
	}
	snapshot.IgnoredConstructs[0].Name = "mutated"

	first, err := dbcli.LoadProjectConfig(cmd, filepath.Join(t.TempDir(), "missing.yaml"))

	c.Assert(err, qt.IsNil)
	c.Assert(first.DatabaseURL, qt.Equals, "postgres://snapshot/db")
	c.Assert(first.Schemas, qt.DeepEquals, []string{"public"})
	c.Assert(*first.Lint.Latest, qt.Equals, 3)
	c.Assert(first.Lint.RuleConfigs["DS"], qt.DeepEquals, projectconfig.LintRuleConfig{
		Severity: "warning",
		Exclude:  []string{"migrations/legacy/*"},
	})
	c.Assert(first.IgnoredConstructs, qt.DeepEquals, []projectconfig.IgnoredAtlasConstruct{
		{Name: "project", Kind: "attribute", Filename: "atlas.hcl", Line: 2},
	})
	first.DatabaseURL = "postgres://consumer-mutation/db"
	first.Schemas[0] = "consumer-mutation"
	*first.Lint.Latest = 12
	first.Lint.RuleConfigs["DS"] = projectconfig.LintRuleConfig{Severity: "off"}
	first.IgnoredConstructs[0].Name = "consumer-mutation"

	second, err := dbcli.LoadProjectConfig(cmd, filepath.Join(t.TempDir(), "missing.yaml"))

	c.Assert(err, qt.IsNil)
	c.Assert(second.DatabaseURL, qt.Equals, "postgres://snapshot/db")
	c.Assert(second.Schemas, qt.DeepEquals, []string{"public"})
	c.Assert(*second.Lint.Latest, qt.Equals, 3)
	c.Assert(second.Lint.RuleConfigs["DS"], qt.DeepEquals, projectconfig.LintRuleConfig{
		Severity: "warning",
		Exclude:  []string{"migrations/legacy/*"},
	})
	c.Assert(second.IgnoredConstructs, qt.DeepEquals, []projectconfig.IgnoredAtlasConstruct{
		{Name: "project", Kind: "attribute", Filename: "atlas.hcl", Line: 2},
	})
}

func TestExternalSchemaCommandsPrefersFlag(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String("schema-cmd", "", "")
	dbcli.RegisterExternalSchemaOptInFlag(cmd.Flags())
	dbcli.RegisterSchemaCommandTimeout(cmd.Flags())
	c.Assert(cmd.Flags().Set("schema-cmd-timeout", "120s"), qt.IsNil)
	c.Assert(cmd.Flags().Set("schema-cmd", "go run ./flag-loader"), qt.IsNil)

	cfg := projectconfig.Config{
		ExternalSchema: projectconfig.ExternalSchemaConfig{
			Program: []string{"config-loader"},
			Format:  "hcl",
		},
	}
	commands, err := dbcli.ResolveExternalSchemaCommands(cmd, "go run ./flag-loader", "yaml", cfg)

	c.Assert(err, qt.IsNil)
	c.Assert(commands, qt.HasLen, 1)
	c.Assert(commands[0].Timeout.String(), qt.Equals, "2m0s")
	c.Assert(commands[0].Args, qt.DeepEquals, []string{"go", "run", "./flag-loader"})
	c.Assert(commands[0].Format, qt.Equals, "yaml")
}

func TestExternalSchemaCommandsExplicitEmptyFlagDisablesConfig(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String("schema-cmd", "", "")
	dbcli.RegisterExternalSchemaOptInFlag(cmd.Flags())
	c.Assert(cmd.Flags().Set("schema-cmd", ""), qt.IsNil)

	cfg := projectconfig.Config{
		ExternalSchema: projectconfig.ExternalSchemaConfig{
			Program: []string{"config-loader"},
		},
	}
	commands, err := dbcli.ResolveExternalSchemaCommands(cmd, "", "sql", cfg)

	c.Assert(err, qt.IsNil)
	c.Assert(commands, qt.IsNil)
}

func TestExternalSchemaCommandsFallsBackToConfig(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	dbcli.RegisterExternalSchemaOptInFlag(cmd.Flags())
	// The native root attaches this policy for --allow-config-exec.
	cmd.SetContext(projectconfig.AllowConfiguredPrograms(t.Context()))
	// Derived the way the code under test derives it, not re-computed. Both
	// answers are absolute and they differ wherever a symlink is in the way:
	// ResolveCLIPath resolves one and filepath.Abs does not, so on macOS -- where
	// /var is a symlink to /private/var -- a checkout under a temporary
	// directory failed this line with two spellings of one directory
	// (stokaro/ptah#2809).
	workingDir, err := pathguard.ResolveCLIPath(".")
	c.Assert(err, qt.IsNil)

	cfg := projectconfig.Config{
		ExternalSchema: projectconfig.ExternalSchemaConfig{
			Program:    []string{"go", "run", "./config-loader"},
			Format:     "hcl",
			WorkingDir: ".",
			Env:        []string{"K=V"},
			Secrets:    []string{"Tok3nValueX9"},
		},
	}
	commands, err := dbcli.ResolveExternalSchemaCommands(cmd, "", "sql", cfg)

	c.Assert(err, qt.IsNil)
	c.Assert(commands, qt.HasLen, 1)
	c.Assert(commands[0].Args, qt.DeepEquals, []string{"go", "run", "./config-loader"})
	c.Assert(commands[0].Format, qt.Equals, "hcl")
	c.Assert(commands[0].Dir, qt.Equals, workingDir)
	c.Assert(commands[0].Env, qt.DeepEquals, []string{"K=V"})
	// The values the program's diagnostics are masked against travel with it.
	c.Assert(commands[0].Secrets, qt.DeepEquals, []string{"Tok3nValueX9"})
	// The run asks the policy again by this name where the program starts.
	c.Assert(commands[0].Origin, qt.Equals, "ptah.yaml external_schema")
}

// TestExternalSchemaCommandsResolvesAWorkingDirectoryThatLeavesTheProject
// records what stokaro/ptah#1622 decided about this call site.
//
// A refusal here is a spelling filter: the same directory named absolutely is
// accepted, and the config layer has already joined a relative working_dir onto
// the atlas.hcl directory before the value arrives. The
// control on this surface is the opt-in flag, which the next test pins -- once
// an operator authorizes running an arbitrary program, the directory it starts
// in is not a boundary.
func TestExternalSchemaCommandsResolvesAWorkingDirectoryThatLeavesTheProject(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	dbcli.RegisterExternalSchemaOptInFlag(cmd.Flags())
	// The native root attaches this policy for --allow-config-exec.
	cmd.SetContext(projectconfig.AllowConfiguredPrograms(t.Context()))
	cfg := projectconfig.Config{
		ExternalSchema: projectconfig.ExternalSchemaConfig{
			Program:    []string{"config-loader"},
			WorkingDir: "..",
		},
	}

	commands, err := dbcli.ResolveExternalSchemaCommands(cmd, "", "sql", cfg)

	c.Assert(err, qt.IsNil)
	c.Assert(commands, qt.HasLen, 1)
	c.Assert(commands[0].Dir, qt.Not(qt.Equals), "")
	c.Assert(filepath.IsAbs(commands[0].Dir), qt.IsTrue)
}

func TestExternalSchemaCommandsRejectsImplicitConfigExecution(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	dbcli.RegisterExternalSchemaOptInFlag(cmd.Flags())
	cfg := projectconfig.Config{
		ExternalSchema: projectconfig.ExternalSchemaConfig{
			Program:    []string{"config-loader"},
			WorkingDir: "..",
		},
	}

	cmd.SetContext(execpolicy.With(t.Context(), execpolicy.Policy{OptIn: "pass --allow-config-exec"}))

	commands, err := dbcli.ResolveExternalSchemaCommands(cmd, "", "sql", cfg)

	c.Assert(err, qt.ErrorIs, execpolicy.ErrRefused)
	c.Assert(err, qt.ErrorMatches, "ptah.yaml external_schema runs config-loader: a program named in a project file does not run without permission; pass --allow-config-exec to run it")
	c.Assert(commands, qt.IsNil)
}

func TestExternalSchemaCommandsRejectsImplicitAtlasConfigExecution(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	dbcli.RegisterExternalSchemaOptInFlag(cmd.Flags())
	cfg := projectconfig.Config{
		ExternalSchema: projectconfig.ExternalSchemaConfig{
			Program: []string{"config-loader"},
			Origin:  projectconfig.AtlasFileName,
		},
	}

	cmd.SetContext(execpolicy.With(t.Context(), execpolicy.Policy{OptIn: "pass --allow-config-exec"}))

	commands, err := dbcli.ResolveExternalSchemaCommands(cmd, "", "sql", cfg)

	c.Assert(err, qt.ErrorIs, execpolicy.ErrRefused)
	c.Assert(err, qt.ErrorMatches, `atlas.hcl data "external_schema" runs config-loader: a program named in a project file does not run without permission; pass --allow-config-exec to run it`)
	c.Assert(commands, qt.IsNil)
}

func TestExternalSchemaCommandsAllowsAtlasConfigWithOptIn(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	dbcli.RegisterExternalSchemaOptInFlag(cmd.Flags())
	// The native root attaches this policy for --allow-config-exec.
	cmd.SetContext(projectconfig.AllowConfiguredPrograms(t.Context()))
	cfg := projectconfig.Config{
		ExternalSchema: projectconfig.ExternalSchemaConfig{
			Program: []string{"config-loader", "--dialect", "sqlite"},
			Format:  "sql",
			Origin:  projectconfig.AtlasFileName,
		},
	}

	commands, err := dbcli.ResolveExternalSchemaCommands(cmd, "", "sql", cfg)

	c.Assert(err, qt.IsNil)
	c.Assert(commands, qt.HasLen, 1)
	c.Assert(commands[0].Args, qt.DeepEquals, []string{"config-loader", "--dialect", "sqlite"})
	c.Assert(commands[0].Format, qt.Equals, "sql")
}

func TestExternalSchemaCommandsNilWhenNeitherSet(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	dbcli.RegisterExternalSchemaOptInFlag(cmd.Flags())

	commands, err := dbcli.ResolveExternalSchemaCommands(cmd, "", "sql", projectconfig.Config{})

	c.Assert(err, qt.IsNil)
	c.Assert(commands, qt.IsNil)
}

// envCommand builds a command carrying just the flags LoadProjectConfig reads.
func envCommand(c *qt.C, envName string) *cobra.Command {
	c.Helper()
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String(dbcli.EnvFlagName, "", "")
	if envName != "" {
		c.Assert(cmd.Flags().Set(dbcli.EnvFlagName, envName), qt.IsNil)
	}
	return cmd
}

// An Atlas project config that is not ./atlas.hcl has to be reachable from
// ptah as well as from ptah-compat -- the reverse is backwards for a feature
// whose job is moving projects the other way. --config names one
// (stokaro/ptah#1215).

// TestLoadProjectConfigReadsAnAtlasConfigNamedOnConfig is the closed gap.
//
// The env exists only in the file --config names. Discovery cannot reach it,
// which is what the paired control below establishes, so a successful load can
// only have come from the named path.
func TestLoadProjectConfigReadsAnAtlasConfigNamedOnConfig(t *testing.T) {
	c := qt.New(t)
	chdirTemp(c, map[string]string{
		"conf/staging.hcl":          "env \"staging\" {\n  url = \"postgres://named/db\"\n}\n",
		projectconfig.AtlasFileName: "env \"local\" {\n  url = \"postgres://discovered/db\"\n}\n",
	})

	cfg, err := dbcli.LoadProjectConfig(envCommand(c, "staging"), "conf/staging.hcl")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "postgres://named/db")
}

// TestLoadProjectConfigCannotDiscoverAnAtlasConfigElsewhere is the control.
//
// Same tree, same env, no --config. Without it the env is unreachable, so the
// test above is measuring the flag and not merely a file that happened to be
// found anyway.
func TestLoadProjectConfigCannotDiscoverAnAtlasConfigElsewhere(t *testing.T) {
	c := qt.New(t)
	chdirTemp(c, map[string]string{
		"conf/staging.hcl":          "env \"staging\" {\n  url = \"postgres://named/db\"\n}\n",
		projectconfig.AtlasFileName: "env \"local\" {\n  url = \"postgres://discovered/db\"\n}\n",
	})

	_, err := dbcli.LoadProjectConfig(envCommand(c, "staging"), "")

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, `env "staging" not found`)
}

// TestLoadProjectConfigNamingAnAtlasConfigLeavesDiscoveryAlone keeps the
// explicit path from becoming an extra source alongside ./atlas.hcl. Naming one
// replaces discovery rather than adding to it, or an env defined in both files
// would resolve from whichever the loader happened to read second.
func TestLoadProjectConfigNamingAnAtlasConfigLeavesDiscoveryAlone(t *testing.T) {
	c := qt.New(t)
	chdirTemp(c, map[string]string{
		"conf/staging.hcl":          "env \"shared\" {\n  url = \"postgres://named/db\"\n}\n",
		projectconfig.AtlasFileName: "env \"shared\" {\n  url = \"postgres://discovered/db\"\n}\n",
	})

	cfg, err := dbcli.LoadProjectConfig(envCommand(c, "shared"), "conf/staging.hcl")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "postgres://named/db")
}

// TestLoadProjectConfigStillReadsPtahYAMLUnderneath keeps the merge order.
// Naming an Atlas config does not stop ./ptah.yaml being read for what the
// Atlas file leaves unset -- the same precedence discovery already had.
func TestLoadProjectConfigStillReadsPtahYAMLUnderneath(t *testing.T) {
	c := qt.New(t)
	chdirTemp(c, map[string]string{
		"conf/staging.hcl":         "env \"staging\" {\n  url = \"postgres://named/db\"\n}\n",
		projectconfig.PtahFileName: "migration:\n  dir: ./ptah-migrations\n",
	})

	cfg, err := dbcli.LoadProjectConfig(envCommand(c, "staging"), "conf/staging.hcl")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "postgres://named/db")
	// Verbatim: a ptah.yaml dir is not put through the normalization a
	// file:// Atlas dir gets.
	c.Assert(cfg.Migration.Dir, qt.Equals, "./ptah-migrations")
}

// TestLoadProjectConfigMatchesTheExtensionCaseInsensitively covers a spelling
// the filesystem does not distinguish.
//
// macOS and Windows both hand back PROJECT.HCL for a file created as
// project.hcl, so a case-sensitive match would route the same file to the
// ptah.yaml loader or the Atlas one depending on how the operator happened to
// type it -- and the ptah.yaml branch would then report an HCL file as bad
// YAML.
func TestLoadProjectConfigMatchesTheExtensionCaseInsensitively(t *testing.T) {
	c := qt.New(t)
	chdirTemp(c, map[string]string{
		"conf/STAGING.HCL": "env \"staging\" {\n  url = \"postgres://named/db\"\n}\n",
	})

	cfg, err := dbcli.LoadProjectConfig(envCommand(c, "staging"), "conf/STAGING.HCL")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "postgres://named/db")
}

// TestLoadProjectConfigStillTakesPtahYAMLOnConfig is the other branch of the
// routing: a path that does not end in .hcl still selects the ptah.yaml loader,
// which is the behavior every existing caller depends on.
func TestLoadProjectConfigStillTakesPtahYAMLOnConfig(t *testing.T) {
	c := qt.New(t)
	chdirTemp(c, map[string]string{
		"conf/project.yaml": "url: postgres://named-yaml/db\n",
	})

	cfg, err := dbcli.LoadProjectConfig(envCommand(c, ""), "conf/project.yaml")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "postgres://named-yaml/db")
}

// TestLoadProjectConfigRefusesTwoAtlasConfigs covers the collision.
//
// A compat adapter forwards its own project config on a hidden flag. If the
// operator also names one on --config, honoring either silently would apply a
// config nobody asked for, so the refusal names both paths.
func TestLoadProjectConfigRefusesTwoAtlasConfigs(t *testing.T) {
	c := qt.New(t)
	chdirTemp(c, map[string]string{
		"conf/staging.hcl":   "env \"staging\" {\n  url = \"postgres://named/db\"\n}\n",
		"conf/forwarded.hcl": "env \"staging\" {\n  url = \"postgres://forwarded/db\"\n}\n",
	})
	cmd := envCommand(c, "staging")
	dbcli.RegisterAtlasProjectInternalFlags(cmd.Flags())
	c.Assert(cmd.Flags().Set(dbcli.AtlasProjectConfigFlagName, "conf/forwarded.hcl"), qt.IsNil)

	_, err := dbcli.LoadProjectConfig(cmd, "conf/staging.hcl")

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "conf/staging.hcl")
	c.Assert(err.Error(), qt.Contains, "conf/forwarded.hcl")
}

// TestLoadProjectConfigAcceptsTheSameAtlasConfigTwice is the near miss beside
// the refusal above. The same path on both is not a collision -- there is only
// one config to apply -- and refusing it would break an adapter that forwards
// the very path the operator typed.
func TestLoadProjectConfigAcceptsTheSameAtlasConfigTwice(t *testing.T) {
	c := qt.New(t)
	chdirTemp(c, map[string]string{
		"conf/staging.hcl": "env \"staging\" {\n  url = \"postgres://named/db\"\n}\n",
	})
	cmd := envCommand(c, "staging")
	dbcli.RegisterAtlasProjectInternalFlags(cmd.Flags())
	c.Assert(cmd.Flags().Set(dbcli.AtlasProjectConfigFlagName, "conf/staging.hcl"), qt.IsNil)

	cfg, err := dbcli.LoadProjectConfig(cmd, "conf/staging.hcl")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "postgres://named/db")
}

// snapshotConfigs parses one ptah.yaml config per url.
func snapshotConfigs(c *qt.C, urls ...string) []projectconfig.Config {
	c.Helper()
	configs := make([]projectconfig.Config, 0, len(urls))
	for _, url := range urls {
		config, err := projectconfig.ParsePtah([]byte("url: "+url+"\n"), "snapshot.yaml", "")
		c.Assert(err, qt.IsNil)
		configs = append(configs, config)
	}
	return configs
}

func TestLoadProjectConfigs_HappyPathReturnsEveryConfigOfTheSnapshot(t *testing.T) {
	c := qt.New(t)
	configs := snapshotConfigs(c, "postgres://first/db", "postgres://second/db")
	cmd := &cobra.Command{Use: "test"}
	cmd.SetContext(dbcli.WithProjectConfigs(cmd.Context(), configs))
	configs[0].DatabaseURL = "postgres://mutated/db"

	got, err := dbcli.LoadProjectConfigs(cmd, filepath.Join(t.TempDir(), "missing.yaml"))

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.HasLen, 2)
	c.Assert(got[0].DatabaseURL, qt.Equals, "postgres://first/db")
	c.Assert(got[1].DatabaseURL, qt.Equals, "postgres://second/db")
}

func TestLoadProjectConfigs_FailurePathRefusesAnEmptySnapshot(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	cmd.SetContext(dbcli.WithProjectConfigs(cmd.Context(), nil))

	got, err := dbcli.LoadProjectConfigs(cmd, filepath.Join(t.TempDir(), "missing.yaml"))

	c.Assert(err, qt.ErrorMatches, "test: the forwarded project config names no instance")
	c.Assert(got, qt.IsNil)
}

// A command that runs against one database takes no snapshot of several,
// rather than the first of them.
func TestLoadProjectConfig_FailurePathRefusesASnapshotOfSeveralConfigs(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	cmd.SetContext(dbcli.WithProjectConfigs(cmd.Context(), snapshotConfigs(c, "postgres://first/db", "postgres://second/db")))

	got, err := dbcli.LoadProjectConfig(cmd, filepath.Join(t.TempDir(), "missing.yaml"))

	c.Assert(err, qt.ErrorMatches, "test runs against one database, and the forwarded project config names 2")
	c.Assert(got.DatabaseURL, qt.Equals, "")
}

func TestConfiguredSchemaTimeoutPrecedence(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	dbcli.RegisterExternalSchemaOptInFlag(cmd.Flags())
	dbcli.RegisterSchemaCommandTimeout(cmd.Flags())
	cmd.SetContext(projectconfig.AllowConfiguredPrograms(t.Context()))
	cfg, err := projectconfig.ParsePtah([]byte("external_schema:\n  program: [loader]\n  timeout: 3m\n"), "ptah.yaml", "")
	c.Assert(err, qt.IsNil)
	resolve := func() string {
		commands, err := dbcli.ResolveExternalSchemaCommands(cmd, "", "sql", cfg)
		c.Assert(err, qt.IsNil)
		c.Assert(commands, qt.HasLen, 1)
		return commands[0].Timeout.String()
	}
	c.Assert(resolve(), qt.Equals, "3m0s")
	c.Assert(cmd.Flags().Set("schema-cmd-timeout", "45s"), qt.IsNil)
	c.Assert(resolve(), qt.Equals, "45s")
	c.Assert(cmd.Flags().Set("schema-cmd-timeout", "0"), qt.IsNil)
	_, err = dbcli.ResolveExternalSchemaCommands(cmd, "", "sql", cfg)
	c.Assert(err, qt.ErrorMatches, "--schema-cmd-timeout must be a positive duration.*")
}

func TestCompatProfileReachesReplayGuard(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "test"}
	cmd.SetContext(t.Context())
	t.Setenv("PTAH_TRUST_REPLAY_SQL", "0")
	t.Setenv(chreplayprofile.CompatEnv, "http_send_timeout,unknown")
	c.Assert(dbcli.TrustReplaySQLDeclared(cmd), qt.IsNil)
	profile := chreplayprofile.FromContext(cmd.Context())
	c.Assert(profile.Keeps("http_send_timeout"), qt.IsTrue)
	c.Assert(profile.Unlisted([]string{"http_send_timeout"}), qt.DeepEquals, []string{"unknown"})
	c.Assert(profile.Remedy([]string{"http_send_timeout"}), qt.Equals, chreplayprofile.CompatEnv+"=http_send_timeout")
	c.Assert(chreplayprofile.CheckURL(cmd.Context(), "clickhouse://host/db?http_send_timeout=10"), qt.ErrorMatches, chreplayprofile.CompatEnv+".*http_send_timeout.*")
	cmd.SetContext(t.Context())
	t.Setenv(chreplayprofile.CompatEnv, "auto")
	c.Assert(dbcli.TrustReplaySQLDeclared(cmd), qt.IsNil)
	c.Assert(chreplayprofile.FromContext(cmd.Context()).Keeps("http_receive_timeout"), qt.IsTrue)
}
