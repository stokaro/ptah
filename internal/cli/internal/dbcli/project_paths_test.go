package dbcli_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/pathguard"
)

// The relative paths of an atlas.hcl resolve against the directory that holds
// it (stokaro/ptah#8404). Every fixture here runs from a directory above the
// project, where the same relative names exist or could exist.

// migrationCommand carries the flags a native migrations command reads its
// project through, with args parsed onto them.
func migrationCommand(c *qt.C, args []string) *cobra.Command {
	c.Helper()
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().String(dbcli.EnvFlagName, "", "")
	cmd.Flags().String("migrations-dir", "", "")
	c.Assert(cmd.ParseFlags(args), qt.IsNil)
	return cmd
}

func TestEffectiveMigrationDir_HappyPath(t *testing.T) {
	const declared = "env \"prod\" {\n  migration {\n    dir = \"file://migrations\"\n  }\n}\n"
	tests := []struct {
		name   string
		files  map[string]string
		config string
		args   []string
		want   string
	}{
		{
			name:   "atlas.hcl named by --config",
			files:  map[string]string{"deploy/atlas.hcl": declared, "migrations/x.sql": ""},
			config: "deploy/atlas.hcl",
			args:   []string{"--env=prod"},
			want:   "deploy/migrations",
		},
		{
			name:  "discovered atlas.hcl",
			files: map[string]string{"atlas.hcl": declared},
			args:  []string{"--env=prod"},
			want:  "migrations",
		},
		{
			name:   "a directory typed on the command line",
			files:  map[string]string{"deploy/atlas.hcl": declared},
			config: "deploy/atlas.hcl",
			args:   []string{"--env=prod", "--migrations-dir=typed"},
			want:   "typed",
		},
		{
			name: "a directory a ptah.yaml declares",
			files: map[string]string{
				"deploy/atlas.hcl": "env \"prod\" {\n  url = \"sqlite://x.db\"\n}\n",
				"ptah.yaml":        "migration:\n  dir: migrations\n",
			},
			config: "deploy/atlas.hcl",
			args:   []string{"--env=prod"},
			want:   "migrations",
		},
		{
			name:   "no env selected",
			files:  map[string]string{"deploy/atlas.hcl": declared},
			config: "deploy/atlas.hcl",
			want:   "",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			chdirTemp(c, test.files)
			cmd := migrationCommand(c, test.args)
			config, err := dbcli.LoadProjectConfig(cmd, test.config)
			c.Assert(err, qt.IsNil)

			dir, err := dbcli.EffectiveMigrationDir(cmd, "migrations-dir", cmd.Flag("migrations-dir").Value.String(), config)

			c.Assert(err, qt.IsNil)
			c.Assert(dir, qt.Equals, filepath.FromSlash(test.want))
		})
	}
}

// TestEffectiveMigrationDir_EveryInstanceResolves covers a for_each env, which
// loads one config per instance.
func TestEffectiveMigrationDir_EveryInstanceResolves(t *testing.T) {
	c := qt.New(t)
	chdirTemp(c, map[string]string{
		"deploy/atlas.hcl": "env \"prod\" {\n  for_each = toset([\"a\", \"b\"])\n" +
			"  url = \"sqlite://${each.value}.db\"\n" +
			"  migration {\n    dir = \"file://migrations/${each.value}\"\n  }\n}\n",
	})
	cmd := migrationCommand(c, []string{"--env=prod"})
	configs, err := dbcli.LoadProjectConfigs(cmd, "deploy/atlas.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(configs, qt.HasLen, 2)

	first, err := dbcli.EffectiveMigrationDir(cmd, "migrations-dir", "", configs[0])
	c.Assert(err, qt.IsNil)
	second, err := dbcli.EffectiveMigrationDir(cmd, "migrations-dir", "", configs[1])
	c.Assert(err, qt.IsNil)

	c.Assert(first, qt.Equals, filepath.FromSlash("deploy/migrations/a"))
	c.Assert(second, qt.Equals, filepath.FromSlash("deploy/migrations/b"))
}

// TestEffectiveMigrationDir_FailurePath refuses a directory outside the one
// that holds atlas.hcl, as ptah-compat does.
func TestEffectiveMigrationDir_FailurePath(t *testing.T) {
	const outside = "env \"prod\" {\n  migration {\n    dir = \"file://../outside\"\n  }\n}\n"
	tests := []struct {
		name   string
		files  map[string]string
		config string
	}{
		{
			name:   "named by --config",
			files:  map[string]string{"deploy/atlas.hcl": outside, "outside/x.sql": ""},
			config: "deploy/atlas.hcl",
		},
		{
			name:  "discovered",
			files: map[string]string{"atlas.hcl": outside},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			chdirTemp(c, test.files)
			cmd := migrationCommand(c, []string{"--env=prod"})
			config, err := dbcli.LoadProjectConfig(cmd, test.config)
			c.Assert(err, qt.IsNil)

			dir, err := dbcli.EffectiveMigrationDir(cmd, "migrations-dir", "", config)

			c.Assert(err, qt.ErrorIs, pathguard.ErrOutsideRoot)
			c.Assert(err, qt.ErrorMatches, `atlas.hcl migration.dir: ".*outside" is outside allowed root ".*"`)
			c.Assert(dir, qt.Equals, "")
		})
	}
}

// TestSchemaSourceProjectEnv_ResolvesAgainstTheAtlasDirectory is the schema
// half of stokaro/ptah#8404: env://src reads the sources beside the atlas.hcl
// that declares them, and so do the row files they name.
func TestSchemaSourceProjectEnv_ResolvesAgainstTheAtlasDirectory(t *testing.T) {
	const project = "env \"prod\" {\n  src = \"file://schema.sql\"\n}\n"
	tests := []struct {
		name   string
		files  map[string]string
		config string
		want   string
	}{
		{
			name:   "named by --config",
			files:  map[string]string{"deploy/atlas.hcl": project},
			config: "deploy/atlas.hcl",
			want:   "deploy",
		},
		{
			name:  "discovered",
			files: map[string]string{"atlas.hcl": project},
			want:  ".",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			chdirTemp(c, test.files)
			cmd := migrationCommand(c, []string{"--env=prod"})
			config, err := dbcli.LoadProjectConfig(cmd, test.config)
			c.Assert(err, qt.IsNil)

			env, err := dbcli.SchemaSourceProjectEnv(cmd, config)

			c.Assert(err, qt.IsNil)
			c.Assert(env.BaseDir, qt.Equals, test.want)
			c.Assert(env.RowFileRoots(nil, []string{"env://src"}), qt.HasLen, 2)
			c.Assert(env.RowFileRoots(nil, []string{"env://src"})[1], qt.Equals, mustAbs(c, test.want))
			c.Assert(env.RowFileRoots(nil, []string{"schema.sql"}), qt.HasLen, 1)
		})
	}
}

// mustAbs is path as [filepath.Abs] spells it from the working directory, which
// is how a row file root is spelled.
func mustAbs(c *qt.C, path string) string {
	c.Helper()
	absolute, err := filepath.Abs(path)
	c.Assert(err, qt.IsNil)
	return absolute
}
