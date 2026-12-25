package atlassource_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/atlassource"
)

// migrationDirEnv is a project environment whose migration.dir is dir, in a
// base directory that holds a migrations directory.
func migrationDirEnv(c *qt.C, dir, format string) atlassource.ProjectEnv {
	c.Helper()
	base := c.TB.TempDir()
	c.Assert(os.MkdirAll(filepath.Join(base, "migrations"), 0o755), qt.IsNil)
	return atlassource.ProjectEnv{
		Loaded:  true,
		BaseDir: base,
		Config:  projectconfig.Config{Migration: projectconfig.MigrationConfig{Dir: dir, Format: format}},
	}
}

// env://migration.dir carries the layout the directory is read in
// (stokaro/ptah#8909).
func TestClassifySet_EnvMigrationDirLayout_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		dir    string
		format string
		want   atlasmigrateimport.Format
	}{
		{name: "no format", dir: "file://migrations", want: atlasmigrateimport.FormatAtlas},
		// ptah.yaml's own values name no layout of this reader; the source
		// carries them for a command that reads no directory to name.
		{name: "ptah.yaml's ptah", dir: "file://migrations", format: "ptah", want: "ptah"},
		{name: "ptah.yaml's auto", dir: "file://migrations", format: "auto", want: "auto"},
		{name: "migration.format", dir: "file://migrations", format: "goose", want: atlasmigrateimport.FormatGoose},
		{name: "the URL query", dir: "file://migrations?format=dbmate", want: atlasmigrateimport.FormatDBMate},
		{name: "the URL query over migration.format", dir: "file://migrations?format=flyway", format: "goose", want: atlasmigrateimport.FormatFlyway},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			set, err := atlassource.ClassifySet("--to", []string{"env://migration.dir"},
				migrationDirEnv(c, test.dir, test.format), nil)

			c.Assert(err, qt.IsNil)
			c.Assert(set.Kind, qt.Equals, atlassource.KindMigrationDir)
			c.Assert(set.Sources[0].DirFormat, qt.Equals, test.want)
		})
	}
}

func TestClassifySet_EnvMigrationDirLayout_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dir     string
		format  string
		wantErr string
	}{
		{
			name: "an unknown migration.format", dir: "file://migrations", format: "gose",
			wantErr: `--to "env://migration.dir": atlas\.hcl migration\.format: unknown dir format "gose"`,
		},
		{
			name: "an unknown query format", dir: "file://migrations?format=gose",
			wantErr: `--to "env://migration.dir": atlas\.hcl migration\.dir: unknown dir format "gose"`,
		},
		{
			name: "another query key", dir: "file://migrations?format=goose&x=1",
			wantErr: `--to "env://migration.dir": atlas\.hcl migration\.dir: migration directory URL query parameters other than format are not supported yet`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := atlassource.ClassifySet("--to", []string{"env://migration.dir"},
				migrationDirEnv(c, test.dir, test.format), nil)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// A directory URL that names its layout is a migration directory, hashed or
// not.
func TestClassify_FormattedDirectory_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := c.TB.TempDir()

	source, err := atlassource.Classify("file://"+filepath.ToSlash(dir)+"?format=golang-migrate", nil)

	c.Assert(err, qt.IsNil)
	c.Assert(source.Kind, qt.Equals, atlassource.KindMigrationDir)
	c.Assert(source.DirFormat, qt.Equals, atlasmigrateimport.FormatGolangMigrate)
}

func TestClassify_FormattedDirectory_FailurePath(t *testing.T) {
	c := qt.New(t)
	dir := c.TB.TempDir()

	_, err := atlassource.Classify("file://"+filepath.ToSlash(dir)+"?format=gose", nil)

	c.Assert(err, qt.ErrorMatches, `unknown dir format "gose"`)
}
