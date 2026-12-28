package atlas_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/atlas/internal/atlastest"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

func TestCompatCommand_MigrateValidateDevURLReplaysAtlasMigration(t *testing.T) {
	c := qt.New(t)
	migrationsDir := t.TempDir()
	devDBPath := filepath.Join(t.TempDir(), "dev.db")
	writeAtlasMigration(c, migrationsDir, "1_create_atlas_validate_table.sql",
		"CREATE TABLE atlas_validate_dev_url (id INTEGER PRIMARY KEY);\n")

	var out bytes.Buffer
	cmd := atlas.NewCompatCommand("atlas")
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate", "validate",
		"--dir", "file://" + migrationsDir,
		"--dir-format", "atlas",
		"--dev-url", "sqlite://" + devDBPath,
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "")
	atlastest.AssertSQLiteTableCount(c, devDBPath, "atlas_validate_dev_url", 0)
}

func TestNewCompatCommand_MigrateValidateDevURLReplaysAtlasMigration(t *testing.T) {
	c := qt.New(t)
	migrationsDir := t.TempDir()
	devDBPath := filepath.Join(t.TempDir(), "dev.db")
	writeAtlasMigration(c, migrationsDir, "1_create_compat_validate_table.sql",
		"CREATE TABLE compat_validate_dev_url (id INTEGER PRIMARY KEY);\n")

	var out bytes.Buffer
	cmd := atlas.NewCompatCommand("atlas")
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate", "validate",
		"--dir", "file://" + migrationsDir,
		"--dir-format", "atlas",
		"--dev-url", "sqlite://" + devDBPath,
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "")
	atlastest.AssertSQLiteTableCount(c, devDBPath, "compat_validate_dev_url", 0)
}

func writeAtlasMigration(c *qt.C, dir, name, sql string) {
	c.Helper()
	c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(sql), 0o600), qt.IsNil)
	_, err := migratesum.WriteWithFormat(dir, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
}

func TestAtlasTemplateValidateProjectEnv(t *testing.T) {
	c := qt.New(t)
	t.Chdir(c.TempDir())
	c.Assert(os.Mkdir("history", 0o700), qt.IsNil)
	writeAtlasMigration(c, "history", "20240101000001_a.sql", `{{ if eq .Env "prod" }}
INSERT INTO prod_missing VALUES(1);
{{ else }}
SELECT 1;
{{ end }}
`)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "prod" {
  dev = "sqlite://dev.db"
  migration {
   dir = "file://history"
  }
}
`), 0o600), qt.IsNil)
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"migrate", "validate", "--env", "prod"})
	c.Assert(cmd.Execute(), qt.IsNotNil)
	c.Assert(out.String(), qt.Contains, "prod_missing")
}
