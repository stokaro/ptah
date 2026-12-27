package migratetests_test

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

func TestCompatMigrateDiff_JSONPreviewContainsMigrationFiles(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	atlastest.WriteHashedAtlasDir(c, "migrations", "1_init.sql", "CREATE TABLE users (id INTEGER);\n")
	c.Assert(os.WriteFile("desired.sql", []byte("CREATE TABLE users (id INTEGER); CREATE TABLE logs (id INTEGER);\n"), 0o600), qt.IsNil)

	out, err := atlastest.RunCompatOutput("migrate", "diff", "add_logs", "--dry-run", "--format", "{{ json . }}",
		"--to", "file://desired.sql", "--dev-url", "sqlite://preview?mode=memory", "--dir", "file://migrations")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	var report struct {
		Files []struct{ Name, Content string }
		Dir   string
	}
	c.Assert(json.Unmarshal([]byte(out), &report), qt.IsNil)
	c.Assert(report.Files, qt.HasLen, 1)
	c.Check(report.Files[0].Name, qt.Matches, `[0-9]+_add_logs\.sql`)
	c.Check(report.Files[0].Content, qt.Contains, `CREATE TABLE "logs"`)
	c.Check(report.Dir, qt.Matches, `.*migrations`)
	_, err = os.Stat(filepath.Join("migrations", report.Files[0].Name))
	c.Check(err, qt.ErrorIs, fs.ErrNotExist)
}

func TestCompatMigrateDiff_ProjectMigrationExcludeProtectsObjects(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	atlastest.WriteHashedAtlasDir(c, "migrations", "1_init.sql", "CREATE TABLE users (id INTEGER); CREATE TABLE retained (id INTEGER);\n")
	c.Assert(os.WriteFile("desired.sql", []byte("CREATE TABLE users (id INTEGER);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "local" {
  dev = "sqlite://preview?mode=memory"
  migration {
    dir = "file://migrations"
    exclude = ["retained"]
  }
}`), 0o600), qt.IsNil)

	out, err := atlastest.RunCompatOutput("migrate", "diff", "--env", "local", "--to", "file://desired.sql", "--dry-run")

	c.Assert(err, qt.IsNil)
	c.Check(out, qt.Contains, "The migration directory is synced")
	c.Check(out, qt.Not(qt.Contains), "DROP TABLE")
}

func TestCompatMigrateDiff_RefusesOnlyChangesGovernedByGuardedSkip(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	atlastest.WriteHashedAtlasDir(c, "migrations", "1_init.sql", "CREATE TABLE users (id INTEGER);\n")
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "local" {
  dev = "sqlite://preview?mode=memory"
  migration {
    dir = "file://migrations"
  }
  diff {
    skip {
      add_column = true
    }
  }
}`), 0o600), qt.IsNil)
	args := []string{"migrate", "diff", "--env", "local", "--to", "file://desired.sql", "--dry-run"}
	c.Assert(os.WriteFile("desired.sql", []byte("CREATE TABLE users (id INTEGER, email TEXT);\n"), 0o600), qt.IsNil)
	_, err := atlastest.RunCompatOutput(args...)
	c.Check(err, qt.ErrorMatches, `.*diff\.skip\.add_column = true prevents planning addition of a column on table "users".*`)

	c.Assert(os.WriteFile("desired.sql", []byte("CREATE TABLE users (id INTEGER); CREATE TABLE logs (id INTEGER);\n"), 0o600), qt.IsNil)
	out, err := atlastest.RunCompatOutput(args...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Check(out, qt.Contains, `CREATE TABLE "logs"`)
}

func TestCompatMigrateMaintenanceChecksTheEnvDatabase(t *testing.T) {
	for _, verb := range []string{"rm", "rebase", "edit"} {
		t.Run(verb, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			const sql = "CREATE TABLE users (id INTEGER);\n"
			atlastest.WriteHashedAtlasDir(c, "migrations", "1_init.sql", sql)
			c.Assert(os.WriteFile("atlas.hcl", []byte(`env "local" {
  url = "sqlite://apply.db"
  migration {
    dir = "file://migrations"
  }
}`), 0o600), qt.IsNil)
			out, err := atlastest.RunCompatOutput("migrate", "apply", "--env", "local")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			t.Setenv("PTAH_DB_URL", "sqlite://untracked.db")

			_, err = atlastest.RunCompatOutput("migrate", verb, "1", "--env", "local")

			c.Assert(err, qt.ErrorMatches, `.*already applied.*`)
			got, err := os.ReadFile(filepath.Join("migrations", "1_init.sql"))
			c.Assert(err, qt.IsNil)
			c.Check(string(got), qt.Equals, sql)
		})
	}
}

func TestCompatMigrateRejectsAnEnvMissingFromItsProject(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile("atlas.hcl", nil, 0o600), qt.IsNil)

	_, err := atlastest.RunCompatOutput("migrate", "status", "--env", "production", "--url", "sqlite://unopened.db")

	c.Assert(err, qt.ErrorMatches, `.*atlas env "production" not found in atlas\.hcl.*`)
	_, err = os.Stat("unopened.db")
	c.Check(err, qt.ErrorIs, fs.ErrNotExist)
}
