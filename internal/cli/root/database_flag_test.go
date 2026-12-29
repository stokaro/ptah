package root_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
)

func TestNativeReportsDatabaseFlag(t *testing.T) {
	for _, test := range []struct {
		group, verb string
		args        []string
	}{
		{"schema", "compare", []string{"--schema-file", "desired.sql"}},
		{"schema", "drift", []string{"--schema-file", "desired.sql"}},
		{"schema", "inspect", nil},
		{"migrations", "plan", []string{"--schema-file", "desired.sql"}},
		{"migrations", "generate", []string{"--schema-file", "desired.sql", "--migrations-dir", "mig"}},
	} {
		t.Run(test.group+" "+test.verb, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.Mkdir("mig", 0o700), qt.IsNil)
			c.Assert(os.WriteFile("desired.sql", []byte("CREATE TABLE t(id int);"), 0o600), qt.IsNil)
			for _, address := range []string{"nosuch://h/x", "postgres://user:secret@localhost:54x2/dev"} {
				args := append([]string{test.group, test.verb, "--db-url", address}, test.args...)
				_, stderr, err := executeRootCommand(args...)
				c.Assert(err, qt.IsNotNil)
				message := stderr + err.Error()
				c.Assert(message, qt.Contains, "--db-url")
				c.Assert(message, qt.Not(qt.Contains), "--dev-url")
				c.Assert(message, qt.Not(qt.Contains), "--url")
				c.Assert(message, qt.Not(qt.Contains), "secret")
			}
		})
	}
}

func TestInspectReportsSchemaFileForReplayError(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "20240101000000_a.sql"), []byte("CREATE TABLE broken (;"), 0o600), qt.IsNil)
	_, _, err := executeRootCommand("migrations", "hash", "--migrations-dir", dir, "--dir-format", "atlas")
	c.Assert(err, qt.IsNil)
	_, _, err = executeRootCommand("schema", "inspect", "--schema-file", dir, "--dev-url", atlasurl.SQLiteURLFromPath(filepath.Join(t.TempDir(), "dev.db")))
	c.Assert(err, qt.ErrorMatches, `(?s).*--schema-file .*replay migration .*`)
}

func TestLineageRefusesDatabaseFromEnvironmentWithFile(t *testing.T) {
	c := qt.New(t)
	c.Setenv("PTAH_DB_URL", "sqlite://dev?mode=memory")
	_, _, err := executeRootCommand("schema", "lineage", "--schema-file=missing.sql")
	c.Assert(err, qt.ErrorMatches, `.*db-url schema-file.*`)
}

func TestSavedPlanRefusesPlanningEnvironment(t *testing.T) {
	c := qt.New(t)
	c.Setenv("PTAH_SKIP_CHECK_SCAN", "true")
	_, _, err := executeRootCommand("schema", "apply", "--plan", "ignored.plan.json", "--db-url", "sqlite://dev?mode=memory")
	c.Assert(err, qt.ErrorMatches, `.*--plan cannot be combined with PTAH_SKIP_CHECK_SCAN.*`)
}
