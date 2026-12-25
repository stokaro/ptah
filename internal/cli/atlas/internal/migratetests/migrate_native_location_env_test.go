package migratetests_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// nativeLocationFixture is a project whose env "e" names a target, a dev
// database and a migration directory, beside the database, dev database and
// directory the native variables name.
type nativeLocationFixture struct {
	dir, envDir         string
	atlas, other, dev   string
	victim, nativeDir   string
	nativeVariableByKey map[string]string
}

// newNativeLocationFixture applies the env's one migration to both atlas.db and
// other.db, so a verb that acts on the wrong database has something to act on.
func newNativeLocationFixture(c *qt.C) nativeLocationFixture {
	c.Helper()
	root := c.TempDir()
	c.Chdir(root)
	f := nativeLocationFixture{
		dir: root, envDir: filepath.Join(root, "m"), nativeDir: filepath.Join(root, "m_env"),
		atlas: filepath.Join(root, "atlas.db"), other: filepath.Join(root, "other.db"),
		dev: filepath.Join(root, "envdev.db"), victim: filepath.Join(root, "victim.db"),
	}
	f.nativeVariableByKey = map[string]string{
		"PTAH_DB_URL":                 "sqlite://" + filepath.ToSlash(f.other),
		"PTAH_SHADOW_DB":              "sqlite://" + filepath.ToSlash(f.victim),
		"PTAH_MIGRATIONS_DIR":         f.nativeDir,
		"PTAH_MIGRATION_LOCK_TIMEOUT": "not-a-duration",
	}
	write := func(path, content string) {
		c.Assert(os.MkdirAll(filepath.Dir(path), 0o755), qt.IsNil)
		c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	}
	write(filepath.Join(f.envDir, "20250101000001_a.sql"),
		"-- atlas:txtar\n\n-- migration.sql --\nCREATE TABLE a (id int);\n\n-- down.sql --\nDROP TABLE a;\n")
	write(filepath.Join(f.nativeDir, "20250101000002_b.sql"), "CREATE TABLE b (id int);\n")
	atlastest.WriteAtlasApplyProjectSum(c, f.envDir)
	atlastest.WriteAtlasApplyProjectSum(c, f.nativeDir)
	write(filepath.Join(root, "atlas.hcl"), `env "e" {
  url = "sqlite://`+filepath.ToSlash(f.atlas)+`"
  dev = "sqlite://`+filepath.ToSlash(f.dev)+`"
  migration {
    dir = "file://m"
  }
}
`)
	write(filepath.Join(root, "tests", "a.yaml"), "cases:\n  - name: a\n    steps:\n      - migrate_to: latest\n"+
		"      - assert: { query: \"SELECT name FROM sqlite_master WHERE name = 'a'\", row_count: 1 }\n")
	_, _, err := atlastest.RunCompat("migrate", "apply", "--env", "e")
	c.Assert(err, qt.IsNil)
	_, _, err = atlastest.RunCompat("migrate", "apply", "--url", "sqlite://"+filepath.ToSlash(f.other), "--dir", "file://m")
	c.Assert(err, qt.IsNil)
	return f
}

// pathExists reports whether path names a file.
func pathExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// TestCompatMigrateEnvIgnoresNativeLocationVariables holds one rule on every
// `ptah-compat migrate` verb: with --env, the database, dev database and
// directory are the env's, whatever the native verbs' variables say
// (stokaro/ptah#8412). `migrate rm` reads PTAH_DB_URL for its applied-version
// guard by design, so its row leaves that variable unset.
func TestCompatMigrateEnvIgnoresNativeLocationVariables(t *testing.T) {
	all := []string{"PTAH_DB_URL", "PTAH_SHADOW_DB", "PTAH_MIGRATIONS_DIR", "PTAH_MIGRATION_LOCK_TIMEOUT"}
	tests := []struct {
		name       string
		args       []string
		variables  []string
		wantOutput string
		// wantA is whether atlas.db still holds the table `a`.
		wantA int
		// wantDirChanged is whether the env's directory changed.
		wantDirChanged bool
		// wantDev is whether the env's dev database was used.
		wantDev bool
	}{
		{name: "down", args: []string{"migrate", "down", "--env", "e"}, variables: all, wantDev: true},
		{
			name: "down with --format", args: []string{"migrate", "down", "--env", "e", "--format", "{{ .Current }}"},
			variables: all, wantOutput: "20250101000001", wantDev: true,
		},
		{name: "apply", args: []string{"migrate", "apply", "--env", "e"}, variables: all, wantA: 1},
		{
			name: "status", args: []string{"migrate", "status", "--env", "e"}, variables: all,
			wantOutput: "Current Version: 20250101000001", wantA: 1,
		},
		{name: "ls", args: []string{"migrate", "ls", "--env", "e"}, variables: all, wantOutput: "20250101000001_a.sql", wantA: 1},
		{
			name: "show", args: []string{"migrate", "show", "20250101000001", "--env", "e"}, variables: all,
			wantOutput: "CREATE TABLE a", wantA: 1,
		},
		{
			name: "new", args: []string{"migrate", "new", "c", "--env", "e"}, variables: all,
			wantA: 1, wantDirChanged: true,
		},
		{
			name: "checkpoint", args: []string{"migrate", "checkpoint", "cp", "--env", "e"}, variables: all,
			wantOutput: "Wrote checkpoint version", wantA: 1, wantDirChanged: true, wantDev: true,
		},
		{
			name: "test", args: []string{"migrate", "test", "tests", "--env", "e"}, variables: all,
			wantOutput: "1 passed", wantA: 1, wantDev: true,
		},
		{
			name: "rm", args: []string{"migrate", "rm", "20250101000001", "--env", "e"},
			variables: []string{"PTAH_SHADOW_DB", "PTAH_MIGRATIONS_DIR"}, wantA: 1, wantDirChanged: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := newNativeLocationFixture(c)
			for _, variable := range test.variables {
				c.Setenv(variable, f.nativeVariableByKey[variable])
			}
			envDirBefore := atlasWriteDirFingerprint(c, f.envDir)
			nativeDirBefore := atlasWriteDirFingerprint(c, f.nativeDir)

			stdout, stderr, err := atlastest.RunCompat(test.args...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s\n%s", stdout, stderr))
			c.Assert(stdout+stderr, qt.Contains, test.wantOutput)
			c.Assert(atlastest.SqliteTableCount(c, f.atlas, "a"), qt.Equals, test.wantA)
			c.Assert(atlastest.SqliteTableCount(c, f.other, "a"), qt.Equals, 1)
			c.Assert(atlasWriteDirFingerprint(c, f.envDir) != envDirBefore, qt.Equals, test.wantDirChanged)
			c.Assert(atlasWriteDirFingerprint(c, f.nativeDir), qt.Equals, nativeDirBefore)
			c.Assert(pathExists(f.dev), qt.Equals, test.wantDev)
			c.Assert(pathExists(f.victim), qt.IsFalse)
		})
	}
}

// TestCompatMigrateWithoutEnvReadsNoNativeLocationVariable is the rule without
// --env: the native variables name nothing on this surface, so a run that
// names no database or directory of its own says so.
func TestCompatMigrateWithoutEnvReadsNoNativeLocationVariable(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		variable string
		wantErr  string
	}{
		{
			name: "down and PTAH_DB_URL", args: []string{"migrate", "down", "--dir", "file://m"},
			variable: "PTAH_DB_URL", wantErr: `.*database URL is required.*`,
		},
		{
			name: "ls and PTAH_MIGRATIONS_DIR", args: []string{"migrate", "ls"},
			variable: "PTAH_MIGRATIONS_DIR", wantErr: `.*open migrations directory: .*migrations.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := newNativeLocationFixture(c)
			c.Setenv(test.variable, f.nativeVariableByKey[test.variable])

			stdout, stderr, err := atlastest.RunCompat(test.args...)

			c.Assert(err, qt.ErrorMatches, test.wantErr, qt.Commentf("%s\n%s", stdout, stderr))
			c.Assert(atlastest.SqliteTableCount(c, f.other, "a"), qt.Equals, 1)
		})
	}
}
