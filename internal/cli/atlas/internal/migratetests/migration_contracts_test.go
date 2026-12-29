package migratetests_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

func TestSetRequiresExactFileVersion(t *testing.T) {
	for _, tc := range []struct{ file, layout, target string }{
		{"2_a.sql", "atlas", "002"}, {"2_a.sql", "atlas", "+2"}, {"2_a.sql", "atlas", " 2 "}, {"01_a.sql", "atlas", "1"}, {"000001_a.up.sql", "golang-migrate", "1"},
	} {
		t.Run(tc.file+tc.target, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			atlastest.WriteAtlasApplyProjectMigration(c, dir, tc.file, "CREATE TABLE a(id integer);")
			hashConvertedApplyDir(c, dir, tc.layout)
			db := filepath.Join(t.TempDir(), "target.db")
			_, _, err := runCompatExit("migrate", "set", tc.target, "--dir", "file://"+filepath.ToSlash(dir)+"?format="+tc.layout, "--url", "sqlite://"+filepath.ToSlash(db))
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Equals, fmt.Sprintf("migration with version %q not found", tc.target))
			c.Assert(revisionRows(c, db), qt.HasLen, 0)
		})
	}
}

func TestSetSummaryPreservesFileVersion(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	atlastest.WriteAtlasApplyProjectMigration(c, dir, "000001_init.up.sql", "CREATE TABLE a(id integer);")
	hashConvertedApplyDir(c, dir, "golang-migrate")
	out, stderr, err := runCompatExit("migrate", "set", "000001", "--dir", "file://"+filepath.ToSlash(dir)+"?format=golang-migrate", "--url", "sqlite:///:memory:")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	c.Assert(out, qt.Contains, "Current version is 000001")
}

func repeatableSetArgs(c *qt.C) (args []string, db, dir string) {
	c.Helper()
	dir = c.TempDir()
	atlastest.WriteAtlasApplyProjectMigration(c, dir, "1_a.sql", "CREATE TABLE a(id integer);")
	atlastest.WriteAtlasApplyProjectMigration(c, dir, "R__v.sql", "CREATE VIEW v AS SELECT * FROM a;")
	hashConvertedApplyDir(c, dir, "atlas")
	db = filepath.Join(c.TempDir(), "target.db")
	return []string{"--url", "sqlite://" + filepath.ToSlash(db), "--dir", "file://" + filepath.ToSlash(dir)}, db, dir
}

func TestSetRepeatableRefusal(t *testing.T) {
	for _, test := range []struct{ value, target, want string }{
		{"1", "R", "repeatable"}, {"bad", "1", "invalid boolean"},
	} {
		t.Run(test.value, func(t *testing.T) {
			c := qt.New(t)
			args, db, _ := repeatableSetArgs(c)
			t.Setenv("PTAH_ATLAS_REPEATABLE_MIGRATIONS", test.value)
			_, _, err := runCompatExit(append([]string{"migrate", "set", test.target}, args...)...)
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, test.want)
			c.Assert(revisionRows(c, db), qt.HasLen, 0)
		})
	}
}

func TestSetBelowRepeatablesClearsRecordedR(t *testing.T) {
	c := qt.New(t)
	args, db, _ := repeatableSetArgs(c)
	t.Setenv("PTAH_ATLAS_REPEATABLE_MIGRATIONS", "0")
	_, _, err := runCompatExit(append([]string{"migrate", "set", "R"}, args...)...)
	c.Assert(err, qt.IsNil)
	c.Assert(revisionRows(c, db), qt.HasLen, 2)
	t.Setenv("PTAH_ATLAS_REPEATABLE_MIGRATIONS", "1")
	_, _, err = runCompatExit(append([]string{"migrate", "set", "1"}, args...)...)
	c.Assert(err, qt.IsNil)
	c.Assert(revisionRows(c, db), qt.DeepEquals, []setFlywayRow{{Version: "1", Description: "a"}})
}

func TestSetMultipleRepeatables(t *testing.T) {
	c := qt.New(t)
	args, db, dir := repeatableSetArgs(c)
	t.Setenv("PTAH_ATLAS_REPEATABLE_MIGRATIONS", "0")
	_, _, err := runCompatExit(append([]string{"migrate", "set", "R"}, args...)...)
	c.Assert(err, qt.IsNil)
	c.Assert(revisionRows(c, db), qt.HasLen, 2)

	t.Setenv("PTAH_ATLAS_REPEATABLE_MIGRATIONS", "1")
	atlastest.WriteAtlasApplyProjectMigration(c, dir, "R__w.sql", "CREATE VIEW w AS SELECT * FROM a;")
	atlastest.WriteAtlasApplyProjectMigration(c, dir, "Z_tail.sql", "CREATE TABLE z(id integer);")
	hashConvertedApplyDir(c, dir, "atlas")
	for _, target := range []string{"R", "Z"} {
		_, _, err = runCompatExit(append([]string{"migrate", "set", target}, args...)...)
		c.Assert(err, qt.IsNotNil)
		c.Check(err.Error(), qt.Contains, "R__v.sql, R__w.sql")
		c.Assert(revisionRows(c, db), qt.HasLen, 2)
	}

	atlastest.WriteAtlasApplyProjectMigration(c, dir, "R__w.sql", "CREATE VIEW w AS SELECT id FROM a;")
	_, _, err = runCompatExit(append([]string{"migrate", "set", "1"}, args...)...)
	c.Assert(err, qt.IsNotNil)
	c.Assert(revisionRows(c, db), qt.HasLen, 2)
	hashConvertedApplyDir(c, dir, "atlas")
	out, _, err := runCompatExit(append([]string{"migrate", "set", "1"}, args...)...)
	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, "- R")
	c.Assert(revisionRows(c, db), qt.DeepEquals, []setFlywayRow{{Version: "1", Description: "a"}})
}

func TestMigrationProjectDirectoryQuery(t *testing.T) {
	for _, args := range [][]string{{"hash"}, {"validate"}, {"new", "change"}, {"apply"}, {"status"}, {"set", "1"}, {"lint", "--latest", "1"}, {"diff", "next", "--to", "file://target.sql"}} {
		t.Run(args[0], func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			atlastest.WriteAtlasApplyProjectMigration(c, "migrations", "1_a.sql", "-- +goose Up\nCREATE TABLE a(id integer PRIMARY KEY);\n")
			c.Assert(os.WriteFile("target.sql", []byte("CREATE TABLE a(id integer PRIMARY KEY);"), 0o600), qt.IsNil)
			c.Assert(os.WriteFile("atlas.hcl", []byte("env \"local\" {\n url=\"sqlite://target.db\"\n dev=\"sqlite://dev?mode=memory\"\n migration {dir=\"file://migrations?format=goose\"}\n}\n"), 0o600), qt.IsNil)
			hashConvertedApplyDir(c, "migrations", "goose")
			out, stderr, err := runCompatExit(append(append([]string{"migrate"}, args...), "--env", "local")...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s %s", out, stderr))
		})
	}
}

func TestMigrationProjectLock(t *testing.T) {
	for _, tc := range []struct {
		name, setting, verb, want string
		args                      []string
	}{
		{"name", "lock_name=\"custom\"", "apply", "custom", nil},
		{"override", "lock_name=\"custom\"", "apply", "chosen", []string{"--lock-name", "chosen"}},
		{"drift", "lock_name=\"custom\"", "drift", "custom", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(driftVariable, "1")
			enterDriftProject(c)
			cfg := writeDriftSettings(c, "    "+tc.setting+"\n")
			out, stderr, err := atlastest.RunCompatStreams(c, append([]string{"migrate", tc.verb, "-c", cfg, "--env", "local"}, tc.args...)...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s %s", out, stderr))
			c.Assert(stderr, qt.Not(qt.Contains), "ignored")
			c.Assert(stderr, qt.Contains, tc.want)
		})
	}
}

func TestMigrationProjectInvalidLockTimeout(t *testing.T) {
	c := qt.New(t)
	enterDriftProject(c)
	cfg := writeDriftSettings(c, "    lock_timeout=\"invalid\"\n")
	_, _, err := runCompatExit("migrate", "diff", "probe", "-c", cfg, "--env", "local", "--dry-run")
	c.Assert(err, qt.ErrorMatches, "invalid argument .*invalid.*--lock-timeout.*")
}

func TestMigrationProjectLockTimeoutFlagWins(t *testing.T) {
	c := qt.New(t)
	enterDriftProject(c)
	cfg := writeDriftSettings(c, "    lock_timeout=\"invalid\"\n")
	c.Assert(os.WriteFile("target.sql", []byte("CREATE TABLE a(id integer);"), 0o600), qt.IsNil)
	_, stderr, err := runCompatExit("migrate", "diff", "probe", "-c", cfg, "--env", "local", "--dry-run", "--to", "file://target.sql", "--lock-timeout", "1s")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
}

func TestMigrationProjectLocksConflict(t *testing.T) {
	c := qt.New(t)
	enterDriftProject(c)
	cfg := writeDriftSettings(c, "    lock_name=\"custom\"\n    skip_lock=true\n")
	_, _, err := runCompatExit("migrate", "apply", "-c", cfg, "--env", "local")
	c.Assert(err, qt.ErrorMatches, "--lock-name and --skip-lock cannot be used together.*")
	_, stderr, err := runCompatExit("migrate", "apply", "-c", cfg, "--env", "local", "--skip-lock=false")
	c.Assert(err, qt.IsNil)
	c.Assert(stderr, qt.Contains, "custom")
}

func TestMigrationProjectSkipLock(t *testing.T) {
	c := qt.New(t)
	enterDriftProject(c)
	cfg := writeDriftSettings(c, "    skip_lock=true\n")
	_, stderr, err := atlastest.RunCompatStreams(c, "migrate", "apply", "-c", cfg, "--env", "local")
	c.Assert(err, qt.IsNil)
	c.Assert(stderr, qt.Equals, "")
	_, _, err = runCompatExit("migrate", "apply", "-c", cfg, "--env", "local", "--lock-name", "named")
	c.Assert(err, qt.ErrorMatches, "--lock-name and --skip-lock cannot be used together.*")
}

func TestMigrationProjectLockPerTarget(t *testing.T) {
	c := qt.New(t)
	enterDriftProject(c)
	c.Assert(os.WriteFile("locks.hcl", []byte("env \"tenants\" {\n for_each=toset([\"a\", \"b\"])\n dev=\"sqlite://dev?mode=memory\"\n url=\"sqlite://${each.value}.db\"\n migration {\n dir=\"file://migrations\"\n lock_name=\"team_${each.value}\"\n }\n}\n"), 0o600), qt.IsNil)
	out, stderr, err := atlastest.RunCompatStreams(c, "migrate", "apply", "-c", "file://locks.hcl", "--env", "tenants")
	c.Assert(err, qt.IsNil, qt.Commentf("%s %s", out, stderr))
	c.Assert(stderr, qt.Contains, "team_a")
	c.Assert(stderr, qt.Contains, "team_b")
	t.Setenv(driftVariable, "1")
	out, stderr, err = atlastest.RunCompatStreams(c, "migrate", "drift", "-c", "file://locks.hcl", "--env", "tenants")
	c.Assert(err, qt.IsNil, qt.Commentf("%s %s", out, stderr))
	c.Assert(stderr, qt.Contains, "team_a")
	c.Assert(stderr, qt.Contains, "team_b")
}
