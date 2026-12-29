package migratevalidate_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/testutils"
)

// writeSourceProject writes a project whose ptah.yaml holds config and whose
// directory db holds a hashed Atlas directory of one CREATE TABLE, and makes
// the project the working directory. Each {dev} in config is replaced by the
// address of a fresh SQLite dev database, whose path it returns.
func writeSourceProject(c *qt.C, config string) (devPath string) {
	c.Helper()
	root := c.TempDir()
	devPath = filepath.Join(c.TempDir(), "dev.db")
	config = strings.ReplaceAll(config, "{dev}", "sqlite://"+filepath.ToSlash(devPath))
	c.Assert(os.WriteFile(filepath.Join(root, "ptah.yaml"), []byte(config), 0o600), qt.IsNil)
	dir := filepath.Join(root, "db")
	c.Assert(os.Mkdir(dir, 0o750), qt.IsNil)
	writeAtlasMigration(c, dir, "1_create.sql", "CREATE TABLE validate_project_source (id INTEGER PRIMARY KEY);\n")
	c.Chdir(root)
	return devPath
}

// sourceProjectConfig names the directory db, its format and a dev database,
// the keys `migrations up` reads for its directory, format and shadow
// database.
const sourceProjectConfig = "migration:\n  dir: db\n  format: atlas\ndev: \"{dev}\"\n"

// TestMigrateValidate_ProjectConfigSource_HappyPath runs a bare validate in a
// project whose config names the directory, its format and the dev database,
// as a bare `migrations up` reads them. Validate checks that directory against
// its atlas.sum and replays it on that dev database, which it leaves empty.
// Read from the flags' defaults alone, validate looks for ./migrations and
// refuses the run.
func TestMigrateValidate_ProjectConfigSource_HappyPath(t *testing.T) {
	c := qt.New(t)
	devPath := writeSourceProject(c, sourceProjectConfig)

	stdout, stderr, err := executeValidate()

	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	c.Assert(stdout, qt.Contains, "OK: migrations directory matches atlas.sum")
	c.Assert(stdout, qt.Contains, "OK: migration SQL validated on dev database")
	assertSQLiteTableCount(c, devPath, "validate_project_source", 0)
}

// TestMigrateValidate_ProjectConfigSource_FailurePath holds the precedence
// and a refusal: a flag wins over its key, as on `migrations up`, and a
// migration.format that names no format is refused.
func TestMigrateValidate_ProjectConfigSource_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		config  string
		args    []string
		wantErr string
	}{
		{
			name:    "--migrations-dir over migration.dir",
			config:  sourceProjectConfig,
			args:    []string{"--migrations-dir", "elsewhere"},
			wantErr: "migrations directory elsewhere: " + testutils.StatMissingText("elsewhere"),
		},
		{
			name:    "--dir-format over migration.format",
			config:  sourceProjectConfig,
			args:    []string{"--dir-format", "ptah"},
			wantErr: "ptah.sum",
		},
		{
			name:    "a migration.format that names no format",
			config:  "migration:\n  dir: db\n  format: flyway\n",
			wantErr: `"flyway"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			writeSourceProject(c, test.config)

			stdout, stderr, err := executeValidate(test.args...)

			c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
			c.Assert(stderr, qt.Contains, test.wantErr)
			c.Assert(stdout, qt.Not(qt.Contains), "OK:")
		})
	}
}

// TestMigrateValidate_ProjectConfigDev_FailurePath points the config's dev at
// a database that holds a table. The replay refuses it before resetting it,
// and the table is still there, which shows that the replay ran on the
// database dev names.
func TestMigrateValidate_ProjectConfigDev_FailurePath(t *testing.T) {
	c := qt.New(t)
	devPath := writeSourceProject(c, sourceProjectConfig)
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+devPath)
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(c.Context(), "CREATE TABLE left_behind (id INTEGER PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	dbschema.CloseAndWarn(conn)

	stdout, stderr, err := executeValidate()

	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "left_behind")
	c.Assert(stdout, qt.Not(qt.Contains), "OK: migration SQL validated on dev database")
	assertSQLiteTableCount(c, devPath, "left_behind", 1)
}
