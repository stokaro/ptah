package root_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
)

// envProjectFile is an atlas.hcl whose only env names prod.db and its
// migration directory, the shape stokaro/ptah#5999 measured.
const envProjectFile = "env \"prod\" {\n  url = \"sqlite://prod.db\"\n  migration {\n    dir = \"file://migrations\"\n  }\n}\n"

// writeEnvProject writes, in the working directory, a migration, a schema file,
// the project file and an empty prod.db.
func writeEnvProject(c *qt.C, file, content string) {
	c.Helper()
	c.Assert(os.Mkdir("migrations", 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join("migrations", "1.sql"), []byte("CREATE TABLE t1 (id int);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("schema.sql", []byte("CREATE TABLE t1 (id int);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(file, []byte(content), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("prod.db", nil, 0o600), qt.IsNil)
}

// prodTables reads back the tables of prod.db in the working directory.
func prodTables(c *qt.C) []string {
	c.Helper()
	path, err := filepath.Abs("prod.db")
	c.Assert(err, qt.IsNil)
	conn, err := dbschema.ConnectToDatabase(c.Context(), atlasurl.SQLiteURLFromPath(path))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	rows, err := conn.QueryContext(c.Context(), "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(rows.Close(), qt.IsNil) }()
	var tables []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		tables = append(tables, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return tables
}

// TestNativeCommandsSelectNoEnvWithoutEnvFlag_FailurePath holds the rule of
// stokaro/ptah#5999 on every native command that reaches a database, and on
// project adopt: beside a project file whose only env names prod.db, a run with
// no --env selects no env, so it has no database URL and adoption has nothing to
// analyze. Each command refuses at the usage exit status, says no --env was
// given and names the env, and prod.db holds no table. A loader that takes the
// lone env for the project default runs each of these against prod.db, and an
// adopt --check that analyzed the top-level settings alone would pass at exit 0.
func TestNativeCommandsSelectNoEnvWithoutEnvFlag_FailurePath(t *testing.T) {
	const hint = `: no --env given; atlas.hcl declares env "prod"` + "\n"
	tests := []struct {
		name       string
		args       []string
		wantStderr string
	}{
		{
			name:       "migrations up",
			args:       []string{"migrations", "up"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "migrations up with a migration directory",
			args:       []string{"migrations", "up", "--migrations-dir", "migrations"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "migrations down",
			args:       []string{"migrations", "down"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "migrations status",
			args:       []string{"migrations", "status"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "migrations tag",
			args:       []string{"migrations", "tag"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "migrations log",
			args:       []string{"migrations", "log"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "migrations set",
			args:       []string{"migrations", "set", "--version", "1"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "migrations plan",
			args:       []string{"migrations", "plan", "--schema-file", "schema.sql"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "migrations generate",
			args:       []string{"migrations", "generate", "--schema-file", "schema.sql"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "schema apply",
			args:       []string{"schema", "apply", "--schema-file", "schema.sql"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "schema plan",
			args:       []string{"schema", "plan", "--schema-file", "schema.sql"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "schema compare",
			args:       []string{"schema", "compare", "--schema-file", "schema.sql"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "schema serve",
			args:       []string{"schema", "serve"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "schema drift",
			args:       []string{"schema", "drift"},
			wantStderr: "error: database URL is required" + hint,
		},
		{
			name:       "schema diff of two schema files",
			args:       []string{"schema", "diff", "--from", "file://schema.sql", "--to", "file://schema.sql"},
			wantStderr: "error: --dev-url is required for local schema file diffing" + hint,
		},
		{
			name:       "schema inspect",
			args:       []string{"schema", "inspect"},
			wantStderr: "error: an inspection source is required: pass --db-url, --schema-file, or --migrations-dir" + hint,
		},
		{
			name:       "project adopt --check",
			args:       []string{"project", "adopt", "--check"},
			wantStderr: "error: project adopt analyzes one env" + hint,
		},
		{
			name:       "project adopt --preflight",
			args:       []string{"project", "adopt", "--check", "--preflight"},
			wantStderr: "error: project adopt analyzes one env" + hint,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(c.TempDir())
			writeEnvProject(c, "atlas.hcl", envProjectFile)

			stdout, stderr, code := runRoot(c, test.args...)

			c.Assert(code, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			c.Assert(stderr, qt.Equals, test.wantStderr)
			c.Assert(prodTables(c), qt.HasLen, 0)
		})
	}
}

// TestNativeCommandsNameTheEnvsForAMissingMigrationDirectory_FailurePath is the
// same rule for the migration directory. The top-level url of ptah.yaml applies
// without --env, so each command has its database and lacks only the directory
// the env declares; the refusal names the env all the same, and prod.db holds
// no table.
func TestNativeCommandsNameTheEnvsForAMissingMigrationDirectory_FailurePath(t *testing.T) {
	const want = `error: migrations directory is required: no --env given; ptah.yaml declares env "prod"` + "\n"
	tests := []struct {
		name string
		args []string
	}{
		{name: "migrations up", args: []string{"migrations", "up"}},
		{name: "migrations down", args: []string{"migrations", "down"}},
		{name: "migrations status", args: []string{"migrations", "status"}},
		{name: "migrations set", args: []string{"migrations", "set", "--version", "1"}},
		{name: "migrations generate", args: []string{"migrations", "generate", "--schema-file", "schema.sql"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(c.TempDir())
			writeEnvProject(c, "ptah.yaml", "url: sqlite://prod.db\nenv:\n  prod:\n    migration:\n      dir: ./migrations\n")

			stdout, stderr, code := runRoot(c, test.args...)

			c.Assert(code, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			c.Assert(stderr, qt.Equals, want)
			c.Assert(prodTables(c), qt.HasLen, 0)
		})
	}
}

// TestNativeMigrationsUpSelectsNoPtahYAMLEnvWithoutEnvFlag_FailurePath is the
// same rule for ptah.yaml: its lone env is not the project default either.
func TestNativeMigrationsUpSelectsNoPtahYAMLEnvWithoutEnvFlag_FailurePath(t *testing.T) {
	c := qt.New(t)
	t.Chdir(c.TempDir())
	writeEnvProject(c, "ptah.yaml", "env:\n  prod:\n    url: sqlite://prod.db\n    migration:\n      dir: ./migrations\n")

	stdout, stderr, code := runRoot(c, "migrations", "up")

	c.Assert(code, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stderr, qt.Equals, `error: database URL is required: no --env given; ptah.yaml declares env "prod"`+"\n")
	c.Assert(prodTables(c), qt.HasLen, 0)
}

// TestNativeMigrationsUpWithEnvFlag_HappyPath is the control for the test
// above: naming the env applies its url and migration directory, so the
// refusals there come from the selection rule and not from a project file that
// is never read.
func TestNativeMigrationsUpWithEnvFlag_HappyPath(t *testing.T) {
	c := qt.New(t)
	t.Chdir(c.TempDir())
	writeEnvProject(c, "atlas.hcl", envProjectFile)

	stdout, stderr, code := runRoot(c, "migrations", "up", "--env", "prod")

	c.Assert(code, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(prodTables(c), qt.DeepEquals, []string{"atlas_schema_revisions", "t1"})
}

func TestHCLProjectVariablesFromEnvironmentAndFlags(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"inspect", []string{"project", "inspect"}},
		{"adopt", []string{"project", "adopt", "--check"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			writeEnvProject(c, "atlas.hcl", `variable "tenant" { type = string }
variable "region" {
 type = string
 default = "east"
}
env "dev" {
 url = "sqlite://${var.tenant}-${var.region}.db"
 migration { dir = "file://migrations" }
}`)
			t.Setenv("PTAH_VAR", "tenant=acme")
			args := append(tc.args, "--env", "dev")
			_, stderr, code := runRoot(c, args...)
			c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
			_, stderr, code = runRoot(c, append(args, "--var", "tenant=example", "--var", "region=west")...)
			c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
		})
	}
}

func TestHCLProjectAdoptWriteRefusesDirtyDatabase(t *testing.T) {
	c := qt.New(t)
	p := newReportProject(c, map[string]string{
		"1_a.up.sql":   "-- +ptah no_transaction\nCREATE TABLE a(id int);\nINSERT INTO nope VALUES(1);\n",
		"1_a.down.sql": "DROP TABLE a;\n",
	})
	failed := runReport(c, p.args("up", "--revision-format", "atlas")...)
	c.Assert(failed.code, qt.Equals, 2)
	cfg := filepath.Join(filepath.Dir(p.dir), "atlas.hcl")
	c.Assert(os.WriteFile(cfg, []byte(`env "dev" {
 url = `+strconv.Quote(p.address)+`
 migration { dir = `+strconv.Quote("file://"+filepath.Base(p.dir))+` }
}`), 0o600), qt.IsNil)
	out := runReport(c, "project", "adopt", "--env", "dev", "--atlas-config", cfg, "--preflight", "--format", "json")
	c.Assert(out.code, qt.Equals, 2, qt.Commentf("%s", out.stdout))
	c.Assert(json.Valid([]byte(out.stdout)), qt.IsTrue, qt.Commentf("%s", out.stderr))
	c.Assert(out.stderr, qt.Contains, "database cannot be adopted")
}
