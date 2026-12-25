package atlas_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/atlas/internal/atlastest"
	"ptah.run/internal/envbool/envbooltest"
)

// cleanEnvProject writes a SQLite database holding the tables kept and dropped,
// and an atlas.hcl env "local" over it with the given extra attribute lines.
// It returns the database path and the config path.
func cleanEnvProject(c *qt.C, attributes string) (dbPath, configPath string) {
	c.Helper()
	dir := c.TempDir()
	dbPath = filepath.Join(dir, "clean.db")
	atlastest.SqliteExec(c, dbPath, "CREATE TABLE kept (id INTEGER); CREATE TABLE dropped (id INTEGER)")
	configPath = filepath.Join(dir, "atlas.hcl")
	c.Assert(os.WriteFile(configPath, fmt.Appendf(nil, "env \"local\" {\n  url = %q\n%s}\n",
		"sqlite://"+filepath.ToSlash(dbPath), attributes), 0o600), qt.IsNil)
	return dbPath, configPath
}

// runSchemaClean runs `schema clean --env local --auto-approve` under policy.
func runSchemaClean(policy atlascompatpolicy.Policy, configPath string, args ...string) (stdout, stderr string, err error) {
	cmd := atlas.NewCompatCommandWithPolicy("atlas", policy)
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(append([]string{
		"schema", "clean", "-c", "file://" + configPath, "--env", "local", "--auto-approve",
	}, args...))
	err = cmd.Execute()
	return out.String(), errOut.String(), err
}

func TestCompatSchemaCleanEnvSchemas_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		policy     atlascompatpolicy.Policy
		attributes string
		wantKept   int
	}{
		{name: "the list names the only schema", policy: atlascompatpolicy.Full(), attributes: "  schemas = [\"main\"]\n"},
		{name: "an empty list is no list", policy: atlascompatpolicy.Full(), attributes: "  schemas = []\n"},
		{name: "strict mode with a list naming the only schema", policy: atlascompatpolicy.StrictCE(), attributes: "  schemas = [\"main\"]\n"},
		{
			name:       "the list beside an exclude",
			policy:     atlascompatpolicy.Full(),
			attributes: "  schemas = [\"main\"]\n  exclude = [\"kept\"]\n",
			wantKept:   1,
		},
		// Strict mode revalidates the plan before it drops anything, and the
		// revalidation has to narrow the fresh plan as the confirmed one was.
		{name: "strict mode with an env exclude", policy: atlascompatpolicy.StrictCE(), attributes: "  exclude = [\"kept\"]\n", wantKept: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			envbooltest.Unset(projectconfig.IgnoreEnvSchemasEnvVar)(t)
			dbPath, configPath := cleanEnvProject(c, test.attributes)

			stdout, stderr, err := runSchemaClean(test.policy, configPath)

			c.Assert(err, qt.IsNil, qt.Commentf("%s\n%s", stdout, stderr))
			c.Assert(atlastest.SqliteTableCount(c, dbPath, "dropped"), qt.Equals, 0)
			c.Assert(atlastest.SqliteTableCount(c, dbPath, "kept"), qt.Equals, test.wantKept)
		})
	}
}

func TestCompatSchemaCleanEnvSchemas_FailurePath(t *testing.T) {
	tests := []struct {
		name       string
		policy     atlascompatpolicy.Policy
		attributes string
		args       []string
		wantErr    string
	}{
		{
			name:       "the list leaves out the connection's schema",
			policy:     atlascompatpolicy.Full(),
			attributes: "  schemas = [\"app\"]\n",
			wantErr: `.*atlas\.hcl: env "local": schemas lists "app", but schema clean of this URL drops the objects ` +
				`of schema "main", which the list leaves out, so nothing was dropped\. Add "main" to the list to clean it`,
		},
		{
			name:       "a dry run is refused too",
			policy:     atlascompatpolicy.Full(),
			attributes: "  schemas = [\"app\"]\n",
			args:       []string{"--dry-run"},
			wantErr:    `.*schemas lists "app", but schema clean of this URL drops the objects of schema "main".*`,
		},
		{
			name:       "strict mode",
			policy:     atlascompatpolicy.StrictCE(),
			attributes: "  schemas = [\"app\"]\n",
			wantErr:    `.*schemas lists "app", but schema clean of this URL drops the objects of schema "main".*`,
		},
		{
			name:       "an element that names no schema",
			policy:     atlascompatpolicy.Full(),
			attributes: "  schemas = [\"\"]\n",
			wantErr:    `.*atlas\.hcl: env "local": schemas value "": every field is empty, so the value names no schema`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			envbooltest.Unset(projectconfig.IgnoreEnvSchemasEnvVar)(t)
			dbPath, configPath := cleanEnvProject(c, test.attributes)

			stdout, stderr, err := runSchemaClean(test.policy, configPath, test.args...)

			c.Assert(err, qt.ErrorMatches, test.wantErr, qt.Commentf("%s\n%s", stdout, stderr))
			c.Assert(atlastest.SqliteTableCount(c, dbPath, "dropped"), qt.Equals, 1)
			c.Assert(atlastest.SqliteTableCount(c, dbPath, "kept"), qt.Equals, 1)
		})
	}
}
