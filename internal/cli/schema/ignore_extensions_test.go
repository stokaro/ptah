package schema_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/envbinding"
)

// TestSchemaDiffIgnoresExtensions_HappyPath compares a schema file that holds
// pg_trgm with one that does not. `ignore_extensions` and --ignore-extension
// keep the comparison from planning the drop, and the rows without them are the
// control: the drop is planned there.
func TestSchemaDiffIgnoresExtensions_HappyPath(t *testing.T) {
	const drop = `DROP EXTENSION "pg_trgm";`
	tests := []struct {
		name    string
		project string
		args    []string
		has     []string
		lacks   []string
	}{
		{name: "nothing named", has: []string{"ADD COLUMN", drop}},
		{
			name:    "the key",
			project: "ignore_extensions: [pg_trgm]\n",
			has:     []string{"ADD COLUMN"},
			lacks:   []string{"DROP EXTENSION"},
		},
		{
			name:  "the flag",
			args:  []string{"--ignore-extension", "pg_trgm"},
			has:   []string{"ADD COLUMN"},
			lacks: []string{"DROP EXTENSION"},
		},
		{
			name:    "a flag adds to the key",
			project: "ignore_extensions: [pg_trgm]\n",
			args:    []string{"--ignore-extension", "hstore"},
			has:     []string{"ADD COLUMN"},
			lacks:   []string{"DROP EXTENSION"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			from := writeSchemaSQLFile(c, dir, "from.sql", "CREATE EXTENSION pg_trgm;\nCREATE TABLE t (id integer PRIMARY KEY);\n")
			to := writeSchemaSQLFile(c, dir, "to.sql", "CREATE TABLE t (id integer PRIMARY KEY, note text);\n")
			config := filepath.Join(dir, "ptah.yaml")
			c.Assert(os.WriteFile(config, []byte(test.project), 0o600), qt.IsNil)
			args := append([]string{"diff", "--from", "file://" + from, "--to", "file://" + to,
				"--dev-url", "docker://postgres/17/dev?search_path=public", "--config", config}, test.args...)

			stdout, _ := runSchemaSucceeding(c, args...)

			for _, fragment := range test.has {
				c.Assert(stdout, qt.Contains, fragment)
			}
			for _, fragment := range test.lacks {
				c.Assert(stdout, qt.Not(qt.Contains), fragment)
			}
		})
	}
}

// A saved plan is executed as written, so a list given beside --plan could not
// take a statement out of it.
func TestSchemaApplyPlanRefusesIgnoreExtension_FailurePath(t *testing.T) {
	c := qt.New(t)

	_, _, err := runSchemaStreams("apply", "--db-url", "sqlite://"+filepath.Join(c.TempDir(), "target.db"),
		"--plan", "plan.json", "--ignore-extension", "pg_trgm")

	c.Assert(err, qt.ErrorMatches, "ptah schema apply --plan cannot be combined with --ignore-extension: .*")
}

// An empty PTAH_IGNORE_EXTENSION, read as unset, would let schema apply run the
// DROP a name in it keeps out, so the variable is refused as PTAH_EXCLUDE is.
func TestSchemaApplyRefusesEmptyIgnoreExtensionVariable_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{name: "empty", value: ""},
		{name: "only separators", value: " , "},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv("PTAH_IGNORE_EXTENSION", test.value)
			dir := c.TempDir()
			desired := writeSchemaSQLFile(c, dir, "s.sql", "CREATE TABLE t (id integer PRIMARY KEY);\n")

			_, _, err := runApplyThroughRoot("--db-url", "sqlite://"+filepath.Join(dir, "target.db"),
				"--schema-file", desired, "--dry-run")

			c.Assert(err, qt.ErrorIs, envbinding.ErrEmptyValue)
		})
	}
}
