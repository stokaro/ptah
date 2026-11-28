//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// For a PostgreSQL URL that pins no search_path, Atlas keeps its revision
// table in the atlas_schema_revisions schema. A history in the connection's
// schema is then one the run would read past, and `ptah-compat migrate down`
// refuses it on each path: forwarded to the native rollback, and built by
// itself for --format. The refusal names the flag ptah-compat takes.

// compatPlacedRevisionTables is every Atlas revision table of the database,
// schema-qualified.
const compatPlacedRevisionTables = `SELECT COALESCE(string_agg(table_schema || '.' || table_name, ',' ` +
	`ORDER BY table_schema), '') FROM information_schema.tables WHERE table_name = 'atlas_schema_revisions'`

// compatPlacedVersions is the versions the history in the public schema
// records.
const compatPlacedVersions = `SELECT COALESCE(string_agg(version, ',' ORDER BY version), '') ` +
	`FROM public.atlas_schema_revisions`

// compatPublicHistory applies a two-version Atlas directory to a scratch
// database through a URL that pins search_path=public, so the history sits in
// the public schema, and tags version 1 as v1 there. It returns the project
// root and the database's URL with no search_path.
func compatPublicHistory(c *qt.C) (root, target string) {
	c.Helper()
	root = c.TempDir()
	dir := filepath.Join(root, "m")
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	writeFiles(c, dir, map[string]string{
		"1_notes.sql":      "CREATE TABLE notes (id int);\n",
		"1_notes.down.sql": "DROP TABLE notes;\n",
		"2_pets.sql":       "CREATE TABLE pets (id int);\n",
		"2_pets.down.sql":  "DROP TABLE pets;\n",
	})
	target, _ = scratchReplayDatabase(c)
	target = searchPathURL(c, target, "")
	options := clirun.Options{Dir: root, Env: environmentWithoutPtahVariables()}
	hashed := clirun.Run(c, clirun.Compat, options, "migrate", "hash", "--dir", "file://m")
	c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("%s", hashed.Stderr))
	applied := clirun.Run(c, clirun.Compat, options,
		"migrate", "apply", "--url", searchPathURL(c, target, "public"), "--dir", "file://m")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
	tagged := clirun.Run(c, clirun.Ptah, options, "migrations", "tag", "v1", "--version", "1",
		"--revision-format", "atlas", "--migrations-schema", "public", "--db-url", target)
	c.Assert(tagged.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", tagged.Stdout, tagged.Stderr))
	return root, target
}

// TestCompatMigrateDownRefusesAHistoryInTheConnectionsSchemaE2E rolls back
// through each path with a URL that pins no search_path. Each refuses before
// it changes anything, names --revisions-schema, and does not name the
// native flag. Without the refusal, the --format path reads the empty placed
// table and reports the tag as not found, and the forwarded path names
// --migrations-schema.
func TestCompatMigrateDownRefusesAHistoryInTheConnectionsSchemaE2E(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "forwarded, to a tag", args: []string{"--to-tag", "v1"}},
		{name: "forwarded, by count"},
		{name: "with --format, to a tag", args: []string{"--to-tag", "v1", "--format", compatDownFormat}},
		{name: "with --format, by count", args: []string{"--format", compatDownFormat}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root, target := compatPublicHistory(c)

			got := clirun.Run(c, clirun.Compat, clirun.Options{Dir: root, Env: environmentWithoutPtahVariables()},
				append([]string{"migrate", "down", "--url", target, "--dir", "file://m"}, test.args...)...)

			c.Assert(got.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", got.Stdout, got.Stderr))
			c.Assert(got.Stderr, qt.Contains, `found revision table "atlas_schema_revisions" in schema "public", `+
				`and none in schema "atlas_schema_revisions", where Atlas keeps it for a URL that pins no `+
				`search_path and where this run reads it: pass --revisions-schema public to keep using the table `+
				`where it is, or move it into schema "atlas_schema_revisions"`)
			c.Assert(got.Stderr, qt.Not(qt.Contains), "--migrations-schema")
			c.Assert(heldColumns(c, target, compatPlacedRevisionTables), qt.Equals, "public.atlas_schema_revisions")
			c.Assert(heldColumns(c, target, compatPlacedVersions), qt.Equals, "1,2")
		})
	}
}

// TestCompatMigrateDownReadsTheHistoryWhereTheSchemaNamesItE2E is the control
// for the refusal: the flag it names resolves the tag on each path and rolls
// version 2 back.
func TestCompatMigrateDownReadsTheHistoryWhereTheSchemaNamesItE2E(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "forwarded"},
		{name: "with --format", args: []string{"--format", compatDownFormat}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root, target := compatPublicHistory(c)

			got := clirun.Run(c, clirun.Compat, clirun.Options{Dir: root, Env: environmentWithoutPtahVariables()},
				append([]string{"migrate", "down", "--url", target, "--dir", "file://m", "--to-tag", "v1",
					"--revisions-schema", "public"}, test.args...)...)

			c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", got.Stdout, got.Stderr))
			c.Assert(heldColumns(c, target, compatPlacedRevisionTables), qt.Equals, "public.atlas_schema_revisions")
			c.Assert(heldColumns(c, target, compatPlacedVersions), qt.Equals, "1")
		})
	}
}
