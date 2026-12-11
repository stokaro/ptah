//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestSchemaDiffLeavesWhatADocumentLeavesToTheServer_HappyPath runs the
// shipped `ptah schema diff` between a PostgreSQL database that installed
// pgcrypto and a file that installs it without naming its comment, in both
// directions. What the file leaves out is the server's, and the read reports
// what the server gave, so neither the version nor the comment is a
// difference (stokaro/ptah#7361).
func TestSchemaDiffLeavesWhatADocumentLeavesToTheServer_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		document string
		reverse  bool
	}{
		{name: "a file that names neither, to the database", document: "CREATE EXTENSION IF NOT EXISTS pgcrypto;\n"},
		{name: "a file that names the version and no comment, to the database", document: "CREATE EXTENSION IF NOT EXISTS pgcrypto VERSION '1.4';\n"},
		{name: "the database, to a file that names neither", document: "CREATE EXTENSION IF NOT EXISTS pgcrypto;\n", reverse: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), "DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
			_, err := connectDevDialect(c, database).ExecContext(c.Context(), "CREATE EXTENSION pgcrypto VERSION '1.4'")
			c.Assert(err, qt.IsNil)
			path := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(path, []byte(test.document), 0o600), qt.IsNil)
			sides := map[bool][]string{false: {"--from", path, "--to", database}, true: {"--from", database, "--to", path}}[test.reverse]

			run := clirun.Run(c, clirun.Ptah, clirun.Options{}, append([]string{"schema", "diff"}, sides...)...)

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n")
		})
	}
}

// TestSchemaDiffPlansTheExtensionVersionAFilePins_HappyPath runs the shipped
// `ptah schema diff` from a file that installs pg_trgm without a version to
// one that pins 1.5, on a PostgreSQL dev database. The version the --to file
// pins is the author's, so it is planned against a file that leaves the
// version to the server, and the reverse diff plans nothing.
func TestSchemaDiffPlansTheExtensionVersionAFilePins_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		from, to string
		want     string
	}{
		{
			name: "a pinned version", from: "CREATE EXTENSION IF NOT EXISTS pg_trgm;\n", to: "CREATE EXTENSION IF NOT EXISTS pg_trgm VERSION '1.5';\n",
			want: "ALTER EXTENSION \"pg_trgm\" UPDATE TO '1.5';\n",
		},
		{
			name: "the reverse", from: "CREATE EXTENSION IF NOT EXISTS pg_trgm VERSION '1.5';\n", to: "CREATE EXTENSION IF NOT EXISTS pg_trgm;\n",
			want: "Schemas are synced, no changes to be made.\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dev := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), "DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
			directory := c.TempDir()
			from, to := filepath.Join(directory, "from.sql"), filepath.Join(directory, "to.sql")
			c.Assert(os.WriteFile(from, []byte(test.from), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(to, []byte(test.to), 0o600), qt.IsNil)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", from, "--to", to, "--dev-url", dev)

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stdout, qt.Equals, test.want)
		})
	}
}
