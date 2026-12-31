//go:build integration && unix

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/clirun"
)

const (
	configMapGeneration     = "..2026_12_24_00_00_00.123"
	configMapNextGeneration = "..2026_12_25_00_00_00.456"
)

func writeProjectedVolume(c *qt.C, dir string, files map[string]string) string {
	c.Helper()
	generation := filepath.Join(dir, configMapGeneration)
	c.Assert(os.Mkdir(generation, 0o750), qt.IsNil)
	c.Assert(os.Symlink(configMapGeneration, filepath.Join(dir, "..data")), qt.IsNil)
	for name, contents := range files {
		c.Assert(os.WriteFile(filepath.Join(generation, name), []byte(contents), 0o600), qt.IsNil)
		publishProjectedFile(c, dir, name)
	}
	return generation
}

func publishProjectedFile(c *qt.C, dir, name string) {
	c.Helper()
	c.Assert(os.Symlink(filepath.Join("..data", name), filepath.Join(dir, name)), qt.IsNil)
}

func TestProjectedVolumes_HappyPathReadsStablePathsE2E(t *testing.T) {
	c := qt.New(t)
	const schema = "CREATE TABLE contacts (name TEXT NOT NULL);\n"
	const seedFile = "001_contacts.all.sql"
	const seedSQL = "INSERT INTO contacts VALUES ('Ari');\n"
	dbURL := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "target.db"))
	run := clirun.Options{Dir: c.TempDir(), Env: clirun.WithoutPtahVariables(os.Environ())}

	migrations := c.TempDir()
	generation := writeProjectedVolume(c, migrations, map[string]string{
		"0000000001_init.up.sql":   schema,
		"0000000001_init.down.sql": "DROP TABLE contacts;\n",
	})
	hash := clirun.Run(c, clirun.Ptah, run, "migrations", "hash", "--migrations-dir", generation)
	c.Assert(hash.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", hash.Stdout, hash.Stderr))
	publishProjectedFile(c, migrations, "ptah.sum")
	apply := clirun.Run(c, clirun.Ptah, run, "migrations", "up", "--migrations-dir", migrations, "--db-url", dbURL)
	c.Assert(apply.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", apply.Stdout, apply.Stderr))

	seeds := c.TempDir()
	writeProjectedVolume(c, seeds, map[string]string{seedFile: seedSQL})
	first := clirun.Run(c, clirun.Ptah, run, "seed", "--seeds-dir", seeds, "--env", "dev", "--db-url", dbURL)
	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", first.Stdout, first.Stderr))

	next := filepath.Join(seeds, configMapNextGeneration)
	c.Assert(os.Mkdir(next, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(next, seedFile), []byte(seedSQL), 0o600), qt.IsNil)
	nextLink := filepath.Join(seeds, "..data_tmp")
	c.Assert(os.Symlink(configMapNextGeneration, nextLink), qt.IsNil)
	c.Assert(os.Rename(nextLink, filepath.Join(seeds, "..data")), qt.IsNil)
	again := clirun.Run(c, clirun.Ptah, run, "seed", "--seeds-dir", seeds, "--env", "dev", "--db-url", dbURL)
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", again.Stdout, again.Stderr))

	conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	var rows int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM contacts").Scan(&rows), qt.IsNil)
	c.Assert(rows, qt.Equals, 1)
	var recorded string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT seed_path FROM schema_seeds").Scan(&recorded), qt.IsNil)
	c.Assert(recorded, qt.Equals, seedFile)

	schemas := c.TempDir()
	writeProjectedVolume(c, schemas, map[string]string{"schema.sql": schema})
	render := clirun.Run(c, clirun.Ptah, run, "schema", "render", "--schema-file", schemas, "--dialect", "sqlite")
	c.Assert(render.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", render.Stdout, render.Stderr))
	c.Assert(render.Stdout, qt.Contains, "CREATE TABLE \"contacts\"")
}
