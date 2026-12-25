package schematests_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	_ "modernc.org/sqlite" // registers the SQLite driver for database/sql

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// layoutProject writes a migration directory of format holding files, hashed
// by `migrate hash`, and an atlas.hcl whose env "l" reads it. It returns the
// flags that select the env and the path of its target database, which holds
// what the directory builds and one row.
func layoutProject(c *qt.C, format string, files map[string]string) (flags []string, database string) {
	c.Helper()
	dir := c.TB.TempDir()
	migrations := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrations, 0o755), qt.IsNil)
	for name, contents := range files {
		c.Assert(os.WriteFile(filepath.Join(migrations, name), []byte(contents), 0o600), qt.IsNil)
	}
	database = filepath.Join(dir, "app.db")
	config := filepath.Join(dir, "atlas.hcl")
	c.Assert(os.WriteFile(config, []byte(`env "l" {
  url = "`+sqliteURLFromPath(database)+`"
  dev = "sqlite://dev?mode=memory"
  migration {
    dir    = "file://migrations"
    format = "`+format+`"
  }
}
`), 0o600), qt.IsNil)
	flags = []string{"--config", "file://" + filepath.ToSlash(config), "--env", "l"}
	out, err := atlastest.RunCompatOutput(append([]string{"migrate", "hash"}, flags...)...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	seedSQLiteSchema(c, database, "CREATE TABLE a (id int); INSERT INTO a VALUES (1);")
	return flags, database
}

// TestSchemaEnvMigrationDirReadsTheDeclaredLayout is the regression test for
// stokaro/ptah#8909: env://migration.dir read every directory as an Atlas one,
// so a goose or dbmate file ran its up and down sections, and applying the
// empty result dropped the tables.
func TestSchemaEnvMigrationDirReadsTheDeclaredLayout(t *testing.T) {
	tests := []struct {
		format string
		files  map[string]string
	}{
		{format: "goose", files: map[string]string{"1_a.sql": "-- +goose Up\nCREATE TABLE a (id int);\n-- +goose Down\nDROP TABLE a;\n"}},
		{format: "dbmate", files: map[string]string{"1_a.sql": "-- migrate:up\nCREATE TABLE a (id int);\n-- migrate:down\nDROP TABLE a;\n"}},
		{format: "golang-migrate", files: map[string]string{
			"1_a.up.sql": "CREATE TABLE a (id int);\n", "1_a.down.sql": "DROP TABLE a;\n",
		}},
		{format: "flyway", files: map[string]string{"V1__a.sql": "CREATE TABLE a (id int);\n", "U1__a.sql": "DROP TABLE a;\n"}},
		{format: "liquibase", files: map[string]string{
			"1_a.sql": "--liquibase formatted sql\n--changeset me:1\nCREATE TABLE a (id int);\n--rollback DROP TABLE a;\n",
		}},
	}

	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			flags, database := layoutProject(c, test.format, test.files)

			diff, err := atlastest.RunCompatOutput(append([]string{"schema", "diff",
				"--from", "env://url", "--to", "env://migration.dir"}, flags...)...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", diff))
			c.Assert(diff, qt.Contains, "Schemas are synced, no changes to be made.")

			applied, err := atlastest.RunCompatOutput(append([]string{"schema", "apply",
				"--to", "env://migration.dir", "--auto-approve"}, flags...)...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", applied))
			c.Assert(applied, qt.Contains, "Schema is synced, no changes to be made")

			db, err := sql.Open("sqlite", database)
			c.Assert(err, qt.IsNil)
			defer db.Close()
			var rows int
			c.Assert(db.QueryRow("SELECT count(*) FROM a").Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, 1)
		})
	}
}

// The checksum is verified over the files the layout covers, so an edit to a
// goose file is refused.
func TestSchemaEnvMigrationDirRefusesAnEditedForeignDirectory(t *testing.T) {
	c := qt.New(t)
	flags, database := layoutProject(c, "goose", map[string]string{
		"1_a.sql": "-- +goose Up\nCREATE TABLE a (id int);\n-- +goose Down\nDROP TABLE a;\n",
	})
	c.Assert(os.WriteFile(filepath.Join(filepath.Dir(database), "migrations", "1_a.sql"),
		[]byte("-- +goose Up\nCREATE TABLE b (id int);\n"), 0o600), qt.IsNil)

	out, err := atlastest.RunCompatOutput(append([]string{"schema", "diff",
		"--from", "env://url", "--to", "env://migration.dir"}, flags...)...)

	c.Assert(err, qt.ErrorMatches, `(?s).*migration directory does not match atlas\.sum.*`, qt.Commentf("%s", out))
}
