//go:build integration

package flywayrevision_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasreference"
	"ptah.run/internal/clirun"
)

// TestSourceDirectoryContinuesAtlasCEHistory walks one database through both
// binaries for every layout but Flyway, which has its own test: the community
// binary applies the directory in place, Ptah reads that history as applied, adds a
// migration, and the community binary reads the result back. The first binary writes
// the hashes of the directory's atlas.sum and Ptah the checksum of the SQL, so the
// history holds both.
func TestSourceDirectoryContinuesAtlasCEHistory(t *testing.T) {
	reference := atlasreference.Require(t)
	c := qt.New(t)
	compat := clirun.Build(c, clirun.Compat)
	const (
		first  = "CREATE TABLE first_t (id INTEGER PRIMARY KEY);\n"
		second = "CREATE TABLE second_t (id INTEGER PRIMARY KEY);\n"
		third  = "CREATE TABLE third_t (id INTEGER PRIMARY KEY);\n"
	)
	tests := []struct {
		format string
		files  []migrationFile
		next   migrationFile
	}{{
		format: "golang-migrate",
		files:  []migrationFile{{name: "1_a.up.sql", body: first}, {name: "1_a.down.sql", body: "SELECT 1;\n"}, {name: "2_b.up.sql", body: second}},
		next:   migrationFile{name: "3_c.up.sql", body: third},
	}, {
		format: "goose",
		files: []migrationFile{
			{name: "1_a.sql", body: "-- +goose NO TRANSACTION\n-- +goose Up\n" + first + "-- +goose Down\nSELECT 1;\n"},
			{name: "2_b.sql", body: "-- +goose Up\n" + second},
		},
		next: migrationFile{name: "3_c.sql", body: "-- +goose Up\n" + third},
	}, {
		format: "dbmate",
		files: []migrationFile{
			{name: "1_a.sql", body: "-- migrate:up\n" + first + "-- migrate:down\nSELECT 1;\n"},
			{name: "2_b.sql", body: "-- migrate:up\n" + second},
		},
		next: migrationFile{name: "3_c.sql", body: "-- migrate:up\n" + third},
	}, {
		format: "liquibase",
		files: []migrationFile{
			{name: "1_a.sql", body: "--liquibase formatted sql\n--changeset a:1\n" + first + "--rollback SELECT 1;\n"},
			{name: "2_b.sql", body: "--liquibase formatted sql\n--changeset a:2\n" + second},
		},
		next: migrationFile{name: "3_c.sql", body: "--liquibase formatted sql\n--changeset a:3\n" + third},
	}}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			dir := filepath.Join(c.TempDir(), "m")
			c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
			dbPath := filepath.Join(c.TempDir(), "handover.db")
			dirURL := "file://" + dir + "?format=" + test.format
			writeHashed := func(c *qt.C, files ...migrationFile) {
				for _, file := range files {
					c.Assert(os.WriteFile(filepath.Join(dir, file.name), []byte(file.body), 0o600), qt.IsNil)
				}
				hashed := runCommand(c, reference, "migrate", "hash", "--dir", dirURL)
				c.Assert(hashed.code, qt.Equals, 0, qt.Commentf("stderr: %s", hashed.stderr))
			}
			run := func(c *qt.C, binary, verb string) string {
				result := runCommand(c, binary, "migrate", verb, "--dir", dirURL, "--url", "sqlite://"+dbPath)
				c.Assert(result.code, qt.Equals, 0,
					qt.Commentf("%s %s\nstdout: %s\nstderr: %s", binary, verb, result.stdout, result.stderr))
				return result.stdout
			}

			writeHashed(c, test.files...)
			run(c, reference, "apply")
			applied := readSQLiteRevisionRows(c, dbPath)
			c.Assert(run(c, compat, "apply"), qt.Equals, "No migration files to execute\n")
			c.Assert(run(c, compat, "status"), qt.Contains, "Migration Status: OK\n")
			c.Assert(readSQLiteRevisionRows(c, dbPath), qt.DeepEquals, applied)

			writeHashed(c, test.next)
			c.Assert(run(c, compat, "apply"), qt.Contains, " (1 migrations in total):\n")
			c.Assert(run(c, compat, "apply"), qt.Equals, "No migration files to execute\n")
			c.Assert(run(c, reference, "apply"), qt.Equals, "No migration files to execute\n")
		})
	}
}
