package migratetests_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A file atlas.sum covers and Ptah has no version for refuses the directory on
// each verb that reads it. Running the other files would leave out a migration
// the community binary runs, with exit code 0.
func TestCompatMigrate_CoveredFileWithoutAVersion_FailurePath(t *testing.T) {
	const goose, dbmate = "-- +goose Up\n", "-- migrate:up\n"
	const liquibase = "--liquibase formatted sql\n--changeset a:1\n"
	const table = "CREATE TABLE a (id int);\n"

	directories := []struct {
		name   string
		format string
		files  map[string]string
		// wantFile is the file the refusal names, as a pattern.
		wantFile string
	}{{
		name:     "golang-migrate without a version",
		format:   "golang-migrate",
		files:    map[string]string{"1_a.up.sql": table, "seed.up.sql": "SELECT 1;\n"},
		wantFile: `seed\.up\.sql`,
	}, {
		name:     "golang-migrate without an underscore",
		format:   "golang-migrate",
		files:    map[string]string{"1_a.up.sql": table, "2.up.sql": "SELECT 1;\n"},
		wantFile: `2\.up\.sql`,
	}, {
		name:     "Goose",
		format:   "goose",
		files:    map[string]string{"1_a.sql": goose + table, "seed.sql": goose + "SELECT 1;\n", "v2_b.sql": goose + "SELECT 1;\n"},
		wantFile: `seed\.sql, v2_b\.sql`,
	}, {
		name:     "dbmate",
		format:   "dbmate",
		files:    map[string]string{"1_a.sql": dbmate + table, "seed.sql": dbmate + "SELECT 1;\n"},
		wantFile: `seed\.sql`,
	}, {
		name:     "Liquibase",
		format:   "liquibase",
		files:    map[string]string{"1_a.sql": liquibase + table, "seed.sql": liquibase + "SELECT 1;\n"},
		wantFile: `seed\.sql`,
	}}
	verbs := []struct {
		name string
		args []string
	}{
		{name: "apply", args: []string{"migrate", "apply", "--url"}},
		{name: "status", args: []string{"migrate", "status", "--url"}},
		{name: "lint", args: []string{"migrate", "lint", "--latest", "9", "--dev-url"}},
	}
	for _, tt := range directories {
		for _, verb := range verbs {
			t.Run(tt.name+" "+verb.name, func(t *testing.T) {
				c := qt.New(t)
				dir := filepath.Join(t.TempDir(), "migrations")
				writeApplyFiles(c, dir, tt.files)
				hashConvertedApplyDir(c, dir, tt.format)
				dbPath := filepath.Join(t.TempDir(), "app.db")

				_, _, err := runCompatExit(append(
					slices.Clone(verb.args), "sqlite://"+dbPath, "--dir", "file://"+dir+"?format="+tt.format)...)

				c.Assert(err, qt.ErrorMatches,
					`(?s).*cannot read `+tt.wantFile+` in .* for format "`+tt.format+`": .*rename it,( or)? move it out of the directory.*`)
				_, statErr := os.Stat(dbPath)
				c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
			})
		}
	}
}

func TestCompatMigrateImport_CoveredFileWithoutAVersion_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		format   string
		files    map[string]string
		wantFile string
	}{{
		name:     "golang-migrate",
		format:   "golang-migrate",
		files:    map[string]string{"1_a.up.sql": "SELECT 1;\n", "2.up.sql": "SELECT 1;\n"},
		wantFile: `2\.up\.sql`,
	}, {
		name:     "Goose",
		format:   "goose",
		files:    map[string]string{"1_a.sql": "-- +goose Up\nSELECT 1;\n", "seed.sql": "-- +goose Up\nSELECT 1;\n"},
		wantFile: `seed\.sql`,
	}, {
		name:     "dbmate",
		format:   "dbmate",
		files:    map[string]string{"1_a.sql": "-- migrate:up\nSELECT 1;\n", "seed.sql": "-- migrate:up\nSELECT 1;\n"},
		wantFile: `seed\.sql`,
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			source, target := filepath.Join(t.TempDir(), "source"), filepath.Join(t.TempDir(), "target")
			writeApplyFiles(c, source, tt.files)

			_, _, err := runCompatExit(
				"migrate", "import", "--from", "file://"+source+"?format="+tt.format, "--to", "file://"+target)

			c.Assert(err, qt.ErrorMatches, `cannot read `+tt.wantFile+` in .* for format "`+tt.format+`": .*`)
			_, statErr := os.Stat(target)
			c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

// A file named by its version alone, and one with nothing behind the
// underscore, are migrations, as they are to the community binary. So is one
// whose description ends in ".down".
func TestCompatMigrateApply_EveryCoveredFileRuns_HappyPath(t *testing.T) {
	const goose, dbmate = "-- +goose Up\n", "-- migrate:up\n"
	const liquibase = "--liquibase formatted sql\n--changeset a:1\n"
	const a, b, d = "CREATE TABLE a (id int);\n", "CREATE TABLE b (id int);\n", "CREATE TABLE d (id int);\n"

	tests := []struct {
		format string
		files  map[string]string
		want   []string
	}{
		{format: "golang-migrate", files: map[string]string{"1_a.up.sql": a, "2_.up.sql": b, "3_d.down.up.sql": d}, want: []string{"1", "2", "3"}},
		{format: "goose", files: map[string]string{"1_a.sql": goose + a, "20240101.sql": goose + b, "20240102_d.down.sql": goose + d},
			want: []string{"1", "20240101", "20240102"}},
		{format: "dbmate", files: map[string]string{"1_a.sql": dbmate + a, "20240101.sql": dbmate + b, "3_.sql": dbmate + d},
			want: []string{"1", "20240101", "3"}},
		{format: "liquibase", files: map[string]string{"1_a.sql": liquibase + a, "20240101.sql": liquibase + b, "3_.sql": liquibase + d},
			want: []string{"1", "20240101", "3"}},
		{format: "flyway", files: map[string]string{"V1__a.sql": a, "V2.sql": b, "V3__d.down.sql": d}, want: []string{"1", "2", "3"}},
	}
	for _, tt := range tests {
		t.Run(tt.format, func(t *testing.T) {
			c := qt.New(t)
			dir := filepath.Join(t.TempDir(), "migrations")
			writeApplyFiles(c, dir, tt.files)
			hashConvertedApplyDir(c, dir, tt.format)
			dbPath := filepath.Join(t.TempDir(), "app.db")

			_, stderr, err := runCompatExit(
				"migrate", "apply", "--url", "sqlite://"+dbPath, "--dir", "file://"+dir+"?format="+tt.format)

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
			c.Assert(userTables(c, dbPath), qt.DeepEquals, []string{"a", "b", "d"})
			c.Assert(revisionVersions(c, dbPath), qt.DeepEquals, tt.want)
		})
	}
}

// golang-migrate and Goose run version 2 before version 10, and a directory
// applied in place runs in file-name order. The refusal comes before the
// database is opened, and `migrate import` takes the same directory.
func TestCompatMigrateApply_NamesOutOfVersionOrder_FailurePath(t *testing.T) {
	tests := []struct {
		format string
		files  map[string]string
		want   string
	}{{
		format: "golang-migrate",
		files: map[string]string{
			"1_a.up.sql": "CREATE TABLE t (id int);\n", "2_b.up.sql": "SELECT 2;\n", "10_c.up.sql": "SELECT 10;\n",
		},
		want: `.*golang-migrate runs 1_a\.up\.sql before 10_c\.up\.sql, .* same number of digits and run .migrate hash., ` +
			`or convert the directory with .migrate import.; .* the next .migrate apply. prints the UPDATE statements .*`,
	}, {
		format: "goose",
		files: map[string]string{
			"9_a.sql": "-- +goose Up\nCREATE TABLE t (id int);\n", "10_c.sql": "-- +goose Up\nSELECT 10;\n",
		},
		want: `.*goose runs 9_a\.sql before 10_c\.sql, .* same number of digits and run .migrate hash., ` +
			`or convert the directory with .migrate import.; .* the next .migrate apply. prints the UPDATE statements .*`,
	}}
	for _, tt := range tests {
		t.Run(tt.format, func(t *testing.T) {
			c := qt.New(t)
			dir := filepath.Join(t.TempDir(), "migrations")
			writeApplyFiles(c, dir, tt.files)
			hashConvertedApplyDir(c, dir, tt.format)
			dbPath := filepath.Join(t.TempDir(), "app.db")

			_, _, err := runCompatExit(
				"migrate", "apply", "--url", "sqlite://"+dbPath, "--dir", "file://"+dir+"?format="+tt.format)

			c.Assert(err, qt.ErrorMatches, tt.want)
			_, statErr := os.Stat(dbPath)
			c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
			imported, _ := importDir(c, tt.format, tt.files)
			applyImported(c, imported, dbPath)
			c.Assert(userTables(c, dbPath), qt.DeepEquals, []string{"t"})
		})
	}
}
