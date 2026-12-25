package migratetests_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

type uncoveredFileRow struct {
	name   string
	format string
	files  map[string]string
	// want is the refusal behind the name of the format, as a pattern.
	want string
}

// uncoveredFileRows are directories with a file the source tool runs and atlas.sum
// does not cover. The Flyway rows were measured with Flyway 13.15.0, the Liquibase
// row with Liquibase 5.0.4, and golang-migrate takes any extension in its file name
// pattern.
func uncoveredFileRows() []uncoveredFileRow {
	const (
		a         = "CREATE TABLE a (id int);\n"
		b         = "CREATE TABLE b (id int);\n"
		liquibase = "--liquibase formatted sql\n--changeset a:"
	)
	return []uncoveredFileRow{{
		name: "golang-migrate, another extension", format: "golang-migrate",
		files: map[string]string{"1_a.up.sql": a, "2_b.up.pgsql": b},
		want:  `golang-migrate runs it as version 2 .*rename the file, or move it out of the directory`,
	}, {
		name: "golang-migrate, extension in capitals", format: "golang-migrate",
		files: map[string]string{"1_a.up.sql": a, "2_b.up.SQL": b},
		want:  `golang-migrate runs it as version 2 .*rename the file, or move it out of the directory`,
	}, {
		name: "Flyway, extension in capitals", format: "flyway",
		files: map[string]string{"V1__a.sql": a, "sub/V2__b.SQL": b},
		want:  `Flyway runs it, and atlas\.sum covers \.sql alone; rename the file, or move it out of the directory`,
	}, {
		name: "Flyway callback", format: "flyway",
		files: map[string]string{"V1__a.sql": a, "afterMigrate__b.sql": b},
		want:  `Flyway runs this callback .*put its SQL into a migration, or move the file out of the directory`,
	}, {
		name: "Flyway, a version the baseline precedes as a number alone", format: "flyway",
		files: map[string]string{"B2__a.sql": a, "V10__b.sql": b},
		want:  `Flyway runs it, and atlas\.sum leaves it out behind the baseline B2__a\.sql, .*give both versions the same number of digits`,
	}, {
		name: "Liquibase, extension in capitals", format: "liquibase",
		files: map[string]string{"1_a.sql": liquibase + "1\n" + a, "2_b.SQL": "\n" + liquibase + "2\n" + b},
		want:  `Liquibase reads its changesets, .*rename the file, or move it out of the directory`,
	}}
}

// A file the source tool runs and atlas.sum does not cover refuses the directory on
// each verb that reads it. The community binary leaves the file out and exits 0.
func TestCompatMigrate_FileTheToolRunsOutsideTheSum_FailurePath(t *testing.T) {
	verbs := []struct {
		name string
		args []string
	}{
		{name: "apply", args: []string{"migrate", "apply", "--url"}},
		{name: "status", args: []string{"migrate", "status", "--url"}},
		{name: "lint", args: []string{"migrate", "lint", "--latest", "9", "--dev-url"}},
	}
	for _, test := range uncoveredFileRows() {
		for _, verb := range verbs {
			t.Run(test.name+" "+verb.name, func(t *testing.T) {
				c := qt.New(t)
				dir := filepath.Join(c.TempDir(), "migrations")
				writeApplyFiles(c, dir, test.files)
				hashConvertedApplyDir(c, dir, test.format)
				dbPath := filepath.Join(c.TempDir(), "app.db")

				_, _, err := runCompatExit(append(
					slices.Clone(verb.args), "sqlite://"+dbPath, "--dir", "file://"+dir+"?format="+test.format)...)

				c.Assert(err, qt.ErrorMatches, `(?s).*cannot run .* for format "`+test.format+`": `+test.want)
				_, statErr := os.Stat(dbPath)
				c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
			})
		}
	}
}

// The import also reads a Liquibase directory whose file names hold no version.
func TestCompatMigrateImport_FileTheToolRunsOutsideTheSum_FailurePath(t *testing.T) {
	rows := append(uncoveredFileRows(), uncoveredFileRow{
		name: "Liquibase, names without a version", format: "liquibase",
		files: map[string]string{
			"a.sql": "--liquibase formatted sql\n--changeset a:1\nCREATE TABLE a (id int);\n",
			"b.SQL": "--liquibase formatted sql\n--changeset a:2\nCREATE TABLE b (id int);\n",
		},
		want: `Liquibase reads its changesets, .*rename the file, or move it out of the directory`,
	})
	for _, test := range rows {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			source, target := filepath.Join(c.TempDir(), "source"), filepath.Join(c.TempDir(), "target")
			writeApplyFiles(c, source, test.files)

			_, _, err := runCompatExit(
				"migrate", "import", "--from", "file://"+source+"?format="+test.format, "--to", "file://"+target)

			c.Assert(err, qt.ErrorMatches, `cannot run .* for format "`+test.format+`": `+test.want)
			_, statErr := os.Stat(target)
			c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

// An import names each SQL file that it does not carry over, although the source
// tool does not run the file either. The author of the file can have meant it.
func TestCompatMigrateImport_NamesTheFilesItLeavesOut(t *testing.T) {
	const (
		a      = "CREATE TABLE a (id int);\n"
		header = "warning: these SQL files were not imported:\n"
	)
	tests := []struct {
		format     string
		files      map[string]string
		wantFiles  []string
		wantStderr string
	}{{
		format:    "golang-migrate",
		files:     map[string]string{"01_a.up.sql": a, "seed.sql": "SELECT 1;\n", "README.md": "text\n"},
		wantFiles: []string{"01_a.sql"},
		wantStderr: header +
			"  seed.sql: golang-migrate does not take a file of this name for a migration\n",
	}, {
		format:    "goose",
		files:     map[string]string{"01_a.sql": "-- +goose Up\n" + a, "02_b.SQL": "-- +goose Up\nSELECT 1;\n"},
		wantFiles: []string{"01_a.sql"},
		wantStderr: header +
			"  02_b.SQL: goose does not take a file of this name for a migration\n",
	}, {
		format: "flyway",
		files: map[string]string{
			"B02__base.sql": a, "V01__old.sql": "SELECT 1;\n", "afterClean.sql": "SELECT 1;\n", "cleanup.sql": "SELECT 1;\n",
			"sub/U03__c.sql": "SELECT 1;\n", "sub/v03__c.sql": "SELECT 1;\n",
		},
		wantFiles: []string{"02_base.sql"},
		wantStderr: "warning: an Atlas migration holds no rollback, so the rollback in this source file was not imported:\n" +
			"  sub/U03__c.sql\n" + header +
			"  V01__old.sql: the baseline B02__base.sql takes its place\n" +
			"  afterClean.sql: it is a callback that `flyway migrate` does not run\n" +
			"  cleanup.sql: flyway does not take a file of this name for a migration\n" +
			"  sub/v03__c.sql: flyway does not take a file of this name for a migration\n",
	}, {
		format: "liquibase",
		files: map[string]string{
			"01_a.sql": "--liquibase formatted sql\n--changeset a:1\n" + a, "02_b.SQL": "SELECT 1;\n",
		},
		wantFiles: []string{"01_a.sql"},
		wantStderr: header +
			"  02_b.SQL: liquibase does not take a file of this name for a migration\n",
	}}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)

			dir, stderr := importDir(c, test.format, test.files)

			c.Assert(migrationNames(c, dir), qt.DeepEquals, test.wantFiles)
			c.Assert(stderr, qt.Equals, test.wantStderr)
		})
	}
}

// The script configuration of a Flyway migration can take that file out of the
// transaction. SQLite refuses VACUUM inside one. The community binary reads no such
// file, and fails on this directory.
func TestCompatMigrate_FlywayScriptConfigurationTakesTheFileOutOfTheTransaction(t *testing.T) {
	files := map[string]string{
		"V01__a.sql":           "CREATE TABLE a (id int);\n",
		"V02__vacuum.sql":      "VACUUM;\n",
		"V02__vacuum.sql.conf": "executeInTransaction=false\n",
	}

	t.Run("in place", func(t *testing.T) {
		c := qt.New(t)
		dir := filepath.Join(c.TempDir(), "migrations")
		writeApplyFiles(c, dir, files)
		hashConvertedApplyDir(c, dir, "flyway")
		dbPath := filepath.Join(c.TempDir(), "app.db")
		for range 2 {
			_, stderr, err := runCompatExit(
				"migrate", "apply", "--url", "sqlite://"+dbPath, "--dir", "file://"+dir+"?format=flyway")
			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
		}
		c.Assert(revisionVersions(c, dbPath), qt.DeepEquals, []string{"01", "02"})
	})

	t.Run("imported", func(t *testing.T) {
		c := qt.New(t)
		dir, _ := importDir(c, "flyway", files)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		applyImported(c, dir, dbPath)
		c.Assert(revisionVersions(c, dbPath), qt.DeepEquals, []string{"01", "02"})
	})

	t.Run("without the configuration", func(t *testing.T) {
		c := qt.New(t)
		dir := filepath.Join(c.TempDir(), "migrations")
		writeApplyFiles(c, dir, map[string]string{"V01__a.sql": files["V01__a.sql"], "V02__vacuum.sql": files["V02__vacuum.sql"]})
		hashConvertedApplyDir(c, dir, "flyway")
		_, _, err := runCompatExit("migrate", "apply", "--url", "sqlite://"+filepath.Join(c.TempDir(), "app.db"),
			"--dir", "file://"+dir+"?format=flyway")
		c.Assert(err, qt.ErrorMatches, `(?s).*VACUUM is refused inside a transaction block.*`)
	})
}

func TestCompatMigrate_FlywayScriptConfiguration_FailurePath(t *testing.T) {
	c := qt.New(t)
	dir := filepath.Join(c.TempDir(), "migrations")
	writeApplyFiles(c, dir, map[string]string{
		"V1__a.sql": "CREATE TABLE a (id int);\n", "sub/V2__b.sql": "CREATE TABLE b (id int);\n",
		"sub/V2__b.sql.conf": "shouldExecute=false\n",
	})
	hashConvertedApplyDir(c, dir, "flyway")
	const want = `(?s).*Flyway script configuration "sub/V2__b\.sql\.conf": shouldExecute is "false", so Flyway can leave the migration out; .*`

	_, _, applyErr := runCompatExit("migrate", "apply", "--url", "sqlite://"+filepath.Join(c.TempDir(), "app.db"),
		"--dir", "file://"+dir+"?format=flyway")
	_, _, importErr := runCompatExit("migrate", "import", "--from", "file://"+dir+"?format=flyway",
		"--to", "file://"+filepath.Join(c.TempDir(), "target"))

	c.Assert(applyErr, qt.ErrorMatches, want)
	c.Assert(importErr, qt.ErrorMatches, want)
}
