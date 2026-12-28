package migratetests_test

import (
	"database/sql"
	"io"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// importedColumns are the columns of table t in the order the migrations added
// them, so they are the order in which the migrations ran.
func importedColumns(c *qt.C, dbPath string) []string {
	c.Helper()
	db, err := sql.Open("sqlite", dbPath)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	rows, err := db.Query(`SELECT name FROM pragma_table_info('t') ORDER BY cid`)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var columns []string
	for rows.Next() {
		var column string
		c.Assert(rows.Scan(&column), qt.IsNil)
		columns = append(columns, column)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return columns
}

// importDir imports files, a directory of the format, and returns the new Atlas
// directory with what the import wrote on stderr.
func importDir(c *qt.C, format string, files map[string]string) (target, stderr string) {
	c.Helper()
	source := filepath.Join(c.TempDir(), "source")
	target = filepath.Join(c.TempDir(), "target")
	writeApplyFiles(c, source, files)
	stdout, stderr, err := runCompatExit(
		"migrate", "import", "--from", "file://"+source+"?format="+format, "--to", "file://"+target)
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	c.Assert(stdout, qt.Equals, "")
	return target, stderr
}

func migrationNames(c *qt.C, dir string) []string {
	c.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.sql"))
	c.Assert(err, qt.IsNil)
	names := make([]string, 0, len(paths))
	for _, path := range paths {
		names = append(names, filepath.Base(path))
	}
	return names
}

func applyImported(c *qt.C, dir, dbPath string, args ...string) {
	c.Helper()
	stdout, stderr, err := runCompatExit(append(
		[]string{"migrate", "apply", "--dir", "file://" + dir, "--url", "sqlite://" + dbPath}, args...)...)
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
}

// addLaterMigration writes a migration that adds the column later, under the
// name `migrate new` gives it.
func addLaterMigration(c *qt.C, dir string) {
	c.Helper()
	_, stderr, err := runCompatExit("migrate", "new", "later", "--dir", "file://"+dir)
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	paths, err := filepath.Glob(filepath.Join(dir, "*_later.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(paths, qt.HasLen, 1)
	c.Assert(os.WriteFile(paths[0], []byte("ALTER TABLE t ADD COLUMN later int;\n"), 0o600), qt.IsNil)
	_, stderr, err = runCompatExit("migrate", "hash", "--dir", "file://"+dir)
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
}

// An imported directory runs in the order of the source, and a migration added
// afterwards runs last, on the database that has the imported migrations and on
// a new one.
func TestCompatMigrateImport_KeepsTheOrderOfTheSource(t *testing.T) {
	const create, addA, addB = "CREATE TABLE t (id int);\n", "ALTER TABLE t ADD COLUMN a int;\n", "ALTER TABLE t ADD COLUMN b int;\n"
	const goose, dbmate = "-- +goose Up\n", "-- migrate:up\n"

	tests := []struct {
		name       string
		format     string
		files      map[string]string
		wantFiles  []string
		wantStderr string
	}{{
		name:   "Flyway numbers in front of a timestamp",
		format: "flyway",
		files:  map[string]string{"V1__init.sql": create, "V2__a.sql": addA, "V3__b.sql": addB},
		wantFiles: []string{
			"01_init.sql", "02_a.sql", "03_b.sql",
		},
		wantStderr: "warning: Atlas runs files in name order, so these versions have a new spelling:\n" +
			"  V1__init.sql: 1 is now 01\n  V2__a.sql: 2 is now 02\n  V3__b.sql: 3 is now 03\n",
	}, {
		name:   "Flyway versions no padding orders",
		format: "flyway",
		files:  map[string]string{"V1.2__init.sql": create, "V1.9__a.sql": addA, "V1.10__b.sql": addB},
		wantFiles: []string{
			"01_v1_2_init.sql", "02_v1_9_a.sql", "03_v1_10_b.sql",
		},
		wantStderr: "warning: Atlas runs files in name order, so these versions have a new spelling:\n" +
			"  V1.2__init.sql: 1.2 is now 01\n  V1.9__a.sql: 1.9 is now 02\n  V1.10__b.sql: 1.10 is now 03\n",
	}, {
		name:      "Flyway versions that sort as they are",
		format:    "flyway",
		files:     map[string]string{"V1.2__init.sql": create, "V1.5__a.sql": addA, "V1.7__b.sql": addB},
		wantFiles: []string{"1.2_init.sql", "1.5_a.sql", "1.7_b.sql"},
	}, {
		name:      "Flyway multiple repeatables",
		format:    "flyway",
		files:     map[string]string{"V1__init.sql": create, "R__b.sql": addB, "R__a.sql": addA},
		wantFiles: []string{"01_init.sql", "02_a.sql", "03_b.sql"},
		wantStderr: "warning: Atlas runs files in name order, so these versions have a new spelling:\n" +
			"  V1__init.sql: 1 is now 01\n",
	}, {
		name:   "Flyway baseline and a repeatable",
		format: "flyway",
		files: map[string]string{
			"V1__old.sql": "SELECT 1;\n", "B1.5__init.sql": create, "V20240101000000__a.sql": addA, "R__b.sql": addB,
		},
		wantFiles: []string{"1.5_init.sql", "20240101000000_a.sql", "20240101000001_b.sql"},
		wantStderr: "warning: these SQL files were not imported:\n" +
			"  V1__old.sql: the baseline B1.5__init.sql takes its place\n",
	}, {
		name:   "versions after the time of the import",
		format: "goose",
		files: map[string]string{
			"30000101000000_init.sql": goose + create, "30000102000000_a.sql": goose + addA, "30000103000000_b.sql": goose + addB,
		},
		wantFiles: []string{"01_v30000101000000_init.sql", "02_v30000102000000_a.sql", "03_v30000103000000_b.sql"},
		wantStderr: "warning: Atlas runs files in name order, so these versions have a new spelling:\n" +
			"  30000101000000_init.sql: 30000101000000 is now 01\n" +
			"  30000102000000_a.sql: 30000102000000 is now 02\n" +
			"  30000103000000_b.sql: 30000103000000 is now 03\n",
	}, {
		name:   "timestamps with milliseconds",
		format: "goose",
		files: map[string]string{
			"20240101120000123_init.sql": goose + create, "20240101120000124_a.sql": goose + addA, "20240201120000456_b.sql": goose + addB,
		},
		wantFiles: []string{"01_v20240101120000123_init.sql", "02_v20240101120000124_a.sql", "03_v20240201120000456_b.sql"},
		wantStderr: "warning: Atlas runs files in name order, so these versions have a new spelling:\n" +
			"  20240101120000123_init.sql: 20240101120000123 is now 01\n" +
			"  20240101120000124_a.sql: 20240101120000124 is now 02\n" +
			"  20240201120000456_b.sql: 20240201120000456 is now 03\n",
	}, {
		name:   "golang-migrate runs 2 before 10",
		format: "golang-migrate",
		files:  map[string]string{"1_init.up.sql": create, "2_a.up.sql": addA, "10_b.up.sql": addB},
		wantFiles: []string{
			"01_init.sql", "02_a.sql", "10_b.sql",
		},
		wantStderr: "warning: Atlas runs files in name order, so these versions have a new spelling:\n" +
			"  1_init.up.sql: 1 is now 01\n  2_a.up.sql: 2 is now 02\n",
	}, {
		name:   "Goose runs 2 before 10",
		format: "goose",
		files:  map[string]string{"1_init.sql": goose + create, "2_a.sql": goose + addA, "10_b.sql": goose + addB},
		wantFiles: []string{
			"01_init.sql", "02_a.sql", "10_b.sql",
		},
		wantStderr: "warning: Atlas runs files in name order, so these versions have a new spelling:\n" +
			"  1_init.sql: 1 is now 01\n  2_a.sql: 2 is now 02\n",
	}, {
		name:   "dbmate runs 10 before 9",
		format: "dbmate",
		files:  map[string]string{"10_init.sql": dbmate + create, "1_a.sql": dbmate + addA, "9_b.sql": dbmate + addB},
		wantFiles: []string{
			"01_v10_init.sql", "02_v1_a.sql", "03_v9_b.sql",
		},
		wantStderr: "warning: Atlas runs files in name order, so these versions have a new spelling:\n" +
			"  10_init.sql: 10 is now 01\n  1_a.sql: 1 is now 02\n  9_b.sql: 9 is now 03\n",
	}, {
		name:      "golang-migrate versions of one width",
		format:    "golang-migrate",
		files:     map[string]string{"000001_init.up.sql": create, "000002_a.up.sql": addA, "000010_b.up.sql": addB},
		wantFiles: []string{"000001_init.sql", "000002_a.sql", "000010_b.sql"},
	}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			dir, stderr := importDir(c, tt.format, tt.files)

			c.Assert(migrationNames(c, dir), qt.DeepEquals, tt.wantFiles)
			c.Assert(stderr, qt.Equals, tt.wantStderr)
			existing, fresh := filepath.Join(c.TempDir(), "existing.db"), filepath.Join(c.TempDir(), "fresh.db")
			applyImported(c, dir, existing)
			c.Assert(importedColumns(c, existing), qt.DeepEquals, []string{"id", "a", "b"})
			addLaterMigration(c, dir)
			applyImported(c, dir, existing)
			applyImported(c, dir, fresh)
			c.Assert(importedColumns(c, existing), qt.DeepEquals, []string{"id", "a", "b", "later"})
			c.Assert(importedColumns(c, fresh), qt.DeepEquals, []string{"id", "a", "b", "later"})
		})
	}
}

// A database that another tool migrated takes the last imported file as its
// baseline, and runs what is added afterwards. The baseline is the version the
// imported file has, or the number the source file has where one file has it.
func TestCompatMigrateImport_BaselineTakesAnImportedVersion(t *testing.T) {
	const (
		goose  = "-- +goose Up\n"
		create = "CREATE TABLE t (id int);\n"
		addA   = "ALTER TABLE t ADD COLUMN a int;\n"
	)
	short := map[string]string{"V1__init.sql": create, "V2__a.sql": addA}
	tests := []struct {
		name     string
		format   string
		files    map[string]string
		baseline string
	}{
		{name: "imported version", format: "flyway", files: short, baseline: "02"},
		{name: "source version", format: "flyway", files: short, baseline: "2"},
		{
			name: "milliseconds", format: "goose", baseline: "2",
			files: map[string]string{"20240101120000123_init.sql": goose + create, "20240201120000456_a.sql": goose + addA},
		},
		{
			name: "future", format: "goose", baseline: "2",
			files: map[string]string{"30000101000000_init.sql": goose + create, "30000102000000_a.sql": goose + addA},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			dir, _ := importDir(c, tt.format, tt.files)
			dbPath := filepath.Join(c.TempDir(), "existing.db")
			atlastest.SqliteExec(c, dbPath, "CREATE TABLE t (id int, a int)")
			addLaterMigration(c, dir)

			applyImported(c, dir, dbPath, "--baseline", tt.baseline)

			c.Assert(importedColumns(c, dbPath), qt.DeepEquals, []string{"id", "a", "later"})
		})
	}
}

// The versions of an import can differ from the ones the source tool recorded, so
// the refusal of a --baseline that names no file says which versions there are.
func TestCompatMigrateImport_RefusesABaselineTheDirectoryDoesNotHold(t *testing.T) {
	c := qt.New(t)
	dir, _ := importDir(c, "flyway", map[string]string{
		"V1.5__init.sql": "CREATE TABLE t (id int);\n", "V1.10__a.sql": "ALTER TABLE t ADD COLUMN a int;\n",
	})
	dbPath := filepath.Join(c.TempDir(), "flyway.db")
	atlastest.SqliteExec(c, dbPath, "CREATE TABLE t (id int, a int)")

	_, _, err := runCompatExit("migrate", "apply", "--dir", "file://"+dir, "--url", "sqlite://"+dbPath, "--baseline", "1.10")

	c.Assert(err, qt.ErrorMatches,
		`baseline version "1\.10" not found; the file names in the directory spell its versions, from "01" to "02"`)
}

// The strict mode names a baseline by its spelling alone, as the community binary
// does.
func TestCompatMigrateApply_StrictBaselineIsTheSpelling(t *testing.T) {
	c := qt.New(t)
	dir, _ := importDir(c, "flyway", map[string]string{
		"V1__init.sql": "CREATE TABLE t (id int);\n", "V2__a.sql": "ALTER TABLE t ADD COLUMN a int;\n",
	})
	apply := func(baseline string) error {
		cmd := atlas.NewCompatCommandWithPolicy("atlas", atlascompatpolicy.StrictCE())
		cmd.SetOut(io.Discard)
		cmd.SetErr(io.Discard)
		cmd.SetArgs([]string{"migrate", "apply", "--dir", "file://" + dir,
			"--url", "sqlite://" + filepath.Join(c.TempDir(), "strict.db"), "--baseline", baseline})
		return cmd.Execute()
	}

	c.Assert(apply("2"), qt.ErrorMatches, `baseline version "2" not found`)
	c.Assert(apply("02"), qt.IsNil)
}

func TestCompatMigrateImport_DiffAddsTheLastMigration(t *testing.T) {
	c := qt.New(t)
	dir, _ := importDir(c, "flyway", map[string]string{
		"V1__init.sql": "CREATE TABLE t (id int);\n", "V2__a.sql": "ALTER TABLE t ADD COLUMN a int;\n",
	})
	existing, fresh := filepath.Join(c.TempDir(), "existing.db"), filepath.Join(c.TempDir(), "fresh.db")
	applyImported(c, dir, existing)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte("CREATE TABLE t (id int, a int, later int);\n"), 0o600), qt.IsNil)

	_, stderr, err := runCompatExit("migrate", "diff", "later", "--dir", "file://"+dir,
		"--to", "file://"+schema, "--dev-url", atlastest.FreshDevURL(c))

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	applyImported(c, dir, existing)
	applyImported(c, dir, fresh)
	c.Assert(importedColumns(c, existing), qt.DeepEquals, []string{"id", "a", "later"})
	c.Assert(importedColumns(c, fresh), qt.DeepEquals, []string{"id", "a", "later"})
}

func TestCompatMigrateImport_CheckpointFollowsARepeatable(t *testing.T) {
	c := qt.New(t)
	dir, _ := importDir(c, "flyway", map[string]string{
		"V1__init.sql": "CREATE TABLE t (id int);\n", "R__view.sql": "CREATE VIEW v AS SELECT id FROM t;\n",
	})

	_, stderr, err := runCompatExit("migrate", "checkpoint", "--dir", "file://"+dir, "--dev-url", atlastest.FreshDevURL(c))

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	c.Assert(migrationNames(c, dir), qt.HasLen, 3)
}

// The files of a direct Flyway apply run with the baseline first, whatever its
// version.
func TestCompatMigrateApply_FlywayBaselineRunsBeforeLaterVersions(t *testing.T) {
	for _, baseline := range []string{
		"B2__base.sql", "B1__base.sql", "B1.5__base.sql", "B20__base.sql", "B20240101__base.sql",
	} {
		t.Run(baseline, func(t *testing.T) {
			c := qt.New(t)
			dir := writeHashedFlywayDir(c, []setFlywayMigration{
				{name: baseline, body: "CREATE TABLE t (id INTEGER);\n"},
				{name: "V3__n.sql", body: "ALTER TABLE t ADD COLUMN n INTEGER;\n"},
				{name: "V20240301__m.sql", body: "ALTER TABLE t ADD COLUMN m INTEGER;\n"},
			})
			dbPath := filepath.Join(c.TempDir(), "app.db")

			stdout, stderr, err := runCompatExit(
				"migrate", "apply", "--dir", "file://"+dir+"?format=flyway", "--url", "sqlite://"+dbPath)

			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			c.Assert(stdout, qt.Matches, `(?s)Migrating to version 20240301 \(3 migrations in total\):.*`+
				`CREATE TABLE t .*ADD COLUMN n .*ADD COLUMN m .*`)
			c.Assert(importedColumns(c, dbPath), qt.DeepEquals, []string{"id", "n", "m"})
		})
	}
}
