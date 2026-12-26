package atlassource_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/migratesum"
)

// layoutDirs hold one migration that creates table a, as each migration tool
// writes it. Every directory but the Atlas one also states how to undo it, and
// a reader that runs those statements finds no table.
var layoutDirs = []struct {
	format atlasmigrateimport.Format
	files  map[string]string
}{
	{format: atlasmigrateimport.FormatAtlas, files: map[string]string{
		"1_a.sql": "CREATE TABLE a (id int);\n",
	}},
	{format: atlasmigrateimport.FormatGoose, files: map[string]string{
		"1_a.sql": "-- +goose Up\nCREATE TABLE a (id int);\n-- +goose Down\nDROP TABLE a;\n",
	}},
	{format: atlasmigrateimport.FormatDBMate, files: map[string]string{
		"1_a.sql": "-- migrate:up\nCREATE TABLE a (id int);\n-- migrate:down\nDROP TABLE a;\n",
	}},
	{format: atlasmigrateimport.FormatGolangMigrate, files: map[string]string{
		"1_a.up.sql":   "CREATE TABLE a (id int);\n",
		"1_a.down.sql": "DROP TABLE a;\n",
	}},
	{format: atlasmigrateimport.FormatFlyway, files: map[string]string{
		"V1__a.sql": "CREATE TABLE a (id int);\n",
		"U1__a.sql": "DROP TABLE a;\n",
	}},
	{format: atlasmigrateimport.FormatLiquibase, files: map[string]string{
		"1_a.sql": "--liquibase formatted sql\n--changeset ann:1\nCREATE TABLE a (id int);\n--rollback DROP TABLE a;\n",
	}},
}

// layoutProject writes files as the migration directory of a project, with the
// atlas.sum `migrate hash` writes for format.
func layoutProject(c *qt.C, format atlasmigrateimport.Format, files map[string]string) string {
	c.Helper()
	baseDir := c.TempDir()
	dir := filepath.Join(baseDir, "migrations")
	c.Assert(os.Mkdir(dir, 0o755), qt.IsNil)
	for name, body := range files {
		c.Assert(os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o755), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}
	names, err := atlasmigrateimport.SumFileNames(os.DirFS(dir), format)
	c.Assert(err, qt.IsNil)
	sum, err := migratesum.ComputeAtlasFiles(os.DirFS(dir), names)
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, migratesum.AtlasFileName), sum.Bytes(), 0o600), qt.IsNil)
	return baseDir
}

// layoutEnv is the environment of a project whose migration block holds
// migration.
func layoutEnv(baseDir string, migration projectconfig.MigrationConfig) atlassource.ProjectEnv {
	return atlassource.ProjectEnv{Loaded: true, BaseDir: baseDir, Config: projectconfig.Config{Migration: migration}}
}

// TestResolve_EnvMigrationDirLayout_HappyPath replays one directory per
// layout, stated by each spelling a project has for it. The replay leaves the
// table the migration creates, so a comparison with the database that ran the
// same migration plans nothing.
func TestResolve_EnvMigrationDirLayout_HappyPath(t *testing.T) {
	for _, layout := range layoutDirs {
		spellings := []struct {
			name      string
			migration projectconfig.MigrationConfig
		}{
			{name: "migration.format", migration: projectconfig.MigrationConfig{
				Dir: "file://migrations", Format: string(layout.format),
			}},
			{name: "the directory URL", migration: projectconfig.MigrationConfig{
				Dir: "file://migrations?format=" + string(layout.format),
			}},
			{name: "the directory URL before migration.format", migration: projectconfig.MigrationConfig{
				Dir: "file://migrations?format=" + string(layout.format), Format: "sqitch",
			}},
		}
		for _, spelling := range spellings {
			t.Run(string(layout.format)+" by "+spelling.name, func(t *testing.T) {
				c := qt.New(t)
				baseDir := layoutProject(c, layout.format, layout.files)
				set, err := atlassource.ClassifySet("--to", []string{"env://migration.dir"},
					layoutEnv(baseDir, spelling.migration), nil)
				c.Assert(err, qt.IsNil)

				state, err := set.Resolve(t.Context(), atlassource.ResolveOptions{
					Runtime: sourceRuntime(c),
					Dialect: "sqlite",
					DevURL:  "sqlite://" + filepath.Join(c.TempDir(), "dev.db"),
				})

				c.Assert(err, qt.IsNil)
				c.Assert(state.Schema.Tables, qt.HasLen, 1)
				c.Assert(state.Schema.Tables[0].Name, qt.Equals, "a")
			})
		}
	}
}

// TestResolve_EnvMigrationDirLayout_FailurePath refuses a directory whose
// layout cannot be read, and one whose files are not the ones atlas.sum
// records for its layout.
func TestResolve_EnvMigrationDirLayout_FailurePath(t *testing.T) {
	goose := map[string]string{"1_a.sql": "-- +goose Up\nCREATE TABLE a (id int);\n"}
	gooseFiles := map[string]string{
		"1_a.sql": "-- +goose Up\nCREATE TABLE a (id int);\n-- +goose Down\nDROP TABLE a;\n",
	}
	dbmateFiles := map[string]string{
		"1_a.sql": "-- migrate:up\nCREATE TABLE a (id int);\n-- migrate:down\nDROP TABLE a;\n",
	}
	tests := []struct {
		name      string
		hashedAs  atlasmigrateimport.Format
		files     map[string]string
		migration projectconfig.MigrationConfig
		want      string
	}{
		{
			name: "an unknown layout", hashedAs: atlasmigrateimport.FormatGoose, files: goose,
			migration: projectconfig.MigrationConfig{Dir: "file://migrations", Format: "sqitch"},
			want:      `.*unknown migration import format "sqitch"`,
		},
		{
			name: "files another layout does not cover", hashedAs: atlasmigrateimport.FormatGoose, files: goose,
			migration: projectconfig.MigrationConfig{Dir: "file://migrations", Format: "flyway"},
			want:      `(?s)migration directory checksum verification failed:.*removed \(still in atlas\.sum\): 1_a\.sql`,
		},
		{
			name: "golang-migrate over the files of another layout", hashedAs: atlasmigrateimport.FormatGolangMigrate,
			files:     map[string]string{"1_a.sql": "CREATE TABLE a (id int);\n", "old/0_b.sql": "CREATE TABLE b (id int);\n"},
			migration: projectconfig.MigrationConfig{Dir: "file://migrations", Format: "golang-migrate"},
			want: `migration directory "file://migrations" holds SQL files, and the golang-migrate layout reads none of them: ` +
				`1_a\.sql, old/0_b\.sql; an empty desired state would drop every table, so state the layout the directory has as migration\.format`,
		},
		{
			name: "flyway over golang-migrate files", hashedAs: atlasmigrateimport.FormatFlyway,
			files:     map[string]string{"1_a.up.sql": "CREATE TABLE a (id int);\n", "1_a.down.sql": "DROP TABLE a;\n"},
			migration: projectconfig.MigrationConfig{Dir: "file://migrations", Format: "flyway"},
			want:      `migration directory .* the flyway layout reads none of them: 1_a\.down\.sql, 1_a\.up\.sql; .*`,
		},
		{
			name: "flyway over undo files alone", hashedAs: atlasmigrateimport.FormatFlyway,
			files:     map[string]string{"U1__a.sql": "DROP TABLE a;\n"},
			migration: projectconfig.MigrationConfig{Dir: "file://migrations", Format: "flyway"},
			want:      `migration directory .* the flyway layout reads none of them: U1__a\.sql; .*`,
		},
		{
			name: "the Atlas layout over files in a subdirectory", hashedAs: atlasmigrateimport.FormatAtlas,
			files:     map[string]string{"old/1_a.sql": "CREATE TABLE a (id int);\n"},
			migration: projectconfig.MigrationConfig{Dir: "file://migrations"},
			want:      `migration directory .* the atlas layout reads none of them: old/1_a\.sql; .*`,
		},
		{
			name: "a file without the directive of its layout", hashedAs: atlasmigrateimport.FormatDBMate,
			files:     map[string]string{"1_a.sql": "CREATE TABLE a (id int);\n"},
			migration: projectconfig.MigrationConfig{Dir: "file://migrations", Format: "dbmate"},
			want:      `read migration directory as dbmate: migration file 1_a\.sql carries no "-- migrate:up" directive.*`,
		},
		{
			name: "goose files without a layout", hashedAs: atlasmigrateimport.FormatGoose, files: gooseFiles,
			migration: projectconfig.MigrationConfig{Dir: "file://migrations"},
			want: `migration file 1_a\.sql in "file://migrations" has the "-- \+goose Up" marker of goose, and the atlas layout ` +
				`runs the rollback in such a file with the migration; an empty desired state would drop every table, so set ` +
				`migration\.format to goose and name the directory as env://migration\.dir`,
		},
		{
			name: "goose files as liquibase", hashedAs: atlasmigrateimport.FormatGoose, files: gooseFiles,
			migration: projectconfig.MigrationConfig{Dir: "file://migrations", Format: "liquibase"},
			want:      `migration file 1_a\.sql in .* marker of goose, and the liquibase layout runs .* set migration\.format to goose .*`,
		},
		{
			name: "dbmate files without a layout", hashedAs: atlasmigrateimport.FormatDBMate, files: dbmateFiles,
			migration: projectconfig.MigrationConfig{Dir: "file://migrations"},
			want: `migration file 1_a\.sql in "file://migrations" has the "-- migrate:up" marker of dbmate, and the atlas layout ` +
				`runs .* set migration\.format to dbmate .*`,
		},
		{
			name: "dbmate files as goose", hashedAs: atlasmigrateimport.FormatDBMate, files: dbmateFiles,
			migration: projectconfig.MigrationConfig{Dir: "file://migrations", Format: "goose"},
			want:      `migration file 1_a\.sql in .* marker of dbmate, and the goose layout runs .* set migration\.format to dbmate .*`,
		},
		{
			name: "a goose file among the files of flyway", hashedAs: atlasmigrateimport.FormatFlyway,
			files: map[string]string{
				"V1__a.sql": "CREATE TABLE a (id int);\n",
				"V2__b.sql": "-- +goose Up\nCREATE TABLE b (id int);\n-- +goose Down\nDROP TABLE b;\n",
			},
			migration: projectconfig.MigrationConfig{Dir: "file://migrations", Format: "flyway"},
			want:      `migration file V2__b\.sql in .* marker of goose, and the flyway layout runs .*`,
		},
		{
			name: "a goose file with the suffix of golang-migrate", hashedAs: atlasmigrateimport.FormatGolangMigrate,
			files: map[string]string{
				"1_a.up.sql": "-- +goose Up\nCREATE TABLE a (id int);\n-- +goose Down\nDROP TABLE a;\n",
			},
			migration: projectconfig.MigrationConfig{Dir: "file://migrations", Format: "golang-migrate"},
			want:      `migration file 1_a\.up\.sql in .* marker of goose, and the golang-migrate layout runs .*`,
		},
		{
			name: "a liquibase rollback that ends its comment early", hashedAs: atlasmigrateimport.FormatLiquibase,
			files: map[string]string{
				"1_a.sql": "-- liquibase formatted sql\n--changeset ann:1\nCREATE TABLE a (id int);\n" +
					"/* liquibase rollback\n/* undo */ DROP TABLE a;\n-- done */\n",
			},
			migration: projectconfig.MigrationConfig{Dir: "file://migrations"},
			want:      `migration file 1_a\.sql in .* has the "/\* liquibase rollback" marker of liquibase, .* to liquibase .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			baseDir := layoutProject(c, test.hashedAs, test.files)
			set, err := atlassource.ClassifySet("--to", []string{"env://migration.dir"},
				layoutEnv(baseDir, test.migration), nil)
			c.Assert(err, qt.IsNil)

			state, err := set.Resolve(t.Context(), atlassource.ResolveOptions{
				Runtime: sourceRuntime(c),
				Dialect: "sqlite",
				DevURL:  "sqlite://" + filepath.Join(c.TempDir(), "dev.db"),
			})

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(state.Schema, qt.IsNil)
		})
	}
}

// TestResolve_EnvMigrationDirCommentsOfAnotherLayout_HappyPath accepts Atlas
// files with comments that resemble the markers of another tool, or are markers
// of one that change nothing in the file.
func TestResolve_EnvMigrationDirCommentsOfAnotherLayout_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "prose about goose", body: "-- +goose is gone, and so is its Down part\nCREATE TABLE a (id int);\n"},
		{name: "prose about dbmate", body: "-- migrate: up to the table a\nCREATE TABLE a (id int);\n"},
		{name: "a marker inside a text", body: "CREATE TABLE a (id int DEFAULT '-- migrate:up');\n"},
		{name: "the header of liquibase", body: "-- liquibase formatted sql\nCREATE TABLE a (id int);\n"},
		{
			name: "a rollback line of liquibase",
			body: "--liquibase formatted sql\n--changeset ann:1\nCREATE TABLE a (id int);\n--rollback DROP TABLE a;\n",
		},
		{
			name: "a rollback block of liquibase",
			body: "--liquibase formatted sql\n--changeset ann:1\nCREATE TABLE a (id int);\n" +
				"/* liquibase rollback\nDROP TABLE a;\n*/\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			baseDir := layoutProject(c, atlasmigrateimport.FormatAtlas, map[string]string{"1_a.sql": test.body})
			set, err := atlassource.ClassifySet("--to", []string{"env://migration.dir"},
				layoutEnv(baseDir, projectconfig.MigrationConfig{Dir: "file://migrations"}), nil)
			c.Assert(err, qt.IsNil)

			state, err := set.Resolve(t.Context(), atlassource.ResolveOptions{
				Runtime: sourceRuntime(c),
				Dialect: "sqlite",
				DevURL:  "sqlite://" + filepath.Join(c.TempDir(), "dev.db"),
			})

			c.Assert(err, qt.IsNil)
			c.Assert(state.Schema.Tables, qt.HasLen, 1)
			c.Assert(state.Schema.Tables[0].Name, qt.Equals, "a")
		})
	}
}

// TestClassifySet_EnvMigrationDirQuery_FailurePath refuses a query parameter
// that would change nothing.
func TestClassifySet_EnvMigrationDirQuery_FailurePath(t *testing.T) {
	c := qt.New(t)
	baseDir := layoutProject(c, atlasmigrateimport.FormatGoose, map[string]string{"1_a.sql": "-- +goose Up\n"})

	set, err := atlassource.ClassifySet("--to", []string{"env://migration.dir"},
		layoutEnv(baseDir, projectconfig.MigrationConfig{Dir: "file://migrations?format=goose&revision=2"}), nil)

	c.Assert(err, qt.ErrorMatches,
		`--to "env://migration.dir": atlas.hcl migration.dir: migration directory URL query parameter "revision" is not supported yet`)
	c.Assert(set.Sources, qt.IsNil)
}

// TestResolve_EnvMigrationDirWithoutMigrations accepts a directory that holds
// no SQL file: a project starts with one, and its state is empty.
func TestResolve_EnvMigrationDirWithoutMigrations(t *testing.T) {
	for _, layout := range layoutDirs {
		for name, files := range map[string]map[string]string{"empty": nil, "a README alone": {"README.md": "Migrations.\n"}} {
			t.Run(string(layout.format)+" "+name, func(t *testing.T) {
				c := qt.New(t)
				baseDir := layoutProject(c, layout.format, files)
				set, err := atlassource.ClassifySet("--to", []string{"env://migration.dir"},
					layoutEnv(baseDir, projectconfig.MigrationConfig{Dir: "file://migrations", Format: string(layout.format)}), nil)
				c.Assert(err, qt.IsNil)

				state, err := set.Resolve(t.Context(), atlassource.ResolveOptions{
					Runtime: sourceRuntime(c),
					Dialect: "sqlite",
					DevURL:  "sqlite://" + filepath.Join(c.TempDir(), "dev.db"),
				})

				c.Assert(err, qt.IsNil)
				c.Assert(state.Schema.Tables, qt.HasLen, 0)
			})
		}
	}
}
