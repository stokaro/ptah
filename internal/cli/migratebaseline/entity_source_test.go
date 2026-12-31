package migratebaseline_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/migrationtest"
)

// Without --shadow-db the baseline compares the target with the Go entities
// under --root-dir. A directory of SQL migrations has none, and compared with
// nothing every table of the target reads as removed. These tests hold the
// refusal to that case: a target built from the migrations themselves, so
// that only the missing source can explain a failure.

// targetWithMigratedTables is a SQLite database holding what
// [writeBaselineMigrations] creates.
func targetWithMigratedTables(c *qt.C) string {
	c.Helper()
	dbPath := filepath.Join(c.TempDir(), "target.db")
	conn, err := dbschema.ConnectToDatabase(context.Background(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	for _, statement := range []string{
		"CREATE TABLE users (id INTEGER PRIMARY KEY)",
		"CREATE TABLE orders (id INTEGER PRIMARY KEY)",
	} {
		_, err := conn.ExecContext(context.Background(), statement)
		c.Assert(err, qt.IsNil)
	}
	return dbPath
}

// writeRootDir writes files into a new directory, which a run reads as its
// --root-dir.
func writeRootDir(c *qt.C, files map[string]string) string {
	c.Helper()
	dir := c.TempDir()
	for name, content := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	return dir
}

// annotatedEntities declares both tables the migrations create.
var annotatedEntities = map[string]string{
	"entities.go": `package entities

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int
}

//ptah:schema:table name="orders"
type Order struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int
}
`,
}

func TestMigrateBaselineEntityDrift_FailurePathWithoutEntities(t *testing.T) {
	tests := []struct {
		name  string
		files map[string]string
	}{
		{
			name:  "no Go code",
			files: make(map[string]string),
		},
		{
			name:  "Go code without Ptah annotations",
			files: map[string]string{"consumer.go": "package consumer\n\nfunc Consume() {}\n"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbPath := targetWithMigratedTables(c)
			rootDir := writeRootDir(c, test.files)

			out, err := runBaseline(
				"--db-url", "sqlite://"+dbPath,
				"--migrations-dir", writeBaselineMigrations(c),
				"--root-dir", rootDir,
			)

			c.Assert(err, qt.ErrorMatches, `baseline drift verification has nothing to compare against: `+
				`the Go entities under --root-dir ".*" declare no object; pass --shadow-db to replay the migrations `+
				`on a disposable database, or --root-dir to name the directory of Ptah-annotated Go entities`,
				qt.Commentf("%s", out))
			c.Assert(baselineTableNames(c, dbPath), qt.DeepEquals, []string{"orders", "users"})
		})
	}
}

// --force records the baseline when the verification fails, and says why it
// failed, as it does for a difference.
func TestMigrateBaselineEntityDrift_HappyPathForcedWithoutEntities(t *testing.T) {
	c := qt.New(t)
	dbPath := targetWithMigratedTables(c)

	out, err := runBaseline(
		"--db-url", "sqlite://"+dbPath,
		"--migrations-dir", writeBaselineMigrations(c),
		"--root-dir", writeRootDir(c, make(map[string]string)),
		"--force",
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(migrationtest.CurrentVersion(c, dbPath), qt.Equals, int64(2))
}

// The control: entities that declare the target's tables are a source, and
// the comparison that finds them in place records the baseline.
func TestMigrateBaselineEntityDrift_HappyPathWithEntities(t *testing.T) {
	c := qt.New(t)
	dbPath := targetWithMigratedTables(c)

	out, err := runBaseline(
		"--db-url", "sqlite://"+dbPath,
		"--migrations-dir", writeBaselineMigrations(c),
		"--root-dir", writeRootDir(c, annotatedEntities),
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(migrationtest.CurrentVersion(c, dbPath), qt.Equals, int64(2))
}

// A source that declares an object is compared, however little it declares: a
// difference is reported as drift, never as a missing source.
func TestMigrateBaselineEntityDrift_FailurePathPartialEntities(t *testing.T) {
	c := qt.New(t)
	dbPath := targetWithMigratedTables(c)
	users := map[string]string{"user.go": `package entities

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int
}
`}

	out, err := runBaseline(
		"--db-url", "sqlite://"+dbPath,
		"--migrations-dir", writeBaselineMigrations(c),
		"--root-dir", writeRootDir(c, users),
	)

	c.Assert(err, qt.ErrorMatches, `baseline drift verification failed: schema drift detected; findings: .*tables_removed.*`,
		qt.Commentf("%s", out))
}

// baselineTableNames lists the tables of the SQLite database at dbPath, sorted.
func baselineTableNames(c *qt.C, dbPath string) []string {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(context.Background(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	rows, err := conn.QueryContext(context.Background(),
		`SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return names
}
