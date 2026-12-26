package schematests_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// schemaModeProject writes an atlas.hcl whose env "e" turns kinds off through
// the body of its schema mode, a SQLite database that holds the table kept
// and the view kept_view, and a file that declares the table added. It returns
// the directory.
func schemaModeProject(t *testing.T, mode string) string {
	t.Helper()
	c := qt.New(t)
	dir := t.TempDir()
	database := filepath.Join(dir, "app.db")
	atlastest.SeedSQLiteDBAt(t, database, "CREATE TABLE kept (id INTEGER PRIMARY KEY); INSERT INTO kept VALUES (1); CREATE VIEW kept_view AS SELECT id FROM kept")
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"),
		[]byte("CREATE TABLE added (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"),
		[]byte("env \"e\" {\n  url = \"sqlite://"+filepath.ToSlash(database)+"\"\n  schema {\n    src = \"file://"+
			filepath.ToSlash(filepath.Join(dir, "schema.sql"))+"\"\n    mode {\n      "+mode+"\n    }\n  }\n}\n"), 0o600), qt.IsNil)
	return dir
}

// schemaModeRelations reads the tables and views of the project's database,
// without the log an apply keeps.
func schemaModeRelations(c *qt.C, dir string) string {
	c.Helper()
	db, err := sql.Open("sqlite", filepath.Join(dir, "app.db"))
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	var names string
	c.Assert(db.QueryRowContext(c.Context(),
		"SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE type IN ('table', 'view') AND name NOT LIKE 'ptah_%' ORDER BY name)").Scan(&names), qt.IsNil)
	return names
}

// TestSchemaMode_HappyPath runs the verbs that write to a database under an
// env that turns kinds off, on an engine with no schema, no type and no role.
// `schemas = false` leaves everything alone, and a kind the engine does not
// have is nothing to leave out, so the run goes on.
func TestSchemaMode_HappyPath(t *testing.T) {
	tests := []struct {
		name, verb, mode, want string
	}{
		{name: "apply leaves the schemas out", verb: "apply", mode: "schemas = false\n      objects = false", want: "kept,kept_view"},
		{name: "apply on an engine without the kinds", verb: "apply", mode: "types = false\n      objects = false\n      roles = false\n      permissions = false", want: "added"},
		{name: "clean leaves the schemas out", verb: "clean", mode: "schemas = false\n      objects = false", want: "kept,kept_view"},
		{name: "clean on an engine without the kinds", verb: "clean", mode: "tables = false\n      roles = false\n      types = false", want: "kept"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			atlastest.AllowSchemaApplyWithoutDevURL(t)
			dir := schemaModeProject(t, test.mode)

			out, err := atlastest.RunCompatCommand(t, "schema", test.verb, "-c", "file://"+filepath.ToSlash(filepath.Join(dir, "atlas.hcl")),
				"--env", "e", "--auto-approve")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(schemaModeRelations(c, dir), qt.Equals, test.want)
		})
	}
}
