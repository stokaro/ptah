package schema_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/shadow"
)

// schemaModeProject writes an atlas.hcl whose env "e" turns kinds off through
// the body of its schema mode, a SQLite database that holds the table kept
// and the view kept_view, and a file that declares the table added. It returns
// the directory.
func schemaModeProject(c *qt.C, mode string) string {
	c.Helper()
	dir := c.TempDir()
	url := "sqlite://" + filepath.ToSlash(filepath.Join(dir, "app.db"))
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"),
		[]byte("env \"e\" {\n  url = \""+url+"\"\n  schema {\n    mode {\n      "+mode+"\n    }\n  }\n}\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"),
		[]byte("CREATE TABLE added (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	conn, err := dbschema.ConnectToDatabase(c.Context(), url)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	for _, statement := range []string{
		"CREATE TABLE kept (id INTEGER PRIMARY KEY)",
		"INSERT INTO kept VALUES (1)",
		"CREATE VIEW kept_view AS SELECT id FROM kept",
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	return dir
}

// schemaModeRelations reads the tables and views of the project's database,
// without the log an apply keeps.
func schemaModeRelations(c *qt.C, dir string) string {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+filepath.ToSlash(filepath.Join(dir, "app.db")))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var names string
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE type IN ('table', 'view') AND name NOT LIKE 'ptah_%' ORDER BY name)").Scan(&names), qt.IsNil)
	return names
}

// applySchemaMode applies the project's file under its env.
func applySchemaMode(dir string, extra ...string) (string, error) {
	stdout, _, err := runSchemaStreams(append([]string{"apply", "--config", filepath.Join(dir, "atlas.hcl"), "--env", "e",
		"--schema-file", filepath.Join(dir, "schema.sql"), "--auto-approve"}, extra...)...)
	return stdout, err
}

// TestSchemaApply_SchemaMode_HappyPath applies under an env that turns kinds
// off, on an engine with no schema, no type and no role. `schemas = false`
// leaves everything alone on both sides. A kind the engine does not have is
// nothing to leave out, and the run goes on.
func TestSchemaApply_SchemaMode_HappyPath(t *testing.T) {
	tests := []struct {
		name, mode, want string
	}{
		{name: "schemas and objects", mode: "schemas = false\n      objects = false", want: "kept,kept_view"},
		{name: "every kind", mode: "tables = false\n      views = false\n      funcs = false\n      triggers = false\n      types = false\n" +
			"      objects = false\n      roles = false\n      permissions = false", want: "kept,kept_view"},
		{name: "kinds the engine does not have", mode: "types = false\n      objects = false\n      roles = false\n      permissions = false", want: "added"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := schemaModeProject(c, test.mode)

			stdout, err := applySchemaMode(dir)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", stdout))
			c.Assert(schemaModeRelations(c, dir), qt.Equals, test.want)
		})
	}
}

// TestSchemaApply_SchemaMode_FailurePath keeps the refusal of a selector that
// names nothing for one the operator wrote, also where a setting stands for the
// same selector.
func TestSchemaApply_SchemaMode_FailurePath(t *testing.T) {
	tests := []struct {
		name, mode string
	}{
		{name: "beside a setting", mode: "types = false"},
		{name: "the selector of a setting", mode: "roles = false"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := schemaModeProject(c, test.mode)

			_, err := applySchemaMode(dir, "--exclude", "*[type=role]")

			c.Assert(err, qt.ErrorIs, shadow.ErrUnmatchedExclude)
			c.Assert(err, qt.ErrorMatches, `the --exclude selection matched no objects: "\*\[type=role\]"; .*`)
			c.Assert(schemaModeRelations(c, dir), qt.Equals, "kept,kept_view")
		})
	}
}
