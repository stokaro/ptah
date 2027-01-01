package schema_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/featurejson"
)

func TestSchemaInspectSchemaFileNormalizedOnDevDatabase(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	schemaPath := writeSchemaSQLFile(c, dir, "schema.sql", "CREATE TABLE orders (id INTEGER PRIMARY KEY);\n")

	out, err := runSchema("", "inspect",
		"--schema-file", schemaPath,
		"--dev-url", "sqlite://"+filepath.Join(dir, "dev.db"),
		"--format", "hcl",
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, `table "orders"`)
}

func TestSchemaInspectOutDirExportsFiles(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	outDir := filepath.Join(dir, "exported")
	dbPath := filepath.Join(dir, "live.db")
	seedSQLite(c, dbPath, "CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE TABLE orders (id INTEGER PRIMARY KEY);")

	out, err := runSchema("", "inspect",
		"--db-url", "sqlite://"+dbPath,
		"--format", "sql",
		"--out-dir", outDir,
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	entries, err := os.ReadDir(outDir)
	c.Assert(err, qt.IsNil)
	c.Assert(len(entries) > 0, qt.IsTrue, qt.Commentf("no files exported to %s", outDir))
}

func TestSchemaInspectOutDirExportsEmptySQL_HappyPath(t *testing.T) {
	for _, mode := range []string{"object", "schema", "type"} {
		t.Run(mode, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			outDir := filepath.Join(dir, "exported")
			dbPath := filepath.Join(dir, "empty.db")
			c.Assert(os.WriteFile(dbPath, nil, 0o600), qt.IsNil)
			url := atlasurl.SQLiteURLFromPath(dbPath)

			out, err := runSchema("", "inspect",
				"--db-url", url,
				"--format", "sql",
				"--out-dir", outDir,
				"--split", mode,
			)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			entries, err := os.ReadDir(outDir)
			c.Assert(err, qt.IsNil)
			c.Assert(entries, qt.HasLen, 1)
			c.Assert(entries[0].Name(), qt.Equals, "main.sql")
			entryPoint := filepath.Join(outDir, "main.sql")
			sql, err := os.ReadFile(entryPoint)
			c.Assert(err, qt.IsNil)
			c.Assert(string(sql), qt.Equals, "")

			diff, err := runSchema("", "diff", "--from", entryPoint, "--to", url)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", diff))
			c.Assert(diff, qt.Contains, "Schemas are synced")
		})
	}
}

func TestSchemaInspectRequiresSource(t *testing.T) {
	c := qt.New(t)

	out, err := runSchema("", "inspect")

	c.Assert(err, qt.ErrorMatches, "an inspection source is required: .*", qt.Commentf("%s", out))
}

func TestSchemaInspectRejectsTemplateFormats(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "live.db")
	seedSQLite(c, dbPath, "CREATE TABLE users (id INTEGER PRIMARY KEY);")

	out, err := runSchema("", "inspect",
		"--db-url", "sqlite://"+dbPath,
		"--format", "{{ sql . }}",
	)

	c.Assert(err, qt.ErrorMatches, `invalid --format value .*: expected hcl, sql, json, or dbml`, qt.Commentf("%s", out))
}

func TestSchemaInspectRejectsSplitWithoutOutDir(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "live.db")
	seedSQLite(c, dbPath, "CREATE TABLE users (id INTEGER PRIMARY KEY);")

	out, err := runSchema("", "inspect",
		"--db-url", "sqlite://"+dbPath,
		"--split", "schema",
	)

	c.Assert(err, qt.ErrorMatches, "--split requires --out-dir", qt.Commentf("%s", out))
}

func TestSchemaInspectRejectsNonMigrationDirectory(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()

	out, err := runSchema("", "inspect",
		"--migrations-dir", dir,
		"--dev-url", "sqlite://"+filepath.Join(dir, "dev.db"),
	)

	c.Assert(err, qt.ErrorMatches, `--migrations-dir .* is not recognized as a migration directory .*`, qt.Commentf("%s", out))
}

// nativeInspectIncludeDDL gives the include tests a selectable table, a
// dependent table, and an unrelated table.
const nativeInspectIncludeDDL = `CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);
CREATE TABLE posts (id INTEGER PRIMARY KEY, author_id INTEGER REFERENCES users(id));
CREATE TABLE archive (id INTEGER PRIMARY KEY);`

func TestSchemaInspectIncludeSelectsResources(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "live.db")
	seedSQLite(c, dbPath, nativeInspectIncludeDDL)

	out, err := runSchema("", "inspect",
		"--db-url", "sqlite://"+dbPath,
		"--include", "users",
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, `table "users"`)
	c.Assert(out, qt.Contains, `column "email"`)
	c.Assert(out, qt.Not(qt.Contains), `table "archive"`)
}

func TestSchemaInspectIncludeValidatesSelectors(t *testing.T) {
	tests := []struct {
		name    string
		pattern string
		wantErr string
	}{
		{
			name:    "type selector spelling",
			pattern: "*[type=column]",
			wantErr: `unsupported Atlas include selector .*column resources ride along with their parent.*`,
		},
		{
			// The dotted spelling is not refused on its shape: it is
			// indistinguishable from a table literally named "users.email", so
			// it reaches the projection and the closed port is what fails.
			name:    "positional spelling reaches the connection",
			pattern: "main.users.email",
			wantErr: `(?s).*failed to connect.*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// The URL points at a closed port: reaching it would fail with a
			// connection error instead of the selector error asserted below.
			c := qt.New(t)
			out, err := runSchema("", "inspect",
				"--db-url", "postgres://127.0.0.1:1/unreachable",
				"--include", test.pattern,
			)

			c.Assert(err, qt.ErrorMatches, test.wantErr, qt.Commentf("%s", out))
		})
	}
}

func TestSchemaInspectJSONPreservesSelectedModel(t *testing.T) {
	c := qt.New(t)
	dbPath := filepath.Join(t.TempDir(), "live.db")
	seedSQLite(c, dbPath, nativeInspectIncludeDDL)
	out, err := runSchema("", "inspect", "--db-url", "sqlite://"+dbPath, "--include", "users", "--format", "json")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	var restored schemamodel.Database
	c.Assert(featurejson.Unmarshal(c.Context(), builtintest.Runtime().Codecs(), schemaext.Desired, []byte(out), &restored), qt.IsNil)
	c.Assert(restored.Tables, qt.HasLen, 1)
	c.Assert(restored.Tables[0].Name, qt.Equals, "users")
	c.Assert(restored.Fields, qt.HasLen, 2)
	c.Assert(restored.Fields[0].Name, qt.Equals, "id")
	c.Assert(restored.Fields[1].Name, qt.Equals, "email")
}

func TestSchemaInspectReportsFilesOfDroppedViews(t *testing.T) {
	for _, format := range []string{"sql", "hcl"} {
		t.Run(format, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			dbPath := filepath.Join(dir, "live.db")
			url := atlasurl.SQLiteURLFromPath(dbPath)
			outDir := filepath.Join(dir, "exported")
			seedSQLite(c, dbPath, "CREATE TABLE users (id INTEGER PRIMARY KEY); CREATE VIEW visible AS SELECT id FROM users;")
			args := []string{"inspect", "--db-url", url, "--format", format, "--split", "type", "--out-dir", outDir}
			out, err := runSchema("", args...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			old := filepath.Join(outDir, "views."+format)
			original, err := os.ReadFile(old)
			c.Assert(err, qt.IsNil)
			seedSQLite(c, dbPath, "DROP VIEW visible;")
			out, err = runSchema("", args...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, "views."+format)
			c.Assert(out, qt.Contains, "outside this export")
			preserved, err := os.ReadFile(old)
			c.Assert(err, qt.IsNil)
			c.Assert(preserved, qt.DeepEquals, original)
			c.Assert(os.Remove(old), qt.IsNil)
			diff, err := runSchema("", "diff", "--from", url, "--to", outDir, "--dev-url", "sqlite://dev?mode=memory")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", diff))
			c.Assert(diff, qt.Contains, "Schemas are synced")
		})
	}
}
