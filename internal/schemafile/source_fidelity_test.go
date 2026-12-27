package schemafile_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemafile"
)

func fidelityOptions(dialect string) schemafile.Options {
	rt := builtintest.Runtime()
	return schemafile.Options{
		Dialect: dialect, YAML: rt.YAML(), HCL: rt.HCL(), SQL: rt.SQL(),
		CoverageVocabulary: rt.CoverageVocabulary(),
	}
}

func TestLoadSourceCoverageAfterPreamble(t *testing.T) {
	tests := []struct {
		name, path, source string
	}{
		{
			name: "YAML uses hash comments", path: "schema.yaml",
			source: "# ptah:not-described view\n# ptah:not-described schema \"extra\"\ntables: {}\n",
		},
		{
			name: "DBML uses slash comments", path: "schema.dbml",
			source: "// ptah:not-described view\n// ptah:not-described schema \"extra\"\nTable users {\n id integer [pk]\n}\n",
		},
		{
			name: "HCL with a BOM and block comments", path: "schema.hcl",
			source: "\ufeff/* license */\n// ptah:not-described view\n/* another comment */\n// ptah:not-described schema \"extra\"\nschema \"public\" {}\n",
		},
		{
			name: "SQL with a BOM and nested block comments", path: "schema.sql",
			source: "\ufeff/* /* license */ ok */\n-- ptah:not-described view\n/* another comment */\n-- ptah:not-described schema \"extra\"\nCREATE TABLE users (id INTEGER);\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path := writeDocument(c, test.path, test.source)
			db, err := schemafile.Load(t.Context(), path, fidelityOptions("postgres"))
			c.Assert(err, qt.IsNil)
			c.Assert(db.NotDescribed.Describes(coverage.View), qt.IsFalse)
			c.Assert(db.NotDescribed.DescribesSchema("extra"), qt.IsFalse)
			c.Assert(db.NotDescribed.DescribesSchema("other"), qt.IsTrue)
		})
	}
}

func TestLoadSourceCoverageRefusesUnknownKind(t *testing.T) {
	tests := []struct{ path, source string }{
		{"schema.yaml", "# ptah:not-described nonsense\ntables: {}\n"},
		{"schema.dbml", "// ptah:not-described nonsense\nTable t {\n id integer [pk]\n}\n"},
	}
	for _, test := range tests {
		t.Run(test.path, func(t *testing.T) {
			c := qt.New(t)
			db, err := schemafile.Load(t.Context(), writeDocument(c, test.path, test.source), fidelityOptions("postgres"))
			c.Assert(err, qt.ErrorMatches, ".*unknown coverage kind \"nonsense\".*")
			c.Assert(db, qt.IsNil)
		})
	}
}

func TestLoadSourcesConflictingEnum(t *testing.T) {
	c := qt.New(t)
	const sql = "CREATE TYPE app.mood AS ENUM ('ok');"
	const hcl = "schema \"app\" {}\nenum \"mood\" {\n  schema = schema.app\n  values = [\"sad\"]\n}\n"
	first := schemafile.Source{URL: writeDocument(c, "a.sql", sql)}
	second := schemafile.Source{URL: writeDocument(c, "b.hcl", hcl)}
	for _, sources := range [][]schemafile.Source{{first, second}, {second, first}} {
		db, err := schemafile.LoadSources(t.Context(), sources, fidelityOptions("postgres"))
		c.Assert(err, qt.ErrorMatches, ".*conflicting enum \"app.mood\" definitions.*")
		c.Assert(db, qt.IsNil)
	}
}

func TestLoadSourcesDistinctEnumSchemas(t *testing.T) {
	c := qt.New(t)
	sources := []schemafile.Source{
		{URL: writeDocument(c, "a.dbml", "Enum public.mood {\n good\n}\n")},
		{URL: writeDocument(c, "b.dbml", "Enum app.mood {\n sad\n}\n")},
		{URL: writeDocument(c, "c.sql", "CREATE TYPE app.mood AS ENUM ('sad');")},
	}
	db, err := schemafile.LoadSources(t.Context(), sources, fidelityOptions("postgres"))
	c.Assert(err, qt.IsNil)
	c.Assert(db.Enums, qt.HasLen, 2)
	c.Assert(db.Enums, qt.ContentEquals, []schemamodel.Enum{
		{Schema: "public", Name: "mood", Values: []string{"good"}},
		{Schema: "app", Name: "mood", Values: []string{"sad"}},
	})
}

func TestLoadSourcesRefusesRepeatedSQLDeclarations(t *testing.T) {
	tests := []struct{ name, first, second, want string }{
		{"table", "CREATE TABLE t (a INTEGER);", "CREATE TABLE t (b INTEGER);", "table.*t"},
		{"index", "CREATE TABLE t (a INTEGER); CREATE INDEX i ON t(a);", "CREATE INDEX i ON t(a);", "index.*i"},
		{"view", "CREATE VIEW v AS SELECT 1;", "CREATE VIEW v AS SELECT 2;", "view.*v"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sources := []schemafile.Source{
				{URL: writeDocument(c, "a.sql", test.first)},
				{URL: writeDocument(c, "b.sql", test.second)},
			}
			db, err := schemafile.LoadSources(t.Context(), sources, fidelityOptions("sqlite"))
			c.Assert(err, qt.ErrorMatches, "(?s).*b[.]sql.*"+test.want+".*")
			c.Assert(db, qt.IsNil)
		})
	}
}

func TestLoadSourcesChecksDeclarationsAcrossImportAndDirectory(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	entry := writeImportTree(c, dir, "main.sql", "\ufeff-- atlas:import ./nested/first.sql\n")
	writeImportTree(c, dir, "nested/first.sql", "CREATE TABLE t (a INTEGER);")
	dirSource := writeSchemaDir(c, map[string]string{"again.sql": "CREATE TABLE t (b INTEGER);"})
	db, err := schemafile.LoadSources(t.Context(), []schemafile.Source{{Path: entry}, {Path: dirSource}}, fidelityOptions("sqlite"))
	c.Assert(err, qt.ErrorMatches, "(?s).*again[.]sql.*table.*t.*")
	c.Assert(db, qt.IsNil)
}

func TestLoadSourcesPreservesGuardAndDropBeforeRecreation(t *testing.T) {
	tests := []struct{ name, second, want string }{
		{"guard retains first table", "CREATE TABLE IF NOT EXISTS t (b INTEGER);", "a"},
		{"drop allows a new table", "DROP TABLE t; CREATE TABLE t (b INTEGER);", "b"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			entry := writeImportTree(c, dir, "main.sql", "-- atlas:import ./nested/first.sql\n")
			writeImportTree(c, dir, "nested/first.sql", "CREATE TABLE t (a INTEGER);")
			second := writeImportTree(c, dir, "next.sql", test.second)
			sources := []schemafile.Source{{Path: entry}, {Path: second}}
			db, err := schemafile.LoadSources(t.Context(), sources, fidelityOptions("sqlite"))
			c.Assert(err, qt.IsNil)
			c.Assert(fieldNames(db), qt.DeepEquals, []string{test.want})
		})
	}
}

func TestLoadSourcesPreservesViewAndIndexRecreation(t *testing.T) {
	c := qt.New(t)
	sources := []schemafile.Source{
		{URL: writeDocument(c, "a.sql", "CREATE TABLE t (a INTEGER, b INTEGER); CREATE INDEX i ON t(a); CREATE VIEW v AS SELECT a FROM t;")},
		{URL: writeDocument(c, "b.sql", "DROP VIEW v; CREATE VIEW v AS SELECT b FROM t; DROP INDEX i; CREATE INDEX i ON t(b);")},
	}

	db, err := schemafile.LoadSources(t.Context(), sources, fidelityOptions("sqlite"))

	c.Assert(err, qt.IsNil)
	c.Assert(db.Views, qt.HasLen, 1)
	c.Assert(db.Views[0].Body, qt.Contains, "SELECT b")
	c.Assert(db.Indexes, qt.HasLen, 1)
	c.Assert(db.Indexes[0].Fields, qt.DeepEquals, []string{"b"})
}
