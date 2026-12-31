//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestEmptyEnumIsRefusedWithoutAnEnumTypeE2E declares a column of an enum with no
// values in each source and gives it to engines that build an enum column from its
// values. Rendered, the column has the enum's name for a type: MySQL answers a
// syntax error once the plan runs, and SQLite takes the name and keeps no values.
// PostgreSQL, the control, creates the type.
func TestEmptyEnumIsRefusedWithoutAnEnumTypeE2E(t *testing.T) {
	sources := []struct{ name, file, flag, text string }{
		{name: "HCL", file: "schema.hcl", flag: "--schema-file", text: "schema \"main\" {}\nenum \"status\" {\n  schema = schema.main\n  values = []\n}\n" +
			"table \"t\" {\n  schema = schema.main\n  column \"id\" {\n    type = int\n  }\n  column \"status\" {\n    type = enum.status\n  }\n  primary_key {\n    columns = [column.id]\n  }\n}\n"},
		{name: "YAML", file: "schema.yaml", flag: "--schema-file", text: "enums:\n  status:\n    values: []\ntables:\n  t:\n    columns:\n" +
			"      id: {type: INTEGER, primary: true}\n      status: {type: status, not_null: true}\n"},
		{name: "Go", file: "models.go", flag: "--root-dir", text: "package models\n\n//ptah:schema:enum name=\"status\" values=\"\"\ntype Enums struct{}\n\n" +
			"//ptah:schema:table name=\"t\"\ntype T struct {\n\t//ptah:schema:field name=\"id\" type=\"INTEGER\" primary=\"true\"\n\tID int\n" +
			"\t//ptah:schema:field name=\"status\" type=\"status\" not_null=\"true\"\n\tStatus string\n}\n"},
	}
	for _, source := range sources {
		t.Run(source.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			file := filepath.Join(dir, source.file)
			c.Assert(os.WriteFile(file, []byte(source.text), 0o600), qt.IsNil)
			from := map[string]string{"--schema-file": file, "--root-dir": dir}[source.flag]
			database := "sqlite://" + filepath.ToSlash(filepath.Join(c.TempDir(), "x.db"))

			for _, dialect := range []string{"mysql", "mariadb", "clickhouse", "sqlite", "sqlserver", "oracle"} {
				rendered, err := runPtahNativeOutcome("schema", "render", "--dialect", dialect, source.flag, from)
				c.Assert(err, qt.ErrorMatches, `(?s).*column "status" of table "(main\.)?t" has the type of enum "(main\.)?status", which declares no values, and `+dialect+` has no enum type.*`,
					qt.Commentf("%s", rendered))
			}
			applied, err := runPtahNativeOutcome("schema", "apply", "--db-url", database, source.flag, from, "--auto-approve")
			c.Assert(err, qt.ErrorMatches, `(?s).*which declares no values, and sqlite has no enum type.*`, qt.Commentf("%s", applied))
			c.Assert(readStrings(c, database, "SELECT name FROM sqlite_master WHERE type = 'table'"), qt.HasLen, 0)
			control, err := runPtahNativeOutcome("schema", "render", "--dialect", "postgres", source.flag, from)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", control))
			c.Assert(control, qt.Matches, `(?s).*CREATE TYPE ("main"\.)?"status" AS ENUM \(\);.*`)
		})
	}
}
