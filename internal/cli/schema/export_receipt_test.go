package schema_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// receiptSchema has a table, a column and an enum that a filter can leave out.
const receiptSchema = `CREATE TYPE mood AS ENUM ('happy', 'sad');
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);
CREATE TABLE posts (id INTEGER PRIMARY KEY, feeling mood, author_id INTEGER REFERENCES users(id));
`

// TestSchemaExportReceiptCountsWhatTheFileHolds reads the size of the file and
// not of the source, whatever left a part of the source out.
func TestSchemaExportReceiptCountsWhatTheFileHolds(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "openapi", args: []string{"--to", "openapi-v3"}, want: "Exported 2 table(s), 5 field(s), 1 enum(s)\n"},
		{name: "openapi, one table", args: []string{"--to", "openapi-v3", "--include-tables", "users"}, want: "Exported 1 table(s), 2 field(s), 0 enum(s)\n"},
		{name: "openapi, no field", args: []string{"--to", "openapi-v3", "--api-field-policy", "allowlist"}, want: "Exported 2 table(s), 0 field(s), 0 enum(s)\n"},
		{name: "graphql", args: []string{"--to", "graphql"}, want: "Exported 2 table(s), 5 field(s), 1 enum(s)\n"},
		{name: "graphql, one table", args: []string{"--to", "graphql", "--exclude-tables", "posts"}, want: "Exported 1 table(s), 2 field(s), 0 enum(s)\n"},
		{name: "graphql, no field", args: []string{"--to", "graphql", "--api-field-policy", "allowlist"}, want: "Exported 0 table(s), 0 field(s), 0 enum(s)\n"},
		{name: "markdown", args: []string{"--to", "markdown"}, want: "Exported 2 table(s), 5 field(s), 1 enum(s)\n"},
		{name: "markdown, one table", args: []string{"--to", "markdown", "--include-tables", "users"}, want: "Exported 1 table(s), 2 field(s), 1 enum(s)\n"},
		{name: "markdown, no table", args: []string{"--to", "markdown", "--include-tables", "nothing"}, want: "Exported 0 table(s), 0 field(s), 0 enum(s)\n"},
		{name: "html", args: []string{"--to", "html"}, want: "Exported 2 table(s), 5 field(s), 1 enum(s)\n"},
		{name: "html, one table", args: []string{"--to", "html", "--include-tables", "users"}, want: "Exported 1 table(s), 2 field(s), 1 enum(s)\n"},
		{name: "dbml", args: []string{"--to", "dbml"}, want: "Exported 2 table(s), 5 field(s), 1 enum(s)\n"},
		{name: "dbml, one table", args: []string{"--to", "dbml", "--include-tables", "users"}, want: "Exported 1 table(s), 2 field(s), 1 enum(s)\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path := writeSchemaSQL(c, receiptSchema)
			outPath := filepath.Join(filepath.Dir(path), "out.txt")

			stdout, stderr, err := runSchemaExport(append([]string{
				"--schema-file", path, "--dialect", "postgres", "--output", outPath,
			}, test.args...)...)

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
			c.Assert(stdout, qt.Contains, test.want)
			c.Assert(stdout, qt.Not(qt.Contains), "Found")
		})
	}
}
