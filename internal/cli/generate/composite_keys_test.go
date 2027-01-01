package generate_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

// The sources that declare the table t with the columns id and a, one per
// format, and the table r a foreign key of t references.
const (
	tableInYAML = "tables:\n  t:\n    columns:\n      id: {type: INTEGER}\n      a: {type: INTEGER}\n"
	tableInSQL  = "CREATE TABLE t (id INTEGER, a INTEGER);\n"
	tableInGo   = `package m

//ptah:schema:table name="t"
type T struct {
	//ptah:schema:field name="id" type="INTEGER"
	ID int
	//ptah:schema:field name="a" type="INTEGER"
	A int
}
`
	referenced = "  r:\n    primary_key: [id]\n    columns:\n      id: {type: INTEGER, not_null: true}\n"
)

// writeSource writes content to a file name of a directory of its own and
// returns the file.
func writeSource(c *qt.C, name, content string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), name)
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	return path
}

// tableSources are the flags of each source that declares t.
func tableSources(c *qt.C) map[string][]string {
	c.Helper()
	return map[string][]string{
		"YAML": {"--schema-file", writeSource(c, "table.yaml", tableInYAML)},
		"SQL":  {"--schema-file", writeSource(c, "table.sql", tableInSQL)},
		"Go":   {"--root-dir", filepath.Dir(writeSource(c, "table.go", tableInGo))},
	}
}

// TestGenerateCommand_AKeyForATableOfAnotherSource_HappyPath renders a table
// one source declares with a key another YAML file adds to it. The file
// declares none of the key's columns, or only some.
func TestGenerateCommand_AKeyForATableOfAnotherSource_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		keys string
		want string
	}{
		{name: "a UNIQUE", keys: "tables:\n  t:\n    constraints:\n      u: {type: UNIQUE, columns: [a]}\n",
			want: `CONSTRAINT "u" UNIQUE ("a")`},
		{name: "a PRIMARY KEY constraint", keys: "tables:\n  t:\n    constraints:\n      p: {type: PRIMARY KEY, columns: [id, a]}\n",
			want: `CONSTRAINT "p" PRIMARY KEY ("id", "a")`},
		{name: "a foreign key", keys: "tables:\n" + referenced + "  t:\n    constraints:\n      f: {type: FOREIGN KEY, columns: [a], foreign_table: r, foreign_columns: [id]}\n",
			want: `CONSTRAINT "f" FOREIGN KEY ("a") REFERENCES "r" ("id")`},
		{name: "a top-level constraint", keys: "constraints:\n  u: {table: t, type: UNIQUE, columns: [a]}\n",
			want: `CONSTRAINT "u" UNIQUE ("a")`},
		{name: "a UNIQUE beside one of its columns", keys: "tables:\n  t:\n    columns:\n      id: {type: INTEGER}\n    constraints:\n      u: {type: UNIQUE, columns: [id, a]}\n",
			want: `CONSTRAINT "u" UNIQUE ("id", "a")`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			keys := []string{"--schema-file", writeSource(c, "keys.yaml", test.keys)}
			for source, table := range tableSources(c) {
				for _, args := range [][]string{slices.Concat(table, keys), slices.Concat(keys, table)} {
					stdout, stderr, err := renderFixture(c, slices.Concat(args, []string{"--dialect", "sqlite"})...)

					comment := qt.Commentf("%s: %v\n%s", source, args, stderr)
					c.Assert(err, qt.IsNil, comment)
					c.Assert(stdout, qt.Contains, test.want, comment)
				}
			}
		})
	}
}

// TestGenerateCommand_AKeyOverAColumnNoSourceDeclares_FailurePath refuses a key
// that names a column the merged schema does not hold, before any statement is
// written.
func TestGenerateCommand_AKeyOverAColumnNoSourceDeclares_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		keys    string
		wantErr string
	}{
		{name: "a UNIQUE", keys: "tables:\n  t:\n    constraints:\n      u: {type: UNIQUE, columns: [a, nosuch]}\n",
			wantErr: `error rendering sqlite schema: sqlite: unique "u": names column "nosuch", which table "t" does not declare`},
		{name: "a PRIMARY KEY constraint", keys: "tables:\n  t:\n    constraints:\n      p: {type: PRIMARY KEY, columns: [nosuch]}\n",
			wantErr: `error rendering sqlite schema: sqlite: primary key "p": names column "nosuch", which table "t" does not declare`},
		{name: "a foreign key", keys: "tables:\n" + referenced + "  t:\n    constraints:\n      f: {type: FOREIGN KEY, columns: [nosuch], foreign_table: r, foreign_columns: [id]}\n",
			wantErr: `error rendering sqlite schema: invalid foreign key: table "t" has no local foreign-key column "nosuch"`},
		{name: "a top-level constraint", keys: "constraints:\n  u: {table: t, type: UNIQUE, columns: [nosuch]}\n",
			wantErr: `error rendering sqlite schema: sqlite: unique "u": names column "nosuch", which table "t" does not declare`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			keys := writeSource(c, "keys.yaml", test.keys)
			for source, table := range tableSources(c) {
				stdout, _, err := renderFixture(c, slices.Concat(table, []string{"--schema-file", keys, "--dialect", "sqlite"})...)

				comment := qt.Commentf("%s", source)
				c.Assert(err, qt.IsNotNil, comment)
				c.Assert(err.Error(), qt.Equals, test.wantErr, comment)
				c.Assert(stdout, qt.Equals, "", comment)
			}
		})
	}
}

// TestGenerateCommand_APrimaryKeyOverAnUnknownColumn_FailurePath refuses a table
// entry's own primary key. Rendered, `primary_key: [nosuch]` leaves the table
// without a key.
func TestGenerateCommand_APrimaryKeyOverAnUnknownColumn_FailurePath(t *testing.T) {
	const columns = "    columns:\n      Id: {type: INTEGER}\n      ID: {type: INTEGER}\n      a: {type: TEXT}\n"
	tests := []struct {
		name       string
		primaryKey string
		column     string
	}{
		{name: "an unknown name", primaryKey: "[nosuch]", column: "nosuch"},
		{name: "a name with a space", primaryKey: `["a "]`, column: "a "},
		{name: "an expression", primaryKey: `["lower(a)"]`, column: "lower(a)"},
		{name: "one of two names", primaryKey: "a, nosuch", column: "nosuch"},
		{name: "a name that differs from two columns in case", primaryKey: "[id]", column: "id"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			file := writeSource(c, "schema.yaml", "tables:\n  t:\n    primary_key: "+test.primaryKey+"\n"+columns)

			stdout, _, err := renderFixture(c, "--schema-file", file, "--dialect", "postgres")

			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Equals,
				`error rendering postgres schema: postgres: primary key: names column "`+test.column+`", which table "t" does not declare`)
			c.Assert(stdout, qt.Equals, "")
		})
	}
}
