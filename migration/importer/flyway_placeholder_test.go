package importer_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/importer"
)

// parseFlyway parses files as a Flyway project that leaves placeholder
// replacement on, which is Flyway's default.
func parseFlyway(c *qt.C, files fstest.MapFS) (*importer.ParseResult, error) {
	c.Helper()
	parser, err := importer.ParserByName("flyway")
	c.Assert(err, qt.IsNil)
	return parser.Parse(c.Context(), files)
}

// Flyway takes the value of a placeholder from its configuration, so a file that
// holds one does not say what ran. Every kind of file is read the same way, and
// Flyway replaces a placeholder wherever it stands.
func TestFlywayPlaceholder_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		file    string
		sql     string
		wantErr string
	}{
		{
			name:    "in a string",
			file:    "V1__t.sql",
			sql:     "INSERT INTO t VALUES ('${region}');",
			wantErr: `flyway migration "V1__t.sql" uses the placeholder \$\{region\}; Flyway replaces it .*--flyway-no-placeholders.*`,
		},
		{
			name:    "in a statement, twice and with a second name",
			file:    "V1__t.sql",
			sql:     "CREATE TABLE ${schema}.t (id int);\nCREATE INDEX i ON ${schema}.t (${column});",
			wantErr: `flyway migration "V1__t.sql" uses the placeholder \$\{schema\}, \$\{column\}; .*`,
		},
		{
			name:    "in a comment",
			file:    "V1__t.sql",
			sql:     "-- runs in ${region}\nCREATE TABLE t (id int);",
			wantErr: `flyway migration "V1__t.sql" uses the placeholder \$\{region\}; .*`,
		},
		{
			name:    "one that Flyway defines itself",
			file:    "V1__t.sql",
			sql:     "INSERT INTO t VALUES ('${flyway:filename}');",
			wantErr: `flyway migration "V1__t.sql" uses the placeholder \$\{flyway:filename\}; .*`,
		},
		{
			name:    "with no closing brace",
			file:    "V1__t.sql",
			sql:     "INSERT INTO t VALUES ('${region');",
			wantErr: `flyway migration "V1__t.sql" uses the placeholder \$\{; .*`,
		},
		{
			name:    "in an undo migration",
			file:    "U1__t.sql",
			sql:     "DROP TABLE ${schema}.t;",
			wantErr: `flyway migration "U1__t.sql" uses the placeholder \$\{schema\}; .*`,
		},
		{
			name:    "in a repeatable migration below the top level",
			file:    "views/R__v.sql",
			sql:     "CREATE VIEW ${schema}.v AS SELECT 1;",
			wantErr: `flyway migration "views/R__v.sql" uses the placeholder \$\{schema\}; .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			parsed, err := parseFlyway(c, fstest.MapFS{test.file: {Data: []byte(test.sql)}})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(parsed, qt.IsNil)
		})
	}
}

// A dollar sign or a brace on its own is not a placeholder.
func TestFlywayPlaceholder_HappyPath(t *testing.T) {
	c := qt.New(t)
	const sql = "INSERT INTO t VALUES ('$region {x} $$');"

	parsed, err := parseFlyway(c, fstest.MapFS{"V1__t.sql": {Data: []byte(sql)}})

	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Migrations[0].UpSQL, qt.Equals, sql)
}

// With placeholder replacement off, `${name}` is the text the database got.
func TestWithoutFlywayPlaceholders_HappyPath(t *testing.T) {
	c := qt.New(t)
	const sql = "INSERT INTO t VALUES ('${region}');"
	flyway, err := importer.ParserByName("flyway")
	c.Assert(err, qt.IsNil)

	parser, err := importer.WithoutFlywayPlaceholders(flyway)
	c.Assert(err, qt.IsNil)
	parsed, err := parser.Parse(c.Context(), fstest.MapFS{"V1__t.sql": {Data: []byte(sql)}})

	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Migrations[0].UpSQL, qt.Equals, sql)
}

func TestWithoutFlywayPlaceholders_FailurePath(t *testing.T) {
	t.Run("another source tool", func(t *testing.T) {
		c := qt.New(t)
		goose, err := importer.ParserByName("goose")
		c.Assert(err, qt.IsNil)

		parser, err := importer.WithoutFlywayPlaceholders(goose)

		c.Assert(err, qt.ErrorMatches, `Flyway placeholders apply only to a Flyway source, not to goose`)
		c.Assert(parser, qt.IsNil)
	})
	t.Run("no source tool", func(t *testing.T) {
		c := qt.New(t)

		parser, err := importer.WithoutFlywayPlaceholders(nil)

		c.Assert(err, qt.ErrorMatches, `Flyway placeholders need a source tool: choose or detect the parser first`)
		c.Assert(parser, qt.IsNil)
	})
}
