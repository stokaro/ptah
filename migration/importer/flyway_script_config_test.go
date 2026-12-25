package importer_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/importer"
)

// The script configuration beside a migration changes how Flyway ran that file
// alone. The result was compared with a run of Flyway 13.15.0.
func TestFlywayScriptConfig_HappyPath(t *testing.T) {
	c := qt.New(t)
	const literal = "INSERT INTO t VALUES ('${region}');"
	files := fstest.MapFS{
		"V1__t.sql":               {Data: []byte("CREATE TABLE t (name text);")},
		"V2__text.sql":            {Data: []byte(literal)},
		"V2__text.sql.conf":       {Data: []byte("placeholderReplacement=false\n")},
		"V3__index.sql":           {Data: []byte("CREATE INDEX CONCURRENTLY i ON t (name);")},
		"V3__index.sql.conf":      {Data: []byte("executeInTransaction=false\n")},
		"U3__index.sql":           {Data: []byte("DROP INDEX i;")},
		"views/R__view.sql":       {Data: []byte("CREATE VIEW v AS SELECT '${x}' AS c;")},
		"views/R__view.sql.conf":  {Data: []byte("placeholderReplacement=false\nexecuteInTransaction=false\n")},
		"views/R__other.sql.conf": {Data: []byte("placeholderReplacement=false\n")},
	}

	parsed, err := parseFlyway(c, files)

	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Migrations, qt.DeepEquals, []importer.SourceMigration{
		{Version: 1, Name: "t", UpSQL: "CREATE TABLE t (name text);"},
		{Version: 2, Name: "text", UpSQL: literal},
		{Version: 3, Name: "index", UpSQL: "CREATE INDEX CONCURRENTLY i ON t (name);", DownSQL: "DROP INDEX i;", UpNoTransaction: true},
		{Name: "view", UpSQL: "CREATE VIEW v AS SELECT '${x}' AS c;", Repeatable: true, UpNoTransaction: true},
	})
	parser, err := importer.ParserByName("flyway")
	c.Assert(err, qt.IsNil)
	declined, err := importer.AccountForSource(files, parser, parsed)
	c.Assert(err, qt.IsNil)
	c.Assert(declined, qt.HasLen, 1)
	c.Assert(declined[0].Path, qt.Equals, "views/R__other.sql.conf")
}

func TestFlywayScriptConfig_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		files   fstest.MapFS
		wantErr string
	}{{
		name: "it configures one file",
		files: fstest.MapFS{
			"V1__a.sql":      {Data: []byte("SELECT '${x}';")},
			"V1__a.sql.conf": {Data: []byte("placeholderReplacement=false\n")},
			"V2__b.sql":      {Data: []byte("SELECT '${x}';")},
		},
		wantErr: `flyway migration "V2__b\.sql" uses the placeholder \$\{x\}; .*`,
	}, {
		name: "a condition Ptah cannot evaluate",
		files: fstest.MapFS{
			"V1__a.sql":      {Data: []byte("SELECT 1;")},
			"V1__a.sql.conf": {Data: []byte("shouldExecute=false\n")},
		},
		wantErr: `Flyway script configuration "V1__a\.sql\.conf": shouldExecute is "false", so Flyway can leave the migration out; .*`,
	}}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			parsed, err := parseFlyway(c, test.files)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(parsed, qt.IsNil)
		})
	}
}

// Flyway and golang-migrate run a file whose extension is in capitals.
func TestParse_ReadsAnExtensionInCapitals(t *testing.T) {
	tests := []struct {
		format string
		files  fstest.MapFS
	}{
		{format: "flyway", files: fstest.MapFS{
			"V1__a.SQL": {Data: []byte("CREATE TABLE a (id int);")},
			"U1__a.Sql": {Data: []byte("DROP TABLE a;")},
		}},
		{format: "golang-migrate", files: fstest.MapFS{
			"1_a.up.SQL":   {Data: []byte("CREATE TABLE a (id int);")},
			"1_a.down.Sql": {Data: []byte("DROP TABLE a;")},
		}},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			parser, err := importer.ParserByName(test.format)
			c.Assert(err, qt.IsNil)

			parsed, err := parser.Parse(c.Context(), test.files)

			c.Assert(err, qt.IsNil)
			c.Assert(parsed.Migrations, qt.DeepEquals, []importer.SourceMigration{
				{Version: 1, Name: "a", UpSQL: "CREATE TABLE a (id int);", DownSQL: "DROP TABLE a;"},
			})
		})
	}
}
