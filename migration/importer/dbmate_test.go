package importer_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/migration/importer"
)

func dbmateFS() fstest.MapFS {
	return fstest.MapFS{
		"20240101120000_create_users.sql": {Data: []byte(
			"-- migrate:up transaction:false\nCREATE TABLE users (id INTEGER PRIMARY KEY);\n\n-- migrate:down\nDROP TABLE users;\n",
		)},
		"20240102120000_create_orders.sql": {Data: []byte(
			"--migrate:up\nCREATE TABLE orders (id INTEGER PRIMARY KEY);\n",
		)},
		"README.md": {Data: []byte("# migrations\n")},
	}
}

func TestDbmateParserDetectAndParse(t *testing.T) {
	c := qt.New(t)
	fsys := dbmateFS()

	parser, err := importer.DetectParser(fsys)
	c.Assert(err, qt.IsNil)
	c.Assert(parser.Name(), qt.Equals, "dbmate")

	migrations, err := parseMigrations(t, parser, fsys)
	c.Assert(err, qt.IsNil)
	c.Assert(migrations, qt.HasLen, 2)

	c.Assert(migrations[0].Version, qt.Equals, int64(20240101120000))
	c.Assert(migrations[0].Name, qt.Equals, "create_users")
	// Directive lines (including trailing options) never leak into the SQL.
	c.Assert(migrations[0].UpSQL, qt.Equals, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	c.Assert(migrations[0].DownSQL, qt.Equals, "DROP TABLE users;")

	// A directive without a blank after the dashes and a missing down section are
	// valid.
	c.Assert(migrations[1].UpSQL, qt.Equals, "CREATE TABLE orders (id INTEGER PRIMARY KEY);")
	c.Assert(migrations[1].DownSQL, qt.Equals, "")
}

func TestDbmateParserRejectsEmptyUpSection(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"1_empty.sql": {Data: []byte("-- migrate:up\n\n-- migrate:down\nDROP TABLE t;\n")},
	}

	parser, err := importer.ParserByName("dbmate")
	c.Assert(err, qt.IsNil)
	_, err = parseMigrations(t, parser, fsys)
	c.Assert(err, qt.ErrorMatches, `dbmate migration "1_empty.sql" has an empty up section`)
}

// TestDbmateImport_SplitsAtTheDirectivesOfDbmate_HappyPath gives each line to
// the direction dbmate runs it in. A directive read as a comment puts the
// rollback at the end of the up file, and a comment read as a directive drops
// the SQL under it.
func TestDbmateImport_SplitsAtTheDirectivesOfDbmate_HappyPath(t *testing.T) {
	const note = "-- No rollback was provided by the source migration.\n"
	tests := []struct {
		name     string
		source   string
		wantUp   string
		wantDown string
	}{
		{
			name:     "no blank after the dashes",
			source:   "--migrate:up\nCREATE TABLE t (id int);\n\n--migrate:down\nDROP TABLE t;\n",
			wantUp:   "CREATE TABLE t (id int);\n",
			wantDown: "DROP TABLE t;\n",
		},
		{
			name:     "several blanks after the dashes",
			source:   "-- \t migrate:up\nCREATE TABLE t (id int);\n--  migrate:down\nDROP TABLE t;\n",
			wantUp:   "CREATE TABLE t (id int);\n",
			wantDown: "DROP TABLE t;\n",
		},
		{
			name:     "a word after the directive",
			source:   "-- migrate:up\nCREATE TABLE t (id int);\n-- migrate:down extra\nDROP TABLE t;\n",
			wantUp:   "CREATE TABLE t (id int);\n",
			wantDown: "DROP TABLE t;\n",
		},
		{
			name: "a comment that starts with migrate:",
			source: "-- migrate:up\nCREATE TABLE b (id int);\n-- migrate: copy the rows\nINSERT INTO b SELECT id FROM a;\n" +
				"-- migrate:down\nDROP TABLE b;\n",
			wantUp:   "CREATE TABLE b (id int);\n-- migrate: copy the rows\nINSERT INTO b SELECT id FROM a;\n",
			wantDown: "DROP TABLE b;\n",
		},
		{
			name:     "a comment above the first directive",
			source:   "-- Adds t.\n\n-- migrate:up\nCREATE TABLE t (id int);\n",
			wantUp:   "CREATE TABLE t (id int);\n",
			wantDown: note,
		},
		{
			name:     "a byte order mark",
			source:   "\ufeff-- migrate:up\nCREATE TABLE t (id int);\n",
			wantUp:   "CREATE TABLE t (id int);\n",
			wantDown: note,
		},
		{
			// dbmate rolls the last pair back first.
			name: "two pairs of sections",
			source: "-- migrate:up\nCREATE TABLE a (id int)\n-- migrate:down\nDROP TABLE a\n" +
				"-- migrate:up\nCREATE TABLE b (id int);\n-- migrate:down\nDROP TABLE b\n",
			wantUp:   "CREATE TABLE a (id int);\n\nCREATE TABLE b (id int);\n",
			wantDown: "DROP TABLE b;\n\nDROP TABLE a\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			out := t.TempDir()
			_, err := importer.Import(c.Context(), fstest.MapFS{"1_t.sql": {Data: []byte(test.source)}},
				must.Must(importer.ParserByName("dbmate")), out, importer.Options{})
			c.Assert(err, qt.IsNil)
			up, err := os.ReadFile(filepath.Join(out, "0000000001_t.up.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(string(up), qt.Equals, test.wantUp)
			down, err := os.ReadFile(filepath.Join(out, "0000000001_t.down.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(string(down), qt.Equals, test.wantDown)
		})
	}
}

func TestDbmateImport_SplitsAtTheDirectivesOfDbmate_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		source  string
		wantErr string
	}{
		{
			name:    "SQL above the first directive",
			source:  "CREATE TABLE a (id int);\n-- migrate:up\nCREATE TABLE t (id int);\n",
			wantErr: `dbmate migration "1_t.sql" line 2: SQL stands above the first "-- migrate:up", and dbmate refuses such a file`,
		},
		{
			name:    "a directive in upper case",
			source:  "-- migrate:up\nCREATE TABLE t (id int);\n-- MIGRATE:DOWN\nDROP TABLE t;\n",
			wantErr: `dbmate migration "1_t.sql" line 3: dbmate reads "-- MIGRATE:DOWN" as a comment, .*; write "-- migrate:down"`,
		},
		{
			name:    "an indented directive with an option",
			source:  "-- migrate:up\nCREATE TABLE t (id int);\n  -- migrate:down transaction:false\nDROP TABLE t;\n",
			wantErr: `dbmate migration "1_t.sql" line 3: dbmate reads "  -- migrate:down transaction:false" as a comment, .*`,
		},
		{
			name:    "a blank before the direction",
			source:  "-- migrate:up\nCREATE TABLE t (id int);\n-- migrate: down\nDROP TABLE t;\n",
			wantErr: `dbmate migration "1_t.sql" line 3: dbmate reads "-- migrate: down" as a comment, .*`,
		},
		{
			name:    "a semicolon after the down directive",
			source:  "-- migrate:up\nCREATE TABLE t (id int);\n-- migrate:down;\nDROP TABLE t;\n",
			wantErr: `dbmate migration "1_t.sql" line 3: dbmate has no directive "-- migrate:down;", .*`,
		},
		{
			name:    "a misspelled down directive",
			source:  "-- migrate:up\nCREATE TABLE t (id int);\n-- migrate:dwon\nDROP TABLE t;\n",
			wantErr: `dbmate migration "1_t.sql" line 3: dbmate has no directive "-- migrate:dwon", .*`,
		},
		{
			name:    "a directive of another name",
			source:  "-- migrate:up\nCREATE TABLE t (id int);\n-- migrate:rollback\nDROP TABLE t;\n",
			wantErr: `dbmate migration "1_t.sql" line 3: dbmate has no directive "-- migrate:rollback", .*`,
		},
		{
			name:    "the down section first",
			source:  "-- migrate:down\nDROP TABLE t;\n-- migrate:up\nCREATE TABLE t (id int);\n",
			wantErr: `dbmate migration "1_t.sql" line 1: "-- migrate:down" does not follow "-- migrate:up", and dbmate refuses such a file`,
		},
		{
			name:    "two up sections in a row",
			source:  "-- migrate:up\nCREATE TABLE a (id int);\n-- migrate:up\nCREATE TABLE b (id int);\n-- migrate:down\nDROP TABLE b;\n",
			wantErr: `dbmate migration "1_t.sql" line 3: "-- migrate:up" does not follow "-- migrate:down", and dbmate refuses such a file`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			out := t.TempDir()
			_, err := importer.Import(c.Context(), fstest.MapFS{"1_t.sql": {Data: []byte(test.source)}},
				must.Must(importer.ParserByName("dbmate")), out, importer.Options{})
			c.Assert(err, qt.ErrorMatches, `parse dbmate source: `+test.wantErr)
			c.Assert(must.Must(os.ReadDir(out)), qt.HasLen, 0)
		})
	}
}

func TestDbmateParserIgnoresFilesWithoutUpDirective(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"1_something.sql": {Data: []byte("CREATE TABLE t (id int);\n")},
	}

	parser, err := importer.ParserByName("dbmate")
	c.Assert(err, qt.IsNil)
	_, err = parseMigrations(t, parser, fsys)
	c.Assert(err, qt.ErrorMatches, `no dbmate migration files \(<version>_<name>\.sql with -- migrate:up\) found`)
}

func TestDbmateImportWritesPtahLayout(t *testing.T) {
	c := qt.New(t)
	outDir := t.TempDir()

	result, err := importer.Import(c.Context(), dbmateFS(), nil, outDir, importer.Options{})
	c.Assert(err, qt.IsNil)
	c.Assert(result.Files, qt.Contains, "0000000001_v20240101120000_create_users.up.sql")
	c.Assert(result.Files, qt.Contains, "0000000001_v20240101120000_create_users.down.sql")
}

func TestSupportedToolsIncludeDbmate(t *testing.T) {
	c := qt.New(t)
	c.Assert(importer.SupportedTools(), qt.Contains, "dbmate")
}

// `transaction:false` is how a dbmate author says a statement cannot run
// inside a transaction, which is what CREATE INDEX CONCURRENTLY requires. The
// option is dropped from the executable SQL, correctly, and what it meant has
// to survive that: a converted migration that lost it runs inside a
// transaction and fails on a server that refuses it there.
//
// dbmate scopes the option to one direction and so does Ptah, so each row says
// what each direction should carry. The asymmetric rows are the ones that
// matter: widening one direction's option to both would take the transaction
// away from a direction that never asked for that.
func TestDbmateImportKeepsTransactionFalse(t *testing.T) {
	const pair = "\nCREATE TABLE a (id int);\n-- migrate:down transaction:false\nDROP TABLE a;\n-- migrate:up"
	tests := []struct {
		name     string
		up       string
		down     string
		wantUp   bool
		wantDown bool
	}{
		{name: "both directions", up: "-- migrate:up transaction:false", down: "-- migrate:down transaction:false", wantUp: true, wantDown: true},
		{name: "up only", up: "-- migrate:up transaction:false", down: "-- migrate:down", wantUp: true, wantDown: false},
		{name: "down only", up: "-- migrate:up", down: "-- migrate:down transaction:false", wantUp: false, wantDown: true},
		{name: "neither", up: "-- migrate:up", down: "-- migrate:down", wantUp: false, wantDown: false},
		{name: "the first of two pairs", up: "-- migrate:up transaction:false" + pair, down: "-- migrate:down", wantUp: true, wantDown: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			source := test.up + "\nCREATE UNIQUE INDEX i ON users (email);\n" +
				test.down + "\nDROP INDEX i;\n"
			outDir := t.TempDir()
			_, err := importer.Import(c.Context(),
				fstest.MapFS{"20240215093000_index.sql": {Data: []byte(source)}}, nil, outDir, importer.Options{})
			c.Assert(err, qt.IsNil)

			for _, direction := range []struct {
				name string
				want bool
			}{{name: "up", want: test.wantUp}, {name: "down", want: test.wantDown}} {
				body, err := os.ReadFile(filepath.Join(outDir,
					"0000000001_v20240215093000_index."+direction.name+".sql"))
				c.Assert(err, qt.IsNil)
				c.Assert(strings.Contains(string(body), "-- +ptah no_transaction"), qt.Equals, direction.want,
					qt.Commentf("%s direction, body %q", direction.name, string(body)))
			}
		})
	}
}
