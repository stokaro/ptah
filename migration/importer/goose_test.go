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

const gooseInitSQL = `-- +goose Up
-- +goose StatementBegin
CREATE TABLE users (id int);
-- +goose StatementEnd
CREATE INDEX idx_users ON users (id);

-- +goose Down
DROP INDEX idx_users;
DROP TABLE users;
`

const gooseUpOnlySQL = `-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY idx2 ON users (id);
`

func gooseFS() fstest.MapFS {
	return fstest.MapFS{
		"20230101_init.sql":    {Data: []byte(gooseInitSQL)},
		"20230102_up_only.sql": {Data: []byte(gooseUpOnlySQL)},
		"README.md":            {Data: []byte("# migrations")},
	}
}

func TestGooseDetectAndResolve(t *testing.T) {
	c := qt.New(t)

	parser, err := importer.DetectParser(gooseFS())
	c.Assert(err, qt.IsNil)
	c.Assert(parser.Name(), qt.Equals, "goose")

	byName, err := importer.ParserByName("goose")
	c.Assert(err, qt.IsNil)
	c.Assert(byName.Name(), qt.Equals, "goose")
}

func TestGooseParse(t *testing.T) {
	c := qt.New(t)
	parser, _ := importer.ParserByName("goose")

	migrations, err := parseMigrations(t, parser, gooseFS())
	c.Assert(err, qt.IsNil)
	normalized, err := importer.Normalize(migrations)
	c.Assert(err, qt.IsNil)
	c.Assert(normalized, qt.HasLen, 2)

	// Up section: StatementBegin/End markers stripped, both statements kept.
	c.Assert(normalized[0].Version, qt.Equals, int64(20230101))
	c.Assert(normalized[0].Name, qt.Equals, "init")
	c.Assert(normalized[0].UpSQL, qt.Contains, "CREATE TABLE users (id int);")
	c.Assert(normalized[0].UpSQL, qt.Contains, "CREATE INDEX idx_users ON users (id);")
	c.Assert(normalized[0].UpSQL, qt.Not(qt.Contains), "+goose")
	c.Assert(normalized[0].DownSQL, qt.Contains, "DROP TABLE users;")
	c.Assert(normalized[0].UpNoTransaction, qt.IsFalse)
	c.Assert(normalized[0].DownNoTransaction, qt.IsFalse)

	// Second migration: NO TRANSACTION becomes typed metadata, with no down section.
	c.Assert(normalized[1].Version, qt.Equals, int64(20230102))
	c.Assert(normalized[1].UpSQL, qt.Contains, "CREATE INDEX CONCURRENTLY idx2 ON users (id);")
	c.Assert(normalized[1].UpSQL, qt.Not(qt.Contains), "+goose")
	c.Assert(normalized[1].DownSQL, qt.Equals, "")
	c.Assert(normalized[1].UpNoTransaction, qt.IsTrue)
	c.Assert(normalized[1].DownNoTransaction, qt.IsTrue)
}

// TestGooseParseStatementBlockKeepsBodyVerbatim guards against a `-- +goose`
// line inside a StatementBegin/End block flipping the section mid-statement: the
// function body (including a `-- +goose Down` comment) must stay in the up
// section, and the real down section must start only at the top-level marker.
func TestGooseParseStatementBlockKeepsBodyVerbatim(t *testing.T) {
	c := qt.New(t)
	const sql = `-- +goose Up
-- +goose StatementBegin
CREATE FUNCTION f() RETURNS int AS $$
BEGIN
  -- +goose Down
  RETURN 1;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

-- +goose Down
DROP FUNCTION f();
`
	parser, _ := importer.ParserByName("goose")
	migrations, err := parseMigrations(t, parser, fstest.MapFS{"1_fn.sql": {Data: []byte(sql)}})
	c.Assert(err, qt.IsNil)
	c.Assert(migrations, qt.HasLen, 1)

	// The whole function body (with the internal -- +goose Down comment) stays up.
	c.Assert(migrations[0].UpSQL, qt.Contains, "CREATE FUNCTION f() RETURNS int AS $$")
	c.Assert(migrations[0].UpSQL, qt.Contains, "END;")
	c.Assert(migrations[0].UpSQL, qt.Contains, "$$ LANGUAGE plpgsql;")
	c.Assert(migrations[0].UpSQL, qt.Contains, "-- +goose Down") // the body comment is preserved verbatim
	// The real down is only the top-level statement.
	c.Assert(migrations[0].DownSQL, qt.Equals, "DROP FUNCTION f();")
	// The StatementBegin/End annotations themselves are stripped.
	c.Assert(migrations[0].UpSQL, qt.Not(qt.Contains), "StatementBegin")
	c.Assert(migrations[0].UpSQL, qt.Not(qt.Contains), "StatementEnd")
}

func TestGooseParseStatementBlockConsumesNoTransaction(t *testing.T) {
	c := qt.New(t)
	const sql = `-- +goose Up
-- +goose StatementBegin
CREATE FUNCTION f() RETURNS int AS $$
BEGIN
-- +goose NO TRANSACTION
  -- +goose NO TRANSACTION extra
  -- +goose Down
  RETURN 1;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

-- +goose Down
DROP FUNCTION f();
`
	const wantUp = `CREATE FUNCTION f() RETURNS int AS $$
BEGIN
  -- +goose NO TRANSACTION extra
  -- +goose Down
  RETURN 1;
END;
$$ LANGUAGE plpgsql;`

	parser, _ := importer.ParserByName("goose")
	migrations, err := parseMigrations(t, parser, fstest.MapFS{"1_fn.sql": {Data: []byte(sql)}})
	c.Assert(err, qt.IsNil)
	c.Assert(migrations, qt.HasLen, 1)
	// Goose's directive covers the file, so both directions carry it.
	c.Assert(migrations[0].UpNoTransaction, qt.IsTrue)
	c.Assert(migrations[0].DownNoTransaction, qt.IsTrue)
	c.Assert(migrations[0].UpSQL, qt.Equals, wantUp)
	c.Assert(migrations[0].DownSQL, qt.Equals, "DROP FUNCTION f();")

	out := t.TempDir()
	result, err := importer.Import(c.Context(), fstest.MapFS{"1_fn.sql": {Data: []byte(sql)}}, nil, out, importer.Options{})
	c.Assert(err, qt.IsNil)
	c.Assert(result.Files, qt.HasLen, 2)
	up, err := os.ReadFile(filepath.Join(out, "0000000001_fn.up.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(string(up), qt.Equals, "-- +ptah no_transaction\n"+wantUp+"\n")
	down, err := os.ReadFile(filepath.Join(out, "0000000001_fn.down.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(string(down), qt.Equals, "-- +ptah no_transaction\nDROP FUNCTION f();\n")
}

// TestGooseImport_SplitsAtTheAnnotationsOfGoose_HappyPath gives each line to
// the direction Goose runs it in, and ends each StatementBegin block as a
// statement of its own.
func TestGooseImport_SplitsAtTheAnnotationsOfGoose_HappyPath(t *testing.T) {
	const noTransaction = "-- +ptah no_transaction\n"
	tests := []struct {
		name     string
		source   string
		wantUp   string
		wantDown string
	}{
		{
			name:     "no blank after the dashes",
			source:   "--+goose Up\nCREATE TABLE t (id int);\n--+goose Down\nDROP TABLE t;\n",
			wantUp:   "CREATE TABLE t (id int);\n",
			wantDown: "DROP TABLE t;\n",
		},
		{
			name:     "another letter case and Windows line ends",
			source:   "-- +goose up\r\nCREATE TABLE t (id int);\r\n-- +goose DOWN\r\nDROP TABLE t;\r\n",
			wantUp:   "CREATE TABLE t (id int);\n",
			wantDown: "DROP TABLE t;\n",
		},
		{
			name:     "NO TRANSACTION in lower case",
			source:   "-- +goose Up\nCREATE TABLE t (id int);\n-- +goose no transaction \n-- +goose Down\nDROP TABLE t;\n",
			wantUp:   noTransaction + "CREATE TABLE t (id int);\n",
			wantDown: noTransaction + "DROP TABLE t;\n",
		},
		{
			name:     "a comment above Up",
			source:   "/* Adds t. */\n-- By hand.\n-- +goose Up\nCREATE TABLE t (id int);\n-- +goose Down\nDROP TABLE t;\n",
			wantUp:   "CREATE TABLE t (id int);\n",
			wantDown: "DROP TABLE t;\n",
		},
		{
			name: "blocks without a final semicolon",
			source: "-- +goose Up\n-- +goose StatementBegin\nCREATE TABLE a (id int)\n-- +goose StatementEnd\n" +
				"-- +goose StatementBegin\nCREATE TABLE b (id int) -- the second;\n-- +goose StatementEnd\nCREATE TABLE d (id int);\n" +
				"-- +goose Down\n-- +goose StatementBegin\nDROP TABLE a\n-- +goose StatementEnd\nDROP TABLE b;\n",
			wantUp:   "CREATE TABLE a (id int);\nCREATE TABLE b (id int) -- the second;\n;\nCREATE TABLE d (id int);\n",
			wantDown: "DROP TABLE a;\nDROP TABLE b;\n",
		},
		{
			// Goose drops a comment between statements before it looks for a
			// reference, and reads one inside a statement.
			name: "a reference in a comment of an ENVSUB section",
			source: "-- +goose Up\n-- +goose ENVSUB ON\n-- Rows of ${region}.\nCREATE TABLE t (id int);\n" +
				"-- +goose Down\nDROP TABLE t;\n",
			wantUp:   "-- Rows of ${region}.\nCREATE TABLE t (id int);\n",
			wantDown: "DROP TABLE t;\n",
		},
		{
			name: "a reference outside ENVSUB",
			source: "-- +goose Up\nINSERT INTO t VALUES ('${region}');\n-- +goose ENVSUB ON\nINSERT INTO t VALUES ('5 $', '\\${region}', '$$');\n" +
				"-- +goose ENVSUB OFF\nINSERT INTO t VALUES ('$region', '$$');\n-- +goose Down\nDELETE FROM t;\n",
			wantUp:   "INSERT INTO t VALUES ('${region}');\nINSERT INTO t VALUES ('5 $', '${region}', '$');\nINSERT INTO t VALUES ('$region', '$$');\n",
			wantDown: "DELETE FROM t;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			out := t.TempDir()
			_, err := importer.Import(c.Context(), fstest.MapFS{"1_t.sql": {Data: []byte(test.source)}},
				must.Must(importer.ParserByName("goose")), out, importer.Options{})
			c.Assert(err, qt.IsNil)
			up, err := os.ReadFile(filepath.Join(out, "0000000001_t.up.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(strings.ReplaceAll(string(up), "\r", ""), qt.Equals, test.wantUp)
			down, err := os.ReadFile(filepath.Join(out, "0000000001_t.down.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(strings.ReplaceAll(string(down), "\r", ""), qt.Equals, test.wantDown)
		})
	}
}

func TestGooseImport_SplitsAtTheAnnotationsOfGoose_FailurePath(t *testing.T) {
	const up = "-- +goose Up\nCREATE TABLE t (id int);\n"
	tests := []struct {
		name    string
		source  string
		wantErr string
	}{
		{
			name:    "a word after Down",
			source:  up + "-- +goose Down extra\nDROP TABLE t;\n",
			wantErr: `goose migration "1_t.sql" line 3: Goose has no annotation "-- \+goose Down extra"; .*`,
		},
		{
			name:    "a misspelled Down",
			source:  up + "-- +goose Dwon\nDROP TABLE t;\n",
			wantErr: `goose migration "1_t.sql" line 3: Goose has no annotation "-- \+goose Dwon"; .*`,
		},
		{
			name:    "a misspelled Up",
			source:  "-- +goose Upp\nCREATE TABLE t (id int);\n",
			wantErr: `goose migration "1_t.sql" line 1: Goose has no annotation "-- \+goose Upp"; .*`,
		},
		{
			name:    "an indented Down",
			source:  up + "  -- +goose Down\nDROP TABLE t;\n",
			wantErr: `goose migration "1_t.sql" line 3: Goose refuses the annotation "-- \+goose Down", because it is indented`,
		},
		{
			name:    "NO TRANSACTION with two blanks",
			source:  up + "-- +goose NO  TRANSACTION\n",
			wantErr: `goose migration "1_t.sql" line 3: Goose has no annotation "-- \+goose NO  TRANSACTION"; .*`,
		},
		{
			name:    "SQL above Up",
			source:  "CREATE TABLE a (id int);\n" + up,
			wantErr: `goose migration "1_t.sql" line 2: SQL stands above -- \+goose Up, .*`,
		},
		{
			name:    "two Up sections",
			source:  up + "-- +goose Up\nCREATE TABLE a (id int);\n",
			wantErr: `goose migration "1_t.sql" line 3: a Goose migration has one -- \+goose Up`,
		},
		{
			name:    "Down without Up",
			source:  "-- +goose Down\nDROP TABLE t;\n" + up,
			wantErr: `goose migration "1_t.sql" line 1: -- \+goose Down stands above -- \+goose Up`,
		},
		{
			name:    "a block above Up",
			source:  "-- +goose StatementBegin\nSELECT 1;\n-- +goose StatementEnd\n" + up,
			wantErr: `goose migration "1_t.sql" line 1: -- \+goose StatementBegin stands above -- \+goose Up`,
		},
		{
			name:    "a block that does not end",
			source:  "-- +goose Up\n-- +goose StatementBegin\nSELECT 1;\n",
			wantErr: `goose migration "1_t.sql" line 2: -- \+goose StatementBegin has no -- \+goose StatementEnd below it`,
		},
		{
			// The block would swallow the rollback up to the next StatementEnd.
			name: "a misspelled end of a block",
			source: "-- +goose Up\n-- +goose StatementBegin\nCREATE TABLE t (id int);\n-- +goose StatementEdn\n" +
				"-- +goose Down\n-- +goose StatementBegin\nDROP TABLE t;\n-- +goose StatementEnd\n",
			wantErr: `goose migration "1_t.sql" line 5: -- \+goose Down stands inside the -- \+goose StatementBegin block of line 2; .*`,
		},
		{
			name:    "two Down sections",
			source:  up + "-- +goose Down\nDROP TABLE t;\n-- +goose Down\nDROP TABLE a;\n",
			wantErr: `goose migration "1_t.sql" line 5: a Goose migration has one -- \+goose Down`,
		},
		{
			name:    "a Down behind a prefix in another letter case",
			source:  up + "-- +GOOSE DOWN\nDROP TABLE t;\n",
			wantErr: `goose migration "1_t.sql" line 3: Goose reads "-- \+GOOSE DOWN" as a comment, .*`,
		},
		{
			name:    "a byte order mark in front of Up",
			source:  "\ufeff" + up,
			wantErr: `goose migration "1_t.sql" line 1: the file starts with a byte order mark, .*`,
		},
		{
			name:    "a byte order mark in front of a comment",
			source:  "\ufeff-- By hand.\n" + up,
			wantErr: `goose migration "1_t.sql" line 1: the file starts with a byte order mark, .*`,
		},
		{
			name:    "an annotation and no Up",
			source:  "-- +goose NO TRANSACTION\nCREATE TABLE t (id int);\n",
			wantErr: `goose migration "1_t.sql" has no -- \+goose Up, .*`,
		},
		{
			name:    "an end without a block",
			source:  up + "-- +goose StatementEnd\n",
			wantErr: `goose migration "1_t.sql" line 3: -- \+goose StatementEnd has no -- \+goose StatementBegin above it`,
		},
		{
			name:    "a variable in an ENVSUB section",
			source:  "-- +goose ENVSUB ON\n-- +goose Up\nINSERT INTO t VALUES ('${region}');\n",
			wantErr: `goose migration "1_t.sql" line 3: Goose replaces \$\{region\} with a value from the environment, .*`,
		},
		{
			name: "a variable in a block of an ENVSUB section",
			source: "-- +goose Up\n-- +goose StatementBegin\n-- +goose ENVSUB ON\nSELECT\n-- $REGION\n1;\n" +
				"-- +goose StatementEnd\n",
			wantErr: `goose migration "1_t.sql" line 5: Goose replaces \$REGION with a value from the environment, .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			out := t.TempDir()
			_, err := importer.Import(c.Context(), fstest.MapFS{"1_t.sql": {Data: []byte(test.source)}},
				must.Must(importer.ParserByName("goose")), out, importer.Options{})
			c.Assert(err, qt.ErrorMatches, `parse goose source: `+test.wantErr)
			c.Assert(must.Must(os.ReadDir(out)), qt.HasLen, 0)
		})
	}
}

func TestGooseParseErrors(t *testing.T) {
	tests := []struct {
		name string
		fsys fstest.MapFS
		re   string
	}{
		{
			name: "go-based migration rejected",
			fsys: fstest.MapFS{
				"1_init.sql": {Data: []byte("-- +goose Up\nSELECT 1;")},
				"2_seed.go":  {Data: []byte("package migrations")},
			},
			re: `.*Go-based Goose migration.*not supported.*`,
		},
		{
			name: "no goose files",
			fsys: fstest.MapFS{"1_init.sql": {Data: []byte("CREATE TABLE t (id int);")}},
			re:   `.*no goose migration files.*`,
		},
		{
			name: "empty up section",
			fsys: fstest.MapFS{"1_init.sql": {Data: []byte("-- +goose Up\n-- +goose Down\nDROP TABLE t;")}},
			re:   `.*empty up section.*`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			parser, _ := importer.ParserByName("goose")
			_, err := parseMigrations(t, parser, tt.fsys)
			c.Assert(err, qt.ErrorMatches, tt.re)
		})
	}
}

// TestGooseAndGolangMigrateAreDistinguished proves auto-detect picks the right
// parser for each layout and does not treat one as the other.
func TestGooseAndGolangMigrateAreDistinguished(t *testing.T) {
	c := qt.New(t)

	goose, err := importer.DetectParser(gooseFS())
	c.Assert(err, qt.IsNil)
	c.Assert(goose.Name(), qt.Equals, "goose")

	glm, err := importer.DetectParser(golangMigrateFS())
	c.Assert(err, qt.IsNil)
	c.Assert(glm.Name(), qt.Equals, "golang-migrate")
}

func TestGooseImportEndToEnd(t *testing.T) {
	c := qt.New(t)
	out := t.TempDir()

	result, err := importer.Import(c.Context(), gooseFS(), nil, out, importer.Options{})
	c.Assert(err, qt.IsNil)
	// Two goose migrations -> two up + two down Ptah files.
	c.Assert(result.Files, qt.HasLen, 4)
	// 8-digit versions fit Ptah's 10-digit format, so they are preserved (padded).
	c.Assert(result.Files, qt.Contains, "0020230101_init.up.sql")
	c.Assert(result.Files, qt.Contains, "0020230101_init.down.sql")
	c.Assert(result.Remapped, qt.IsFalse)
	c.Assert(result.SumFile, qt.Equals, "ptah.sum")
	up, readErr := os.ReadFile(filepath.Join(out, "0020230102_up_only.up.sql"))
	c.Assert(readErr, qt.IsNil)
	c.Assert(string(up), qt.Equals,
		"-- +ptah no_transaction\nCREATE INDEX CONCURRENTLY idx2 ON users (id);\n")
	down, readErr := os.ReadFile(filepath.Join(out, "0020230102_up_only.down.sql"))
	c.Assert(readErr, qt.IsNil)
	c.Assert(string(down), qt.Equals,
		"-- +ptah no_transaction\n-- No rollback was provided by the source migration.\n")
}
