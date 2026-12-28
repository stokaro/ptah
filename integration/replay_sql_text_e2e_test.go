//go:build integration

package integration_test

import (
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// sqlTextTables are the table, and the extensions of the functions that run
// SQL text, that the histories below read.
const sqlTextTables = "CREATE EXTENSION tablefunc;\n" +
	"CREATE EXTENSION xml2;\n" +
	"CREATE TABLE docs (id int, doc text, parent int);\n" +
	"INSERT INTO docs VALUES (1, '<a>x</a>', 0);\n"

// harmlessSQLTexts are calls of functions that run SQL text whose text the
// guard reads and accepts.
const harmlessSQLTexts = sqlTextTables +
	"CREATE VIEW words AS SELECT * FROM ts_stat('SELECT to_tsvector(doc) FROM docs');\n" +
	"SELECT query_to_xml('SELECT id FROM docs', true, false, '');\n" +
	"SELECT * FROM crosstab('SELECT doc, id::text, id FROM docs ORDER BY 1, 2') AS c(name text, total int);\n" +
	"SELECT * FROM connectby('docs', 'id', 'parent', '0', 1) AS c(key int, parent int, level int);\n" +
	"SELECT * FROM xpath_table('id', 'doc', 'docs', '/a', 'id > 0') AS x(id int, a text);\n"

// sqlTextEscapes are histories whose SQL text does what the guard refuses a
// statement for, with the refusal and a query counting what the history would
// leave behind. Each %[1]s is a role name.
var sqlTextEscapes = []struct {
	name, body, wantErr, left string
}{
	{
		name:    "query_to_xml sets the search path",
		body:    "SELECT query_to_xml('select set_config(''search_path'',''pg_catalog'',false)', true, false, '');\nCREATE DOMAIN %[1]s AS int;\n",
		wantErr: `rejects cluster control function in the SQL that function "query_to_xml" runs because`,
		left:    "SELECT count(*) FROM pg_catalog.pg_type WHERE typname = $1",
	},
	{
		name:    "ts_stat creates a large object",
		body:    "SELECT * FROM ts_stat('select to_tsvector(lo_create(911001)::text) /* %[1]s */');\n",
		wantErr: `rejects large object operation in the SQL that function "ts_stat" runs because`,
		left:    "SELECT count(*) FROM pg_catalog.pg_largeobject_metadata WHERE $1 <> ''",
	},
	{
		name: "crosstab creates a large object",
		body: sqlTextTables +
			"SELECT * FROM crosstab('select ''%[1]s''::text, lo_create(911002)::text, 1') AS c(name text, total int);\n",
		wantErr: `rejects large object operation in the SQL that function "crosstab" runs because`,
		left:    "SELECT count(*) FROM pg_catalog.pg_largeobject_metadata WHERE $1 <> ''",
	},
	{
		name: "xpath_table runs a second statement",
		body: sqlTextTables +
			"SELECT * FROM xpath_table('id', 'doc', 'docs', '/a', 'true; CREATE ROLE %[1]s; SELECT id, doc FROM docs') AS x(id int, a text);\n",
		wantErr: `rejects CREATE ROLE in the SQL that function "xpath_table" runs because`,
		left:    "SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = $1",
	},
}

// TestReplaySQLTextE2E_HappyPath replays harmlessSQLTexts with no trust.
func TestReplaySQLTextE2E_HappyPath(t *testing.T) {
	c := qt.New(t)
	h, dev := newPgDumpHistory(c, dbtarget.PostgreSQL)
	writePgDumpMigration(c, h, 1, "texts", harmlessSQLTexts, "SELECT 1;\n")

	got := pgDumpRun(c, h, "migrations", "validate", "--migrations-dir", h.dir, "--dev-url", dev)

	c.Assert(got, qt.Contains, "migration SQL validated on dev database")
}

// TestReplaySQLTextE2E_FailurePath replays each escape with no trust and
// reads the server back: nothing the text does is left.
func TestReplaySQLTextE2E_FailurePath(t *testing.T) {
	for _, test := range sqlTextEscapes {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			h, dev := newPgDumpHistory(c, dbtarget.PostgreSQL)
			role := fmt.Sprintf("ptah_sql_text_%d", time.Now().UnixNano())
			c.Cleanup(func() { dropPgDumpRole(c, dbtarget.PostgreSQL, role) })

			got := pgDumpRefused(c, h, dev, fmt.Sprintf(test.body, role))

			c.Assert(got, qt.Contains, test.wantErr)
			c.Assert(pgDumpQuery[int](c, dev, test.left, role), qt.Equals, 0)
		})
	}
}
