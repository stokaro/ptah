package devclean_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/devclean"
)

// Some PostgreSQL functions run SQL they are handed as text, which the guard
// reads as one string. It judges a constant text by the rules it judges a
// statement by, and refuses a text it cannot read.

var sqlTextDev = catalog.ServerInfo{Dialect: platform.Postgres, Schema: "public", URL: "postgres://dev@sql-text:5432/ptah_dev"}

func TestReplayGuardSQLText_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "ts_stat", statement: `SELECT * FROM ts_stat('SELECT to_tsvector(body) FROM docs')`},
		{name: "query_to_xml", statement: `SELECT query_to_xml('SELECT * FROM docs', true, false, '')`},
		{name: "cast constants", statement: `SELECT query_to_xml(('SELECT * FROM docs'::text)::character varying, true, false, ''::text)`},
		{name: "cast call", statement: `SELECT query_to_xml(CAST('SELECT 1' AS character varying(20)), true, false, '')`},
		{name: "array cast after the constant", statement: `SELECT * FROM crosstab('SELECT 1, 2, 3'::pg_catalog.text, 3::integer) AS ct(name int, a int)`},
		{name: "typed constant", statement: `SELECT query_to_xml(text 'SELECT 1', true, false, '')`},
		{name: "named arguments", statement: `SELECT query_to_xml(nulls => true, query => 'SELECT 1', tableforest => false, targetns => '')`},
		{name: "continued constant", statement: "SELECT query_to_xmlschema('SELECT ' -- query\n'1', true, false, '')"},
		{name: "dollar quoted", statement: `SELECT query_to_xml_and_xmlschema($q$SELECT ';' AS a$q$, true, false, '')`},
		{name: "view over ts_stat", statement: `CREATE VIEW words AS SELECT * FROM ts_stat('SELECT body::tsvector FROM docs')`},
		{name: "crosstab", statement: `SELECT * FROM crosstab('SELECT name, category, value FROM cells ORDER BY 1, 2') AS ct(name text, a int)`},
		{name: "crosstab with categories", statement: `SELECT * FROM crosstab('SELECT 1, 2, 3', 'SELECT DISTINCT category FROM cells') AS ct(name int, a int)`},
		{name: "crosstab with a column count", statement: `SELECT * FROM crosstab('SELECT 1, 2, 3', 3) AS ct(name int, a int)`},
		{name: "connectby", statement: `SELECT * FROM connectby('tree', 'id', 'parent_id', '1', 0) AS t(id text, parent text, level int)`},
		{
			name:      "ordered connectby",
			statement: `SELECT * FROM connectby('tree', 'id', 'parent_id', 'position', '1', 0, '~') AS t(id text, parent text, level int, branch text, pos int)`,
		},
		{name: "xpath_table", statement: `SELECT * FROM xpath_table('id', 'doc', 'docs', '/a/b', 'id > 0') AS t(id int, b text)`},
		{name: "ts_rewrite without text", statement: `SELECT ts_rewrite('a & b'::tsquery, 'a'::tsquery, 'c'::tsquery)`},
		{name: "ts_rewrite with a query", statement: `SELECT ts_rewrite('a & b'::tsquery, 'SELECT t, s FROM aliases')`},

		{name: "table named crosstab", statement: `CREATE TABLE crosstab (id int)`},
		{name: "insert into a table named crosstab", statement: `INSERT INTO app.crosstab (id) VALUES (1)`},
		{name: "index on a table named crosstab", statement: `CREATE INDEX i ON crosstab (id)`},
		{name: "common table expression named ts_stat", statement: `WITH ts_stat (a) AS (SELECT 1) SELECT * FROM ts_stat`},
		{name: "alias named crosstab", statement: `SELECT * FROM cells() AS crosstab(name text, total int)`},
		{name: "analyze of columns of a table named crosstab", statement: `ANALYZE VERBOSE public.crosstab (a, b)`},
		{name: "vacuum of columns of a table named crosstab", statement: `VACUUM (ANALYZE) crosstab (a)`},
		{name: "partition of a table named crosstab", statement: `CREATE TABLE p PARTITION OF crosstab (PRIMARY KEY (id)) FOR VALUES IN (1)`},
		{name: "table of a type named crosstab", statement: `CREATE TABLE t OF crosstab (PRIMARY KEY (id))`},
		{name: "drop of a list of functions", statement: `DROP FUNCTION a(int), crosstab(text)`},
		{name: "grant on a list of functions", statement: `GRANT EXECUTE ON FUNCTION a(int), crosstab(text) TO app`},
		{name: "revoke on a list of functions", statement: `REVOKE ALL ON FUNCTION public.a(int), public.ts_stat(text) FROM PUBLIC`},
		{name: "comment on a function named crosstab", statement: `COMMENT ON FUNCTION crosstab(text) IS 'x'`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(devclean.NewDevReplayGuard(sqlTextDev).ValidateStatement(test.statement), qt.IsNil)
		})
	}
}

func TestReplayGuardSQLText_FailurePath(t *testing.T) {
	const (
		dblink     = `external dblink operation in the SQL that function "`
		unreadable = `function "`
		tail       = `.*`
	)
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{name: "query_to_xml", statement: `SELECT query_to_xml('select dblink_exec(''d'', ''x'')', true, false, '')`,
			wantErr: reachRefusal("postgres", dblink+`query_to_xml" runs`) + tail},
		{name: "query_to_xmlschema", statement: `SELECT pg_catalog.query_to_xmlschema('select dblink_exec(''d'', ''x'')', true, false, '')`,
			wantErr: reachRefusal("postgres", dblink+`query_to_xmlschema" runs`) + tail},
		{name: "query_to_xml_and_xmlschema", statement: `SELECT query_to_xml_and_xmlschema($$select dblink_exec('d', 'x')$$, true, false, '')`,
			wantErr: reachRefusal("postgres", dblink+`query_to_xml_and_xmlschema" runs`) + tail},
		{name: "ts_stat", statement: `SELECT * FROM ts_stat(E'select dblink_exec(\'d\', \'x\')::tsvector')`,
			wantErr: reachRefusal("postgres", dblink+`ts_stat" runs`) + tail},
		{name: "ts_rewrite", statement: `SELECT ts_rewrite('a'::tsquery, 'select dblink_exec(''d'', ''x'')')`,
			wantErr: reachRefusal("postgres", dblink+`ts_rewrite" runs`) + tail},
		{name: "crosstab", statement: `SELECT * FROM crosstab('select dblink_exec(''d'', ''x''), 1, 1') AS t(a text, b int)`,
			wantErr: reachRefusal("postgres", dblink+`crosstab" runs`) + tail},
		{name: "crosstab2", statement: `SELECT * FROM public.crosstab2('select dblink_exec(''d'', ''x''), 1, 1')`,
			wantErr: reachRefusal("postgres", dblink+`crosstab2" runs`) + tail},
		{name: "crosstab categories", statement: `SELECT * FROM crosstab('select 1, 2, 3', 'select dblink_exec(''d'', ''x'')') AS t(a text, b int)`,
			wantErr: reachRefusal("postgres", dblink+`crosstab" runs`) + tail},
		{name: "connectby relation", statement: `SELECT * FROM connectby('(select dblink_exec(''d'', ''x'')) t', 'id', 'p', '1', 0) AS t(a text, b text, c int)`,
			wantErr: reachRefusal("postgres", dblink+`connectby" runs`) + tail},
		{name: "connectby order", statement: `SELECT * FROM connectby('t', 'id', 'p', 'dblink_exec(''d'', ''x'')', '1', 0) AS t(a text, b text, c int, d int)`,
			wantErr: reachRefusal("postgres", dblink+`connectby" runs`) + tail},
		{name: "xpath_table criteria", statement: `SELECT * FROM xpath_table('id', 'doc', 't', '/a', 'true; CREATE ROLE leak') AS t(id int, a text)`,
			wantErr: reachRefusal("postgres", `CREATE ROLE in the SQL that function "xpath_table" runs`) + tail},
		{name: "server file read", statement: `SELECT * FROM ts_stat('select pg_read_file(''PG_VERSION'')::tsvector')`,
			wantErr: reachRefusal("postgres", `server file read in the SQL that function "ts_stat" runs`) + tail},
		{name: "search path set in the text", statement: `SELECT query_to_xml('select set_config(''search_path'',''pg_catalog'',false)', true, false, '')`,
			wantErr: reachRefusal("postgres", `cluster control function in the SQL that function "query_to_xml" runs`) + tail},
		{name: "catalog write in the text", statement: `SELECT * FROM ts_stat('with x as (delete from pg_catalog.pg_description returning 1) select null::tsvector from x')`,
			wantErr: reachRefusal("postgres", `protected namespace "pg_catalog" mutation in the SQL that function "ts_stat" runs`)},
		{name: "second statement of the text", statement: `SELECT query_to_xml('select 1; select pg_terminate_backend(1)', true, false, '')`,
			wantErr: reachRefusal("postgres", `cluster control function in the SQL that function "query_to_xml" runs`) + tail},
		{name: "text inside a text", statement: `SELECT query_to_xml($a$select query_to_xml($b$select dblink_exec('d','x')$b$, true, false, '')$a$, true, false, '')`,
			wantErr: reachRefusal("postgres", `external dblink operation in the SQL that function "query_to_xml" runs in the SQL that function "query_to_xml" runs`) + tail},
		{name: "named argument", statement: `SELECT query_to_xml(nulls := true, query := 'select dblink_exec(''d'',''x'')', tableforest := false, targetns := '')`,
			wantErr: reachRefusal("postgres", dblink+`query_to_xml" runs`) + tail},
		{name: "escaped function name", statement: `SELECT U&"\0071uery_to_xml"('select dblink_exec(''d'',''x'')', true, false, '')`,
			wantErr: reachRefusal("postgres", dblink+`query_to_xml" runs`) + tail},
		{name: "after distinct on", statement: `SELECT DISTINCT ON (1) query_to_xml('select dblink_exec(''d'',''x'')', true, false, '')`,
			wantErr: reachRefusal("postgres", dblink+`query_to_xml" runs`) + tail},
		{name: "collated constant after distinct on", statement: `SELECT DISTINCT ON (1) query_to_xml('select dblink_exec(''d'',''x'')' COLLATE "C", true, false, '')`,
			wantErr: reachRefusal("postgres", unreadable+`query_to_xml", whose SQL text the guard cannot read,`) + tail},
		{name: "join condition", statement: `SELECT 1 FROM a JOIN b ON query_to_xml('select dblink_exec(''d'',''x'')', true, false, '') IS NOT NULL`,
			wantErr: reachRefusal("postgres", dblink+`query_to_xml" runs`) + tail},
		{name: "column default", statement: `CREATE TABLE t (a xml DEFAULT query_to_xml('select dblink_exec(''d'',''x'')', true, false, ''))`,
			wantErr: reachRefusal("postgres", dblink+`query_to_xml" runs`) + tail},
		{name: "trigger argument", statement: `CREATE TRIGGER g AFTER DELETE ON t FOR EACH ROW EXECUTE FUNCTION check_foreign_key(1, 'cascade', 'query_to_xml(''select dblink_exec(1)'', true, false, '''')', 'p', 'id')`,
			wantErr: reachRefusal("postgres", dblink+`query_to_xml" runs`) + tail},

		{name: "built text", statement: `SELECT query_to_xml(format('SELECT %s', 1), true, false, '')`,
			wantErr: reachRefusal("postgres", unreadable+`query_to_xml", whose SQL text the guard cannot read,`) + tail},
		{name: "concatenated text", statement: `SELECT query_to_xml('select ' || 'pg_terminate_backend(1)', true, false, '')`,
			wantErr: reachRefusal("postgres", unreadable+`query_to_xml", whose SQL text the guard cannot read,`) + tail},
		{name: "text from a column", statement: `SELECT ts_stat(query) FROM searches`,
			wantErr: reachRefusal("postgres", unreadable+`ts_stat", whose SQL text the guard cannot read,`) + tail},
		{name: "cast call of a concatenation", statement: `SELECT query_to_xml(CAST('select 1' || suffix AS text), true, false, '') FROM t`,
			wantErr: reachRefusal("postgres", unreadable+`query_to_xml", whose SQL text the guard cannot read,`) + tail},
		{name: "comparison after a cast", statement: `SELECT ts_stat('select 1'::text = suffix) FROM t`,
			wantErr: reachRefusal("postgres", unreadable+`ts_stat", whose SQL text the guard cannot read,`) + tail},
		{name: "text from a quoted column", statement: `SELECT ts_stat("query") FROM searches`,
			wantErr: reachRefusal("postgres", unreadable+`ts_stat", whose SQL text the guard cannot read,`) + tail},
		{name: "text from a unicode escaped column", statement: `SELECT ts_stat(U&"query") FROM searches`,
			wantErr: reachRefusal("postgres", unreadable+`ts_stat", whose SQL text the guard cannot read,`) + tail},
		{name: "relation from a column", statement: `SELECT * FROM xpath_table('id', 'doc', source_table, '/a', 'true') AS t(id int, a text)`,
			wantErr: reachRefusal("postgres", unreadable+`xpath_table", whose SQL text the guard cannot read,`) + tail},

		{name: "operator naming the function", statement: `CREATE OPERATOR public.=== (FUNCTION = ts_rewrite, LEFTARG = tsquery, RIGHTARG = text)`,
			wantErr: reachRefusal("postgres", `SQL text function "ts_rewrite" named by FUNCTION`) + tail},
		{name: "aggregate naming the function", statement: `CREATE AGGREGATE public.run(boolean, boolean, text) (SFUNC = query_to_xml, STYPE = text)`,
			wantErr: reachRefusal("postgres", `SQL text function "query_to_xml" named by SFUNC`) + tail},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(devclean.NewDevReplayGuard(sqlTextDev).ValidateStatement(test.statement), qt.ErrorMatches, test.wantErr)
		})
	}
}

// A view a text creates is written through by the statements after it, so the
// guard records it as it records a view the history creates.
func TestReplayGuardSQLTextView_FailurePath(t *testing.T) {
	c := qt.New(t)
	guard := devclean.NewDevReplayGuard(sqlTextDev)
	c.Assert(guard.ValidateStatement(
		`SELECT * FROM xpath_table('id', 'doc', 't', '/a', 'true; CREATE VIEW roles AS SELECT * FROM pg_authid; SELECT id, doc FROM t') AS x(id int, a text)`),
		qt.IsNil)

	err := guard.ValidateStatement(`UPDATE roles SET rolcreatedb = true`)

	c.Assert(err, qt.ErrorMatches,
		`postgres migration replay rejects protected namespace "pg_catalog" mutation through the relation "roles" .*`)
}

// Trust, and a server the run owns, lift a text the guard cannot read, as they
// lift a DO block.
func TestReplayGuardSQLTextTrusted_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "built text", statement: `SELECT query_to_xml(format('SELECT %s', 1), true, false, '')`},
		{name: "dblink in the text", statement: `SELECT query_to_xml('select dblink_exec(''d'', ''x'')', true, false, '')`},
		{name: "operator naming the function", statement: `CREATE OPERATOR public.=== (FUNCTION = ts_rewrite, LEFTARG = tsquery, RIGHTARG = text)`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			trustReplaySQL(c, sqlTextDev.URL)
			c.Assert(devclean.NewDevReplayGuard(sqlTextDev).ValidateStatement(test.statement), qt.IsNil)
		})
	}
}

// What trust never lifts stays refused in a text the guard reads.
func TestReplayGuardSQLTextTrusted_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{name: "search path", statement: `SELECT query_to_xml('select set_config(''search_path'',''pg_catalog'',false)', true, false, '')`,
			wantErr: `postgres migration replay rejects cluster control function in the SQL that function "query_to_xml" runs .*`},
		{name: "catalog write", statement: `SELECT * FROM xpath_table('id', 'doc', 't', '/a', 'true; CREATE TABLE pg_catalog.leak (id int)') AS t(id int, a text)`,
			wantErr: `postgres migration replay rejects protected namespace "pg_catalog" mutation in the SQL that function "xpath_table" runs .*`},
		{name: "readable part of a built query", statement: `SELECT * FROM connectby(relation, 'pg_terminate_backend(1)', 'p', '1', 0) AS t(a text, b text, c int)`,
			wantErr: `postgres migration replay rejects cluster control function in the SQL that function "connectby" runs .*`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			trustReplaySQL(c, sqlTextDev.URL)
			c.Assert(devclean.NewDevReplayGuard(sqlTextDev).ValidateStatement(test.statement), qt.ErrorMatches, test.wantErr)
		})
	}
}
