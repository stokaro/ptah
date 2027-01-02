package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
)

// pgDump18Script is the shape pg_dump 18 writes: a comment header, the
// restrict line, settings and DDL, and the unrestrict line at the end.
const pgDump18Script = `--
-- PostgreSQL database dump
--

\restrict 6fPq0GaZb1Kx

-- Dumped from database version 18.1

SET statement_timeout = 0;
CREATE TABLE public.t (id integer NOT NULL);

--
-- PostgreSQL database dump complete
--

\unrestrict 6fPq0GaZb1Kx
`

// The restrict lines belong to no statement, so a migration holding a dump
// sends the server its statements alone, and the source statements a run
// hashes and reports keep the same positions.
func TestSplitStatementsWithComments_DumpRestriction(t *testing.T) {
	c := qt.New(t)

	c.Assert(sqlutil.SplitStatementsWithoutCommentsForDialect(pgDump18Script, "postgres"), qt.DeepEquals, []string{
		"SET statement_timeout = 0",
		"CREATE TABLE public.t (id integer NOT NULL)",
	})
	c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(pgDump18Script, "postgres"), qt.DeepEquals, []string{
		"--\n-- PostgreSQL database dump\n--\n\n-- Dumped from database version 18.1\n\nSET statement_timeout = 0",
		"CREATE TABLE public.t (id integer NOT NULL)",
		"--\n-- PostgreSQL database dump complete\n--",
	})
	c.Assert(sqlutil.SplitSourceStatements(pgDump18Script, "postgres"), qt.DeepEquals, []sqlutil.SourceStatement{
		{Text: "SET statement_timeout = 0;", Terminated: true},
		{Text: "CREATE TABLE public.t (id integer NOT NULL);", Terminated: true},
	})
}

// Every other meta-command stays where it was written, and so does a restrict
// line inside a statement, so the server receives it and refuses it.
func TestSplitStatementsWithComments_OtherMetaCommandsStay(t *testing.T) {
	for _, test := range []struct {
		name, sql string
		want      []string
	}{
		{
			name: "another psql command",
			sql:  "\\connect app\nCREATE TABLE t (id int);\n",
			want: []string{"\\connect app\nCREATE TABLE t (id int)"},
		},
		{
			name: "a restrict line inside a statement",
			sql:  "CREATE TABLE t (id int)\n\\restrict k\n;\n",
			want: []string{"CREATE TABLE t (id int)\n\\restrict k"},
		},
		{
			name: "a restrict word that is no meta-command",
			sql:  "restrict k;\n",
			want: []string{"restrict k"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, "postgres"), qt.DeepEquals, test.want)
			c.Assert(sqlutil.SplitSourceStatements(test.sql, "postgres"), qt.HasLen, len(test.want))
		})
	}
}
