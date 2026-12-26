package sqlreach_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlreach"
)

// A function that runs SQL text is scanned through: each string among its
// arguments is code to the server.
func TestScan_SQLTextFunction_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "query_to_xml", statement: "SELECT query_to_xml('select pg_terminate_backend(42)', true, false, '')"},
		{name: "ts_stat", statement: "SELECT * FROM ts_stat('select set_config(''search_path'', ''x'', false)::tsvector')"},
		{name: "crosstab", statement: "SELECT * FROM public.crosstab('select pg_reload_conf(), 1, 1') AS t(a bool, b int)"},
		{name: "xpath_table", statement: "SELECT * FROM xpath_table('id', 'doc', 't', '/a', 'pg_cancel_backend(1)') AS t(id int)"},
		{name: "a text inside a text", statement: "SELECT query_to_xml($$select query_to_xml('select pg_promote()', true, false, '')$$, true, false, '')"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			finding, found, err := sqlreach.Scan(test.statement, "postgres")
			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.IsTrue)
			c.Assert(finding.Construct, qt.Equals, "PostgreSQL server control function")
		})
	}
}

// A string outside such a call stays data.
func TestScan_SQLTextFunction_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "a harmless text", statement: "SELECT query_to_xml('select name from docs', true, false, '')"},
		{name: "a value beside the call", statement: "SELECT ts_stat('select v from docs'), 'pg_terminate_backend(1)'"},
		{name: "a value of a table of that name", statement: "INSERT INTO crosstab (note) VALUES ('pg_terminate_backend(1)')"},
		{name: "another function", statement: "SELECT upper('pg_terminate_backend(1)')"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, found, err := sqlreach.Scan(test.statement, "postgres")
			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.IsFalse)
		})
	}
}
