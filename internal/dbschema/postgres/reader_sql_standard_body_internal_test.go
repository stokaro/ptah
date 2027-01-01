package postgres

// White-box testing required: which queries the routine read issues decides
// whether it works on a server without pg_get_function_sqlbody and how many it
// takes, and the read that issues them, readFunctionsForSchema, is unexported.

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
)

// sqlRoutine is a LANGUAGE sql function as the two reads see it: source is its
// pg_proc.prosrc, and printed is the body column of the row the body read
// answers with, which is empty where that read has no row for the function.
type sqlRoutine struct {
	source  string
	printed []driver.Value
}

// atomic is the body the server prints for a routine over BEGIN ATOMIC.
func atomic(name string) []driver.Value {
	return []driver.Value{"BEGIN ATOMIC\n SELECT '" + name + "';\nEND\n"}
}

// sqlBodyFakeServer answers the routine read with routines, named f1, f2 and so
// on, the probe for pg_get_function_sqlbody with hasSQLBody, and the body read
// with the rows of routines, last one first. Every query it is asked is
// appended to asked.
func sqlBodyFakeServer(routines []sqlRoutine, hasSQLBody bool, asked *[]string) func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
	functions, standard := make([][]driver.Value, 0, len(routines)), make([][]driver.Value, 0, len(routines))
	for i, routine := range routines {
		oid, name := int64(i+1), fmt.Sprintf("f%d", i+1)
		functions = append(functions, []driver.Value{oid, name, "", "", "bigint", false, "sql", "INVOKER", "STABLE", routine.source, "", "function", "", false, false, "UNSAFE"})
		for _, body := range routine.printed {
			standard = append([][]driver.Value{{oid, body}}, standard...)
		}
	}
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		*asked = append(*asked, query)
		switch {
		case strings.Contains(query, "to_regproc('pg_catalog.pg_get_function_sqlbody')"):
			return dbtest.QueryResult{Columns: []string{"available"}, Rows: [][]driver.Value{{hasSQLBody}}}, nil
		case strings.Contains(query, "pg_get_function_sqlbody(p.oid) END AS body"):
			return dbtest.QueryResult{Columns: []string{"oid", "body"}, Rows: standard}, nil
		case strings.Contains(query, "AS function_name"):
			return dbtest.QueryResult{
				Columns: []string{"oid", "function_name", "parameters", "identity_arguments", "returns", "returns_set", "language",
					"security", "volatility", "body", "comment", "kind", "settings", "leakproof", "strict", "parallel"},
				Rows: functions,
			}, nil
		default:
			return dbtest.QueryResult{}, fmt.Errorf("unexpected query: %s", query)
		}
	}
}

// TestReadFunctionsForSchema_ReadsSQLStandardBodiesWhereTheServerPrintsThem
// pins the read of routines whose prosrc is empty. The server is asked once
// whether it has pg_get_function_sqlbody: PostgreSQL 13 has none, a routine
// over an empty string leaves prosrc empty there too, and a query naming the
// function fails the whole read (42883). Without it the body stays empty; with
// it each body is the one the server prints for that routine, and one
// statement reads them all. A quoted body is never asked about.
func TestReadFunctionsForSchema_ReadsSQLStandardBodiesWhereTheServerPrintsThem(t *testing.T) {
	tests := []struct {
		name       string
		routines   []sqlRoutine
		hasSQLBody bool
		want       []string
		queries    int
	}{
		{name: "an empty body on a server without pg_get_function_sqlbody", routines: []sqlRoutine{{}}, want: []string{""}, queries: 2},
		{name: "a SQL-standard body", routines: []sqlRoutine{{printed: atomic("f1")}}, hasSQLBody: true,
			want: []string{"BEGIN ATOMIC\n SELECT 'f1';\nEND"}, queries: 3},
		{name: "a body that is the empty string", routines: []sqlRoutine{{printed: []driver.Value{""}}}, hasSQLBody: true, want: []string{""}, queries: 3},
		{name: "several of them beside a quoted one", hasSQLBody: true,
			routines: []sqlRoutine{{printed: atomic("f1")}, {source: "SELECT 2"}, {printed: atomic("f3")}, {printed: atomic("f4")}},
			want:     []string{"BEGIN ATOMIC\n SELECT 'f1';\nEND", "SELECT 2", "BEGIN ATOMIC\n SELECT 'f3';\nEND", "BEGIN ATOMIC\n SELECT 'f4';\nEND"}, queries: 3},
		{name: "a quoted body", routines: []sqlRoutine{{source: "SELECT 1"}}, hasSQLBody: true, want: []string{"SELECT 1"}, queries: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var asked []string
			db := dbtest.Open(t, sqlBodyFakeServer(test.routines, test.hasSQLBody, &asked))
			reader := NewPostgreSQLReader(db.SQL, "public")

			functions, err := reader.readFunctionsForSchema(t.Context(), "public")

			c.Assert(err, qt.IsNil)
			var bodies []string
			for _, function := range functions {
				bodies = append(bodies, function.Body)
			}
			c.Assert(bodies, qt.DeepEquals, test.want)
			c.Assert(asked, qt.HasLen, test.queries, qt.Commentf("%q", asked))
		})
	}
}

// TestReadFunctionsForSchema_RefusesARoutineThatIsGone_FailurePath fails the
// read where another session drops a routine after the routine read reported
// it. An empty body in its place would describe a function that does nothing.
func TestReadFunctionsForSchema_RefusesARoutineThatIsGone_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		gone sqlRoutine
	}{
		{name: "before the body read"},
		{name: "during the body read", gone: sqlRoutine{printed: []driver.Value{nil}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var asked []string
			db := dbtest.Open(t, sqlBodyFakeServer([]sqlRoutine{{printed: atomic("f1")}, test.gone, {printed: []driver.Value{""}}}, true, &asked))
			reader := NewPostgreSQLReader(db.SQL, "public")

			functions, err := reader.readFunctionsForSchema(t.Context(), "public")

			c.Assert(err, qt.ErrorMatches, `failed to read the body of function "f2" of schema "public": another session dropped or changed it during the read`)
			c.Assert(functions, qt.IsNil)
			c.Assert(asked, qt.HasLen, 3, qt.Commentf("%q", asked))
		})
	}
}
