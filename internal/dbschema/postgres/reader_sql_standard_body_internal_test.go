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

// sqlBodyFakeServer answers the routine read with one LANGUAGE sql function
// for each of bodies, its prosrc, named f1, f2 and so on. It answers the probe
// for pg_get_function_sqlbody with hasSQLBody, and the body read with a body of
// its own for each function without a prosrc. Every query it is asked is
// appended to asked.
func sqlBodyFakeServer(bodies []string, hasSQLBody bool, asked *[]string) func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
	functions, standard := make([][]driver.Value, 0, len(bodies)), make([][]driver.Value, 0, len(bodies))
	for i, body := range bodies {
		oid, name := int64(i+1), fmt.Sprintf("f%d", i+1)
		functions = append(functions, []driver.Value{oid, name, "", "", "bigint", false, "sql", "INVOKER", "STABLE", body, "", "function", "", false, false, "UNSAFE"})
		if body == "" {
			standard = append([][]driver.Value{{oid, "BEGIN ATOMIC\n SELECT '" + name + "';\nEND\n"}}, standard...)
		}
	}
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		*asked = append(*asked, query)
		switch {
		case strings.Contains(query, "to_regproc('pg_catalog.pg_get_function_sqlbody')"):
			return dbtest.QueryResult{Columns: []string{"available"}, Rows: [][]driver.Value{{hasSQLBody}}}, nil
		case strings.Contains(query, "pg_get_function_sqlbody(p.oid) AS body"):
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
		bodies     []string
		hasSQLBody bool
		want       []string
		queries    int
	}{
		{name: "an empty body on a server without pg_get_function_sqlbody", bodies: []string{""}, want: []string{""}, queries: 2},
		{name: "an empty body on a server that prints SQL-standard bodies", bodies: []string{""}, hasSQLBody: true,
			want: []string{"BEGIN ATOMIC\n SELECT 'f1';\nEND"}, queries: 3},
		{name: "several of them beside a quoted one", bodies: []string{"", "SELECT 2", "", ""}, hasSQLBody: true,
			want: []string{"BEGIN ATOMIC\n SELECT 'f1';\nEND", "SELECT 2", "BEGIN ATOMIC\n SELECT 'f3';\nEND", "BEGIN ATOMIC\n SELECT 'f4';\nEND"}, queries: 3},
		{name: "a quoted body", bodies: []string{"SELECT 1"}, hasSQLBody: true, want: []string{"SELECT 1"}, queries: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var asked []string
			db := dbtest.Open(t, sqlBodyFakeServer(test.bodies, test.hasSQLBody, &asked))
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
