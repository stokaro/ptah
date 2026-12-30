package dbexprprobe_test

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/dbexprprobe"
	"ptah.run/internal/dbschema/dbtest"
)

func TestPostgresBatchesChecks(t *testing.T) {
	for _, n := range []int{1, 5} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			c := qt.New(t)
			count := 0
			db := dbtest.OpenWithExec(c, func(q string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
				count++
				if !strings.Contains(q, "conname") {
					return dbtest.QueryResult{Columns: []string{"expr"}, Rows: [][]driver.Value{{"a>0"}}}, nil
				}
				var rows [][]driver.Value
				for i := range n {
					rows = append(rows, []driver.Value{fmt.Sprintf("ptah_check_%d", i), fmt.Sprintf("a>%d", i)})
				}
				return dbtest.QueryResult{Columns: []string{"name", "expr"}, Rows: rows}, nil
			}, func(string, []driver.NamedValue) (driver.Result, error) { count++; return driver.RowsAffected(0), nil })
			s := dialectSession{scriptedSession: scriptedSession{db: db.SQL}, dialect: platform.Postgres}
			var probes []dbexprprobe.CheckExpressionProbe
			for i := range n {
				probes = append(probes, dbexprprobe.CheckExpressionProbe{Table: "t", Key: fmt.Sprint(i), Expression: fmt.Sprintf("a>%d", i), Columns: []dbexprprobe.CheckProbeColumn{{Name: "a", Type: "integer"}}})
			}
			got, err := dbexprprobe.ResolveCheckExpressions(t.Context(), s, probes)
			c.Assert(err, qt.IsNil)
			c.Assert(count, qt.Equals, 5)
			for i := range n {
				c.Assert(got[fmt.Sprint(i)].Expression, qt.Equals, fmt.Sprintf("a>%d", i))
			}
		})
	}
}

func TestPostgresBatchesColumnSpellings(t *testing.T) {
	c := qt.New(t)
	count := 0
	db := dbtest.OpenWithExec(c, func(q string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		count++
		if !strings.Contains(q, "ordinality") {
			return dbtest.QueryResult{Columns: []string{"col", "typ", "def"}, Rows: [][]driver.Value{{"a", "integer", ""}}}, nil
		}
		return dbtest.QueryResult{Columns: []string{"pos", "col", "typ", "def"}, Rows: [][]driver.Value{{int64(1), "a", "integer", ""}, {int64(2), "a", "text", ""}}}, nil
	}, func(string, []driver.NamedValue) (driver.Result, error) { count++; return driver.RowsAffected(0), nil })
	s := dialectSession{scriptedSession: scriptedSession{db: db.SQL}, dialect: platform.Postgres}
	got, refused, err := dbexprprobe.ResolveColumnSpellings(t.Context(), s, []dbexprprobe.ColumnSpellingProbe{
		{Table: "pg_temp.a", Statement: "CREATE TABLE pg_temp.a(a int)", Columns: []dbexprprobe.ColumnSpellingColumn{{Name: "a", Key: "one"}}},
		{Table: "pg_temp.b", Statement: "CREATE TABLE pg_temp.b(a text)", Columns: []dbexprprobe.ColumnSpellingColumn{{Name: "a", Key: "two"}}},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(refused, qt.HasLen, 0)
	c.Assert(count, qt.Equals, 5)
	c.Assert(got["one"].Type, qt.Equals, "integer")
	c.Assert(got["two"].Type, qt.Equals, "text")
}
