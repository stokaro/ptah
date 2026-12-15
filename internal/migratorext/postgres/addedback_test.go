package postgres_test

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp/cmpopts"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/postgres"
)

func TestAddedBackDeparsesInAStableSearchPath_HappyPath(t *testing.T) {
	c := qt.New(t)
	const (
		initialPath = `"$user", public`
		changedPath = `"app data"`
		catalogPath = "pg_catalog, pg_temp"
		readPath    = "pg_catalog.current_setting('search_path')"
		setPath     = "pg_catalog.set_config('search_path', $1, true)"
		definition  = "f 41 FOREIGN KEY (parent_id) REFERENCES public.parent(id)"
	)
	single := func(value string) dbtest.QueryResult {
		return dbtest.QueryResult{Columns: []string{"value"}, Rows: [][]driver.Value{{value}}}
	}
	pathArgument := func(path string) []driver.NamedValue {
		return []driver.NamedValue{{Ordinal: 1, Value: path}}
	}
	queries := []struct {
		fragment string
		args     []driver.NamedValue
		result   dbtest.QueryResult
	}{
		{readPath, nil, single(initialPath)},
		{setPath, pathArgument(catalogPath), single(catalogPath)},
		{"pg_catalog.pg_get_constraintdef(k.oid)",
			[]driver.NamedValue{{Ordinal: 1, Value: "public"}, {Ordinal: 2, Value: "child"}, {Ordinal: 3, Value: "fk_child_parent"}},
			dbtest.QueryResult{Columns: []string{"table", "definition"}, Rows: [][]driver.Value{{"42", definition}}}},
		{setPath, pathArgument(initialPath), single(initialPath)},
		{readPath, nil, single(changedPath)},
		{setPath, pathArgument(catalogPath), single(catalogPath)},
		{"FROM pg_catalog.pg_class", []driver.NamedValue{{Ordinal: 1, Value: "42"}}, single("public.child")},
		{"pg_catalog.pg_get_constraintdef(k.oid)",
			[]driver.NamedValue{{Ordinal: 1, Value: "42"}, {Ordinal: 2, Value: "fk_child_parent"}},
			dbtest.QueryResult{
				Columns: []string{"table", "definition", "name", "qualified"},
				Rows:    [][]driver.Value{{"42", definition, "fk_child_parent", "public.child"}},
			}},
		{setPath, pathArgument(changedPath), single(changedPath)},
	}
	db := dbtest.OpenOneConnection(t, func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		c.Assert(queries, qt.Not(qt.HasLen), 0)
		want := queries[0]
		queries = queries[1:]
		c.Check(query, qt.Contains, want.fragment)
		c.Check(args, qt.CmpEquals(cmpopts.EquateEmpty()), want.args)
		return want.result, nil
	})
	guard := postgres.Postgres().AddedBack
	ref := migratorext.AddedBackRef{Schema: "public", Table: "child", Name: "fk_child_parent"}

	states, err := guard.Before(c.Context(), db.SQL, []migratorext.AddedBackRef{ref})
	c.Assert(err, qt.IsNil)
	c.Assert(states, qt.HasLen, 1)
	c.Assert(queries, qt.HasLen, 5)
	outcome, err := guard.After(c.Context(), db.SQL, states[0])

	c.Assert(err, qt.IsNil)
	c.Assert(outcome, qt.DeepEquals, migratorext.AddedBackOutcome{Kept: true, Origin: "public.child"})
	c.Assert(queries, qt.HasLen, 0)
}
