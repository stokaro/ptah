package searchednames_test

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/searchednames"
)

// server answers for one database: its search_path setting, its user, the
// schemas of the path it holds, and the names in its schemas as kind, name and
// schema.
type server struct {
	setting, user string
	held          []string
	names         [][]driver.Value
	fails         string
	err           error
}

func (s server) query(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	if s.fails != "" && strings.Contains(query, s.fails) {
		return dbtest.QueryResult{}, s.err
	}
	if strings.Contains(query, "current_setting") {
		return dbtest.QueryResult{Columns: []string{"setting", "user"}, Rows: [][]driver.Value{{s.setting, s.user}}}, nil
	}
	if strings.Contains(query, "current_schemas") {
		rows := make([][]driver.Value, 0, len(s.held))
		for _, schema := range s.held {
			rows = append(rows, []driver.Value{schema})
		}
		return dbtest.QueryResult{Columns: []string{"s"}, Rows: rows}, nil
	}
	asked := make(map[driver.Value]bool, len(args))
	for _, arg := range args {
		asked[arg.Value] = true
	}
	var rows [][]driver.Value
	for _, row := range s.names {
		if asked[row[2]] {
			rows = append(rows, row)
		}
	}
	return dbtest.QueryResult{Columns: []string{"kind", "name", "schema"}, Rows: rows}, nil
}

func TestPathOf_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		server
		want []string
	}{
		{name: "one schema", server: server{setting: "public"}, want: []string{"public"}},
		{name: "a quoted one and one the database does not hold", server: server{setting: `"My App", later, public`, held: []string{"My App", "public"}}, want: []string{"My App", "later", "public"}},
		{name: "a user without a schema", server: server{setting: `"$user", public`, user: "app", held: []string{"public"}}, want: []string{"public"}},
		{name: "a user with a schema", server: server{setting: `"$user", public`, user: "app", held: []string{"app", "public"}}, want: []string{"app", "public"}},
		{name: "no schema", server: server{setting: ""}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			path, err := searchednames.PathOf(t.Context(), dbtest.Open(t, test.query).SQL)

			c.Assert(err, qt.IsNil)
			c.Assert(path, qt.DeepEquals, test.want)
		})
	}
}

func TestPathOf_FailurePath(t *testing.T) {
	refused := errors.New("refused")
	tests := []struct {
		name string
		server
		want string
	}{
		{name: "the setting", server: server{fails: "current_setting", err: refused}, want: "read the session's search_path: refused"},
		{name: "the schemas it holds", server: server{setting: `"$user"`, fails: "current_schemas", err: refused}, want: "failed to resolve PostgreSQL search path: refused"},
		{name: "no list", server: server{setting: `"public`}, want: `the session's search_path "\\"public" is not a list of schema names`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			path, err := searchednames.PathOf(t.Context(), dbtest.Open(t, test.query).SQL)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(path, qt.IsNil)
		})
	}
}

// TestConflict reads one path in two databases. A name conflicts where both hold
// it, each first in another schema of the path.
func TestConflict(t *testing.T) {
	inPublic := []driver.Value{"relation", "sq", "public"}
	inA := []driver.Value{"relation", "sq", "a"}
	tests := []struct {
		name           string
		path           []string
		source, target [][]driver.Value
		created        []string
		want           searchednames.Conflict
		found          bool
	}{
		{name: "the target hides it", path: []string{"a", "public"}, source: [][]driver.Value{inPublic}, target: [][]driver.Value{inPublic, inA},
			want: searchednames.Conflict{Kind: "relation", Name: "sq", Source: "public", Target: "a"}, found: true},
		{name: "the source hides it", path: []string{"a", "public"}, source: [][]driver.Value{inA, inPublic}, target: [][]driver.Value{inPublic},
			want: searchednames.Conflict{Kind: "relation", Name: "sq", Source: "a", Target: "public"}, found: true},
		{name: "the plan creates it first on the path", path: []string{"a", "public"}, source: [][]driver.Value{inA, inPublic}, target: [][]driver.Value{inPublic},
			created: []string{"a"}},
		{name: "the plan creates it behind the other", path: []string{"a", "public"}, source: [][]driver.Value{inPublic}, target: [][]driver.Value{inA},
			created: []string{"public"}, want: searchednames.Conflict{Kind: "relation", Name: "sq", Source: "public", Target: "a"}, found: true},
		{name: "both hide it", path: []string{"a", "public"}, source: [][]driver.Value{inPublic, inA}, target: [][]driver.Value{inA, inPublic}},
		{name: "the hidden one is last on the path", path: []string{"public", "a"}, source: [][]driver.Value{inPublic}, target: [][]driver.Value{inA, inPublic}},
		{name: "the target lacks it", path: []string{"a", "public"}, source: [][]driver.Value{inPublic}},
		{name: "another kind has the name", path: []string{"a", "public"}, source: [][]driver.Value{inPublic}, target: [][]driver.Value{{"type", "sq", "a"}, inPublic}},
		{name: "a path of one schema", path: []string{"a"}, source: [][]driver.Value{inPublic}, target: [][]driver.Value{inA}},
		{name: "the first of two by name", path: []string{"a", "public"}, source: [][]driver.Value{{"relation", "z", "a"}, {"relation", "b", "a"}},
			target: [][]driver.Value{{"relation", "z", "public"}, {"relation", "b", "public"}},
			want:   searchednames.Conflict{Kind: "relation", Name: "b", Source: "a", Target: "public"}, found: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			source, err := searchednames.On(t.Context(), dbtest.Open(t, server{names: test.source}.query).SQL, test.path)
			c.Assert(err, qt.IsNil)
			target, err := searchednames.On(t.Context(), dbtest.Open(t, server{names: test.target}.query).SQL, test.path)
			c.Assert(err, qt.IsNil)

			conflict, found := source.CreatedIn(test.created).Conflict(target)

			c.Assert(conflict, qt.Equals, test.want)
			c.Assert(found, qt.Equals, test.found)
			c.Assert(source.Path(), qt.DeepEquals, test.path)
		})
	}
}

func TestOn_FailurePath(t *testing.T) {
	c := qt.New(t)
	failing := server{fails: "pg_catalog.pg_class", err: errors.New("refused")}

	names, err := searchednames.On(t.Context(), dbtest.Open(t, failing.query).SQL, []string{"a", "public"})

	c.Assert(err, qt.ErrorMatches, "read the names on the search path: refused")
	c.Assert(names, qt.IsNil)
}
