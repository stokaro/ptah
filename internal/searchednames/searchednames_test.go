package searchednames_test

import (
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/searchednames"
)

// server answers for one database: its search_path setting, its user, the
// schemas of the path it holds, the objects in its schemas, and those its
// definitions use.
type server struct {
	setting, user string
	held          []string
	names, used   [][]driver.Value
	fails         string
	err           error
}

func (s server) query(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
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
	columns := []string{"kind", "type", "schema", "name", "arguments", "optional", "variadic", "extension"}
	if strings.Contains(query, "FROM uses u") {
		rows := make([][]driver.Value, 0, len(s.used))
		for _, used := range s.used {
			rows = append(rows, append([]driver.Value{"materialized_view", "b", "v", "index", "v_ix"}, used...))
		}
		return dbtest.QueryResult{Columns: append([]string{"by", "in", "of", "part", "part name"}, columns...), Rows: rows}, nil
	}
	return dbtest.QueryResult{Columns: columns, Rows: s.names}, nil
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

// held is a row for an object of kind and name in schema. arguments are the types
// it takes, as "category name".
func held(kind, schema, name string, arguments ...string) []driver.Value {
	return []driver.Value{kind, "", schema, name, strings.Join(arguments, "\n"), int64(0), false, ""}
}

// with returns row with value in column at.
func with(row []driver.Value, at int, value driver.Value) []driver.Value {
	changed := slices.Clone(row)
	changed[at] = value
	return changed
}

// The columns of a row that the tests change and read.
const (
	schemaColumn    = 2
	nameColumn      = 3
	optionalColumn  = 5
	variadicColumn  = 6
	extensionColumn = 7
)

// run is a selection that answers the same for every definition and object.
func run(defines, creates bool) searchednames.Selection {
	return searchednames.Selection{
		Defines: func(searchednames.Definition) bool { return defines },
		Creates: func(searchednames.Object) bool { return creates },
	}
}

// conflictOf compares a source that uses used with a target on path.
func conflictOf(c *qt.C, path []string, used []driver.Value, source, target [][]driver.Value, created bool) (searchednames.Conflict, bool) {
	from := server{names: source, used: [][]driver.Value{used}}
	names, err := searchednames.On(c.Context(), dbtest.Open(c, from.query).SQL, path)
	c.Assert(err, qt.IsNil)
	uses, err := searchednames.UsesIn(c.Context(), dbtest.Open(c, from.query).SQL, []string{"b"})
	c.Assert(err, qt.IsNil)
	there, err := searchednames.On(c.Context(), dbtest.Open(c, server{names: target}.query).SQL, path)
	c.Assert(err, qt.IsNil)
	return names.Using(uses, run(true, created)).Conflict(there)
}

// TestConflict_Found has one definition of the source that uses an object. Its
// text means another one on the target.
func TestConflict_Found(t *testing.T) {
	inPublic, inA := held("relation", "public", "sq"), held("relation", "a", "sq")
	text, varchar := "S pg_catalog.text", "S pg_catalog.varchar"
	tests := []struct {
		name           string
		used           []driver.Value
		source, target [][]driver.Value
		created        bool
		want           string
	}{
		{name: "the target hides it", used: inPublic, source: [][]driver.Value{inPublic}, target: [][]driver.Value{inPublic, inA}, want: "a"},
		{name: "the target hides what the plan creates", used: inPublic, source: [][]driver.Value{inPublic}, target: [][]driver.Value{inA}, created: true, want: "a"},
		{name: "the target lacks it, and has one behind it", used: inA, source: [][]driver.Value{inA, inPublic}, target: [][]driver.Value{inPublic}, want: "public"},
		{name: "a function of the same arguments", used: held("function", "public", "g", text),
			source: [][]driver.Value{held("function", "public", "g", text)},
			target: [][]driver.Value{held("function", "public", "g", text), held("function", "a", "g", text)}, want: "a"},
		{name: "a function a call can mean as well", used: held("function", "a", "g", text),
			source: [][]driver.Value{held("function", "a", "g", text)},
			target: [][]driver.Value{held("function", "a", "g", text), held("function", "public", "g", varchar)}, want: "public"},
		{name: "a function of any type", used: held("function", "a", "g", text),
			source: [][]driver.Value{held("function", "a", "g", text)},
			target: [][]driver.Value{held("function", "a", "g", text), held("function", "public", "g", "P pg_catalog.anyelement")}, want: "public"},
		{name: "a function with a default", used: held("function", "a", "g", text),
			source: [][]driver.Value{held("function", "a", "g", text)},
			target: [][]driver.Value{held("function", "a", "g", text), with(held("function", "public", "g", varchar, text), optionalColumn, int64(1))}, want: "public"},
		{name: "a variadic function", used: held("function", "a", "g", text),
			source: [][]driver.Value{held("function", "a", "g", text)},
			target: [][]driver.Value{held("function", "a", "g", text), with(held("function", "public", "g", "A pg_catalog._text"), variadicColumn, true)}, want: "public"},
		{name: "both have the other function, and the target lacks the one used", used: held("function", "a", "g", text),
			source: [][]driver.Value{held("function", "a", "g", text), held("function", "public", "g", varchar)},
			target: [][]driver.Value{held("function", "public", "g", varchar)}, want: "public"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			conflict, found := conflictOf(c, []string{"a", "public"}, test.used, test.source, test.target, test.created)

			c.Assert(found, qt.IsTrue)
			c.Assert(conflict.Source.Schema, qt.Equals, test.used[schemaColumn])
			c.Assert(conflict.Source.Name, qt.Equals, test.used[nameColumn])
			c.Assert(conflict.Target.Schema, qt.Equals, test.want)
		})
	}
}

// TestConflict_None has texts that mean on the target what they mean in the
// source, or name an object with its schema.
func TestConflict_None(t *testing.T) {
	inPublic, inA := held("relation", "public", "sq"), held("relation", "a", "sq")
	both := []string{"a", "public"}
	number, text := "N pg_catalog.int4", "S pg_catalog.text"
	tests := []struct {
		name           string
		path           []string
		used           []driver.Value
		source, target [][]driver.Value
		created        bool
	}{
		{name: "the source hides it and prints its schema", path: both, used: inPublic, source: [][]driver.Value{inPublic, inA}, target: [][]driver.Value{inPublic, inA}},
		{name: "it is outside the path and has its schema", path: both, used: held("relation", "x", "sq"), source: [][]driver.Value{inPublic}, target: [][]driver.Value{inA}},
		{name: "the one of the target is behind it", path: both, used: inA, source: [][]driver.Value{inA}, target: [][]driver.Value{inA, inPublic}},
		{name: "the plan creates it before the other", path: both, used: inA, source: [][]driver.Value{inA}, target: [][]driver.Value{inPublic}, created: true},
		{name: "the target has none", path: both, used: inPublic, source: [][]driver.Value{inPublic}},
		{name: "another object is hidden", path: both, used: inPublic, source: [][]driver.Value{inPublic, held("relation", "public", "jobs")},
			target: [][]driver.Value{inPublic, held("relation", "a", "jobs")}},
		{name: "another kind has the name", path: both, used: inPublic, source: [][]driver.Value{inPublic}, target: [][]driver.Value{inPublic, held("type", "a", "sq")}},
		{name: "one extension in another schema", path: both, used: with(held("type", "public", "citext"), extensionColumn, "citext"),
			source: [][]driver.Value{with(held("type", "public", "citext"), extensionColumn, "citext")},
			target: [][]driver.Value{with(held("type", "a", "citext"), extensionColumn, "citext")}},
		{name: "a function of another type", path: both, used: held("function", "public", "fmt", text),
			source: [][]driver.Value{held("function", "public", "fmt", text)},
			target: [][]driver.Value{held("function", "public", "fmt", text), held("function", "a", "fmt", number)}},
		{name: "a function of more arguments", path: both, used: held("function", "public", "fmt", text),
			source: [][]driver.Value{held("function", "public", "fmt", text)},
			target: [][]driver.Value{held("function", "public", "fmt", text), held("function", "a", "fmt", text, text)}},
		{name: "a function of another enum", path: both, used: held("function", "public", "fmt", "E public.mood"),
			source: [][]driver.Value{held("function", "public", "fmt", "E public.mood")},
			target: [][]driver.Value{held("function", "public", "fmt", "E public.mood"), held("function", "a", "fmt", "E a.color")}},
		{name: "a function both have beside it", path: both, used: held("function", "public", "fmt", text),
			source: [][]driver.Value{held("function", "public", "fmt", text), held("function", "a", "fmt", "S pg_catalog.varchar")},
			target: [][]driver.Value{held("function", "public", "fmt", text), held("function", "a", "fmt", "S pg_catalog.varchar")}},
		{name: "a path of one schema", path: []string{"a"}, used: inA, source: [][]driver.Value{inA}, target: [][]driver.Value{inPublic}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, found := conflictOf(c, test.path, test.used, test.source, test.target, test.created)

			c.Assert(found, qt.IsFalse)
		})
	}
}

// TestConflict_First returns the first by name of two conflicts, and says which
// definition and which object it is about.
func TestConflict_First(t *testing.T) {
	c := qt.New(t)
	from := server{names: [][]driver.Value{held("relation", "public", "z"), held("relation", "public", "b")}}
	from.used = from.names
	there := server{names: [][]driver.Value{held("relation", "a", "z"), held("relation", "a", "b")}}
	source, err := searchednames.On(t.Context(), dbtest.Open(t, from.query).SQL, []string{"a", "public"})
	c.Assert(err, qt.IsNil)
	used, err := searchednames.UsesIn(t.Context(), dbtest.Open(t, from.query).SQL, []string{"b"})
	c.Assert(err, qt.IsNil)
	target, err := searchednames.On(t.Context(), dbtest.Open(t, there.query).SQL, []string{"a", "public"})
	c.Assert(err, qt.IsNil)

	conflict, found := source.Using(used, run(true, true)).Conflict(target)

	c.Assert(found, qt.IsTrue)
	c.Assert(conflict.Source.Name, qt.Equals, "b")
	c.Assert(conflict.Source.String(), qt.Equals, `relation "public"."b"`)
	c.Assert(conflict.By.String(), qt.Equals, `index "v_ix" of materialized view "b"."v"`)
	c.Assert(searchednames.Definition{Type: "view", Schema: "b", Name: "v"}.String(), qt.Equals, `view "b"."v"`)
	c.Assert(source.Path(), qt.DeepEquals, []string{"a", "public"})
	_, found = source.Using(used, run(false, true)).Conflict(target)
	c.Assert(found, qt.IsFalse)
}

func TestReadObjects_FailurePath(t *testing.T) {
	c := qt.New(t)
	failing := server{fails: "pg_catalog.pg_class", err: errors.New("refused")}

	names, namesErr := searchednames.On(t.Context(), dbtest.Open(t, failing.query).SQL, []string{"a", "public"})
	used, usedErr := searchednames.UsesIn(t.Context(), dbtest.Open(t, failing.query).SQL, []string{"b"})
	none, noneErr := searchednames.UsesIn(t.Context(), dbtest.Open(t, failing.query).SQL, nil)

	c.Assert(namesErr, qt.ErrorMatches, "read the names on the search path: refused")
	c.Assert(names, qt.IsNil)
	c.Assert(usedErr, qt.ErrorMatches, "read what the definitions use: refused")
	c.Assert(used, qt.IsNil)
	c.Assert(noneErr, qt.IsNil)
	c.Assert(none, qt.IsNil)
}
