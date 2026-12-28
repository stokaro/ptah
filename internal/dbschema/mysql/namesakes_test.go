package mysql_test

import (
	"context"
	"database/sql/driver"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mysql"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/readscope"
)

// namesakeServer is a fake MySQL server that folds names: its databases in the
// order the server lists them, the tables and the views of each, and the
// database the session selected, or none where selected is nil. Every
// question it does not model answers no rows.
type namesakeServer struct {
	selected  any
	databases []string
	tables    map[string][]string
	views     map[string][]string
}

func (s namesakeServer) answer(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(query, "SELECT DATABASE()"):
		return dbtest.QueryResult{Columns: []string{"DATABASE()"}, Rows: [][]driver.Value{{s.selected}}}, nil
	case strings.TrimSpace(query) == mysqlname.FoldsNamesQuery:
		return dbtest.QueryResult{Columns: []string{"folds"}, Rows: [][]driver.Value{{int64(1)}}}, nil
	case strings.Contains(query, "FROM information_schema.SCHEMATA"):
		result := dbtest.QueryResult{Columns: []string{"SCHEMA_NAME", "DEFAULT_CHARACTER_SET_NAME", "DEFAULT_COLLATION_NAME"}}
		for _, database := range s.databases {
			result.Rows = append(result.Rows, []driver.Value{database, "utf8mb4", "utf8mb4_0900_ai_ci"})
		}
		return result, nil
	case strings.Contains(query, "TABLE_TYPE IN ('BASE TABLE'"):
		result := dbtest.QueryResult{Columns: []string{"TABLE_NAME", "TABLE_TYPE", "TABLE_COMMENT", "TABLE_COLLATION", "ROW_FORMAT", "ENGINE", "DEFAULT_ENGINE", "CREATE_OPTIONS"}}
		for _, table := range s.tables[args[0].Value.(string)] {
			result.Rows = append(result.Rows, []driver.Value{table, "BASE TABLE", "", "utf8mb4_0900_ai_ci", "Dynamic", "", "", ""})
		}
		return result, nil
	case strings.Contains(query, "FROM information_schema.COLUMNS") && strings.Contains(query, "COLUMN_COMMENT"):
		var views [][]driver.Value
		for _, view := range s.views[args[0].Value.(string)] {
			views = append(views, []driver.Value{view})
		}
		return fakeViewColumns(views, "a"), nil
	case strings.Contains(query, "FROM information_schema.VIEWS"):
		result := dbtest.QueryResult{Columns: []string{"TABLE_NAME", "VIEW_DEFINITION", "CHECK_OPTION", "SECURITY_TYPE", "DEFINER", "CURRENT_USER()"}}
		for _, view := range s.views[args[0].Value.(string)] {
			result.Rows = append(result.Rows, []driver.Value{view, "select 1 AS `a`", "NONE", "DEFINER", "root@%", "root@%"})
		}
		return result, nil
	}
	return dbtest.QueryResult{}, nil
}

// read reads server with the reader told folding, covering databases.
func (s namesakeServer) read(c *qt.C, folding catalog.NameFolding, databases []string) (*catalog.Database, error) {
	c.Helper()
	return s.readIn(c, c.Context(), folding, databases)
}

// readIn is [namesakeServer.read] under ctx.
func (s namesakeServer) readIn(c *qt.C, ctx context.Context, folding catalog.NameFolding, databases []string) (*catalog.Database, error) {
	c.Helper()
	db := dbtest.Open(c, dbtest.MySQLSession(dbtest.MySQLVersion, dbtest.MySQLAllGrants, s.answer))
	reader := mysql.NewMySQLReader(db.SQL, "")
	reader.SetSchemas(databases)
	reader.SetNameFolding(folding)
	return reader.ReadSchemaContext(ctx)
}

// keepingDatabases is a run whose selectors keep the objects of the databases
// named, and asks each read whether the server folds names, recording the
// answer in folds.
func keepingDatabases(ctx context.Context, folds *[]bool, databases ...string) context.Context {
	return readscope.Selecting(ctx, func(read readscope.Read) []bool {
		*folds = append(*folds, read.FoldsNames)
		kept := make([]bool, len(read.Objects))
		for index, object := range read.Objects {
			kept[index] = slices.Contains(databases, object.Schema)
		}
		return kept
	})
}

// A read of a server that folds names refuses two databases, or two tables
// of one database, that the server holds apart and reads as one name: the
// server answers either name with the rows of the lowered one, so neither
// description would be the server's.
func TestReader_RefusesNamesakes_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		server namesakeServer
		want   []string
	}{
		{
			name:   "two databases of a whole server",
			server: namesakeServer{databases: []string{"NM2", "nm2", "plain"}, tables: map[string][]string{"nm2": {"keep"}}},
			want:   []string{"NM2", "nm2"},
		},
		{
			name:   "two tables of a database a whole-server read covers",
			server: namesakeServer{databases: []string{"db", "plain"}, tables: map[string][]string{"db": {"T", "t"}, "plain": {"a"}}},
			want:   []string{"db.T", "db.t"},
		},
		{
			name:   "two tables of the selected database",
			server: namesakeServer{selected: "db", databases: []string{"db"}, tables: map[string][]string{"db": {"T", "keep", "t"}}},
			want:   []string{"db.T", "db.t"},
		},
		{
			name:   "two views of the selected database",
			server: namesakeServer{selected: "db", databases: []string{"db"}, tables: map[string][]string{"db": {"keep"}}, views: map[string][]string{"db": {"V", "v"}}},
			want:   []string{"db.V", "db.v"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := test.server.read(c, catalog.NameFoldingFolds, nil)

			var namesakes *mysqlname.FoldedNamesakeError
			c.Assert(err, qt.ErrorAs, &namesakes)
			c.Assert(namesakes, qt.DeepEquals, &mysqlname.FoldedNamesakeError{Names: test.want})
			c.Assert(got, qt.IsNil)
		})
	}
}

// A read that covers no namesakes describes the server: a selection that
// leaves both names out, letters the server's case table keeps apart, a table
// named in two databases, and any read of a server not known to fold names.
func TestReader_RefusesNamesakes_HappyPath(t *testing.T) {
	refolded := namesakeServer{databases: []string{"NM2", "nm2", "plain"}, tables: map[string][]string{"nm2": {"keep"}, "plain": {"a"}}}
	tests := []struct {
		name       string
		server     namesakeServer
		folding    catalog.NameFolding
		databases  []string
		wantTables []string
	}{
		{
			name: "a selection that leaves both out", server: refolded, folding: catalog.NameFoldingFolds,
			databases: []string{"plain"}, wantTables: []string{"plain.a"},
		},
		{
			name: "a server that keeps names apart", server: refolded, folding: catalog.NameFoldingExact,
			wantTables: []string{"nm2.keep", "plain.a"},
		},
		{
			name: "a server whose folding nothing said", server: refolded, wantTables: []string{"nm2.keep", "plain.a"},
		},
		{
			name: "letters the server keeps apart, and one name in two databases", folding: catalog.NameFoldingFolds,
			server:     namesakeServer{databases: []string{"s", "ſ"}, tables: map[string][]string{"s": {"ẞ", "ß", "t"}, "ſ": {"T"}}},
			wantTables: []string{"s.t", "s.ß", "s.ẞ", "ſ.T"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := test.server.read(c, test.folding, test.databases)

			c.Assert(err, qt.IsNil)
			names := tableNames(got)
			slices.Sort(names)
			c.Assert(names, qt.DeepEquals, test.wantTables)
		})
	}
}

// A run whose selectors keep two databases the server reads as one is refused
// as a read with no selector is: the selection keeps NM2 and nm2, the first
// of them empty, which only the database itself stands for. The selectors are
// told the server folds names.
func TestReader_RefusesNamesakesTheRunKeeps_FailurePath(t *testing.T) {
	c := qt.New(t)
	server := namesakeServer{databases: []string{"NM2", "nm2", "plain"}, tables: map[string][]string{"nm2": {"keep"}, "plain": {"a"}}}
	var folds []bool

	got, err := server.readIn(c, keepingDatabases(c.Context(), &folds, "NM2", "nm2"), catalog.NameFoldingFolds, nil)

	var namesakes *mysqlname.FoldedNamesakeError
	c.Assert(err, qt.ErrorAs, &namesakes)
	c.Assert(namesakes, qt.DeepEquals, &mysqlname.FoldedNamesakeError{Names: []string{"NM2", "nm2"}})
	c.Assert(got, qt.IsNil)
	c.Assert(folds, qt.Contains, true)
}

// A whole-server read whose run keeps no two names the server reads as one
// describes the server: --include 'plain.*' keeps neither NM2 nor nm2 nor the
// database holding T and t, and a selection that keeps nm2 alone leaves no
// second name to collide with.
func TestReader_RefusesNamesakesTheRunKeeps_HappyPath(t *testing.T) {
	server := namesakeServer{
		databases: []string{"NM2", "nm2", "plain", "tdb"},
		tables:    map[string][]string{"nm2": {"keep"}, "plain": {"a"}, "tdb": {"T", "t"}},
	}
	tests := []struct {
		name       string
		kept       []string
		wantTables []string
	}{
		{name: "a selection that keeps neither", kept: []string{"plain"}, wantTables: []string{"nm2.keep", "plain.a", "tdb.T", "tdb.t"}},
		{name: "a selection that keeps one database of the pair", kept: []string{"nm2", "plain"}, wantTables: []string{"nm2.keep", "plain.a", "tdb.T", "tdb.t"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var folds []bool

			got, err := server.readIn(c, keepingDatabases(c.Context(), &folds, test.kept...), catalog.NameFoldingFolds, nil)

			c.Assert(err, qt.IsNil)
			names := tableNames(got)
			slices.Sort(names)
			c.Assert(names, qt.DeepEquals, test.wantTables)
		})
	}
}
