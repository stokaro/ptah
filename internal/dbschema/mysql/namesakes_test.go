package mysql_test

import (
	"database/sql/driver"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mysql"
	"ptah.run/internal/mysqlname"
)

// namesakeServer is a fake MySQL server that folds names: its databases in the
// order the server lists them, the tables of each, and the database the
// session selected, or none where selected is nil. Every question it does not
// model answers no rows.
type namesakeServer struct {
	selected  any
	databases []string
	tables    map[string][]string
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
	case strings.Contains(query, "TABLE_TYPE = 'BASE TABLE'"):
		result := dbtest.QueryResult{Columns: []string{"TABLE_NAME", "TABLE_TYPE", "TABLE_COMMENT", "TABLE_COLLATION", "ROW_FORMAT"}}
		for _, table := range s.tables[args[0].Value.(string)] {
			result.Rows = append(result.Rows, []driver.Value{table, "BASE TABLE", "", "utf8mb4_0900_ai_ci", "Dynamic"})
		}
		return result, nil
	}
	return dbtest.QueryResult{}, nil
}

// read reads server with the reader told folding, covering databases.
func (s namesakeServer) read(c *qt.C, folding catalog.NameFolding, databases []string) (*catalog.Database, error) {
	c.Helper()
	db := dbtest.Open(c, dbtest.MySQLSession(dbtest.MySQLVersion, dbtest.MySQLAllGrants, s.answer))
	reader := mysql.NewMySQLReader(db.SQL, "")
	reader.SetSchemas(databases)
	reader.SetNameFolding(folding)
	return reader.ReadSchemaContext(c.Context())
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
