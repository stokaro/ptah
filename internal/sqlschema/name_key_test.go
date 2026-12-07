package sqlschema_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/sqlschema"
)

// TestNameKey_HappyPath keys names as each server compares the names of its
// tables' namespace, one part of a qualified name at a time.
func TestNameKey_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		folding catalog.NameFolding
		in      string
		want    string
	}{
		{name: "SQLite folds ASCII letters", dialect: "sqlite", in: "Main.Users", want: "main.users"},
		{name: "SQLite keeps other letters", dialect: "sqlite", in: "Ärger", want: "Ärger"},
		{name: "ClickHouse compares exactly", dialect: "clickhouse", in: "App.W", want: "App.W"},
		{name: "PostgreSQL compares exactly", dialect: "postgres", in: "T", want: "T"},
		{name: "PostgreSQL cuts a long name", dialect: "postgres", in: strings.Repeat("a", 64), want: strings.Repeat("a", 63)},
		{name: "MySQL compares exactly without a connection", dialect: "mysql", in: "T", want: "T"},
		{name: "MySQL folds ASCII letters where the connection read a fold", dialect: "mysql", folding: catalog.NameFoldingFolds, in: "T", want: "t"},
		{name: "SQL Server ignores trailing spaces", dialect: "sqlserver", in: "t ", want: "t"},
		{name: "Oracle keys a quoted name as stored", dialect: "oracle", in: `"orders"`, want: "orders"},
		{name: "Oracle keys a bare name in upper case", dialect: "oracle", in: "ORDERS", want: "ORDERS"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := sqlschema.NameKey(test.dialect, test.folding)(test.in)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestTableMemberKey_HappyPath keys a name qualified by its table: the table
// as [sqlschema.NameKey] keys it, and the last part as the server compares
// index names.
func TestTableMemberKey_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		in      string
		want    string
	}{
		{name: "MySQL keeps the table's case and folds the index name", dialect: "mysql", in: "T.IDX", want: "T.idx"},
		{name: "MySQL folds a name of one part", dialect: "mysql", in: "IDX", want: "idx"},
		{name: "SQLite folds both", dialect: "sqlite", in: "T.IDX", want: "t.idx"},
		{name: "PostgreSQL compares both exactly", dialect: "postgres", in: "app.T.IDX", want: "app.T.IDX"},
		{name: "ClickHouse compares both exactly", dialect: "clickhouse", in: "T.IX", want: "T.IX"},
		{name: "Oracle keeps a quoted index name apart", dialect: "oracle", in: `T."idx"`, want: `T."idx"`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := sqlschema.TableMemberKey(test.dialect, catalog.NameFoldingUnknown)(test.in)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}
