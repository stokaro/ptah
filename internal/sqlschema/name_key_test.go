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
