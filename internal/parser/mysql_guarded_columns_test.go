package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/parser"
)

func TestParseRejectsUnsupportedGuardedColumnAttributes(t *testing.T) {
	tests := []struct {
		dialect, attribute, ddl string
	}{
		{dialect: "mysql", attribute: "SRID", ddl: "CREATE TABLE geom (p POINT NOT NULL /*!80003 SRID 4326 */)"},
		{dialect: "mysql", attribute: "INVISIBLE", ddl: "CREATE TABLE geom (p INT /*!80023 INVISIBLE */)"},
		{dialect: "mariadb", attribute: "INVISIBLE", ddl: "CREATE TABLE geom (p INT DEFAULT (1) /*M!100301 INVISIBLE */)"},
	}
	for _, test := range tests {
		t.Run(test.dialect+" "+test.attribute, func(t *testing.T) {
			c := qt.New(t)
			_, err := parser.NewParser(test.ddl, parser.WithDialect(test.dialect), parser.WithSQL(builtintest.Runtime().SQL())).Parse()
			c.Assert(err, qt.ErrorMatches, ".*column \"p\" of table \"geom\".*version-guarded "+test.attribute+".*")
		})
	}
}
