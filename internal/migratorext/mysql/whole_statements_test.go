package mysql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext/mysql"
)

func significant(statement string) []lexer.Token {
	lexr := lexer.NewLexerWithOptions(statement, dialectlexer.Options("mysql"))
	var tokens []lexer.Token
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

// TestWholeStatements_RunsWhole states what each engine undoes in full when it
// refuses a statement. MariaDB takes the objects of a list one by one.
func TestWholeStatements_RunsWhole(t *testing.T) {
	tests := []struct {
		statement string
		mysql     bool
		mariadb   bool
	}{
		{statement: "ALTER TABLE t ADD COLUMN a INT, ADD COLUMN b INT", mysql: true, mariadb: true},
		{statement: "CREATE TABLE t (a INT, b INT)", mysql: true, mariadb: true},
		{statement: "CREATE FULLTEXT INDEX i ON t (a, b)", mysql: true, mariadb: true},
		{statement: "CREATE OR REPLACE TABLE t (a INT)", mysql: true, mariadb: false},
		{statement: "DROP TABLE t", mysql: true, mariadb: true},
		{statement: "DROP TABLE t, u", mysql: true, mariadb: false},
		{statement: "DROP INDEX i ON t", mysql: true, mariadb: true},
		{statement: "RENAME TABLE t TO u", mysql: true, mariadb: true},
		{statement: "RENAME TABLE t TO u, v TO w", mysql: true, mariadb: false},
		{statement: "TRUNCATE TABLE t", mysql: true, mariadb: true},
		{statement: "CREATE USER a", mysql: true, mariadb: true},
		{statement: "CREATE USER a, b", mysql: true, mariadb: false},
		{statement: "GRANT SELECT, INSERT ON t TO a", mysql: true, mariadb: true},
		{statement: "GRANT SELECT ON t TO a, b", mysql: true, mariadb: false},
		{statement: "REVOKE SELECT, INSERT ON t FROM a", mysql: true, mariadb: true},
		{statement: "REVOKE SELECT ON t FROM a, b", mysql: true, mariadb: false},
		{statement: "SET SESSION lock_wait_timeout = 5", mysql: true, mariadb: true},
		{statement: "OPTIMIZE TABLE t", mysql: false, mariadb: false},
		{statement: "LOAD DATA INFILE 'x' INTO TABLE t", mysql: false, mariadb: false},
	}
	for _, test := range tests {
		t.Run(test.statement, func(t *testing.T) {
			c := qt.New(t)
			tokens := significant(test.statement)
			c.Assert(mysql.MySQL().WholeStatements.RunsWhole(tokens), qt.Equals, test.mysql)
			c.Assert(mysql.MariaDB().WholeStatements.RunsWhole(tokens), qt.Equals, test.mariadb)
		})
	}
}
