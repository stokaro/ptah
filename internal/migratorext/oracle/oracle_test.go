package oracle_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/oracle"
)

func significant(statement string) []lexer.Token {
	lexr := lexer.NewLexerWithOptions(statement, dialectlexer.Options("oracle"))
	var tokens []lexer.Token
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

// A statement that reads leaves nothing in the session, so a resume can pass
// over it.
func TestSessionEffect(t *testing.T) {
	tests := []struct {
		statement string
		want      migratorext.SessionEffect
	}{
		{statement: "SELECT 1 FROM dual", want: migratorext.SessionEffectNone},
		{statement: "WITH a AS (SELECT 1 AS n FROM dual) SELECT n FROM a", want: migratorext.SessionEffectNone},
		{statement: "EXPLAIN PLAN FOR SELECT 1 FROM dual", want: migratorext.SessionEffectNone},
		{statement: "PURGE RECYCLEBIN", want: migratorext.SessionEffectNone},
		{statement: "ALTER SESSION SET nls_date_format = 'YYYY'", want: migratorext.SessionEffectOnly},
		{statement: "CREATE GLOBAL TEMPORARY TABLE t (a INTEGER)", want: migratorext.SessionEffectNone},
		{statement: "BEGIN DBMS_SESSION.SET_ROLE('app'); END;", want: migratorext.SessionEffectMixed},
		{statement: "<<main>> BEGIN DBMS_SESSION.SET_ROLE('app'); END main;", want: migratorext.SessionEffectMixed},
		{statement: "<<main>> DECLARE x NUMBER; BEGIN INSERT INTO t VALUES (1); END main;", want: migratorext.SessionEffectNone},
		{statement: "<<main>>", want: migratorext.SessionEffectShared},
		{statement: "INSERT INTO t VALUES (1)", want: migratorext.SessionEffectShared},
	}
	for _, test := range tests {
		t.Run(test.statement, func(t *testing.T) {
			c := qt.New(t)
			got := oracle.Services().SessionEffects.SessionEffect(test.statement, significant(test.statement))
			c.Assert(got, qt.Equals, test.want)
		})
	}
}
