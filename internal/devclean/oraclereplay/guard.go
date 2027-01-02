// Package oraclereplay confines Oracle replay to a dedicated account.
package oraclereplay

import (
	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Services returns the Oracle account guard.
func Services() []replay.Service {
	return []replay.Service{{Dialect: platform.Oracle, Guard: guard{}}}
}

type guard struct{}

// Validate accepts local schema statements. Trust can authorize stored
// code but cannot change the session, the lock or the scope of cleanup.
func (guard) Validate(stmt string, scope replay.Scope) error {
	for _, part := range sqlutil.SplitStatementsWithCommentsForDialect(stmt, platform.Oracle) {
		tokens := replay.Tokens(part, dialectlexer.Options(platform.Oracle))
		if err := validate(tokens, scope); err != nil {
			return err
		}
	}
	return nil
}

func validate(tokens []lexer.Token, scope replay.Scope) error {
	if len(tokens) == 0 {
		return nil
	}
	if replay.ContainsIdentifier(tokens, "PTAH_LOCKS") {
		return refuse("dev lock table")
	}
	for i, tok := range tokens {
		if tok.MatchOperatorValue("@") {
			return refuse("database link")
		}
		if tok.MatchOperatorValue(".") && !scope.TrustedSQL && i > 0 && tokens[i-1].Type == lexer.TokenIdentifier {
			return refuse("qualified object outside the dev account")
		}
		switch replay.Keyword(tokens, i) {
		case "DATABASE", "TABLESPACE", "DIRECTORY", "PUBLIC", "EXTERNAL", "DBMS_LOCK", "ORGANIZATION", "LIBRARY", "CONTAINER", "SESSION", "SYSTEM", "DBMS_SQL":
			return refuse("server or session state")
		}
	}
	first := replay.Keyword(tokens, 0)
	switch first {
	case "CREATE", "ALTER", "DROP", "TRUNCATE":
		return validateDDL(tokens, scope)
	case "INSERT", "UPDATE", "DELETE", "MERGE", "SELECT", "COMMENT", "RENAME":
		if scope.TrustedSQL {
			return nil
		}
		// A local-looking statement can resolve a public synonym or a function
		// outside the account. Only ordinary table comments are self-contained.
		if first == "COMMENT" && lexer.KeywordsAt(tokens, 1, "ON", "TABLE") {
			return nil
		}
	}
	return refuse("statement outside the supported account DDL")
}

func validateDDL(tokens []lexer.Token, scope replay.Scope) error {
	i := replay.StatementObjectKindIndex(tokens)
	// PACKAGE is a PL/SQL unit. The cross-engine object reader handles
	// CREATE OR REPLACE for functions and procedures but has no PACKAGE.
	if replay.Keyword(tokens, 1) == "PACKAGE" {
		i = 1
	}
	if lexer.KeywordsAt(tokens, 1, "OR", "REPLACE", "PACKAGE") {
		i = 3
	}
	if i < 0 {
		return refuse("unrecognized DDL")
	}
	kind := replay.Keyword(tokens, i)
	switch kind {
	case "TABLE", "SEQUENCE", "INDEX", "UNIQUE", "VIEW", "MATERIALIZED", "DOMAIN", "TYPE":
	case "FUNCTION", "PROCEDURE", "PACKAGE", "TRIGGER", "SYNONYM":
		if !scope.TrustedSQL {
			return refuse("stored code or synonym")
		}
	default:
		return refuse("object outside the dev account")
	}
	if kind == "MATERIALIZED" && (!lexer.KeywordsAt(tokens, i, "MATERIALIZED", "VIEW") || replay.Keyword(tokens, i+2) == "LOG") {
		return refuse("materialized view log")
	}
	if kind == "UNIQUE" && replay.Keyword(tokens, i+1) != "INDEX" {
		return refuse("unsupported object")
	}
	j := replay.ObjectNameIndex(tokens, i)
	if kind == "PACKAGE" && replay.Keyword(tokens, j) == "BODY" {
		j++
	}
	name, _ := replay.QualifiedIdentifierAt(tokens, j)
	if len(name) != 1 {
		return refuse("DDL target outside the dev account")
	}
	if !scope.TrustedSQL {
		for _, word := range []string{"SELECT", "AS", "REFERENCES", "EXECUTE"} {
			if replay.ContainsKeywords(tokens, word) {
				return refuse("reference that needs trusted SQL")
			}
		}
		// A sequence's pseudo-column is a name, which quotes do not hide.
		for _, name := range []string{"NEXTVAL", "CURRVAL"} {
			if replay.ContainsIdentifier(tokens, name) {
				return refuse("reference that needs trusted SQL")
			}
		}
	}
	return nil
}

func refuse(operation string) error { return replay.Refuse(platform.Oracle, operation) }
