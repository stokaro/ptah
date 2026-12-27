package onlineddl

import (
	"strings"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlsafety"
)

// AlterTarget is the parsed target of an ALTER TABLE statement.
type AlterTarget struct {
	// Schema is the explicit schema qualifier, empty when the table
	// reference is unqualified.
	Schema string
	// Table is the bare table name, quoting stripped.
	Table string
	// Clause is everything after the table reference — the value passed to
	// the tool's --alter flag.
	Clause string
}

// ParseAlterTable reads the target of an ALTER TABLE and keeps the original
// text of its clause, including executable comments.
func ParseAlterTable(stmt string) (AlterTarget, bool) {
	target, _ := alterTable(stmt, "mysql")
	return target, target.Table != ""
}

// alterTable reports whether the statement starts with ALTER TABLE even if
// its target is unreadable. A tool directive must refuse that case.
func alterTable(stmt, dialect string) (AlterTarget, bool) {
	target, alter := readAlterTarget(stmt, dialect)
	// A server version can activate a different target inside a comment.
	// Keep executable text in the clause, but never choose a table on a guess.
	if strings.Contains(stmt, "/*!") || strings.Contains(stmt, "/*M!") {
		expanded, executes := readAlterTarget(sqlsafety.SQLForAssessment(stmt, dialect), dialect)
		if alter != executes || expanded.Table != target.Table || expanded.Schema != target.Schema {
			return AlterTarget{}, alter || executes
		}
	}
	return target, alter
}

func readAlterTarget(stmt, dialect string) (AlterTarget, bool) {
	lex := lexer.NewLexerWithOptions(stmt, dialectlexer.Options(dialect))
	next := func() lexer.Token {
		for {
			tok := lex.NextToken()
			if tok.Type != lexer.TokenComment && tok.Type != lexer.TokenWhitespace {
				return tok
			}
		}
	}
	word := next()
	if !word.MatchIdentifierValue("ALTER") {
		return AlterTarget{}, false
	}
	word = next()
	for _, modifier := range []string{"ONLINE", "IGNORE"} {
		if word.MatchIdentifierValue(modifier) {
			word = next()
		}
	}
	if !word.MatchIdentifierValue("TABLE") {
		return AlterTarget{}, false
	}
	word = next()
	if word.MatchIdentifierValue("IF") {
		word = next()
		if !word.MatchIdentifierValue("EXISTS") {
			return AlterTarget{}, true
		}
		word = next()
	}
	target := AlterTarget{Table: tableIdentifier(word)}
	if target.Table == "" {
		return AlterTarget{}, true
	}
	word = next()
	if word.Value == "." {
		target.Schema, target.Table = target.Table, tableIdentifier(next())
		word = next()
	}
	if target.Table == "" || word.Type == lexer.TokenEOF || word.Type == lexer.TokenSemicolon || word.Value == "." {
		return AlterTarget{}, true
	}
	target.Clause = strings.TrimSpace(stmt[word.Start:])
	return target, true
}

func tableIdentifier(tok lexer.Token) string {
	if tok.Type != lexer.TokenIdentifier || tok.Value == "" {
		return ""
	}
	if tok.Value[0] != '`' {
		return tok.Value
	}
	if len(tok.Value) < 3 || !strings.HasSuffix(tok.Value, "`") {
		return ""
	}
	return strings.ReplaceAll(tok.Value[1:len(tok.Value)-1], "``", "`")
}
