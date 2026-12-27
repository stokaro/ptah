package onlineddl

import (
	"strings"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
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
	target, _ := alterTable(stmt)
	return target, target.Table != ""
}

// alterTable reports whether the statement starts with ALTER TABLE even if
// its target is unreadable. A tool directive must refuse that case.
func alterTable(stmt string) (AlterTarget, bool) {
	lex := lexer.NewLexerWithOptions(stmt, dialectlexer.Options("mariadb"))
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
