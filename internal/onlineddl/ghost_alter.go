package onlineddl

import (
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlstored"
)

// validateGhostAlter keeps a new unique or primary key out of gh-ost. Its
// INSERT IGNORE copy can skip rows that would make a plain ALTER fail.
func validateGhostAlter(info catalog.ServerInfo, target AlterTarget) error {
	server := mysqlstored.Server{Dialect: info.Dialect, VersionID: mysqlstored.VersionID(info.Version)}
	modes := []mysqlstored.Server{server}
	// gh-ost uses its own sessions. A backslash can change where a quote ends,
	// so check both escape modes and ANSI_QUOTES when they can read differently.
	if strings.Contains(target.Clause, `\`) {
		noEscapes, ansi, ansiNoEscapes := server, server, server
		noEscapes.NoBackslashEscapes = true
		ansi.AnsiQuotes = true
		ansiNoEscapes.AnsiQuotes, ansiNoEscapes.NoBackslashEscapes = true, true
		modes = append(modes, noEscapes, ansi, ansiNoEscapes)
	}
	for _, mode := range modes {
		tokens, err := mysqlstored.Tokens(mode, target.Clause)
		if err != nil {
			return fmt.Errorf("cannot check gh-ost ALTER on table %s for new unique keys: %w", target.Table, err)
		}
		if anyAlterClause(tokens, clauseAddsUniqueKey) {
			return fmt.Errorf("gh-ost can skip rows when adding a primary or unique key to table %s. Use online_ddl_tool=none to run a plain ALTER TABLE", target.Table)
		}
	}
	return nil
}

func anyAlterClause(tokens []lexer.Token, matches func([]lexer.Token) bool) bool {
	start, depth := 0, 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth == 0 && token.MatchOperatorValue(","):
			if matches(tokens[start:i]) {
				return true
			}
			start = i + 1
		}
	}
	return matches(tokens[start:])
}

func clauseAddsUniqueKey(tokens []lexer.Token) bool {
	if len(tokens) < 2 {
		return false
	}
	verb, body := tokens[0], tokens[1:]
	add := verb.MatchIdentifierValue("ADD")
	if !add && !verb.MatchIdentifierValue("CHANGE") && !verb.MatchIdentifierValue("MODIFY") {
		return false
	}
	column := !add || columnAddition(body[0])
	for _, token := range body {
		if token.MatchIdentifierValue("UNIQUE") || token.MatchIdentifierValue("PRIMARY") ||
			column && token.MatchIdentifierValue("KEY") {
			return true
		}
	}
	return column && addsSerialColumn(tokens)
}

// MySQL's SERIAL type and SERIAL DEFAULT VALUE column attribute each imply a
// unique key. SERIAL can also be the name of a column, so read its position.
func addsSerialColumn(clause []lexer.Token) bool {
	verb, tokens := clause[0], clause[1:]
	if tokens[0].MatchIdentifierValue("COLUMN") {
		tokens = tokens[1:]
	}
	if len(tokens) >= 3 && tokens[0].MatchIdentifierValue("IF") &&
		tokens[1].MatchIdentifierValue("NOT") && tokens[2].MatchIdentifierValue("EXISTS") {
		tokens = tokens[3:]
	} else if len(tokens) >= 2 && tokens[0].MatchIdentifierValue("IF") && tokens[1].MatchIdentifierValue("EXISTS") {
		tokens = tokens[2:]
	}
	if len(tokens) >= 2 && tokens[0].MatchOperatorValue("(") && tokens[len(tokens)-1].MatchOperatorValue(")") {
		return anyAlterClause(tokens[1:len(tokens)-1], serialDefinition)
	}
	if verb.MatchIdentifierValue("CHANGE") && len(tokens) > 0 {
		tokens = tokens[1:]
	}
	return serialDefinition(tokens)
}

func serialDefinition(tokens []lexer.Token) bool {
	if len(tokens) < 2 {
		return false
	}
	if tokens[1].MatchIdentifierValue("SERIAL") {
		return true
	}
	for i := 2; i+2 < len(tokens); i++ {
		if tokens[i].MatchIdentifierValue("SERIAL") && tokens[i+1].MatchIdentifierValue("DEFAULT") &&
			tokens[i+2].MatchIdentifierValue("VALUE") {
			return true
		}
	}
	return false
}

// In a column definition, bare KEY is shorthand for PRIMARY KEY. An ADD that
// starts with one of these words instead adds a table-level object.
func columnAddition(first lexer.Token) bool {
	for _, nonColumn := range [...]string{
		"CHECK", "CONSTRAINT", "FOREIGN", "FULLTEXT", "INDEX", "KEY", "PARTITION", "PERIOD", "SPATIAL",
	} {
		if first.MatchIdentifierValue(nonColumn) {
			return false
		}
	}
	return true
}
