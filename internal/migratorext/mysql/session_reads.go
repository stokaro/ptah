package mysql

import (
	"regexp"
	"slices"

	"ptah.run/internal/lexer"
)

// sessionReads finds the statements whose session state a new session cannot be
// given again.
type sessionReads struct{ dialect string }

// UnrestorableRead returns such a statement. A fresh MySQL session cannot
// recover generated IDs or row counts. SET can restore a literal or a system
// setting, but evaluating an expression again can silently choose a different
// key.
func (r sessionReads) UnrestorableRead(statements []string, prefix int) int {
	for index, statement := range statements {
		tokens := significantTokens(statement, r.dialect)
		if len(tokens) == 0 {
			continue
		}
		replay := tokens[0].MatchIdentifierValue("SET")
		if index < prefix && !replay {
			if writesUserVariable(tokens) {
				return index
			}
			continue
		}
		for i, token := range tokens {
			if anyWord(token, "LAST_INSERT_ID", "ROW_COUNT", "FOUND_ROWS") && i+1 < len(tokens) && tokens[i+1].Value == "(" {
				return index
			}
		}
		if replay && index < prefix && !restorableVariables(tokens) {
			return index
		}
	}
	return -1
}

// Even a durable INSERT or UPDATE can assign @name inside an expression.
// The row commits, but replaying only an earlier SET restores the wrong
// value. Outside SET, = is a comparison and := writes the variable.
func writesUserVariable(tokens []lexer.Token) bool {
	var userVariable bool
	for i := 0; i < len(tokens); i++ {
		token := tokens[i]
		if token.Type == lexer.TokenString {
			continue
		}
		switch token.Value {
		case "@":
			if i+1 < len(tokens) && tokens[i+1].Value == "@" {
				i++
				continue
			}
			if i > 0 && tokens[i-1].MatchIdentifierValue("INTO") {
				return true
			}
			userVariable = true
		case ":=", ":":
			if userVariable && (token.Value == ":=" || i+1 < len(tokens) && tokens[i+1].Value == "=") {
				return true
			}
		}
	}
	return false
}

func restorableVariables(tokens []lexer.Token) bool {
	for i := 1; i < len(tokens); i++ {
		if tokens[i].Value != "@" {
			continue
		}
		if i+1 < len(tokens) && tokens[i+1].Value == "@" {
			i++
			continue
		}
		end := i + 1
		for end < len(tokens) && tokens[end].Value != "," && tokens[end].Value != ";" {
			end++
		}
		assignment := tokens[i+1 : end]
		equals := slices.IndexFunc(assignment, func(token lexer.Token) bool { return token.Value == "=" })
		if equals < 0 || !restorableVariableValue(assignment[equals+1:]) {
			return false
		}
		i = end
	}
	return true
}

var numericVariable = regexp.MustCompile(`^[0-9]+([.][0-9]+)?$`)

func restorableVariableValue(value []lexer.Token) bool {
	switch len(value) {
	case 1:
		return value[0].Type == lexer.TokenString || numericVariable.MatchString(value[0].Value) || anyWord(value[0], "NULL", "TRUE", "FALSE")
	case 3:
		return value[0].Value == "@" && value[1].Value == "@" && value[2].Type == lexer.TokenIdentifier
	case 5:
		return value[0].Value == "@" && value[1].Value == "@" && anyWord(value[2], "SESSION", "LOCAL", "GLOBAL") && value[3].Value == "." && value[4].Type == lexer.TokenIdentifier
	default:
		return false
	}
}
