package goschema

import (
	"errors"
	"strings"

	"ptah.run/internal/lexer"
	"ptah.run/internal/normalize"
)

func splitTableChecks(value string) ([]string, error) {
	var checks []string
	depth, start := 0, 0
	quotes := normalize.Quoting{EscapeStrings: true}
	scan := lexer.NewLexerWithOptions(value, lexer.Options{
		StandardStrings: true, PostgreSQLEscapeStrings: true, LiteralBacktickBackslashes: true,
	})
	for tok := scan.NextToken(); tok.Type != lexer.TokenEOF; tok = scan.NextToken() {
		if tok.Type == lexer.TokenString || tok.Type == lexer.TokenIdentifier && strings.HasPrefix(tok.Value, "`") {
			if !closedTableCheckQuote(tok, value, quotes) {
				return nil, errors.New("unclosed quoted text")
			}
		}
		if tok.Type != lexer.TokenOperator {
			continue
		}
		switch tok.Value {
		case "(":
			depth++
		case ")":
			depth--
			if depth < 0 {
				return nil, errors.New("unmatched closing parenthesis")
			}
		case ",":
			if depth == 0 {
				if check := strings.TrimSpace(value[start:tok.Start]); check != "" {
					checks = append(checks, check)
				}
				start = tok.End
			}
		}
	}
	if depth != 0 {
		return nil, errors.New("unclosed parenthesis")
	}
	if check := strings.TrimSpace(value[start:]); check != "" {
		checks = append(checks, check)
	}
	return checks, nil
}

func closedTableCheckQuote(tok lexer.Token, value string, quotes normalize.Quoting) bool {
	if strings.HasPrefix(tok.Value, "$") {
		length, ok := lexer.PostgreSQLDollarTags.OpeningTag(tok.Value)
		return ok && len(tok.Value) >= 2*length && strings.HasSuffix(tok.Value, tok.Value[:length])
	}
	start := tok.Start
	if tok.Value[0] == 'e' || tok.Value[0] == 'E' {
		start++
	}
	end, closed := quotes.ClosingQuote(value, start)
	return closed && end+1 == tok.End
}
