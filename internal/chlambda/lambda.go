// Package chlambda handles server-scoped ClickHouse SQL functions. Their
// argument names are part of the lambda, with no parameter or return types.
package chlambda

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/precedence"
)

// Enabled reports whether a dialect declares functions as lambdas.
func Enabled(dialect string) bool {
	d, ok := platform.Lookup(dialect)
	return ok && d.Grammar.Routines.Lambda
}

// Validate checks the argument list and confines the body to one expression.
func Validate(name, body string) error {
	_, err := parse(name, body)
	return err
}

// Same compares the declaration with the server's normalized lambda spelling.
func Same(name, desired, observed string) bool {
	a, e := parse(name, desired)
	b, f := parse(name, observed)
	return e == nil && f == nil && a == b
}

// FromCatalog extracts the lambda from system.functions.create_query.
func FromCatalog(name, query string) (string, error) {
	query = strings.TrimSuffix(strings.TrimSpace(query), ";")
	values, err := tokens(query)
	if err != nil {
		return "", err
	}
	if len(values) < 5 || !values[0].MatchIdentifierValue("CREATE") {
		return "", fmt.Errorf("missing CREATE FUNCTION")
	}
	i := 1
	if values[i].MatchIdentifierValue("OR") && values[i+1].MatchIdentifierValue("REPLACE") {
		i += 2
	}
	if i+3 >= len(values) || !values[i].MatchIdentifierValue("FUNCTION") || !values[i+2].MatchIdentifierValue("AS") {
		return "", fmt.Errorf("expected FUNCTION name AS lambda")
	}
	actual, ok := chcolumn.UnquoteIdentifier(values[i+1].Value)
	if !ok || actual != name {
		return "", fmt.Errorf("definition names another function")
	}
	body := query[values[i+3].Start:values[len(values)-1].End]
	return body, Validate(name, body)
}

func tokens(body string) ([]lexer.Token, error) {
	scanner := lexer.NewLexerWithOptions(body, dialectlexer.Options(platform.ClickHouse))
	var out []lexer.Token
	var depth int
	for t := scanner.NextToken(); t.Type != lexer.TokenEOF; t = scanner.NextToken() {
		switch t.Type {
		case lexer.TokenWhitespace:
			continue
		case lexer.TokenComment, lexer.TokenSemicolon:
			return nil, fmt.Errorf("a ClickHouse lambda cannot contain a comment or statement delimiter")
		}
		switch t.Value {
		case "(":
			depth++
		case ")":
			depth--
		}
		if depth < 0 {
			return nil, fmt.Errorf("unmatched closing parenthesis in lambda")
		}
		out = append(out, t)
	}
	if depth != 0 || scanner.Err() != nil {
		return nil, fmt.Errorf("unfinished ClickHouse lambda")
	}
	return out, nil
}
func parse(name, body string) (string, error) {
	if strings.TrimSpace(name) == "" || strings.ContainsAny(name, ".\x00") {
		return "", fmt.Errorf("ClickHouse SQL functions need an unqualified name")
	}
	ts, err := tokens(body)
	if err != nil {
		return "", err
	}
	malformed := fmt.Errorf("ClickHouse function %q requires a lambda of the form (x) -> expression", name)
	if len(ts) < 3 {
		return "", malformed
	}
	var key strings.Builder
	i, ok := parameters(ts, &key)
	if !ok {
		return "", malformed
	}
	if i >= len(ts)-1 {
		return "", malformed
	}
	switch {
	case ts[i].Value == "->":
		i++
	case ts[i].Value == "-" && ts[i+1].Value == ">" && ts[i].End == ts[i+1].Start:
		i += 2
	default:
		return "", malformed
	}
	if i >= len(ts) {
		return "", malformed
	}
	for j := i; j < len(ts); j++ {
		if j+1 < len(ts) && ts[j+1].Value == "(" && chcolumn.ComparableIdentifier(ts[j].Value) == name {
			return "", fmt.Errorf("ClickHouse SQL function %q cannot call itself", name)
		}
	}
	expression := body[ts[i].Start:ts[len(ts)-1].End]
	canonical, ok := precedence.Canonical(expression, precedence.ClickHouseOperators, dialectlexer.Options(platform.ClickHouse))
	if !ok {
		for _, t := range ts[i:] {
			fmt.Fprintf(&key, "%q ", t.Value)
		}
	} else {
		key.WriteString(canonical)
	}
	return key.String(), nil
}

func parameters(ts []lexer.Token, key *strings.Builder) (int, bool) {
	i := 0
	parens := ts[i].Value == "("
	if parens {
		i++
	}
	params := make(map[string]bool)

	if !parens || ts[i].Value != ")" {
		for {
			if i >= len(ts) || ts[i].Type != lexer.TokenIdentifier {
				return 0, false
			}
			arg, ok := chcolumn.UnquoteIdentifier(ts[i].Value)
			if !ok || arg == "" || params[arg] {
				return 0, false
			}
			params[arg] = true
			fmt.Fprintf(key, "%q,", arg)
			i++
			if !parens || i == len(ts) || ts[i].Value != "," {
				break
			}
			i++
		}
	}
	if parens {
		if i == len(ts) || ts[i].Value != ")" {
			return 0, false
		}
		i++
	}
	return i, true
}
