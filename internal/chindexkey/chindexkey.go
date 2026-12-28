// Package chindexkey reads the key of a ClickHouse data-skipping index: it
// joins an index's key parts into the expression ADD INDEX takes, and decides
// whether a declared key and the one system.data_skipping_indices reports are
// one key. The ClickHouse renderer and the shared schema comparison both ask
// it, so the two cannot disagree about what an index's key is.
package chindexkey

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/precedence"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlreach"
)

// Written returns parts as they stand in the key ADD INDEX takes: an
// expression as it is written, and a column name quoted as ClickHouse quotes a
// name. Written bare, a column named x-y is the expression x - y, which the
// server builds and reports back as the key, so no later plan sees the
// difference; and a name holding a backtick or a backslash is refused when
// the plan runs. Measured on ClickHouse 24.10 and 26.10, the quoted name
// builds an index on the column, reported as `x-y`. A part with neither stays
// empty, for the check that refuses a key with no parts to report.
func Written(parts []schemamodel.IndexPart) []string {
	written := make([]string, 0, len(parts))
	for _, part := range parts {
		switch expression := strings.TrimSpace(part.Expr); {
		case expression != "":
			written = append(written, expression)
		case part.Name != "":
			written = append(written, sqlident.Quote(platform.ClickHouse, part.Name))
		default:
			written = append(written, "")
		}
	}
	return written
}

// ReadParts recovers the column names from a catalog key consisting entirely
// of identifiers. The server reports a tuple key as a comma-separated list.
// A key with any expression is kept whole in the server's spelling.
func ReadParts(expression string) []catalog.IndexPart {
	tokens := sqlreach.SignificantTokens(expression, true, platform.ClickHouse)
	if len(tokens)%2 == 0 {
		return []catalog.IndexPart{{Expr: expression}}
	}
	parts := make([]catalog.IndexPart, 0, len(tokens)/2+1)
	for position, token := range tokens {
		if position%2 == 1 {
			if !token.MatchOperatorValue(",") {
				return []catalog.IndexPart{{Expr: expression}}
			}
			continue
		}
		name, ok := readColumn(token)
		if !ok {
			return []catalog.IndexPart{{Expr: expression}}
		}
		parts = append(parts, catalog.IndexPart{Name: name})
	}
	return parts
}

func readColumn(token lexer.Token) (string, bool) {
	if token.Type != lexer.TokenIdentifier && (token.Type != lexer.TokenString || !strings.HasPrefix(token.Value, `"`)) {
		return "", false
	}
	name, ok := chcolumn.UnquoteIdentifier(token.Value)
	if !ok || name == "" {
		return "", false
	}
	// A bare word such as NULL can change meaning when quoted as a column.
	quoted := sqlident.Quote(platform.ClickHouse, name)
	return name, chcolumn.ComparableIdentifier(token.Value) == chcolumn.ComparableIdentifier(quoted)
}

// Reported returns the key of an index a catalog describes, written as
// [Written] writes it. A live read carries the parts from [ReadParts]. A
// catalog projected from a declaration carries the declared parts, or only
// column names when the declaration names no parts.
func Reported(index catalog.Index) []string {
	parts := make([]schemamodel.IndexPart, 0, max(len(index.Parts), len(index.Columns)))
	for _, part := range index.Parts {
		parts = append(parts, schemamodel.IndexPart{Name: part.Name, Expr: part.Expr})
	}
	if len(index.Parts) == 0 {
		for _, column := range index.Columns {
			parts = append(parts, schemamodel.IndexPart{Name: column})
		}
	}
	return Written(parts)
}

// Expression joins an index's key parts into the expression ADD INDEX takes.
// Several parts form one tuple. A single part is used as written unless it is
// itself a comma-separated list, which is how system.data_skipping_indices
// reports the key of `INDEX i (a, b)`: ADD INDEX would read the bare list as
// the end of its expression, so the list becomes a tuple too. Commas inside
// parentheses, brackets, braces or string literals do not count. No parts
// yield an empty string.
func Expression(parts []string) string {
	switch {
	case len(parts) == 0:
		return ""
	case len(parts) == 1 && !topLevelList(parts[0]):
		return parts[0]
	default:
		return "(" + strings.Join(parts, ", ") + ")"
	}
}

// Same reports whether two key part lists are one index key.
//
// ClickHouse stores the key expression in its own formatting, and a
// comparison of the text as written would rebuild an index nobody changed.
// Measured on 26.9.14, system.data_skipping_indices reports `LOWER(a)` as
// `lower(a)`, `(a,b)` and `tuple(a, b)` as `a, b`, `b * 2 + 1` as
// `(b * 2) + 1`, and `cityHash64(a)%10` as `cityHash64(a) % 10`. So both
// sides ignore spacing and the outer tuple spelling. Column names keep
// their case. Only the precedence parser can decide whether parentheses
// change the result. Keys that differ in tokens are compared as the
// operations [precedence.Canonical] reads under ClickHouse's precedence, so a
// key written with CASE, ::, CAST AS or IS NOT DISTINCT FROM equals the
// multiIf, caseWithExpression, CAST(x, 'T') or <=> the server reports for it.
func Same(desired, current []string) bool {
	left, right := Expression(desired), Expression(current)
	if keyForm(left) == keyForm(right) {
		return true
	}
	lexing := dialectlexer.Options(platform.ClickHouse)
	leftKey, leftRead := precedence.Canonical(left, precedence.ClickHouseOperators, lexing)
	rightKey, rightRead := precedence.Canonical(right, precedence.ClickHouseOperators, lexing)
	return leftRead && rightRead && leftKey == rightKey
}

// keyForm reduces a key expression to the form [Same] compares.
func keyForm(expression string) string {
	tokens := significantTokens(expression)
	if len(tokens) > 3 && tokens[0] == "tuple" && tokens[1] == "(" && closing(tokens, 1) == len(tokens)-1 {
		tokens = tokens[2 : len(tokens)-1]
	} else if len(tokens) > 2 && tokens[0] == "(" && closing(tokens, 0) == len(tokens)-1 {
		tokens = tokens[1 : len(tokens)-1]
	}
	return strings.Join(tokens, " ")
}

// significantTokens preserves the case of column names. A function
// spelling such as LOWER(a) can agree with the catalog's lower(a)
// without also equating the columns a and A.
func significantTokens(expression string) []string {
	lex := lexer.NewLexerWithOptions(expression, dialectlexer.Options(platform.ClickHouse))
	var tokens []string
	var name bool
	for {
		token := lex.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return tokens
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		}
		if name && token.MatchOperatorValue("(") {
			last := len(tokens) - 1
			tokens[last] = strings.ToLower(tokens[last])
		}
		tokens = append(tokens, chcolumn.ComparableIdentifier(token.Value))
		name = token.Type == lexer.TokenIdentifier
	}
}

func closing(tokens []string, open int) int {
	depth := 0
	for position := open; position < len(tokens); position++ {
		switch tokens[position] {
		case "(":
			depth++
		case ")":
			depth--
			if depth == 0 {
				return position
			}
		}
	}
	return -1
}

func topLevelList(expression string) bool {
	lex := lexer.NewLexerWithOptions(expression, dialectlexer.Options(platform.ClickHouse))
	depth := 0
	for {
		token := lex.NextToken()
		switch {
		case token.Type == lexer.TokenEOF:
			return false
		case token.Type != lexer.TokenOperator:
			continue
		case token.MatchOperatorValue("(") || token.MatchOperatorValue("[") || token.MatchOperatorValue("{"):
			depth++
		case token.MatchOperatorValue(")") || token.MatchOperatorValue("]") || token.MatchOperatorValue("}"):
			depth--
		case depth == 0 && token.MatchOperatorValue(","):
			return true
		}
	}
}
