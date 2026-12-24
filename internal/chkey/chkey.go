// Package chkey reads which columns a ClickHouse table's primary key uses, from
// the key clauses a declaration states, the way the server reports it in
// system.columns.is_in_primary_key.
//
// The comparison needs both sides to answer that question alike. The reader
// takes the server's flag; a SQL, YAML or annotation declaration states the
// key as an engine clause, PRIMARY KEY or ORDER BY, rather than on a column.
package chkey

import (
	"strconv"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// PrimaryKeyColumns returns the columns of table that its declared ClickHouse
// primary key uses, and whether the declaration states a key clause at all.
//
// The primary key is the PRIMARY KEY clause, or the ORDER BY clause when there
// is none, as ClickHouse defines it. A column counts when the clause names it,
// directly or inside an expression: measured on 24.10 and 26.9, ORDER BY
// (toDate(ts), id) marks both ts and id with is_in_primary_key, and PRIMARY KEY
// id ORDER BY (id, n) marks id alone. A name followed by an opening
// parenthesis is a function, not a column, and a name written with dots is one
// column where the table has a column of that name ([columnTokens]).
//
// A table that states neither clause answers false: its key, if any, is the
// column-level one the declaration states on its fields.
func PrimaryKeyColumns(table schemamodel.Table, columns []string) (map[string]bool, bool) {
	overrides := table.Overrides[platform.ClickHouse]
	clause := strings.TrimSpace(overrides["primary_key"])
	if clause == "" {
		clause = strings.TrimSpace(overrides["order_by"])
	}
	if clause == "" {
		return nil, false
	}
	return KeyColumns(clause, columns), true
}

// KeyColumns returns the columns the server marks as part of a key whose clause
// is clause: each it names, directly or inside an expression, except one it
// reads a part of by name.
//
// Measured on 26.12, ORDER BY t.x over a Tuple column t marks no column, and
// neither do m.keys, a.size0 and lower(t.x), while t.1, tupleElement(t, 'x'),
// m['k'] and a[1] mark the column. A change of t still concerns such a key, so
// [ReferencedColumns] holds t.
func KeyColumns(clause string, columns []string) map[string]bool {
	known := knownColumns(columns)
	return namedColumns(columnTokens(clause, known), known, readsNamedPart)
}

// ReferencedColumns identifies declared columns used by a key expression.
// An empty clause has no columns; it does not imply an inherited key.
func ReferencedColumns(clause string, columns []string) map[string]bool {
	known := knownColumns(columns)
	return namedColumns(columnTokens(clause, known), known, func([]lexer.Token, int) bool { return false })
}

// namedColumns returns the columns of known that tokens name, without a
// function name, the part of a column written after a dot, and each name skip
// leaves out.
func namedColumns(tokens []lexer.Token, known map[string]string, skip func(tokens []lexer.Token, i int) bool) map[string]bool {
	used := make(map[string]bool)
	for i, token := range tokens {
		if !isIdentifier(token) || i > 0 && tokens[i-1].MatchOperatorValue(".") {
			continue
		}
		if i+1 < len(tokens) && tokens[i+1].MatchOperatorValue("(") || skip(tokens, i) {
			continue
		}
		if name, found := known[unquote(token.Value)]; found {
			used[name] = true
		}
	}
	return used
}

// readsNamedPart reports whether the name at tokens[i] is followed by a dot and
// the name of a part, such as t.x. A part written by its position, t.1, is a
// call of tupleElement to the server.
func readsNamedPart(tokens []lexer.Token, i int) bool {
	if i+2 >= len(tokens) || !tokens[i+1].MatchOperatorValue(".") {
		return false
	}
	_, err := strconv.Atoi(tokens[i+2].Value)
	return err != nil
}

// columnTokens lexes clause as [significantTokens] does, and joins a name
// written with dots into one identifier where known has a column of that name.
//
// ClickHouse stores the elements of a Nested column n as the columns n.a and
// n.b, and a key names one of them with or without quotes. Measured on 24.10
// and 26.12, `ORDER BY n.a` marks the column n.a with is_in_primary_key. A name
// no column has, such as the element t.x of a Tuple column t, stays apart, and
// the longest name that is a column wins.
func columnTokens(clause string, known map[string]string) []lexer.Token {
	tokens := significantTokens(clause)
	joined := make([]lexer.Token, 0, len(tokens))
	for i := 0; i < len(tokens); i++ {
		token, last := tokens[i], i
		if isIdentifier(token) {
			name := unquote(token.Value)
			for end := i + 2; end < len(tokens) && tokens[end-1].MatchOperatorValue(".") && isIdentifier(tokens[end]); end += 2 {
				name += "." + unquote(tokens[end].Value)
				if _, found := known[name]; found {
					token.Type, token.Value, token.End, last = lexer.TokenIdentifier, name, tokens[end].End, end
				}
			}
		}
		joined = append(joined, token)
		i = last
	}
	return joined
}

// significantTokens lexes clause as ClickHouse SQL, without whitespace and
// comments.
func significantTokens(clause string) []lexer.Token {
	lex := lexer.NewLexerWithOptions(clause, dialectlexer.Options(platform.ClickHouse))
	var tokens []lexer.Token
	for {
		token := lex.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return tokens
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		}
		tokens = append(tokens, token)
	}
}

// isIdentifier reports whether token names something: a bare or backticked
// identifier, or a double-quoted one, which the lexer reads as a string and
// ClickHouse reads as an identifier.
func isIdentifier(token lexer.Token) bool {
	return token.Type == lexer.TokenIdentifier ||
		token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`)
}

// unquote returns the name a ClickHouse identifier spells, read the way
// [chcolumn.UnquoteIdentifier] reads the server's spelling and the one
// sqlident writes, and the identifier itself when it is bare or does not read
// back.
func unquote(name string) string {
	if unquoted, ok := chcolumn.UnquoteIdentifier(name); ok {
		return unquoted
	}
	return name
}
