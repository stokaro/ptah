// Package tsqlddl reads the token sequences common to SQL Server storage
// declarations and the ON clauses that reference them.
package tsqlddl

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Reader consumes an owner's clause and keeps its first error.
type Reader struct {
	text   string
	tokens []lexer.Token
	err    error
}

// New returns a reader for one statement or clause.
func New(text string) *Reader {
	r := &Reader{text: text}
	scan := lexer.NewLexerWithOptions(text, dialectlexer.Options(platform.SQLServer))
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			r.tokens = append(r.tokens, token)
		}
	}
	if n := len(r.tokens); n > 0 && r.tokens[n-1].Type == lexer.TokenSemicolon {
		r.tokens = r.tokens[:n-1]
	}
	return r
}

// Take matches a word or punctuation and advances only on a match.
func (r *Reader) Take(word string) bool {
	if r.err != nil || len(r.tokens) == 0 || !strings.EqualFold(r.tokens[0].Value, word) {
		return false
	}
	r.tokens = r.tokens[1:]
	return true
}

// Require consumes a required sequence.
func (r *Reader) Require(words ...string) {
	for _, word := range words {
		if r.err != nil {
			return
		}
		if !r.Take(word) {
			r.err = fmt.Errorf("expected %s in SQL Server storage declaration", word)
			return
		}
	}
}

// Name reads a plain, bracketed or double-quoted identifier.
func (r *Reader) Name() string {
	if r.err != nil {
		return ""
	}
	if len(r.tokens) > 0 {
		token := r.tokens[0]
		r.tokens = r.tokens[1:]
		value := token.Value
		switch {
		case len(value) >= 2 && value[0] == '[' && value[len(value)-1] == ']':
			return strings.ReplaceAll(value[1:len(value)-1], "]]", "]")
		case len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"':
			return strings.ReplaceAll(value[1:len(value)-1], `""`, `"`)
		case token.Type == lexer.TokenIdentifier:
			return value
		}
	}
	r.err = fmt.Errorf("expected a SQL Server storage name")
	return ""
}

// Literal reads a string with an optional N prefix.
func (r *Reader) Literal() string {
	if r.err != nil {
		return ""
	}
	r.Take("N")
	if len(r.tokens) > 0 {
		value := r.tokens[0].Value
		if len(value) >= 2 && value[0] == '\'' && value[len(value)-1] == '\'' {
			r.tokens = r.tokens[1:]
			return strings.ReplaceAll(value[1:len(value)-1], "''", "'")
		}
	}
	r.err = fmt.Errorf("expected a SQL Server string literal")
	return ""
}

// Group returns the text inside balanced parentheses, including nested
// groups such as the precision and scale of a decimal type.
func (r *Reader) Group() string {
	r.Require("(")
	if r.err != nil {
		return ""
	}
	depth := 1
	for i, token := range r.tokens {
		switch token.Value {
		case "(":
			depth++
		case ")":
			depth--
		case ";":
			r.err = fmt.Errorf("unexpected statement separator in SQL Server storage clause")
			return ""
		}
		if depth == 0 {
			text := r.text[r.tokens[0].Start:token.Start]
			r.tokens = r.tokens[i+1:]
			return strings.TrimSpace(text)
		}
	}
	r.err = fmt.Errorf("unclosed SQL Server storage clause")
	return ""
}

// Finish rejects omitted or trailing syntax.
func (r *Reader) Finish() error {
	if r.err != nil {
		return r.err
	}
	if len(r.tokens) > 0 {
		return fmt.Errorf("unexpected %q in SQL Server storage clause", r.tokens[0].Value)
	}
	return nil
}
