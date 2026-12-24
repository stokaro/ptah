// Package chviewsecurity reads the clause that says whose rights a ClickHouse
// view runs with, `DEFINER = <account> SQL SECURITY <mode>`.
//
// The schema reader takes the clause from the statement the server stored
// ([Stored]) and the SQL source from the one an author wrote ([Split]). Both
// find it with [ptah.run/internal/chengine.Security], so a column called
// definer in front of the clause is no clause for either.
package chviewsecurity

import (
	"errors"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chengine"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// ErrClause reports a security clause this package cannot read.
var ErrClause = errors.New("ClickHouse view security clause")

// Split cuts the clause off the end of text, which is what an author writes in
// a CREATE VIEW or CREATE MATERIALIZED VIEW statement in front of AS. It
// returns the text in front of the clause, and nil for a text without one.
//
// The two parts may stand in either order, and either may stand alone: an
// account without a mode means DEFINER, as the server reads it. CURRENT_USER
// without quotes names no account, because the account that runs the statement
// is not known here. Text after the clause is an error that wraps [ErrClause],
// and so is a part stated twice.
func Split(text string) (string, *chschema.ViewSecurity, error) {
	tokens := chengine.Tokens(text)
	start := chengine.Security(tokens)
	if start < 0 {
		return text, nil, nil
	}
	clause := clauseReader{tokens: tokens[start:]}
	security, err := clause.read()
	if err != nil {
		return "", nil, err
	}
	if len(clause.tokens) > 0 {
		return "", nil, fmt.Errorf("%w: %q does not belong after it", ErrClause, strings.TrimSpace(text[clause.tokens[0].Start:]))
	}
	return text[:tokens[start].Start], security, nil
}

// Stored reads the clause of a CREATE statement the server stored, and returns
// nil for a view without one. The server names the account in every clause it
// stores, so a bare CURRENT_USER is an account of that name: 24.10 stores it
// without quotes. A clause this package cannot read is an error that wraps
// [ErrClause].
func Stored(statement string) (*chschema.ViewSecurity, error) {
	tokens := chengine.Tokens(statement)
	start := chengine.Security(tokens)
	if start < 0 {
		return nil, nil
	}
	clause := clauseReader{tokens: tokens[start:], stored: true}
	security, err := clause.read()
	if err != nil {
		return nil, err
	}
	if next := clause.current(); !next.MatchIdentifierValue("AS") && !next.MatchIdentifierValue("COMMENT") {
		return nil, fmt.Errorf("%w: %q follows it in the stored statement", ErrClause, next.Value)
	}
	return security, nil
}

// clauseReader reads the clause from the front of tokens.
type clauseReader struct {
	tokens []lexer.Token
	stored bool
}

// current is the token at the front, and an EOF token past the last one.
func (r *clauseReader) current() *lexer.Token {
	if len(r.tokens) == 0 {
		return &lexer.Token{Type: lexer.TokenEOF}
	}
	return &r.tokens[0]
}

// next returns the current token and steps over it.
func (r *clauseReader) next() *lexer.Token {
	token := r.current()
	if len(r.tokens) > 0 {
		r.tokens = r.tokens[1:]
	}
	return token
}

func (r *clauseReader) read() (*chschema.ViewSecurity, error) {
	security := &chschema.ViewSecurity{}
	named := false
	for {
		switch {
		case r.current().MatchIdentifierValue("DEFINER"):
			if named {
				return nil, fmt.Errorf("%w: it states DEFINER twice", ErrClause)
			}
			named = true
			r.next()
			if r.current().MatchOperatorValue("=") {
				r.next()
			}
			account, err := r.account()
			if err != nil {
				return nil, err
			}
			security.Definer = account
		case r.current().MatchIdentifierValue("SQL"):
			if security.Mode != "" {
				return nil, fmt.Errorf("%w: it states SQL SECURITY twice", ErrClause)
			}
			r.next()
			if word := r.next(); !word.MatchIdentifierValue("SECURITY") {
				return nil, fmt.Errorf("%w: SECURITY is missing after SQL", ErrClause)
			}
			mode := r.next()
			if mode.Type != lexer.TokenIdentifier {
				return nil, fmt.Errorf("%w: SQL SECURITY names no mode", ErrClause)
			}
			security.Mode = strings.ToUpper(mode.Value)
		default:
			if security.Mode == "" {
				security.Mode = chschema.SecurityDefiner
			}
			if err := chschema.ValidateDesiredViewSecurity(&chschema.DesiredViewSecurity{ViewSecurity: *security}); err != nil {
				return nil, fmt.Errorf("%w: %w", ErrClause, err)
			}
			return security, nil
		}
	}
}

// account reads the account after DEFINER as the server names it: a name, and
// the host after @ unless it is '%', which stands for every host.
func (r *clauseReader) account() (string, error) {
	if token := r.current(); !r.stored && token.MatchIdentifierValue("CURRENT_USER") {
		r.next()
		return "", nil
	}
	name, err := r.name()
	if err != nil || !r.current().MatchOperatorValue("@") {
		return name, err
	}
	r.next()
	host, err := r.name()
	if err != nil || host == "%" {
		return name, err
	}
	return name + "@" + host, nil
}

// name reads a name, which is an identifier or a string.
func (r *clauseReader) name() (string, error) {
	token := r.next()
	name, read := "", false
	switch {
	case token.Type == lexer.TokenIdentifier, token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`):
		name, read = chcolumn.UnquoteIdentifier(token.Value)
	case token.Type == lexer.TokenString:
		name, read = lexer.StringValue(token.Value, dialectlexer.Options(platform.ClickHouse))
	}
	if !read || strings.TrimSpace(name) == "" {
		return "", fmt.Errorf("%w: DEFINER names no account", ErrClause)
	}
	return name, nil
}
