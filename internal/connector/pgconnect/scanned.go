package pgconnect

import (
	"time"

	"ptah.run/internal/connector"
	"ptah.run/internal/lexer"
)

// RunsOutsideTransaction reports a CALL or a DO. Either can commit, which the
// server refuses inside a transaction.
func (Service) RunsOutsideTransaction(query string) bool {
	tokens := lexer.NewLexer(query)
	for {
		token := tokens.NextToken()
		if token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment {
			continue
		}
		return token.MatchIdentifierValue("CALL") || token.MatchIdentifierValue("DO")
	}
}

// BindScanned binds a time as its RFC 3339 text, which the server reads as the
// placeholder's type. pgx refuses a time.Time for a text placeholder.
func (s Service) BindScanned(databaseType string, value any) (any, error) {
	if moment, ok := value.(time.Time); ok {
		return moment.Format(time.RFC3339Nano), nil
	}
	return s.Base.BindScanned(databaseType, value)
}

// BindText gives a number or a boolean as its text. pgx refuses either one for
// a text placeholder, and the server reads the text as the placeholder's type.
func (Service) BindText(_ string, value any) any { return connector.ScalarText(value) }
