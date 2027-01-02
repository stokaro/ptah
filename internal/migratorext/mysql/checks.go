package mysql

import (
	"errors"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
)

type checks struct{}

// Validate refuses an assertion that moves a sequence of TiDB. TiDB has no
// read-only transaction that would refuse it, and a rollback does not take the
// sequence back: measured on TiDB 8.5.8, `SELECT NEXTVAL(s) > 0` in a
// transaction that is rolled back moved it from 1 to 1001. MySQL has no
// sequence, so the names are those of user functions there, which the read-only
// transaction holds.
func (checks) Validate(assertion, serverVersion string) error {
	if capability.CompatibleServer(platform.MySQL, serverVersion) != "TiDB" {
		return nil
	}
	options := dialectlexer.Options(platform.MySQL)
	if callsFunction(assertion, options, "NEXTVAL", "SETVAL") ||
		migratorext.ContainsIdentifierSequence(assertion, options, "NEXT", "VALUE", "FOR") {
		return errors.New("check assertion must not move a TiDB sequence with NEXTVAL, SETVAL or NEXT VALUE FOR")
	}
	return nil
}

// callsFunction reports whether source calls a function of one of names,
// compared without regard to case. A name in backticks is a string token.
func callsFunction(source string, options lexer.Options, names ...string) bool {
	lex := lexer.NewLexerWithOptions(source, options)
	named := false
	for {
		token := lex.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return false
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		case lexer.TokenIdentifier, lexer.TokenString:
			written := strings.Trim(token.Value, "`")
			named = slices.ContainsFunc(names, func(name string) bool { return strings.EqualFold(name, written) })
			continue
		}
		if named && token.MatchOperatorValue("(") {
			return true
		}
		named = false
	}
}
