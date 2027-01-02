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
	if !isTiDB(serverVersion) {
		return nil
	}
	options := dialectlexer.Options(platform.MySQL)
	if callsFunction(assertion, options, "NEXTVAL", "SETVAL") ||
		migratorext.ContainsIdentifierSequence(assertion, options, "NEXT", "VALUE", "FOR") {
		return errors.New("check assertion must not move a TiDB sequence with NEXTVAL, SETVAL or NEXT VALUE FOR")
	}
	return nil
}

// RunnableComment returns the SQL inside a comment that TiDB can run. It runs /*T!
// and /*! comments, and the second with a version number above its own too:
// measured on TiDB 8.5.3, `/*!99999 + NEXTVAL(s) */` moved the sequence. A
// /*T![feature] comment of a feature the server does not have stays a comment
// there, and is read here as if it ran.
func (checks) RunnableComment(comment, serverVersion string) (sql string, runs bool) {
	if !isTiDB(serverVersion) {
		return "", false
	}
	inner, own := strings.CutPrefix(comment, "/*T!")
	if own {
		if _, after, feature := strings.Cut(inner, "]"); feature && strings.HasPrefix(inner, "[") {
			inner = after
		}
	} else if inner, runs = strings.CutPrefix(comment, "/*!"); !runs {
		return "", false
	}
	return strings.TrimSuffix(strings.TrimLeft(inner, "0123456789"), "*/"), true
}

// isTiDB reports whether the version is the one of a TiDB server.
func isTiDB(serverVersion string) bool {
	return capability.CompatibleServer(platform.MySQL, serverVersion) == "TiDB"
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
