package clickhousereplay

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// A SET of the dialect setting changes the language the server reads every
// later statement of the session in. Measured over one native connection:
// after `SET dialect = 'kusto'`, 24.10 runs `print x = 1` and refuses `SELECT
// 2` as a syntax error, and 26.11 refuses both while Kusto is disabled; after
// `SET dialect = 'prql'` both lines run `from system.one | select {dummy}`.
// The guard reads every statement as ClickHouse SQL, so it would read the
// statements after such a SET as something they are not. With the refusal
// taken out, a replay of SET dialect = 'kusto' and print x = 1 stops at the
// second statement on both lines, because formatQuery cannot read it, but the
// SET has run by then and the error does not name it. A query's own
// SETTINGS dialect = ... does not change how that query reads: both lines
// return 1 for `SELECT 1 AS one SETTINGS dialect = 'kusto'`.

// foreignDialectSetting reports a SET statement that gives the dialect
// setting a value other than the string 'clickhouse', in any list position,
// the name bare or quoted. A value written any other way, a name or an
// expression, is refused too: the guard reads only the literal.
func foreignDialectSetting(tokens []lexer.Token) bool {
	if len(tokens) == 0 || replay.NormalizedIdentifier(tokens[0]) != "SET" || tokens[0].Type != lexer.TokenIdentifier {
		return false
	}
	for index, token := range tokens {
		if index == 0 || !isNameToken(token) || strings.ToLower(tokenText(token)) != "dialect" {
			continue
		}
		value := index + 2
		if index+1 >= len(tokens) || !tokens[index+1].MatchOperatorValue("=") {
			return true
		}
		if value >= len(tokens) || tokens[value].Type != lexer.TokenString || strings.HasPrefix(tokens[value].Value, `"`) ||
			tokenText(tokens[value]) != "clickhouse" {
			return true
		}
	}
	return false
}

// refuseForeignDialect refuses a SET of the dialect setting to anything but
// clickhouse, on every run; see [foreignDialectSetting].
func refuseForeignDialect(tokens []lexer.Token) error {
	if !foreignDialectSetting(tokens) {
		return nil
	}
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: "SET dialect",
		Reason: "the server reads every later statement of the session in that language, and the guard reads " +
			"them as ClickHouse SQL, so it cannot say what they do",
		Remedy: "leave the dialect setting out of the migration, or set it to 'clickhouse'",
	}
}
