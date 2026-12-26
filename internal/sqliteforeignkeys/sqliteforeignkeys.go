// Package sqliteforeignkeys carries the one thing a SQLite table rebuild needs
// two distant packages to agree on: the spelling of the foreign-key pragmas
// that bracket the rebuild, and how to recognize them again.
//
// The planner emits them because the plan is also a file a person runs, and
// outside a transaction the pragmas do exactly what they say. The apply path
// recognizes them because inside a transaction they do nothing at all --
// PRAGMA foreign_keys is silently ignored there -- and opens that transaction
// with enforcement already suspended on the connection instead. The statements
// themselves stay where they are and run as the no-ops they are. Two packages
// matching on text is why the text lives in one place.
package sqliteforeignkeys

import (
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// DisableStatement turns foreign-key enforcement off for the rebuild, and
// EnableStatement turns it back on afterwards. SQLite's own ALTER TABLE
// procedure prescribes the pair: a rebuild drops the old table and renames a
// copy over it, and a DROP with enforcement on is a foreign-key violation as
// soon as another table references the rebuilt one.
const (
	DisableStatement = "PRAGMA foreign_keys = off;"
	EnableStatement  = "PRAGMA foreign_keys = on;"
)

// Brackets reports whether statements are a plan wrapped in the foreign-key
// pragmas: a disabling one first and an enabling one last.
//
// It answers where statements added to the plan go ([AppendIndex]). Whether the
// plan's transaction runs with enforcement off is [Suspends], which a pragma at
// any position decides.
//
// A comment in front of a pragma is not part of it. The planner writes one above
// each of the two, and a plan split into statements keeps it on the statement
// that follows, so a checker that read the comment as the statement's first word
// would recognize no plan this repository prepares.
func Brackets(statements []string) bool {
	if len(statements) < 2 {
		return false
	}
	if enabled, ok := parse(statements[0]); !ok || enabled {
		return false
	}
	enabled, ok := parse(statements[len(statements)-1])
	return ok && enabled
}

// AppendIndex reports where statements added to the end of a plan go so that
// the plan stays bracketed: at the enabling pragma, which puts them inside the
// bracket, when statements are bracketed, and after the last statement
// otherwise.
//
// Placed after the enabling pragma, they would run with enforcement on where
// the plan runs outside a transaction, and with it off where it runs in one.
// Inside the bracket they run the same way in both.
func AppendIndex(statements []string) int {
	if Brackets(statements) {
		return len(statements) - 1
	}
	return len(statements)
}

// SuspendsSQL reports whether sqlText turns foreign-key enforcement off
// anywhere in it, in any spelling SQLite accepts.
//
// It decides how the transaction around sqlText opens. SQLite ignores the
// pragma inside a transaction, so enforcement has to be off before the
// transaction begins, whatever stands before or after the pragma in the text.
// With enforcement on, the DROP TABLE of a rebuild deletes the rows of every
// table that references the dropped one with ON DELETE CASCADE.
//
// The text is read as tokens rather than as statements, because a migration
// file can declare a delimiter of its own. A pragma inside a comment or a
// quoted string does not count.
func SuspendsSQL(sqlText string) bool {
	tokens := significantTokens(sqlText)
	for index := range tokens {
		if enabled, ok := readSetting(tokens[index:]); ok && !enabled {
			return true
		}
	}
	return false
}

// Suspends reports whether one of statements turns foreign-key enforcement
// off; see [SuspendsSQL].
func Suspends(statements []string) bool {
	return slices.ContainsFunc(statements, SuspendsSQL)
}

// parse reports the value a foreign-keys pragma sets, and whether stmt is one
// at all.
func parse(stmt string) (enabled, ok bool) {
	return readSetting(significantTokens(stmt))
}

// byteOrderMark is whitespace to SQLite wherever a token can start. It gets
// between two statements when files that start with it are joined.
const byteOrderMark = "\ufeff"

// significantTokens returns the tokens of sqlText as SQLite reads them,
// without whitespace and comments.
func significantTokens(sqlText string) []string {
	var tokens []string
	scanner := lexer.NewLexerWithOptions(sqlText, dialectlexer.Options(platform.SQLite))
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment && token.Value != byteOrderMark {
			tokens = append(tokens, token.Value)
		}
	}
	return tokens
}

// readSetting reads the pragma that starts at the first of tokens, and answers
// false for ok when they start with anything else. SQLite's grammar is
//
//	PRAGMA [schema.]foreign_keys = value
//	PRAGMA [schema.]foreign_keys(value)
//
// where the schema, the name and the value may each be quoted. A pragma with
// no value reads the setting and changes nothing.
func readSetting(tokens []string) (enabled, ok bool) {
	if len(tokens) < 4 || !strings.EqualFold(tokens[0], "pragma") {
		return false, false
	}
	rest := tokens[1:]
	if rest[1] == "." && len(rest) >= 5 {
		rest = rest[2:]
	}
	if !strings.EqualFold(unquote(rest[0]), "foreign_keys") || rest[1] != "=" && rest[1] != "(" {
		return false, false
	}
	value := rest[2:]
	switch {
	case value[0] == "+" && len(value) > 1:
		value = value[1:]
	case value[0] == "-":
		// SQLite reads the sign as part of the text, and text that is
		// neither a true word nor digits is false.
		return false, true
	}
	if value[0] == "0" && len(value) > 1 && strings.HasPrefix(strings.ToLower(value[1]), "x") {
		// The lexer ends a number at the first letter, so a hexadecimal
		// value arrives as two tokens.
		return truthy(value[0] + value[1]), true
	}
	return truthy(unquote(value[0])), true
}

// truthy reads a pragma's value the way SQLite does: the words on, yes and
// true are true, text that starts with a digit is true unless its number is
// zero, and every other text is false. So a value SQLite does not know turns
// the setting off, rather than being refused.
func truthy(value string) bool {
	switch strings.ToLower(value) {
	case "on", "yes", "true":
		return true
	}
	base := 10
	digits := strings.TrimLeft(value, "0")
	if hex, isHex := strings.CutPrefix(strings.ToLower(value), "0x"); isHex {
		base, digits = 16, hex
	}
	end := strings.IndexFunc(digits, func(r rune) bool {
		_, err := strconv.ParseUint(string(r), base, 8)
		return err != nil
	})
	if end >= 0 {
		digits = digits[:end]
	}
	// A number SQLite cannot hold in 32 bits reads as zero.
	number, err := strconv.ParseInt(digits, base, 32)
	return err == nil && number != 0
}

// unquote returns name without the quotes SQLite accepts around a name or a
// value. A quote written twice inside them stands for one; a name in brackets
// has no such form.
func unquote(name string) string {
	if len(name) < 2 {
		return name
	}
	inner := name[1 : len(name)-1]
	switch name[0] {
	case '\'', '"', '`':
		return strings.ReplaceAll(inner, name[:1]+name[:1], name[:1])
	case '[':
		return inner
	}
	return name
}
