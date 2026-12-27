package compare

import (
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"ptah.run/internal/lexer"
	"ptah.run/internal/normalize"
)

// normalizeCheckExpression folds a condition for comparison: whitespace and
// backticks outside strings go, letters outside strings are lowered, a
// character set introducer on a literal is dropped, and so is a cast on a
// literal where it cannot change the value ([checkExpressionNormalizer.skipLiteralCast]).
// A double-quoted name keeps its case where quoting says that quotes do.
//
// Where a string ends is quoting's question, and a string is kept whole. On a
// dialect whose strings read backslash escapes, a string is compared by the
// value it stands for, written between single quotes with each quote doubled.
// MySQL escapes a quote with a backslash where a declaration doubles it, and
// prints a tab where a declaration writes `\t`. MariaDB prints `'x\\%y'` for
// `'x\%y'`. Each pair is one value.
// Elsewhere a string is compared as written. PostgreSQL stores `t <> 'p\'` as a
// comparison with the two-byte string p\, outside an E'...' string.
func normalizeCheckExpression(expr string, quoting normalize.Quoting) string {
	return foldCheckExpression(expr, quoting, nil).text
}

// sameCheckExpressions reports whether two conditions are one once
// [normalizeCheckExpression] folds both, and neither casts a string the other
// casts to another type.
func sameCheckExpressions(left, right string, quoting normalize.Quoting) bool {
	return foldCheckExpression(left, quoting, nil).same(foldCheckExpression(right, quoting, nil))
}

// sameCheckConditions is [sameCheckExpressions] for the CHECK comparison on
// dialect, which keeps the case of a name where the dialect's names keep
// theirs ([checkWordFoldOf]).
func sameCheckConditions(left, right, dialect string) bool {
	quoting, foldWord := normalize.QuotingOf(dialect), checkWordFoldOf(dialect)
	return foldCheckExpression(left, quoting, foldWord).same(foldCheckExpression(right, quoting, foldWord))
}

// foldedCondition is a condition folded for comparison, and the casts the fold
// took off its strings.
type foldedCondition struct {
	text string
	// casts holds one type per occurrence of a string, empty for an uncast
	// occurrence. A membership test may list distinct strings in any order.
	casts map[string][]string
}

func foldCheckExpression(expr string, quoting normalize.Quoting, foldWord func(string) bool) foldedCondition {
	expr = trimBalancedCheckParens(strings.TrimSpace(expr), quoting)
	normalizer := checkExpressionNormalizer{expr: expr, quoting: quoting, foldWord: foldWord}
	return foldedCondition{text: canonicalizeCheckSetMembership(normalizer.normalize()), casts: normalizer.casts}
}

// same reports whether two folded conditions are one. A server prints a cast
// on every string it stores, to the type the string took from the expression
// around it. A length or precision can change the value, so it must match
// even where only one side writes a cast. Two casts of one string
// to two types are two values: '5'::numeric / 2 is 2.5 and '5'::integer / 2
// is 2.
func (c foldedCondition) same(other foldedCondition) bool {
	if c.text != other.text {
		return false
	}
	for literal, types := range c.casts {
		if !slices.EqualFunc(types, other.casts[literal], sameLiteralCast) {
			return false
		}
	}
	return true
}

func sameLiteralCast(left, right string) bool {
	if left == "" || right == "" {
		return !strings.Contains(left, "(") && !strings.Contains(right, "(")
	}
	return normalize.SameCastType(left, right)
}

type checkExpressionNormalizer struct {
	expr    string
	quoting normalize.Quoting
	builder strings.Builder
	pos     int
	// foldWord, when set, is the one word test: a word it accepts is lowered
	// and every other word keeps its case. Nil lowers every letter.
	foldWord func(word string) bool
	// literal is the string or the number written last with nothing but white
	// space after it, and empty where something else was written since.
	literal string
	// casts collects [foldedCondition.casts].
	casts map[string][]string
}

func (n *checkExpressionNormalizer) normalize() string {
	for n.pos = 0; n.pos < len(n.expr); n.pos++ {
		n.writeNext()
	}
	return n.builder.String()
}

func (n *checkExpressionNormalizer) writeNext() {
	ch := n.expr[n.pos]
	if n.writeString() || n.skipCharsetIntroducer(ch) || n.skipLiteralCast(ch) {
		return
	}
	if unicode.IsSpace(rune(ch)) || ch == '`' {
		return
	}
	if n.writeNumber() {
		return
	}
	n.literal = ""
	if n.writeQuotedName() || n.writeWord() {
		return
	}
	n.builder.WriteByte(ch)
}

// writeWord writes the word that starts at pos and leaves pos on its last
// byte. A word is lowered where foldWord accepts it and written as it stands
// where it does not; a nil foldWord lowers its ASCII letters.
func (n *checkExpressionNormalizer) writeWord() bool {
	if !isCheckWordStart(n.expr[n.pos]) {
		return false
	}
	end := n.pos
	for end < len(n.expr) && isCheckWordByte(n.expr[end]) {
		end++
	}
	word := n.expr[n.pos:end]
	switch {
	case n.foldWord == nil:
		word = lowerASCIILetters(word)
	case n.foldWord(word):
		word = strings.ToLower(word)
	}
	n.builder.WriteString(word)
	n.pos = end - 1
	return true
}

// writeNumber writes the number that starts at pos, in lower case, and leaves
// pos on its last byte. A digit inside a name never starts one: writeWord
// takes the whole name.
func (n *checkExpressionNormalizer) writeNumber() bool {
	if ch := n.expr[n.pos]; ch < '0' || ch > '9' {
		return false
	}
	end := n.pos
	for end < len(n.expr) && (isCheckWordByte(n.expr[end]) || n.expr[end] == '.') {
		end++
	}
	n.literal = lowerASCIILetters(n.expr[n.pos:end])
	n.builder.WriteString(n.literal)
	n.pos = end - 1
	return true
}

// writeQuotedName writes the name in double quotes that opens at pos as it
// stands, and leaves pos on its closing quote, on a dialect whose quotes keep
// a name's case.
func (n *checkExpressionNormalizer) writeQuotedName() bool {
	if n.expr[n.pos] != '"' || !n.quoting.QuotedNamesKeepCase {
		return false
	}
	end := n.quoting.QuotedEnd(n.expr, n.pos)
	n.builder.WriteString(n.expr[n.pos : end+1])
	n.pos = end
	return true
}

// lowerASCIILetters lowers the ASCII letters of text and leaves every other byte.
func lowerASCIILetters(text string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}, text)
}

// isCheckWordStart reports a byte a name or a keyword may start with: an
// ASCII letter, an underscore, or a byte of a multi-byte character.
func isCheckWordStart(ch byte) bool {
	return ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch == '_' || ch >= utf8.RuneSelf
}

// isCheckWordByte reports a byte of a name or a keyword after its first.
func isCheckWordByte(ch byte) bool {
	return isCheckWordStart(ch) || ch >= '0' && ch <= '9'
}

// backslashStrings reads a string literal with backslash escapes, as the
// shared lexer reads one on every dialect whose descriptor states them.
var backslashStrings = lexer.Options{BackslashEscapes: true}

// writeString writes the string that opens at pos, as normalizeCheckExpression
// says, and leaves pos on its closing quote.
func (n *checkExpressionNormalizer) writeString() bool {
	if !n.quoting.OpensString(n.expr, n.pos) {
		return false
	}
	end := n.quoting.QuotedEnd(n.expr, n.pos)
	literal := n.expr[n.pos : end+1]
	n.pos = end
	if n.quoting.BackslashEscapes {
		if value, read := lexer.StringValue(literal, backslashStrings); read {
			literal = "'" + strings.ReplaceAll(value, "'", "''") + "'"
		}
	}
	n.literal = literal
	if n.casts == nil {
		n.casts = make(map[string][]string)
	}
	n.casts[literal] = append(n.casts[literal], "")
	n.builder.WriteString(literal)
	return true
}

func (n *checkExpressionNormalizer) skipCharsetIntroducer(ch byte) bool {
	if ch != '_' || !checkCharsetIntroducerFollows(n.expr, n.pos) {
		return false
	}
	n.pos = skipCheckCharsetIntroducer(n.expr, n.pos) - 1
	return true
}

// skipLiteralCast passes over the cast at pos and leaves pos on its last
// byte, where the cast is on a literal and says nothing a comparison has to
// read. A cast on a string is recorded in casts: PostgreSQL prints
// kind = 'a' as kind = 'a'::text. A cast on a number is passed over only where
// it leaves the number as it is ([castKeepsNumber]); PostgreSQL prints a cast it
// adds to a number around parentheses, (5)::numeric, so a cast right after a
// number is one an author wrote. Everything after the type name is part of the
// expression, and a cast on anything but a literal is too.
func (n *checkExpressionNormalizer) skipLiteralCast(ch byte) bool {
	if ch != ':' || n.literal == "" || !strings.HasPrefix(n.expr[n.pos:], "::") {
		return false
	}
	end := normalize.CastEnd(n.expr, n.pos)
	name := strings.TrimSpace(n.expr[n.pos+len("::") : end])
	switch {
	case name == "":
		return false
	case n.literal[0] != '\'':
		if !castKeepsNumber(n.literal, name) {
			return false
		}
	default:
		types := n.casts[n.literal]
		types[len(types)-1] = name
	}
	// A second cast acts on the result of the first, not on the literal.
	n.literal = ""
	n.pos = end - 1
	return true
}

// castKeepsNumber reports whether a cast of number to the type name gives the
// value and the type PostgreSQL reads number as anyway: integer for digits
// alone that fit one, and numeric for a number with a point or an exponent. A
// cast to any other type can change what the expression around it computes, as
// 5::numeric / 2 differs from 5 / 2.
func castKeepsNumber(number, name string) bool {
	if strings.ContainsAny(number, ".e") {
		return normalize.SameCastType(name, "numeric")
	}
	_, err := strconv.ParseInt(number, 10, 32)
	return err == nil && normalize.SameCastType(name, "integer")
}

// checkCharsetIntroducerFollows reports whether expr holds a character set
// introducer at start: an underscore, a character set name and a string, with
// or without whitespace before the string. MySQL 26.10 and MariaDB 12.3 read
// `_binary 'ab'` as `_binary'ab'`, and store the CHECK `b <> _binary 'ab'` on a
// varbinary column as `b <> _binary'ab'`.
func checkCharsetIntroducerFollows(expr string, start int) bool {
	i := start + 1
	if i >= len(expr) || !isCheckCharsetNameStart(rune(expr[i])) {
		return false
	}
	for i < len(expr) && isCheckCharsetNameChar(rune(expr[i])) {
		i++
	}
	for i < len(expr) && unicode.IsSpace(rune(expr[i])) {
		i++
	}
	return i < len(expr) && expr[i] == '\''
}

func skipCheckCharsetIntroducer(expr string, start int) int {
	i := start + 1
	for i < len(expr) && isCheckCharsetNameChar(rune(expr[i])) {
		i++
	}
	return i
}

func isCheckCharsetNameStart(ch rune) bool {
	return unicode.IsLetter(ch)
}

func isCheckCharsetNameChar(ch rune) bool {
	return unicode.IsLetter(ch) || unicode.IsDigit(ch) || ch == '_'
}

func trimBalancedCheckParens(expr string, quoting normalize.Quoting) string {
	for {
		trimmed := strings.TrimSpace(expr)
		if len(trimmed) < 2 || trimmed[0] != '(' || trimmed[len(trimmed)-1] != ')' {
			return trimmed
		}
		if !checkOuterParensWrap(trimmed, quoting) {
			return trimmed
		}
		expr = trimmed[1 : len(trimmed)-1]
	}
}

// checkOuterParensWrap reports whether the parenthesis that opens expr closes
// at its end, reading a parenthesis inside a string as text.
func checkOuterParensWrap(expr string, quoting normalize.Quoting) bool {
	depth := 0
	for i := 0; i < len(expr); i++ {
		ch := expr[i]
		if quoting.OpensString(expr, i) {
			i = quoting.QuotedEnd(expr, i)
			continue
		}

		switch ch {
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 || (depth == 0 && i != len(expr)-1) {
				return false
			}
		}
	}
	return depth == 0
}

func checkExpressionHasUnsupportedRewrite(desired, database string) bool {
	db := strings.ToLower(database)
	return checkExpressionContainsInOperator(desired) && strings.Contains(db, "any") && strings.Contains(db, "array[")
}

func checkExpressionContainsInOperator(expr string) bool {
	inString := false
	for i := 0; i < len(expr)-1; i++ {
		ch := expr[i]
		if ch == '\'' {
			if inString && i+1 < len(expr) && expr[i+1] == '\'' {
				i++
				continue
			}
			inString = !inString
			continue
		}
		if inString || (ch != 'i' && ch != 'I') || (expr[i+1] != 'n' && expr[i+1] != 'N') {
			continue
		}
		prevIdent := i > 0 && isCheckIdentChar(rune(expr[i-1]))
		nextIdent := i+2 < len(expr) && isCheckIdentChar(rune(expr[i+2]))
		if !prevIdent && !nextIdent {
			return true
		}
	}
	return false
}

func isCheckIdentChar(ch rune) bool {
	return unicode.IsLetter(ch) || unicode.IsDigit(ch) || ch == '_'
}
