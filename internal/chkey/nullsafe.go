package chkey

import (
	"fmt"
	"strings"

	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// nullSafeFunction is the function ClickHouse evaluates <=> and IS NOT
// DISTINCT FROM as. Its name is case-sensitive: measured on 24.10,
// ISNOTDISTINCTFROM(1, 1) answers `Function with name ISNOTDISTINCTFROM does
// not exist`, and a backticked `isNotDistinctFrom`(n, 0) is the function.
const nullSafeFunction = "isNotDistinctFrom"

// NullSafeComparison returns the first null-safe comparison ClickHouse reads in
// expression, as written, and reports whether there is one: the operator <=>,
// the words IS NOT DISTINCT FROM in any case, or a call of isNotDistinctFrom.
// Text inside a string literal or a comment is not read, and neither is a name
// spelled isNotDistinctFrom that no opening parenthesis follows, which is a
// column. IS DISTINCT FROM and isDistinctFrom are not reported: releases
// before 25.10 refuse both when the table is created, which needs no refusal
// of Ptah's.
func NullSafeComparison(expression string) (string, bool) {
	tokens := significantTokens(expression)
	for i, token := range tokens {
		switch {
		case token.Type == lexer.TokenOperator && strings.HasPrefix(adjacentOperators(tokens, i), "<=>"):
			return "<=>", true
		case distinctWords(tokens, i):
			return expression[token.Start:tokens[i+3].End], true
		case isIdentifier(token) && unquote(token.Value) == nullSafeFunction &&
			i+1 < len(tokens) && tokens[i+1].MatchOperatorValue("("):
			return token.Value, true
		}
	}
	return "", false
}

// RefuseNullSafeComparison refuses expression, the text written in subject,
// such as "the ORDER BY of table events", when it holds a null-safe comparison
// ([NullSafeComparison]) and caps lack
// [capability.StoredNullSafeComparison]. The error wraps
// [ptaherr.ErrUnsupportedFeature], names the comparison as it is written, and
// says what to do on a newer and on an older server. It answers nil where caps
// hold the key or the expression holds no such comparison.
//
// ClickHouse before 25.10 accepts the statement and evaluates the comparison
// only in JOIN ON, so every INSERT, the SELECT of an ALIAS column or of a table
// a row policy filters, or the merge of a TTL ... WHERE then fails with `Function isNotDistinctFrom can be used only in
// the JOIN ON section`.
func RefuseNullSafeComparison(caps capability.Capabilities, subject, expression string) error {
	if caps.Has(capability.StoredNullSafeComparison) {
		return nil
	}
	comparison, found := NullSafeComparison(expression)
	if !found {
		return nil
	}
	return fmt.Errorf("%w: ClickHouse: %s holds the null-safe comparison %s, which ClickHouse 25.10 and newer "+
		"evaluate outside JOIN ON; an older server accepts the statement and then refuses every row with "+
		"`Function isNotDistinctFrom can be used only in the JOIN ON section`. This run plans for a "+
		"release before 25.10: for a server on 25.10 or newer, name its version with --server-version or plan "+
		"against the server itself; on an older server, write the comparison with ifNull or isNull",
		ptaherr.ErrUnsupportedFeature, subject, comparison)
}

// adjacentOperators returns the operator tokens that start at tokens[i] and
// touch one another, as one text. The lexer splits <=> into three
// characters, and `< = >` with spaces between them is not the operator.
func adjacentOperators(tokens []lexer.Token, i int) string {
	var text strings.Builder
	for j := i; j < len(tokens) && tokens[j].Type == lexer.TokenOperator; j++ {
		if j > i && tokens[j].Start != tokens[j-1].End {
			break
		}
		text.WriteString(tokens[j].Value)
	}
	return text.String()
}

// distinctWords reports whether IS NOT DISTINCT FROM starts at tokens[i].
func distinctWords(tokens []lexer.Token, i int) bool {
	return i+3 < len(tokens) &&
		tokens[i].MatchIdentifierValue("IS") && tokens[i+1].MatchIdentifierValue("NOT") &&
		tokens[i+2].MatchIdentifierValue("DISTINCT") && tokens[i+3].MatchIdentifierValue("FROM")
}
