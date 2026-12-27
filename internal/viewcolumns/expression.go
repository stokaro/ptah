package viewcolumns

import (
	"regexp"
	"slices"
	"strings"

	"ptah.run/internal/lexer"
)

// expressionReader walks the tokens of a select item along the rules an
// expression follows, and stops at the first token that starts no further part
// of it.
//
// It knows an expression by what it is made of, not by the words that may not
// follow it: an operand, then operators with an operand each. So a word it has
// no rule for is a doubt, never an alias, and a doubt leaves the text alone.
type expressionReader struct {
	body   string
	tokens []listToken
	at     int
	// unitless says that an INTERVAL string has no unit after it, so a unit at
	// the end of the item can belong to it.
	unitless bool
}

var (
	// infixWords are the operators written as one word.
	infixWords = wordSet("AGAINST AND BETWEEN CONTAINS DIV ESCAPE GLOB ILIKE IN LIKE MATCH MOD OR OVERLAPS REGEXP RLIKE UESCAPE XOR")
	// infixPhrases are the operators written as several words.
	infixPhrases = phrases("AT TIME ZONE", "BETWEEN SYMMETRIC", "BETWEEN ASYMMETRIC", "GLOBAL IN", "GLOBAL NOT IN", "IS DISTINCT FROM",
		"IS NOT DISTINCT FROM", "MEMBER OF", "MULTISET EXCEPT", "MULTISET EXCEPT ALL", "MULTISET EXCEPT DISTINCT", "MULTISET INTERSECT",
		"MULTISET INTERSECT ALL", "MULTISET INTERSECT DISTINCT", "MULTISET UNION", "MULTISET UNION ALL", "MULTISET UNION DISTINCT",
		"SIMILAR TO", "SOUNDS LIKE", "SUBMULTISET OF")
	// prefixWords are the operators written before their operand.
	prefixWords = wordSet("ALL ANY BINARY CONNECT_BY_ROOT DISTINCT EXISTS NEW NOT PRIOR SOME UNIQUE VARIADIC")
	// openingWords are the words of an expression after which an operand is
	// due, other than its operators.
	openingWords = wordSet("CASE COLLATE ELSE IS THEN WHEN")
	// rowTests are the words that start a test of the operand before them.
	rowTests = wordSet("IS ISNULL NOT NOTNULL")
	// valueOf are the words in front of the name of a sequence.
	valueOf = phrases("NEXT VALUE FOR", "PREVIOUS VALUE FOR")
	// predicates are what follows IS or IS NOT and completes the test, the
	// longest one that fits first.
	predicates = phrases("NULL", "TRUE", "FALSE", "UNKNOWN", "DOCUMENT", "NAN", "INFINITE", "EMPTY", "PRESENT", "DANGLING", "A SET",
		"NORMALIZED", "NFC NORMALIZED", "NFD NORMALIZED", "NFKC NORMALIZED", "NFKD NORMALIZED")
	jsonKinds       = phrases("FORMAT JSON", "VALUE", "ARRAY", "OBJECT", "SCALAR", "STRICT", "LAX")
	jsonUniqueness  = phrases("WITH UNIQUE", "WITH UNIQUE KEYS", "WITHOUT UNIQUE", "WITHOUT UNIQUE KEYS")
	postfixTests    = phrases("ISNULL", "NOTNULL", "NOT NULL", "AT LOCAL")
	callClauses     = phrases("FILTER", "WITHIN GROUP", "KEEP")
	callNullClauses = phrases("RESPECT NULLS", "IGNORE NULLS")
	typeWords       = phrases("PRECISION", "VARYING", "SIGNED", "UNSIGNED", "ZEROFILL", "LARGE OBJECT", "ARRAY")
	typeZones       = phrases("WITH TIME ZONE", "WITHOUT TIME ZONE", "WITH LOCAL TIME ZONE")
	// unitWords are the units of an INTERVAL, in the singular.
	unitWords = wordSet("CENTURY DAY DECADE HOUR ISOWEEK ISOYEAR MICROSECOND MILLENNIUM MILLISECOND MINUTE MONTH NANOSECOND QUARTER SECOND " +
		"WEEK YEAR CENTURIE MILLENNIA DAY_HOUR DAY_MICROSECOND DAY_MINUTE DAY_SECOND HOUR_MICROSECOND HOUR_MINUTE HOUR_SECOND " +
		"MINUTE_MICROSECOND MINUTE_SECOND SECOND_MICROSECOND YEAR_MONTH")
	// expressionWords are words that belong to an expression wherever they
	// stand, so one that is left over is a rule this reader lacks.
	expressionWords = wordSet("CURRENT_CATALOG CURRENT_DATE CURRENT_ROLE CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER DEFAULT END FALSE " +
		"KEYS LOCALTIME LOCALTIMESTAMP NORMALIZED NOT NULL NULLS PRECISION SESSION_USER TO TRUE UNIQUE UNKNOWN VARYING WITH WITHOUT ZONE")
	// numberPattern is a number as the engines write one, with whatever
	// letters and digits run on: a suffix such as Oracle's 1.5f is part of the
	// number, and a server that reads `1one` as a number and a name gets it
	// back as it was.
	numberPattern = regexp.MustCompile(`^(?:0[xX][0-9a-fA-F_]*(?:\.[0-9a-fA-F]*)?(?:[pP][+-]?[0-9]+)?|(?:[0-9][0-9_]*)?\.?[0-9_]*(?:[eE][+-]?[0-9]+)?)[\p{L}0-9_$]*`)
)

// phrases splits each phrase into its words, the longest phrase first.
func phrases(list ...string) [][]string {
	split := make([][]string, 0, len(list))
	for _, phrase := range list {
		split = append(split, strings.Fields(phrase))
	}
	slices.SortStableFunc(split, func(a, b []string) int { return len(b) - len(a) })
	return split
}

// expression reads one expression. It answers false where the tokens follow no
// rule it knows, with r.at anywhere.
func (r *expressionReader) expression() bool {
	for {
		r.prefixes()
		if !r.operand() || !r.postfixes() {
			return false
		}
		if !r.infix() {
			return true
		}
	}
}

// token is the token n places on, and a zero one past the end.
func (r *expressionReader) token(n int) listToken {
	if r.at+n >= len(r.tokens) {
		return listToken{}
	}
	return r.tokens[r.at+n]
}

// phrase reads the first of list that the next tokens spell, if any.
func (r *expressionReader) phrase(list [][]string) bool {
	for _, words := range list {
		if r.spells(words) {
			r.at += len(words)
			return true
		}
	}
	return false
}

func (r *expressionReader) spells(words []string) bool {
	for n, word := range words {
		if !r.token(n).is(word) {
			return false
		}
	}
	return true
}

// opens reports whether the next token opens a group with bracket.
func (r *expressionReader) opens(bracket string) bool {
	token := r.token(0)
	return token.Type == lexer.TokenOperator && token.Value == bracket
}

// group reads a group in parentheses or brackets, the token that opens it
// included.
func (r *expressionReader) group() {
	r.at++
	for r.at < len(r.tokens) && r.token(0).depth > 0 {
		r.at++
	}
	r.at++
}

// symbol reports whether the token n places on is an operator written in
// symbols. A point that starts a number is not one.
func (r *expressionReader) symbol(n int) bool {
	token := r.token(n)
	return token.Type == lexer.TokenOperator && !strings.ContainsAny(token.Value, "()[]{},") && !r.pointsAtNumber(n)
}

func (r *expressionReader) pointsAtNumber(n int) bool {
	return r.token(n).Value == "." && r.token(n+1).number() && r.token(n+1).Start == r.token(n).End
}

// startsOperand reports whether an operand can start at the token n places on.
func (r *expressionReader) startsOperand(n int) bool {
	token := r.token(n)
	switch {
	case token.Value == "(", token.Value == "[", token.quoted(), r.pointsAtNumber(n):
		return true
	default:
		return token.word() && !token.is("IS") && !r.reserved(n)
	}
}

// reserved reports whether the word n places on is no operand: an operator, or
// a word that only ever starts a clause. An operator that a group follows is a
// function, such as MySQL's `MOD(a, 2)`.
func (r *expressionReader) reserved(n int) bool {
	word := strings.ToUpper(r.token(n).Value)
	return r.token(n).word() && (infixWords[word] && r.token(n+1).Value != "(" || clauseWords[word] && !clauseNames[word])
}

// prefixes reads the operators in front of an operand. A name that is also a
// prefix operator, such as a column named prior, is one only before an operand.
func (r *expressionReader) prefixes() {
	for r.symbol(0) || r.token(0).word() && prefixWords[strings.ToUpper(r.token(0).Value)] && r.startsOperand(1) {
		r.at++
	}
}

// operand reads one operand: a number, a string, a name, a call, a group, CASE,
// INTERVAL or the next value of a sequence. An operator is no operand, so a
// column with the name of one is a doubt.
func (r *expressionReader) operand() bool {
	token := r.token(0)
	switch {
	case r.at >= len(r.tokens):
		return false
	case r.opens("("), r.opens("["):
		r.group()
	case token.number(), r.pointsAtNumber(0):
		r.number()
	case token.literal():
		r.literals()
	case token.is("CASE") && r.startsOperand(1):
		return r.caseExpression()
	case token.is("INTERVAL") && (r.startsOperand(1) || r.token(1).Value == "-"):
		return r.interval()
	case r.phrase(valueOf):
		r.path()
		r.window()
	case token.is("COLLATION") && r.token(1).is("FOR") && r.token(2).Value == "(":
		r.at += 2
		r.group()
	case r.reserved(0):
		return false
	case token.word(), token.names():
		r.name()
	default:
		return false
	}
	return true
}

// number reads a number whole. The lexer ends a token at the letters of an
// exponent, a radix prefix or a suffix, so `1.5e-3` arrives in four tokens.
func (r *expressionReader) number() {
	start := r.token(0).Start
	end := start + len(numberPattern.FindString(r.body[start:]))
	for r.at++; r.at < len(r.tokens) && r.token(0).Start < end; r.at++ {
		continue
	}
}

// literals reads strings that stand side by side, which is one string.
func (r *expressionReader) literals() {
	for r.token(0).literal() {
		r.at++
	}
}

// name reads a name with its qualifiers, and what makes it a call or a literal
// of a type: `f(x) OVER w`, `ARRAY[1]`, `DATE '2020-01-01'`, `x'1F'`.
func (r *expressionReader) name() {
	r.path()
	if r.token(0).literal() {
		r.literals()
		return
	}
	r.arguments()
}

// arguments reads the arguments of a call and its clauses, if the name before
// is called. ClickHouse writes two groups, as in `quantile(0.5)(a)`.
func (r *expressionReader) arguments() {
	if !r.opens("(") {
		return
	}
	for r.opens("(") {
		r.group()
	}
	r.callClauses()
}

// path reads a name and each further name after a point.
func (r *expressionReader) path() {
	r.at++
	for r.token(0).Value == "." && r.at+1 < len(r.tokens) {
		r.at++
		if r.token(0).number() {
			r.number()
			continue
		}
		if r.token(0).Value == ":" {
			// ClickHouse's `json.path.:Int64` names the type of a path.
			r.at++
		}
		r.at++
	}
}

// callClauses reads the clauses that follow the arguments of a call.
func (r *expressionReader) callClauses() {
	for r.groupClause() || r.phrase(callNullClauses) || r.window() {
		continue
	}
}

// groupClause reads a clause of a call with its parentheses, such as
// `FILTER (WHERE x > 0)`.
func (r *expressionReader) groupClause() bool {
	mark := r.at
	if r.phrase(callClauses) && r.opens("(") {
		r.group()
		return true
	}
	r.at = mark
	return false
}

// window reads OVER with a window or the name of one.
func (r *expressionReader) window() bool {
	next := r.token(1)
	if !r.token(0).is("OVER") || next.Value != "(" && !next.names() {
		return false
	}
	r.at++
	if r.opens("(") {
		r.group()
		return true
	}
	r.path()
	return true
}

// caseExpression reads CASE up to the END that closes it.
func (r *expressionReader) caseExpression() bool {
	open := 0
	for ; r.at < len(r.tokens); r.at++ {
		token := r.token(0)
		switch {
		case token.depth > 0 || r.at > 0 && r.tokens[r.at-1].Value == ".":
			continue
		case token.is("CASE"):
			open++
		case token.is("END"):
			open--
		}
		if open == 0 {
			r.at++
			return true
		}
	}
	return false
}

// interval reads INTERVAL with its value and unit. PostgreSQL and Oracle take a
// string, after which the unit can be missing. Elsewhere the value is any
// expression and the unit is a word that has to follow, so an expression
// followed by a word that is no unit is a doubt.
func (r *expressionReader) interval() bool {
	r.at++
	switch {
	case r.token(0).literal():
		r.literals()
		r.unitless = !r.unit() || r.unitless
		return true
	case r.opens("("):
		r.group()
		if r.token(0).literal() {
			r.literals()
			r.unit()
			return true
		}
		return r.unit() || !r.token(0).word() || r.infixAhead()
	default:
		return r.expression() && r.unit()
	}
}

// unit reads the unit of an INTERVAL, or the range `DAY(3) TO SECOND`.
func (r *expressionReader) unit() bool {
	if !r.token(0).unit() {
		return false
	}
	r.at++
	r.optionalGroup()
	if r.token(0).is("TO") && r.token(1).unit() {
		r.at += 2
		r.optionalGroup()
	}
	return true
}

func (r *expressionReader) optionalGroup() {
	if r.opens("(") {
		r.group()
	}
}

// postfixes reads what follows an operand without an operand of its own: a
// subscript, a field, a cast, a collation and a test. It answers false for an
// IS it does not know.
func (r *expressionReader) postfixes() bool {
	for {
		switch {
		case r.opens("["):
			r.group()
		case r.token(0).Value == "." && r.at+1 < len(r.tokens) && !r.pointsAtNumber(0):
			r.at++
			r.field()
		case r.pointsAtNumber(0):
			r.number()
		case r.casts():
			r.at += 2
			if !r.typeName() {
				return false
			}
		case r.token(0).is("COLLATE") && r.token(1).names():
			r.at++
			r.path()
		case r.phrase(postfixTests):
		case r.token(0).is("IS") && !r.infixAhead():
			if !r.predicate() {
				return false
			}
		default:
			return true
		}
	}
}

// field reads what follows the point of `(row).field` and of a method call.
func (r *expressionReader) field() {
	if r.token(0).number() {
		r.number()
		return
	}
	r.path()
	r.arguments()
}

// casts reports whether the next tokens are the `::` of a cast.
func (r *expressionReader) casts() bool {
	return r.token(0).Value == ":" && r.token(1).Value == ":" && r.token(1).Start == r.token(0).End
}

// typeName reads the type of a cast: `double precision`, `numeric(10,2)`,
// `timestamp(3) with time zone`, `interval day to second`.
func (r *expressionReader) typeName() bool {
	first := r.token(0)
	if !first.names() {
		return false
	}
	r.path()
	if first.is("NATIONAL") && (r.token(0).is("CHARACTER") || r.token(0).is("CHAR")) {
		r.at++
	}
	if first.is("INTERVAL") {
		r.unit()
	}
	for r.phrase(typeWords) {
		continue
	}
	r.optionalGroup()
	for r.phrase(typeWords) || r.phrase(typeZones) {
		continue
	}
	return true
}

// predicate reads `IS [NOT] test`. A test this reader has no name for is a
// doubt, except a value that is no word, as SQLite compares with IS.
func (r *expressionReader) predicate() bool {
	r.at++
	if r.token(0).is("NOT") {
		r.at++
	}
	switch {
	case r.token(0).is("JSON"):
		r.at++
		for r.phrase(jsonKinds) {
			continue
		}
		r.optionalGroup()
		r.phrase(jsonUniqueness)
		return true
	case r.token(0).is("OF"):
		r.at++
		if r.token(0).is("TYPE") {
			r.at++
		}
		r.optionalGroup()
		return true
	case r.phrase(predicates):
		return true
	case r.token(0).word():
		return false
	}
	return r.operand()
}

// infixAhead reports whether an operator with an operand after it comes next.
func (r *expressionReader) infixAhead() bool {
	mark := r.at
	found := r.infix()
	r.at = mark
	return found
}

// infix reads an operator between two operands. An operator that ends the item
// has no second operand, so there it is none, and a word is a name.
func (r *expressionReader) infix() bool {
	mark := r.at
	if r.operator() && r.at < len(r.tokens) {
		return true
	}
	r.at = mark
	return false
}

func (r *expressionReader) operator() bool {
	switch {
	case r.symbol(0):
		for r.symbol(0) {
			r.at++
		}
		return true
	case r.token(0).is("OPERATOR") && r.token(1).Value == "(":
		r.at++
		r.group()
		return true
	case r.token(0).is("NOT"):
		r.at++
	}
	if r.phrase(infixPhrases) {
		return true
	}
	if !r.token(0).word() || !infixWords[strings.ToUpper(r.token(0).Value)] {
		return false
	}
	r.at++
	return true
}
