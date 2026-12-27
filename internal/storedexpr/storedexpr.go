// Package storedexpr compares an expression a declaration states with the one a
// server stores for it, on an engine that stores a rewrite rather than the
// text it was given, as Oracle does.
//
// Measured on Oracle 23.26.4 over some two hundred expressions, the stored text
// of an index key and of a virtual column quotes each column name, folds a bare
// one to upper case, drops the spaces between the words, adds parentheses around
// a condition and a sign, and drops the ones that group nothing. It writes some
// constructs another way: `a IN (1, 2)` as `"A"=1 OR "A"=2`, `NOT a = 1` as
// `"A"<>1`, `5 < a` as `"A">5`, CONCAT as ||, a constant as its value, and
// JSON_VALUE with every clause the statement left out. So two texts that differ
// may be one expression, and only the server can say so for certain. [Compare]
// answers what the texts prove on their own.
package storedexpr

import (
	"maps"
	"math/big"
	"slices"
	"strings"
	"unicode"

	"ptah.run/core/platform/identifier"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/normalize"
	"ptah.run/internal/sqlident"
)

// Verdict is what two texts say about the expressions they spell.
type Verdict int

const (
	// Same reports one expression in two spellings.
	Same Verdict = iota + 1
	// Different reports two expressions: a column, a function, an operator or
	// a value differs.
	Different
	// Undecided reports two texts that a rewrite by the server may explain.
	Undecided
)

// Compare compares the declared expression with the stored one, both read as
// dialect reads a name and a literal. It answers Different only where no
// rewrite explains the two texts, so a caller that acts on it does not act
// again on what the server stores for its own statement.
//
// A stored text that quotes no name comes from no server but from another
// declaration, as in a comparison of two schema files, and nothing rewrote it.
func Compare(declared, stored, dialect string) Verdict {
	want, held := words(declared, dialect), words(stored, dialect)
	if slices.EqualFunc(want, held, word.same) {
		return Same
	}
	if len(held) == 1 && held[0].kind == quotedName && !dropsBranches(want) && !convertsToItsType(want, held[0]) {
		return Different
	}
	if isDeclaration(held) || namesAnotherColumn(want, held) || callsAnotherFunction(want, held) ||
		holdsAnotherWord(withoutParentheses(want), withoutParentheses(held)) || statesAnother(want, held) {
		return Different
	}
	return Undecided
}

// isDeclaration reports a column without quotes in read and no name in quotes,
// which the server writes around each column.
func isDeclaration(read []word) bool {
	return slices.ContainsFunc(read, func(w word) bool { return w.kind == bareName && !w.calls && !slices.Contains(expressionWords, w.text) }) &&
		!slices.ContainsFunc(read, func(w word) bool { return w.kind == quotedName })
}

// expressionWords are the words an expression over constants alone may hold,
// so that they are no column: the server stores `CAST(1 AS NUMBER(5))` as it is.
var expressionWords = strings.Fields("AND AS AT BINARY_DOUBLE BINARY_FLOAT BLOB BOOLEAN BOTH BYTE CASE CHAR CHARACTER CLOB COLLATE DATE DAY DEC " +
	"DECIMAL DOUBLE ELSE END ESCAPE FALSE FLOAT FROM HOUR INT INTEGER INTERVAL IS JSON LEADING LIKE LOCAL MINUTE MONTH NATIONAL NCHAR NCLOB NOT " +
	"NULL NUMBER NUMERIC NVARCHAR2 OR PRECISION RAW REAL SECOND SMALLINT THEN TIME TIMESTAMP TO TRAILING TRUE USING VARCHAR VARCHAR2 VARYING VECTOR " +
	"WHEN WITH YEAR ZONE")

// convertsToItsType reports that read converts the column stored to the type it
// has, a call the server leaves out: it stores TO_CHAR(b) over a VARCHAR2 as "B".
// It drops none that has a format, and no other function.
func convertsToItsType(read []word, stored word) bool {
	for len(read) > 3 && read[0].calls && read[0].keyword("TO_CHAR", "TO_NCHAR", "TO_BINARY_FLOAT", "TO_BINARY_DOUBLE") && read[len(read)-1].is(")") {
		read = read[2 : len(read)-1]
	}
	return len(read) == 1 && read[0].name() && sameWord(read[0], stored)
}

// dropsBranches reports a CASE or a DECODE with a condition over constants
// alone, such as 1 = 1. The server keeps the branch such a condition chooses,
// and no other one.
func dropsBranches(read []word) bool {
	for i, w := range read {
		switch {
		case w.keyword("WHEN") && !namesBefore(read[i+1:], "THEN"), w.calls && w.keyword("DECODE") && !namesBefore(read[i+2:], ","):
			return true
		}
	}
	return false
}

// namesBefore reports a column among the words in front of the first end that
// is outside the parentheses opened there.
func namesBefore(read []word, end string) bool {
	depth := 0
	for _, w := range read {
		switch {
		case depth == 0 && (w.is(end) || w.keyword(end)):
			return false
		case w.is("("):
			depth++
		case w.is(")"):
			depth--
		case isColumn(w):
			return true
		}
	}
	return false
}

type wordKind int

const (
	bareName wordKind = iota + 1
	quotedName
	quotedText
	// otherText is a text with a prefix, such as N'a' and q'[a]', which the
	// server stores with another one or with none.
	otherText
	number
	symbol
)

// word is one word of an expression. calls reports a name with an argument
// list behind it, and qualifies a name with a dot behind it.
type word struct {
	kind       wordKind
	text       string
	calls      bool
	qualifies  bool
	start, end int
}

func (w word) name() bool { return w.kind == bareName || w.kind == quotedName }

func (w word) is(symbols ...string) bool { return w.kind == symbol && slices.Contains(symbols, w.text) }

// keyword reports that w is one of texts, which are in upper case, with no
// quotes.
func (w word) keyword(texts ...string) bool {
	return w.kind == bareName && slices.Contains(texts, w.text)
}

// same reports one word in two spellings: a bare name and a quoted one of the
// name the catalog stores are one.
func (w word) same(other word) bool {
	if w.kind == number && other.kind == number {
		return sameNumber(w.text, other.text)
	}
	return w.kind == other.kind && w.text == other.text || w.name() && other.name() && sameWord(w, other)
}

// sameWord reports one name in two spellings. A name with a letter outside ASCII
// has the case of the catalog in quotes and may have any other without them.
func sameWord(left, right word) bool {
	if left.kind == right.kind || left.kind == quotedName && right.kind == quotedName {
		return left.text == right.text
	}
	return left.text == right.text || strings.EqualFold(left.text, right.text) && !isASCII(left.text)
}

func isASCII(text string) bool {
	return !strings.ContainsFunc(text, func(r rune) bool { return r > unicode.MaxASCII })
}

// sameNumber reports two numerals of one value: an index whose key equals a
// key another index of the table has is stored by that one's text, so 1.50 may
// be stored as 1.5.
func sameNumber(left, right string) bool {
	if left == right {
		return true
	}
	a, okA := numeral(left)
	b, okB := numeral(right)
	return okA && okB && a.Cmp(b) == 0
}

// numeral is the value of a number, without the letter that makes it a
// BINARY_FLOAT or a BINARY_DOUBLE.
func numeral(text string) (*big.Rat, bool) {
	return new(big.Rat).SetString(strings.TrimRight(text, "fFdD"))
}

func (w word) compares() bool { return w.is("=", "<>", "<", ">", "<=", ">=") }

func (w word) calculates() bool { return w.is("+", "-", "*", "/", "||") }

// operandKeywords are the words an operand follows. A parenthesis behind one
// opens a group, not an argument list.
var operandKeywords = []string{"CASE", "WHEN", "THEN", "ELSE", "AND", "OR", "NOT"}

// words are the words of expression in order, each name spelled as the catalog
// stores it, without the parentheses that group nothing and with a simple CASE
// written as a searched one.
func words(expression, dialect string) []word {
	fold := identifier.ForDialect(dialect).UnquotedFold
	lexr := lexer.NewLexerWithOptions(normalize.Expression(expression), dialectlexer.Options(dialect))
	var read []word
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		next := word{kind: symbol, text: token.Value, start: token.Start, end: token.End}
		switch {
		case token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment:
			continue
		case strings.HasPrefix(token.Value, `"`):
			next.kind, next.text = quotedName, sqlident.UnquoteDoubleQuoted(token.Value)
		case strings.HasPrefix(token.Value, "'"):
			next.kind = quotedText
		case token.Type == lexer.TokenString:
			next.kind = otherText
		case startsNumber(token.Value):
			next.kind = number
		case token.Type == lexer.TokenIdentifier:
			next.kind, next.text = bareName, fold.Apply(token.Value)
		case len(read) > 0 && joinsOperator(read[len(read)-1], next):
			read[len(read)-1] = operator(read[len(read)-1], next)
			continue
		}
		if len(read) > 0 && continuesNumber(read[len(read)-1], next) {
			read[len(read)-1].text, read[len(read)-1].end = read[len(read)-1].text+token.Value, next.end
			continue
		}
		if len(read) > 0 && prefixesText(read[len(read)-1], next) {
			read[len(read)-1] = word{kind: otherText, text: read[len(read)-1].text + next.text, start: read[len(read)-1].start, end: next.end}
			continue
		}
		if len(read) > 0 && read[len(read)-1].name() {
			held := &read[len(read)-1]
			held.calls, held.qualifies = next.is("(") && !held.keyword(operandKeywords...), next.is(".")
		}
		read = append(read, next)
	}
	return withoutRedundantGroups(plainFormats(searchedCases(withoutPlusSigns(read))))
}

// withoutPlusSigns removes each + that is a sign, which the server drops.
func withoutPlusSigns(read []word) []word {
	kept := make([]word, 0, len(read))
	for i, w := range read {
		if w.is("+") && operatorBinding(read, i) == sign {
			continue
		}
		kept = append(kept, w)
	}
	return kept
}

func startsNumber(value string) bool { return value != "" && value[0] >= '0' && value[0] <= '9' }

// continuesNumber reports that next belongs to the number held in front of it,
// which the lexer ends at a letter: the server writes a BINARY_FLOAT as
// 1.0E+000F.
func continuesNumber(held, next word) bool {
	if held.kind != number || held.end != next.start {
		return false
	}
	exponent := strings.HasSuffix(held.text, "E") || strings.HasSuffix(held.text, "e")
	signed := strings.HasSuffix(held.text, "+") || strings.HasSuffix(held.text, "-")
	return next.kind == bareName || exponent && next.is("+", "-") || signed && next.kind == number
}

// prefixesText reports that held is the prefix of the text next, as the N of
// N'a' is.
func prefixesText(held, next word) bool {
	return next.kind == quotedText && held.end == next.start && held.keyword("N", "U")
}

// joinsOperator reports that next continues the operator held ends in, such as
// the > of <>.
func joinsOperator(held, next word) bool {
	return held.kind == symbol && held.end == next.start &&
		slices.Contains([]string{"<>", "!=", "^=", "~=", "<=", ">=", "||"}, held.text+next.text)
}

// operator is the operator held and next spell together. The spellings of "not
// equal" are one.
func operator(held, next word) word {
	joined := word{kind: symbol, text: held.text + next.text, start: held.start, end: next.end}
	if slices.Contains([]string{"!=", "^=", "~="}, joined.text) {
		joined.text = "<>"
	}
	return joined
}

// searchedCases writes each CASE that names its operand once, in front of its
// branches, as one that repeats it in each condition: Oracle stores
// `CASE WHEN a = 1 THEN 'x' END` as `CASE "A" WHEN 1 THEN 'x' END`.
func searchedCases(read []word) []word {
	type openCase struct{ operand []word }
	var written []word
	var open []openCase
	for i := 0; i < len(read); i++ {
		w := read[i]
		if !w.keyword("CASE") {
			written = append(written, w)
			if w.keyword("END") && len(open) > 0 {
				open = open[:len(open)-1]
			}
			if w.keyword("WHEN") && len(open) > 0 && len(open[len(open)-1].operand) > 0 {
				written = append(append(written, open[len(open)-1].operand...), word{kind: symbol, text: "="})
			}
			continue
		}
		end := caseOperandEnd(read, i+1)
		open = append(open, openCase{operand: searchedCases(read[i+1 : end])})
		written = append(written, w)
		i = end - 1
	}
	return written
}

// caseOperandEnd is the position of the WHEN that ends the operand of a CASE,
// which starts at start and may hold a CASE of its own.
func caseOperandEnd(read []word, start int) int {
	depth := 0
	for i := start; i < len(read); i++ {
		switch {
		case read[i].keyword("CASE"):
			depth++
		case read[i].keyword("END"):
			depth--
		case read[i].keyword("WHEN") && depth == 0:
			return i
		}
	}
	return len(read)
}

func withoutParentheses(read []word) []word {
	return slices.DeleteFunc(slices.Clone(read), func(w word) bool { return w.is("(", ")") })
}

// plainFormats writes the format of TRUNC and ROUND as it was given, in lower
// case: Oracle stores 'MM' as 'fmmm' there, and nowhere else.
func plainFormats(read []word) []word {
	var open []bool
	for i, w := range read {
		switch {
		case w.is("("):
			open = append(open, i > 0 && read[i-1].calls && read[i-1].keyword("TRUNC", "ROUND"))
		case w.is(")") && len(open) > 0:
			if open[len(open)-1] && read[i-1].kind == quotedText && read[i-2].is(",") {
				read[i-1].text = "'" + strings.TrimPrefix(strings.ToLower(read[i-1].text[1:]), "fm")
			}
			open = open[:len(open)-1]
		}
	}
	return read
}

// withoutRedundantGroups removes each pair of parentheses that changes nothing
// about which operand belongs to which operator, such as the one Oracle writes
// around the condition of a CASE and the one it drops from `(a + b) - 1`. The
// pair behind a name holds its arguments and stays.
func withoutRedundantGroups(read []word) []word {
	for {
		opening, closing, found := redundantGroup(read)
		if !found {
			return read
		}
		read = slices.Concat(read[:opening], read[opening+1:closing], read[closing+1:])
	}
}

func redundantGroup(read []word) (opening, closing int, found bool) {
	var open []int
	for i, w := range read {
		if w.is("(") {
			open = append(open, i)
			continue
		}
		if !w.is(")") || len(open) == 0 {
			continue
		}
		start := open[len(open)-1]
		open = open[:len(open)-1]
		if start > 0 && read[start-1].calls {
			continue
		}
		if inside := loosest(read[start+1 : i]); inside != unknown && holdsTogether(read, start, i, inside) {
			return start, i, true
		}
	}
	return 0, 0, false
}

// binding is how tightly an operator holds its operands. unknown is a word
// this package has no rule for, and edge the end of an operand.
type binding int

const (
	unknown binding = iota
	edge
	disjunction
	conjunction
	negation
	comparison
	sum
	product
	sign
	operand
)

// holdsTogether reports that the words between the pair at opening and closing,
// whose loosest operator is inside, stay one operand without the pair. The
// operators of one binding are read from the left, so a pair to the right of
// one stays, except for AND and OR, whose order changes nothing.
func holdsTogether(read []word, opening, closing int, inside binding) bool {
	before, after := edge, edge
	if opening > 0 {
		before = beside(read, opening-1)
	}
	if closing < len(read)-1 {
		after = beside(read, closing+1)
	}
	if before == unknown || after == unknown {
		return false
	}
	associative := inside == conjunction || inside == disjunction
	return inside >= after && (inside > before || inside == before && associative)
}

// beside is the binding of the word at position, seen from an operand next to
// it.
func beside(read []word, position int) binding {
	w := read[position]
	if w.is("(", ")", ",") || w.keyword("CASE", "WHEN", "THEN", "ELSE", "END") {
		return edge
	}
	return operatorBinding(read, position)
}

// operatorBinding is the binding of the operator at position, and unknown for
// a word that is none.
func operatorBinding(read []word, position int) binding {
	w := read[position]
	switch {
	case w.keyword("OR"):
		return disjunction
	case w.keyword("AND"):
		return conjunction
	case w.keyword("NOT"):
		return negation
	case w.compares() || w.keyword("IS", "LIKE"):
		return comparison
	case w.is("-", "+") && (position == 0 || beside(read, position-1) != unknown && !read[position-1].is(")") && !read[position-1].keyword("END")):
		return sign
	case w.is("+", "-", "||"):
		return sum
	case w.is("*", "/"):
		return product
	}
	return unknown
}

// loosest is the binding of the operator of read that holds its operands least,
// and unknown where read holds a word this package has no rule for: a list, or
// a construct with keywords of its own such as BETWEEN. What a pair of
// parentheses and a CASE hold is one operand.
func loosest(read []word) binding {
	held := unknown
	if len(read) > 0 {
		held = operand
	}
	depth := 0
	for i, w := range read {
		opens, closes := w.is("(") || w.keyword("CASE"), w.is(")") || w.keyword("END")
		if closes {
			depth--
		}
		if opens {
			depth++
		}
		if opens || closes || depth > 0 || w.kind != symbol && !w.keyword("OR", "AND", "NOT", "IS", "LIKE", "BETWEEN", "IN", "ESCAPE", "FROM", "AS") {
			continue
		}
		if w.is(".") {
			continue
		}
		held = min(held, operatorBinding(read, i))
	}
	return held
}

// namesAnotherColumn reports a column of the stored expression that the
// declared one does not name. The server quotes every column it stores. A
// quoted name with arguments, or with a dot behind it, is a function or its
// account, one behind COLLATE is the collation of a column, and one that starts
// with SYS_ is a column the server keeps for another, as for an XMLTYPE.
func namesAnotherColumn(want, held []word) bool {
	for i, stored := range held {
		if stored.kind != quotedName || stored.calls || stored.qualifies || strings.HasPrefix(stored.text, "SYS_") || i > 0 && held[i-1].keyword("COLLATE") {
			continue
		}
		if !slices.ContainsFunc(want, func(declared word) bool { return declared.name() && declared.text == stored.text }) {
			return true
		}
	}
	return false
}

// keptFunctions are the functions the server stores by the name they were
// called by, with their arguments, wherever one of those is no constant. Each
// was measured on Oracle 23.26.4 as the key of an index. A function that is not
// among them proves nothing: the server may write it another way, as it writes
// CONCAT as || and NULLIF as a CASE.
var keptFunctions = strings.Fields("ABS ACOS ADD_MONTHS ASCII ASCIISTR ASIN ATAN ATAN2 BITAND BITMAP_BIT_POSITION BITMAP_BUCKET_NUMBER CAST CEIL CHR " +
	"COALESCE COMPOSE CONVERT COS COSH DECODE DECOMPOSE DUMP EXP EXTRACT FLOOR FROM_TZ GREATEST HEXTORAW INITCAP INSTR INSTRB INSTRC LAST_DAY LEAST " +
	"LENGTH LENGTHB LENGTHC LN LNNVL LOG LOWER LPAD LTRIM MOD MONTHS_BETWEEN NANVL NCHR NEW_TIME NEXT_DAY NLSSORT NLS_INITCAP NLS_LOWER NLS_UPPER " +
	"NUMTODSINTERVAL NUMTOYMINTERVAL NVL NVL2 ORA_HASH POWER RAWTOHEX RAWTONHEX REGEXP_COUNT REGEXP_INSTR REGEXP_SUBSTR REMAINDER REPLACE REVERSE " +
	"ROUND ROWIDTOCHAR RPAD RTRIM SIGN SIN SINH SOUNDEX SQRT STANDARD_HASH SUBSTR SUBSTRB SUBSTRC SYS_EXTRACT_UTC SYS_OP_C2C TAN TANH TO_BOOLEAN " +
	"TO_DATE TO_DSINTERVAL TO_MULTI_BYTE TO_NUMBER TO_SINGLE_BYTE TO_TIMESTAMP TO_TIMESTAMP_TZ TO_YMINTERVAL TRANSLATE TRIM TRUNC TZ_OFFSET UNISTR " +
	"UPPER VSIZE WIDTH_BUCKET")

// addedFunctions are the functions the server calls in an expression that did
// not call them: where it converts a value to compare or join it with another
// one, sorts by a collation, or writes a literal or a function another way.
var addedFunctions = strings.Fields("CAST CHARTOROWID HEXTORAW NLSSORT RAWTOHEX ROWIDTOCHAR SYS_EXTRACT_UTC SYS_OP_C2C TO_BINARY_DOUBLE TO_BINARY_FLOAT " +
	"TO_BOOLEAN TO_CHAR TO_DATE TO_DSINTERVAL TO_NUMBER TO_TIMESTAMP TO_TIMESTAMP_TZ TO_YMINTERVAL")

// rewrittenFunctions are functions the server may store without a call of their
// name, or by another one.
var rewrittenFunctions = strings.Fields("CONCAT EXISTSNODE EXTRACTVALUE NLS_CHARSET_ID NLS_CHARSET_NAME NULLIF SYS_CONTEXT TO_BINARY_DOUBLE " +
	"TO_BINARY_FLOAT TO_CHAR TO_NCHAR TO_VECTOR TRANSLATE TREAT")

// isRewritten reports a call of [rewrittenFunctions], or of the functions over
// JSON, XML and vectors, whose stored form names the parts of a clause.
func (w word) isRewritten() bool {
	return w.keyword(rewrittenFunctions...) || w.kind == bareName &&
		(strings.HasPrefix(w.text, "JSON") || strings.HasPrefix(w.text, "XML") || strings.HasPrefix(w.text, "VECTOR"))
}

// callsAnotherFunction reports a function that one expression calls and the
// other does not. A declared call the stored expression lacks proves nothing
// where it is over constants alone, since the server stores its value, and
// where the server may have dropped the branch that holds it. A function of a
// user may be stored by the name a synonym stands for, so one the declaration
// does not call is no proof where the declaration calls one that is not stored.
func callsAnotherFunction(want, held []word) bool {
	storesAnother := false
	for _, stored := range held {
		if !stored.calls || callsNamed(want, stored) {
			continue
		}
		if stored.keyword(keptFunctions...) && !stored.keyword(addedFunctions...) {
			return true
		}
		storesAnother = storesAnother || !stored.keyword(addedFunctions...)
	}
	if dropsBranches(want) {
		return false
	}
	for i, declared := range want {
		if !declared.calls || callsNamed(held, declared) || !takesName(want[i+1:]) {
			continue
		}
		if isKept(want, i) || !declared.isRewritten() && !storesAnother {
			return true
		}
	}
	return false
}

// isKept reports that the server stores the call at position by its name.
// TO_CHAR over a text is that text, and TO_CHAR with a format stays, as
// TO_NCHAR with one becomes a TO_CHAR. TRANSLATE(a USING CHAR_CS) becomes a call
// of CSCONVERT.
func isKept(read []word, position int) bool {
	w := read[position]
	switch {
	case w.keyword("TO_CHAR"):
		return len(arguments(read[position+1:])) > 1
	case w.keyword("TRANSLATE"):
		return len(arguments(read[position+1:])) == 3
	}
	return w.keyword(keptFunctions...)
}

// arguments are the arguments of the list that opens at the start of read.
func arguments(read []word) [][]word {
	depth, start := 0, 1
	var list [][]word
	for i, w := range read {
		switch {
		case w.is("("):
			depth++
		case w.is(")"):
			depth--
		case w.is(",") && depth == 1:
			list, start = append(list, read[start:i]), i+1
		}
		if depth == 0 {
			return append(list, read[start:i])
		}
	}
	return list
}

// statesAnother reports two expressions the server rewrites nothing in, over
// other words. Each of settled words is stored in its place, except for the
// operands of a comparison, which may change sides, and for parentheses. A
// conversion the server adds or leaves out is taken off both first.
func statesAnother(want, held []word) bool {
	if dropsBranches(want) {
		return false
	}
	added := func(read []word, at int) bool {
		return read[at].keyword(addedFunctions...) && !callsNamed(want, read[at])
	}
	declared, stored := unwrapped(want, isPlainConversion), unwrapped(unwrapped(held, isPlainConversion), added)
	return settled(declared) && settled(stored) && !maps.Equal(counted(declared), counted(stored))
}

// isPlainConversion reports a call the server adds to a value of another type
// and leaves out over one of its own: TO_CHAR(b) over a text is stored as "B",
// and LENGTH(a) over a number as LENGTH(TO_CHAR("A")).
func isPlainConversion(read []word, at int) bool {
	return read[at].keyword("TO_CHAR", "TO_NCHAR", "TO_BINARY_FLOAT", "TO_BINARY_DOUBLE", "SYS_OP_C2C") && len(arguments(read[at+1:])) == 1
}

// unwrapped is read with each call that drops reports replaced by its first
// argument, in parentheses.
func unwrapped(read []word, drops func(read []word, at int) bool) []word {
	var kept []word
	for at := 0; at < len(read); at++ {
		if !read[at].calls || !drops(read, at) {
			kept = append(kept, read[at])
			continue
		}
		list := arguments(read[at+1:])
		if len(list) == 0 {
			return read
		}
		kept = append(kept, word{kind: symbol, text: "("})
		kept = append(kept, unwrapped(list[0], drops)...)
		kept = append(kept, word{kind: symbol, text: ")"})
		length := 1 + len(list) // The parentheses and the commas between.
		for _, argument := range list {
			length += len(argument)
		}
		at += length
	}
	return kept
}

func callsNamed(read []word, name word) bool {
	return slices.ContainsFunc(read, func(w word) bool { return w.calls && w.text == name.text })
}

// counted counts each word of read other than a parenthesis and the relation in
// front of a column. A name counts by what the catalog stores, and a number by
// its value, also where it is a text: the server writes `b || 5` as "B"||'5'. The
// two directions of a comparison are one.
func counted(read []word) map[string]int {
	count := make(map[string]int)
	for _, w := range read {
		text := w.text
		switch {
		case w.is("(", ")", "."), w.qualifies:
			continue
		case w.is("<", "<="):
			text = strings.Replace(text, "<", ">", 1)
		case w.kind == number || w.kind == quotedText:
			if value, ok := numeral(strings.Trim(text, "'")); ok {
				text = value.RatString()
			}
		case w.name():
			text = strings.ToUpper(text)
		}
		count[text]++
	}
	return count
}

// rewrittenWords start a construct the server writes another way: a list and a
// range as comparisons, a negation as the opposite one, a literal as the call
// that makes its value, a condition over a BOOLEAN as a comparison with TRUE.
var rewrittenWords = strings.Fields("AT BETWEEN BOTH COLLATE DATE FALSE IN INTERVAL NOT TIMESTAMP TRUE USING")

// readingFunctions are functions with an argument the server reads and writes
// another way, such as the day of NEXT_DAY and the setting of NLSSORT. The third
// argument of a conversion is such a setting too.
var readingFunctions = strings.Fields("FROM_TZ NEW_TIME NEXT_DAY NLSSORT NLS_INITCAP NLS_LOWER NLS_UPPER")

// settled reports an expression each word of which the server stores as it is.
func settled(read []word) bool {
	if comparesRows(read) {
		return false
	}
	for at := range read {
		if isWrittenAnotherWay(read, at) {
			return false
		}
	}
	return true
}

// isWrittenAnotherWay reports that the server may store the word at position
// as another one.
func isWrittenAnotherWay(read []word, at int) bool {
	w := read[at]
	switch {
	case w.kind == otherText:
		return true
	case w.kind == symbol:
		return !w.is("(", ")", ",", ".") && !w.compares() && !w.calculates() || joinsConstants(read, at)
	case w.calls && w.kind == bareName:
		return !isStoredWhole(read, at)
	}
	return w.keyword(rewrittenWords...)
}

// joinsConstants reports an operator between two constants, of which the server
// stores the value.
func joinsConstants(read []word, at int) bool {
	operates := read[at].calculates() || read[at].compares()
	return operates && at > 0 && at+1 < len(read) && isConstant(read[at-1]) && isConstant(read[at+1])
}

// comparesRows reports a comma outside the arguments of a call, as in a list of
// columns compared with a list of values.
func comparesRows(read []word) bool {
	var called []bool // Whether each open parenthesis holds arguments.
	for i, w := range read {
		switch {
		case w.is("("):
			called = append(called, i > 0 && read[i-1].calls)
		case w.is(")") && len(called) > 0:
			called = called[:len(called)-1]
		case w.is(",") && (len(called) == 0 || !called[len(called)-1]):
			return true
		}
	}
	return false
}

// isStoredWhole reports a call of a function of the server that keeps its name
// and its arguments.
func isStoredWhole(read []word, position int) bool {
	w := read[position]
	converts := strings.HasPrefix(w.text, "TO_") && len(arguments(read[position+1:])) > 2
	return isKept(read, position) && !w.keyword(readingFunctions...) && !converts && takesName(read[position+1:]) &&
		(position == 0 || !read[position-1].is("."))
}

func isConstant(w word) bool { return w.kind == number || w.kind == quotedText || w.keyword("NULL") }

// takesName reports a column among the arguments that open at the start of read.
func takesName(read []word) bool {
	depth := 0
	for _, w := range read {
		switch {
		case w.is("("):
			depth++
		case w.is(")"):
			depth--
		case isColumn(w):
			return true
		}
		if depth == 0 {
			return false
		}
	}
	return false
}

func isColumn(w word) bool {
	return !w.calls && (w.kind == quotedName || w.kind == bareName && !slices.Contains(expressionWords, w.text))
}

// holdsAnotherWord reports two expressions of as many words that differ in a
// word no rewrite replaces in its place. A pair of words of two kinds is a
// rewrite, whatever else differs: the server stores `5 < a` as `"A">5` and
// `a = '5'` as `"A"=5`. NOT moves behind the operand it was in front of.
func holdsAnotherWord(want, held []word) bool {
	if len(want) != len(held) || slices.ContainsFunc(want, func(w word) bool { return w.keyword("NOT") }) {
		return false
	}
	ordered := !slices.ContainsFunc(want, word.compares)
	evaluated := slices.ContainsFunc(want, func(w word) bool {
		return w.keyword("DATE", "TIMESTAMP", "INTERVAL", "TO_DATE", "TO_TIMESTAMP", "TO_TIMESTAMP_TZ", "TO_DSINTERVAL", "TO_YMINTERVAL")
	})
	another := false
	for i, stored := range held {
		declared := want[i]
		switch {
		case declared.same(stored):
		case declared.kind == quotedText && stored.kind == quotedText && (evaluated || sameSetting(declared.text, stored.text)):
		case !keptInPlace(declared, stored, ordered):
			return false
		default:
			another = true
		}
	}
	return another
}

// keptInPlace reports two different words of one kind, which the server never
// writes for one another. ordered reports that no operands can have changed
// places, so that two columns are two.
func keptInPlace(declared, stored word, ordered bool) bool {
	switch {
	case declared.kind == symbol:
		return declared.compares() && stored.compares() || declared.calculates() && stored.calculates()
	case declared.calls || stored.calls, declared.qualifies || stored.qualifies:
		// A synonym is stored as the function or the package it stands for.
		return false
	case stored.kind == quotedName:
		return declared.name() && ordered
	default:
		return declared.kind == stored.kind && declared.kind != otherText
	}
}

// sameSetting reports two texts that may be one setting to the server: Oracle
// stores the setting of NLSSORT with its name in lower case and its value in
// upper case and quotes.
func sameSetting(declared, stored string) bool {
	reduce := func(value string) string { return strings.ReplaceAll(value, "'", "") }
	return strings.EqualFold(reduce(declared), reduce(stored))
}
