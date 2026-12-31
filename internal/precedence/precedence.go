// Package precedence reads an SQL expression by an engine's operator
// precedence and prints the operations it groups, so that two spellings of one
// expression compare equal. MySQL stores the default (2 * 3 + 1) as
// ((2 * 3) + 1), and ClickHouse stores 2 * 3 + 1 as (2 * 3) + 1; read by the
// engine's precedence both are 2 * 3 + 1, while (1 + 2) * 3 keeps the
// parentheses that make it a different expression.
//
// The schema comparison in migration/schemadiff reads an expression default,
// a CHECK condition and a generated column's expression through it where a
// dialect's descriptor names a precedence
// (descriptor.Comparison.OperatorPrecedence). A CHECK and a generated
// expression are read this way only in addition to the text comparison: two
// expressions that group alike are the same, and two that do not are compared
// as before. It reads the text with the lexer options its caller gives it.
package precedence

import (
	"regexp"
	"slices"
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/internal/lexer"
)

// MySQLOperators names the operator table MySQL and MariaDB group an
// expression by, as section 15.4.1 of the MySQL manual and MariaDB's Operator
// Precedence page list it. A descriptor selects it by this name, so an engine
// that shares the table names it without an edit here.
const MySQLOperators = "mysql-operators"

// ClickHouseOperators names the operator table ClickHouse groups an
// expression by, from the priority its Operators reference page gives each
// operator, checked against what formatQuerySingleLine prints on ClickHouse
// 24.10 and 26.10, which agree on every form the table reads.
const ClickHouseOperators = "clickhouse-operators"

// PostgreSQLOperators names the operator table PostgreSQL groups an expression
// by, as Table 4.2 in section 4.1.6 of the PostgreSQL manual lists it
// (https://www.postgresql.org/docs/current/sql-syntax-lexical.html#SQL-PRECEDENCE),
// checked against what pg_get_constraintdef prints on PostgreSQL 18,
// YugabyteDB 2024.2 and 2026.1, and CockroachDB 25.4 and 26.4.
const PostgreSQLOperators = "postgres-operators"

// Canonical returns expression printed as the operations it groups under
// scheme, and true. The text is a comparison key, not SQL to run: it keeps a
// parenthesis only where the grouping needs one, puts one space around each
// binary operator, quotes every name in backticks, writes a function name in
// lower case and a keyword operator or an INTERVAL unit in upper case, and
// writes each spelling of one operation one way: MOD as %, != as <>,
// CURRENT_TIMESTAMP and current_timestamp() as now(), DATE_ADD(d, INTERVAL 1
// DAY) as d + INTERVAL 1 DAY, and a string as its value in single quotes
// without the introducer the server adds for the session.
//
// On MySQL and MariaDB it writes NOT over an operation as the operation it
// negates, as both servers store it: NOT (a = 1) as a <> 1, NOT (a IS NULL)
// as a IS NOT NULL, NOT (c LIKE 'x') as c NOT LIKE 'x', NOT (a = 1 AND b = 2)
// as a <> 1 OR b <> 2, and ! as NOT. It writes a IN (1) as a = 1,
// x REGEXP y as regexp_like(x, y), a AND (b AND c) as a AND b AND c, a
// character set introducer other than the session's in front of its string,
// and X'41', 0x41 and b'01000001' each as 0x41.
//
// On ClickHouse it writes x BETWEEN low AND high as x >= low AND x <= high,
// and x NOT BETWEEN low AND high as x < low OR x > high, as the server stores
// them. It reads [NOT] IN and [NOT] LIKE with the comparisons, and writes the
// operand of IN in parentheses, so that a IN 1 + 2 is a IN (1 + 2). It writes
// INTERVAL n UNIT as the call the server stores it as, for every spelling of
// the unit the server reads: INTERVAL 3 months is toIntervalMonth(3), and
// INTERVAL '1 day 2 hour' is (toIntervalDay(1), toIntervalHour(2)). It reads
// each element of an array literal and of a tuple as an expression, writes a
// call of array as the literal, array(1, 2) as [1, 2], and a call of tuple
// with two or more arguments as the tuple, tuple(1, 'x') as (1, 'x'). It
// reads an index in brackets after an operand as binding tighter than every
// operator, so [1, 2][1] + 1 and ([1, 2][1]) + 1 are one key.
//
// It returns "" and false when scheme names no precedence this package holds,
// or when expression holds anything outside the operators, literals, names and
// function calls its table reads, such as CASE, a qualified name, LIKE with
// ESCAPE, or on ClickHouse a character set introducer, an index after a
// tuple, a group around a tuple written in parentheses, ((1, 2)), or NOT right
// before one. A minus before an integer above 9223372036854775807 is not read
// either. A caller then compares the expression as written, because reading a
// construct by the wrong grouping could make two different expressions equal.
func Canonical(expression, scheme string, lexing lexer.Options) (string, bool) {
	key, _, ok := Read(expression, scheme, lexing)
	return key, ok
}

// Read is [Canonical], and reports as well whether the key holds a cast. Two
// keys that differ only in a cast the server added say nothing about whether
// the expressions differ: PostgreSQL 18 stores n IN (1, 2) on a numeric column
// as (n = ANY (ARRAY[(1)::numeric, (2)::numeric])), and a cast cannot be taken
// away in general, since n IN (1.5::int, 2.5::int) is not n IN (1.5, 2.5). A
// caller that compares such keys only where neither holds a cast reads no
// difference into one.
func Read(expression, scheme string, lexing lexer.Options) (key string, casts, ok bool) {
	return read(expression, scheme, lexing, false, false)
}

// ReadWithoutCasts is [Read] with every cast taken away: x::T and CAST(x AS T)
// are x. Two such keys that differ say the expressions differ in more than a
// cast, which is all a caller can learn where [Read] reports a cast on either
// side: the key of n IN (1, 2) and that of (n = ANY (ARRAY[(1)::numeric,
// (3)::numeric])) differ here, and the list changed. Two keys that are equal
// here say nothing, since a cast may change a value. A cast that changes the
// value on one side only, as n IN (1.5::int) beside n IN (2), reads as a
// difference; the server adds no such cast, only casts to the type of the
// column.
func ReadWithoutCasts(expression, scheme string, lexing lexer.Options) (key string, ok bool) {
	key, _, ok = read(expression, scheme, lexing, true, false)
	return key, ok
}

// ReadDeclared reads a declaration against the expression the server stored.
// Only the server's OR spelling can confirm that MySQL read || as logical OR.
// Read still refuses || on the stored side, where SQL mode is unknown.
func ReadDeclared(expression, scheme string, lexing lexer.Options) (key string, casts, ok bool) {
	return read(expression, scheme, lexing, false, true)
}

// read is [Read], and with erase, [ReadWithoutCasts].
func read(expression, scheme string, lexing lexer.Options, erase, declared bool) (key string, casts, ok bool) {
	table, known := schemes[scheme]
	if !known {
		return "", false, false
	}
	tokens, read := table.tokenize(expression, lexing)
	if !read || len(tokens) == 0 {
		return "", false, false
	}
	r := reader{tokens: tokens, table: table, lexing: lexing, eraseCasts: erase, declared: declared, lists: parenthesizedLists(tokens)}
	op, read := r.expression(0)
	if !read || r.pos != len(r.tokens) {
		return "", false, false
	}
	return op.text, r.casts, true
}

// Keyword reports whether scheme reads word, in any case, as a keyword, an
// operator word or a literal rather than as a name or a function name. An
// unknown scheme reads every word as a name.
func Keyword(scheme, word string) bool {
	table, known := schemes[scheme]
	if !known {
		return false
	}
	upper := strings.ToUpper(word)
	_, binary := table.binary[upper]
	_, prefix := table.prefixWords[upper]
	return table.keywords[upper] || table.literals[upper] || binary || prefix
}

// ComparisonsShareLevel reports whether scheme reads every comparison and IS at
// one level, so that they group from left to right: a = 1 < b IS NULL is
// ((a = 1) < b) IS NULL, and a group around the first comparison adds nothing.
// An unknown scheme shares nothing.
func ComparisonsShareLevel(scheme string) bool {
	table, known := schemes[scheme]
	level := 0
	if known {
		level = table.binary["="]
	}
	return level != 0 && table.binary["<"] == level && table.postfix["IS NULL"] == level
}

// Refutes reports whether two keys [Canonical] prints under scheme that differ
// make two default expressions different. It is true for MySQL and
// ClickHouse, whose catalogs write a default only in spellings the key reads
// alike, and false for PostgreSQL, whose catalog writes casts the key keeps,
// such as nextval('s'::regclass) for nextval('s'). There two equal keys make
// two defaults one, and two that differ leave the decision to the comparison
// the caller makes without the key. An unknown scheme refutes nothing.
func Refutes(scheme string) bool {
	table, known := schemes[scheme]
	return known && !table.recognizesOnly
}

// atomPrecedence is the precedence of a literal, a name, a function call and a
// parenthesized group, which no operator splits.
const atomPrecedence = 100

// table is one scheme's operators. A binary operator groups to the left, as
// every binary operator in MySQL's grammar does.
type table struct {
	mysqlForms bool
	// binary maps a binary operator, a keyword in upper case, to its
	// precedence. A higher number binds tighter.
	binary map[string]int
	// prefix maps a prefix operator to its precedence.
	prefix map[string]int
	// prefixWords maps a prefix operator written as a word, in upper case,
	// to its precedence. Its operand is every operation that binds tighter.
	prefixWords map[string]int
	// postfix maps the words of a postfix operator, in upper case and joined
	// by one space, to its precedence.
	postfix map[string]int
	// between is the precedence of [NOT] BETWEEN, or 0 where the table does
	// not read it. Its operand and both bounds are operations that bind
	// tighter.
	between int
	// distinct is the precedence of IS DISTINCT FROM and IS NOT DISTINCT
	// FROM, or 0 where the table does not read them. Each groups to the left,
	// and its right operand is every operation that binds tighter. The key
	// writes IS NOT DISTINCT FROM as <=>.
	distinct int
	// casts reports that CAST(x AS T) and x::T are the call CAST(x, 'T'),
	// with the type written as the engine writes it, and that a call of cast
	// in any case is CAST.
	casts bool
	// multiWordTypes holds the type names written in more than one word, in
	// upper case with one space between the words, that the engine stores in
	// upper case wherever a type stands in a cast. A name of one word keeps
	// the case it is written in.
	multiWordTypes map[string]bool
	// cases reports that a CASE expression is the call the engine stores it
	// as: CASE WHEN c THEN r ... ELSE e END is multiIf(c, r, ..., e), CASE x
	// WHEN v THEN r ... ELSE e END is caseWithExpression(x, v, r, ..., e), and
	// a CASE without ELSE ends with NULL.
	cases bool
	// unaryPlus reports that a plus written before an operand is not an
	// operator: the key is the operand's, as the engine stores +a as a. The
	// plus still changes how the engine reads a number right after it, which
	// a cast with :: keeps as the number, and a minus, which it does not fold
	// into the number after it.
	unaryPlus bool
	// membership is the precedence of [NOT] IN and [NOT] LIKE, or 0 where the
	// table does not read them. Each groups to the left with the binary
	// operators of its precedence, and its right operand is every operation
	// that binds tighter, or for IN a parenthesized list of two or more.
	membership int
	// calledPrefix holds the prefix words a release of the engine reads as a
	// function call when a parenthesis follows them: ClickHouse 24.10 reads
	// NOT (a) IS NULL as (NOT a) IS NULL, and 26.10 as NOT (a IS NULL). The
	// reader takes such a word before a parenthesis only where the group is
	// the whole operand, which every release reads alike.
	calledPrefix map[string]bool
	// spelling maps an operator synonym to the spelling the key prints.
	spelling map[string]string
	// binaryCalls maps a function form to the binary operator it spells.
	binaryCalls map[string]string
	// symbols lists the operators written with symbols, longest first, so
	// that adjacent symbol characters read as the longest operator they
	// spell.
	symbols []string
	// keywords holds the words that are not a name or a function name here:
	// an operator or construct the table does not read, or a word that stands
	// for a value of its own. A word in it stops the reading.
	keywords map[string]bool
	// literals holds the words that are a value, printed in upper case.
	literals map[string]bool
	// niladic maps a word that calls a function without parentheses, in upper
	// case, to the function the key prints for it.
	niladic map[string]string
	// synonyms maps a function name, in lower case, to the name of the one
	// function the key prints for every synonym of it.
	synonyms map[string]string
	// units holds the words, in upper case, an INTERVAL ends with.
	units map[string]bool
	// intervalCalls maps each word an INTERVAL may end with, in upper case, to
	// the function the engine stores INTERVAL n UNIT as, called with n. A call
	// of that function reads as itself, so the two spellings give one key. A
	// table that holds it reads INTERVAL by it and not by [table.units].
	intervalCalls map[string]string
	// shifts maps a function name, in lower case, that adds an INTERVAL to its
	// first argument to the operator it is: date_add(d, INTERVAL 1 DAY) is
	// d + INTERVAL 1 DAY.
	shifts map[string]string
	// introducers holds the character set introducers, in lower case, the
	// server writes before a string literal of a session that did not write
	// one. A string written right after one of them is that string.
	introducers map[string]bool
	// keepsIntroducers reports that a word of the form _charset before a
	// string, with or without whitespace between, is a character set
	// introducer, and that the key keeps one outside introducers in front of
	// the string in lower case: _binary 'a' is _binary'a'.
	keepsIntroducers bool
	// nationalIntroducer is the introducer N'...' stands for, or empty where
	// the table does not read N'...'.
	nationalIntroducer string
	// binaryLiterals reports that X'...', 0x..., B'...' and 0b... are
	// literals of bytes, which the key writes as 0x and two lower-case
	// hexadecimal digits a byte, and X'' where there are none.
	binaryLiterals bool
	// pushesNot reports that the server stores NOT over an operation as the
	// operation it negates: a comparison as its complement, IS x as IS NOT x,
	// [NOT] LIKE, [NOT] IN and [NOT] BETWEEN as the other form, AND and OR by
	// De Morgan's laws, and NOT over NOT over a truth value as that value. The
	// key writes NOT that way too, and ! as NOT.
	pushesNot bool
	// qualifiedNames reports that a name may be qualified, db.s or
	// `db`.`s`, each part a name whether it is quoted or not: the key writes
	// every part quoted. MariaDB 12.3 stores DEFAULT NEXTVAL(db.s) as
	// nextval(`db`.`s`). A qualified name followed by a parenthesis, a call of
	// a routine in another database, is not read.
	qualifiedNames bool
	// associative holds the binary operators the key writes without
	// parentheses around a right operand of the same operator: a AND (b AND
	// c) is a AND b AND c.
	associative map[string]bool
	// keepsBetween reports that the server stores [NOT] BETWEEN as written,
	// rather than as the comparisons [betweenComparisons] holds.
	keepsBetween bool
	// singleMemberIn reports that IN takes a parenthesized list only, and
	// that a list of one is the comparison with its member: a IN (1) is
	// a = 1, and a NOT IN (1) is a <> 1.
	singleMemberIn bool
	// regexpCalls reports that x REGEXP y and x RLIKE y read at the
	// precedence of IN and are the call regexp_like(x, y).
	regexpCalls bool
	// doubleQuotedNames reports that double quotes delimit a name, not a
	// string.
	doubleQuotedNames bool
	// functionCase reports that the engine tells function names apart by
	// case, so the key keeps a name as written instead of in lower case.
	functionCase bool
	// arrays reports that [a, b] is an array literal, and that a call of
	// array is the same array: the key writes both as [a, b]. Each element is
	// read as an expression of its own. An index in brackets after an
	// operand, x[1], takes one element of it and binds tighter than every
	// operator, a prefix minus included: ClickHouse 24.10 and 26.11 store
	// [1, 2][1] + 1 as ([1, 2][1]) + 1, -[1, 2][1] as -([1, 2][1]) and
	// [[1, 2], [3]][1][2] as ([[1, 2], [3]][1])[2].
	arrays bool
	// tuples reports that a parenthesized list of two or more is a tuple, and
	// that a call of tuple with two or more arguments is the same tuple: the
	// key writes both as (a, b), and () as tuple(). A group around a tuple
	// written as a list, ((a, b)), is not read, nor is a prefix word of
	// [table.calledPrefix] before one.
	tuples bool
	// foldsNames reports that an unquoted name is the name with A to Z in
	// lower case, and that a type after :: or AS in a cast is too, as
	// PostgreSQL folds an unquoted identifier (downcase_identifier). Any other
	// letter keeps its case, and so does a quoted name.
	foldsNames bool
	// castsAnyOperand reports that :: casts whatever primary is written
	// before it, a group included: PostgreSQL 18 stores n::text as
	// (n)::text, and both are the one cast.
	castsAnyOperand bool
	// textLiteralCasts reports that a cast to text right after a string is
	// the string: PostgreSQL 18 stores the 'a%' a condition compares with a
	// text column as 'a%'::text, the type it resolved the string to.
	textLiteralCasts bool
	// likeOperators maps an operator that is LIKE, spelled with symbols, to
	// the words the key writes for it. The operator is read at its own
	// precedence and printed as the words: PostgreSQL 18 stores
	// s LIKE 'a%' as s ~~ 'a%'::text and s NOT LIKE 'a%' as
	// s !~~ 'a%'::text.
	likeOperators map[string]string
	// arrayMembership reports that x = ANY (ARRAY[a, b]) is x IN (a, b), and
	// x <> ALL (ARRAY[a, b]) is x NOT IN (a, b), as PostgreSQL 18 stores IN
	// over a list of two or more. A list of one is not read.
	arrayMembership bool
	// recognizesOnly reports that two keys that differ do not prove two
	// defaults differ, since the catalog writes a default in spellings the
	// key keeps apart: PostgreSQL stores nextval('s') as
	// nextval('s'::regclass), and a default the comparison settles after the
	// key. See [Refutes].
	recognizesOnly bool
	// decimalNumbers reports that the engine stores a number as its decimal
	// value: ClickHouse writes 010 as 10, 1.50 as 1.5, 1.0 as 1. and -0 as 0,
	// though not -(0), which is negate over the literal. The key writes a
	// number that way.
	decimalNumbers bool
}

var schemes = map[string]*table{
	// pg_get_constraintdef prints every operation of a condition in
	// parentheses. PostgreSQL 18 and YugabyteDB 2024.2 and 2026.1 store
	// n + a * b > 0 as ((n + (a * b)) > 0), NOT n = 5 AND a > 0 as
	// ((NOT (n = 5)) AND (a > 0)), n = 1 IS NOT TRUE as
	// ((n = 1) IS NOT TRUE), s || 'x' LIKE 'a%' as
	// ((s || 'x'::text) ~~ 'a%'::text), n BETWEEN 1 AND 10 = f as
	// (((n >= 1) AND (n <= 10)) = f) and f OR NOT f AND f IS NULL as
	// (f OR ((NOT f) AND (f IS NULL))): the groups Table 4.2 makes. They store
	// n NOT BETWEEN 3 AND 4 as ((n < 3) OR (n > 4)), n IN (1, 2) as
	// (n = ANY (ARRAY[1, 2])), n NOT IN (1, 2) as (n <> ALL (ARRAY[1, 2])),
	// n IN (1) as (n = 1), n != 7 as (n <> 7), n::text as (n)::text, and
	// a AND b AND c at one level. CockroachDB 25.4 and 26.4 group every one
	// of these conditions the same way, keep BETWEEN, IN and LIKE as written,
	// write <> as !=, and store a AND b AND c as ((a AND b) AND c).
	PostgreSQLOperators: {
		binary: map[string]int{
			"OR":  1,
			"AND": 2,
			// The key writes IS NOT DISTINCT FROM as <=>, which binds with
			// IS. No symbol spells it, so the reader never reads one.
			"<=>": 4,
			"=":   5, "<>": 5, "!=": 5, "<": 5, ">": 5, "<=": 5, ">=": 5,
			// Table 4.2 calls these any other operator.
			"||": 7, "~~": 7, "!~~": 7,
			"+": 8, "-": 8,
			"*": 9, "/": 9, "%": 9,
			"^": 10,
		},
		prefix:      map[string]int{"-": 11},
		prefixWords: map[string]int{"NOT": 3},
		postfix: map[string]int{
			"IS NULL": 4, "IS NOT NULL": 4,
			"IS TRUE": 4, "IS NOT TRUE": 4,
			"IS FALSE": 4, "IS NOT FALSE": 4,
			"IS UNKNOWN": 4, "IS NOT UNKNOWN": 4,
		},
		distinct:          4,
		between:           6,
		membership:        6,
		singleMemberIn:    true,
		arrayMembership:   true,
		likeOperators:     map[string]string{"~~": "LIKE", "!~~": "NOT LIKE"},
		associative:       wordSet("AND", "OR"),
		spelling:          map[string]string{"!=": "<>"},
		casts:             true,
		castsAnyOperand:   true,
		textLiteralCasts:  true,
		doubleQuotedNames: true,
		foldsNames:        true,
		recognizesOnly:    true,
		multiWordTypes: wordSet(
			"CHARACTER VARYING", "DOUBLE PRECISION", "BIT VARYING",
			"TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE",
			"TIME WITH TIME ZONE", "TIME WITHOUT TIME ZONE",
		),
		symbols: []string{
			"!~~",
			"<>", "!=", "<=", ">=", "||", "~~", "::",
			"=", "<", ">", "+", "-", "*", "/", "%", "^",
		},
		keywords: wordSet(
			// Operators, and constructs the table does not read.
			"AND", "OR", "NOT", "IS", "ISNULL", "NOTNULL", "LIKE", "ILIKE",
			"SIMILAR", "IN", "BETWEEN", "SYMMETRIC", "CASE", "WHEN", "THEN",
			"ELSE", "END", "INTERVAL", "COLLATE", "AT", "ESCAPE", "EXISTS",
			"SELECT", "DISTINCT", "AS", "ALL", "ANY", "SOME", "ARRAY", "ROW",
			"FROM", "OVERLAPS", "OPERATOR", "VARIADIC", "DEFAULT", "UNKNOWN",
			// Words that stand for a value without parentheses. Read as a
			// name they would match a quoted column of that name.
			"CURRENT_USER", "CURRENT_ROLE", "SESSION_USER", "USER",
			"CURRENT_CATALOG", "CURRENT_SCHEMA", "CURRENT_DATE",
			"CURRENT_TIME", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP",
		),
		literals: wordSet("NULL", "TRUE", "FALSE"),
	},
	// Measured on MySQL 8.4 and MariaDB 11.4 by the view each server stores for
	// a OP b OP c beside those for the two groupings, over every pair of the
	// operators below: IN, LIKE, REGEXP and BETWEEN bind tighter than the
	// comparisons and IS, which share one level, and looser than |. So
	// a = b IN (1, 2) is a = (b IN (1, 2)) and a = b IS NULL is (a = b) IS NULL.
	// The upper bound of BETWEEN takes such a condition: a BETWEEN 0 AND b IN
	// (1, 2) is a BETWEEN 0 AND (b IN (1, 2)). MySQL refuses a IN (1, 2) IN (3,
	// 4), which MariaDB groups to the left.
	MySQLOperators: {
		mysqlForms: true,
		cases:      true,
		binary: map[string]int{
			"->": 18, "->>": 18, "COLLATE": 17, "||": 1, "&&": 3,
			"OR":  1,
			"XOR": 2,
			"AND": 3,
			"=":   6, "<=>": 6, ">=": 6, ">": 6, "<=": 6, "<": 6, "<>": 6, "!=": 6,
			"|":  8,
			"&":  9,
			"<<": 10, ">>": 10,
			"+": 11, "-": 11,
			"*": 12, "/": 12, "DIV": 12, "%": 12, "MOD": 12,
			"^": 13,
		},
		prefix:      map[string]int{"-": 14, "~": 14, "!": 15},
		prefixWords: map[string]int{"NOT": 4},
		postfix: map[string]int{
			"IS NULL": 6, "IS NOT NULL": 6,
			"IS TRUE": 6, "IS NOT TRUE": 6,
			"IS FALSE": 6, "IS NOT FALSE": 6,
		},
		between:        7,
		membership:     7,
		keepsBetween:   true,
		singleMemberIn: true,
		regexpCalls:    true,
		// MySQL 26.10 and MariaDB 12.3 store NOT (a = 1) as a <> 1,
		// NOT (a = 1 AND b = 2) as a <> 1 OR b <> 2, NOT (a IS NULL) as
		// a IS NULL, NOT (c NOT LIKE 'x') as c LIKE 'x', !(a > 0) as a <= 0
		// and NOT NOT (a = 1) as a = 1. MySQL stores NOT (c LIKE 'x') as
		// not((c like 'x')) where MariaDB stores c NOT LIKE 'x', and both
		// store NOT (a <=> 1) with the NOT.
		pushesNot:      true,
		qualifiedNames: true,
		// Both store a AND b AND c, with AND, OR and XOR each joining all its
		// operands at one level.
		associative: wordSet("AND", "OR", "XOR"),
		spelling:    map[string]string{"MOD": "%", "!=": "<>", "||": "OR", "&&": "AND"},
		binaryCalls: map[string]string{"mod": "%"},
		symbols: []string{
			"->>", "->", "||", "&&",
			"<=>",
			"<=", ">=", "<>", "!=", "<<", ">>",
			"=", "<", ">", "|", "&", "+", "-", "*", "/", "%", "^", "~", "!",
		},
		keywords: wordSet(
			// Operators, and constructs the table does not read. A prefix
			// word written before a parenthesis is no function call.
			"AND", "OR", "XOR", "DIV", "MOD", "NOT", "IS", "LIKE", "IN",
			"BETWEEN", "CASE", "WHEN", "THEN", "ELSE", "END", "INTERVAL",
			"BINARY", "COLLATE", "REGEXP", "RLIKE", "SOUNDS", "MEMBER", "OF",
			"ESCAPE", "EXISTS", "SELECT", "DISTINCT", "AS", "ALL", "ANY", "SOME",
			"ROW", "VALUES", "DEFAULT", "MATCH", "AGAINST", "USING", "FROM",
			"FOR", "ON", "WITH", "UNKNOWN", "CHARACTER", "CHARSET",
			// Words that stand for a value without parentheses and that the
			// table does not read. Read as a name they would match a quoted
			// column of that name.
			"CURRENT_USER", "CURRENT_ROLE",
		),
		literals: wordSet("NULL", "TRUE", "FALSE"),
		// MySQL 26.10 stores CURRENT_TIMESTAMP and LOCALTIMESTAMP as now(),
		// MariaDB 12.3 stores NOW() as current_timestamp(), and both store
		// CURRENT_DATE as curdate(). Each name calls one function on both
		// servers.
		niladic: map[string]string{
			"CURRENT_TIMESTAMP": "now", "LOCALTIME": "now", "LOCALTIMESTAMP": "now",
			"UTC_TIMESTAMP": "utc_timestamp", "UTC_DATE": "utc_date", "UTC_TIME": "utc_time",
			"CURRENT_DATE": "curdate", "CURRENT_TIME": "curtime",
		},
		synonyms: map[string]string{
			"current_timestamp": "now", "localtime": "now", "localtimestamp": "now",
			"current_date": "curdate", "current_time": "curtime",
			"day": "dayofmonth", "substring": "substr", "mid": "substr",
		},
		units: wordSet(
			"MICROSECOND", "SECOND", "MINUTE", "HOUR", "DAY", "WEEK", "MONTH",
			"QUARTER", "YEAR", "SECOND_MICROSECOND", "MINUTE_MICROSECOND",
			"MINUTE_SECOND", "HOUR_MICROSECOND", "HOUR_SECOND", "HOUR_MINUTE",
			"DAY_MICROSECOND", "DAY_SECOND", "DAY_MINUTE", "DAY_HOUR", "YEAR_MONTH",
		),
		// Both servers store DATE_ADD(NOW(), INTERVAL 1 DAY) as
		// now() + interval 1 day.
		shifts: map[string]string{"date_add": "+", "date_sub": "-"},
		// MySQL 26.10 stores concat('a', 'b') as
		// concat(_utf8mb4'a',_utf8mb4'b') for a session in utf8mb4, the
		// character set Ptah's driver connects with. It stores
		// _binary 'a' as _binary'a', N'a' as _utf8mb3'a', X'4a' and 0x4A each
		// as 0x4a, 0xABC as 0x0abc, 0b101 as 0x05 and b'100000000' as 0x0100.
		introducers:        wordSet("_utf8mb4"),
		keepsIntroducers:   true,
		nationalIntroducer: "_utf8mb3",
		binaryLiterals:     true,
	},
	// ClickHouse's Operators page lists the operators by priority, and
	// formatQuerySingleLine prints how a release groups an expression.
	// ClickHouse 24.10 and 26.10 print 1 + (2 * 3), (a - b) - c,
	// (1 + 2) > 2, (a = 1) IS NULL, NOT (a IS NULL), NOT (a = 1),
	// (NOT a) AND b and (a = 1) OR ((b = 2) AND (c = 3)), so NOT binds looser
	// than IS NULL, which binds looser than the comparisons. Both store a
	// default as that text. They write x BETWEEN 1 AND 3 back as
	// (x >= 1) AND (x <= 3), and print ((a = x) >= 1) AND ((a = x) <= 3) for
	// a = x BETWEEN 1 AND 3, (x >= 1) AND (x <= (3 = 1)) for
	// x BETWEEN 1 AND 3 = 1 and ((x >= 1) AND (x <= 3)) IS NULL for
	// x BETWEEN 1 AND 3 IS NULL, so BETWEEN binds between IS NULL and the
	// comparisons. They print (a + 1) IN (2, 3), (s LIKE 'a') = 1,
	// NOT (a IN (1)) and ((a IN (1, 2)) = b) IN (3) for
	// a IN (1, 2) = b IN (3), so [NOT] IN and [NOT] LIKE bind with the
	// comparisons, and a IN (1 + 2) for both a IN 1 + 2 and a IN (1 + 2).
	// || is written back as concat(a, b), and ILIKE, GLOBAL IN, the lambda
	// arrow and the ternary operator are not read.
	//
	// 26.3 and 26.11 print (a = b) <=> c, (a <=> b) = c, (a IN (1, 2)) <=> b
	// and (a <=> b) IS NULL, so <=> binds with the comparisons, and 24.10
	// prints the same for each. 26.3 and 26.11 print a <=> (b = c) for
	// a IS NOT DISTINCT FROM b = c, a IS DISTINCT FROM ((b >= 1) AND
	// (b <= 2)) for a IS DISTINCT FROM b BETWEEN 1 AND 2,
	// ((a >= 1) AND (a <= 2)) IS DISTINCT FROM b for the reverse, and
	// (a IS DISTINCT FROM b) IS NULL, so both IS [NOT] DISTINCT FROM bind
	// between IS NULL and BETWEEN. 24.10 reads IS NOT DISTINCT FROM and
	// refuses IS DISTINCT FROM. All three print CASE WHEN a > 0 THEN 1 END as
	// multiIf(a > 0, 1, NULL), CASE a WHEN 1 THEN 2 END as
	// caseWithExpression(a, 1, 2, NULL), and CAST(a AS Decimal(10,2)),
	// cast(a AS Decimal(10,2)) and a::Decimal(10,2) as
	// CAST(a, 'Decimal(10, 2)'). A literal before :: becomes a string, as
	// -1::Int32 is CAST('-1', 'Int32'), and the lines part on a group before
	// it: 24.10 and 26.3 print (1)::Int8 as CAST('(1)', 'Int8') and 26.11 as
	// CAST((1), 'Int8'). So :: is read only after a name, a call, an index, a
	// literal, a CASE expression or an INTERVAL: 24.10, 25.8, 26.3 and 26.11
	// all store INTERVAL 1 DAY::IntervalDay as CAST(toIntervalDay(1),
	// 'IntervalDay'). The same four lines drop a unary plus: +a is a,
	// +CASE WHEN a THEN 1 END is multiIf(a, 1, NULL), +INTERVAL 1 DAY + d is
	// toIntervalDay(1) + d, and 1 + +2 is 1 + 2.
	ClickHouseOperators: {
		binary: map[string]int{
			"OR":  1,
			"AND": 2,
			"=":   7, "==": 7, "!=": 7, "<>": 7, "<": 7, ">": 7, "<=": 7, ">=": 7, "<=>": 7,
			"+": 8, "-": 8,
			"*": 9, "/": 9, "%": 9,
		},
		prefix:       map[string]int{"-": 10},
		prefixWords:  map[string]int{"NOT": 3},
		postfix:      map[string]int{"IS NULL": 4, "IS NOT NULL": 4},
		distinct:     5,
		between:      6,
		membership:   7,
		calledPrefix: wordSet("NOT"),
		spelling:     map[string]string{"==": "=", "<>": "!="},
		symbols: []string{
			"<=>", "::",
			"==", "!=", "<>", "<=", ">=",
			"=", "<", ">", "+", "-", "*", "/", "%",
		},
		keywords: wordSet(
			"AND", "OR", "NOT", "IS", "LIKE", "ILIKE", "IN", "GLOBAL", "BETWEEN",
			"CASE", "WHEN", "THEN", "ELSE", "END", "INTERVAL", "DIV", "MOD",
			"AS", "EXISTS", "SELECT", "DISTINCT", "ALL", "ANY", "FROM", "WITH",
		),
		literals: wordSet("NULL", "TRUE", "FALSE"),
		// ClickHouse 24.10 and 26.11 store INTERVAL 1 DAY as toIntervalDay(1),
		// INTERVAL (1 + 1) HOUR as toIntervalHour(1 + 1), with or without the
		// parentheses, and INTERVAL '1' DAY as toIntervalDay('1'). Each line
		// reads every word below, in any case, and names no other in the
		// syntax error for a word it does not read: MICROSECOND has no short
		// form. The function names keep their case, which the server requires.
		intervalCalls: clickHouseIntervalCalls(),
		// ClickHouse 24.10 and 26.11 store DEFAULT ['a','b'] as ['a', 'b'] and
		// [1+1, 2*3+1] as [1 + 1, (2 * 3) + 1]. 24.10 stores DEFAULT
		// array(1, 2) as [1, 2], and 26.11 as array(1, 2).
		arrays: true,
		// ClickHouse 24.10, 26.3 and 26.11 store DEFAULT (1,'x') as (1, 'x'),
		// () as tuple(), and tuple(1) and tuple() as written. 24.10 stores
		// tuple(1, 'x') as (1, 'x'), and 26.3 and 26.11 keep it as written.
		// The lines part on a group around a tuple written as a list: 24.10
		// reads ((1, 2)) as a tuple holding the pair, Tuple(Tuple(UInt8,
		// UInt8)), and ((1 + 1, 2)) as the pair, while 26.3 and 26.11 read
		// both as the pair. 24.10 reads NOT (1, 2) as a call of not with two
		// arguments, and 26.3 and 26.11 as NOT over the tuple.
		tuples:            true,
		doubleQuotedNames: true,
		functionCase:      true,
		decimalNumbers:    true,
		casts:             true,
		multiWordTypes:    clickHouseMultiWordTypes,
		cases:             true,
		unaryPlus:         true,
	},
}

// maxTypeNameWords is the most words a name in [clickHouseMultiWordTypes]
// holds.
const maxTypeNameWords = 4

// clickHouseMultiWordTypes lists the type names of more than one word that
// system.data_type_families reports on ClickHouse 24.10 and 26.11, the same
// 28 on both. Each line stores every one of them in upper case, alone, with
// arguments and inside another type: CAST(a AS double precision) is CAST(a,
// 'DOUBLE PRECISION'), and Nullable(char varying(10)) is
// Nullable(CHAR VARYING(10)).
var clickHouseMultiWordTypes = wordSet(
	"BIGINT SIGNED", "BIGINT UNSIGNED", "BINARY LARGE OBJECT", "BINARY VARYING",
	"CHAR LARGE OBJECT", "CHAR VARYING", "CHARACTER LARGE OBJECT", "CHARACTER VARYING",
	"DOUBLE PRECISION", "INT SIGNED", "INT UNSIGNED", "INT1 SIGNED", "INT1 UNSIGNED",
	"INTEGER SIGNED", "INTEGER UNSIGNED", "MEDIUMINT SIGNED", "MEDIUMINT UNSIGNED",
	"NATIONAL CHAR", "NATIONAL CHAR VARYING", "NATIONAL CHARACTER",
	"NATIONAL CHARACTER LARGE OBJECT", "NATIONAL CHARACTER VARYING", "NCHAR LARGE OBJECT",
	"NCHAR VARYING", "SMALLINT SIGNED", "SMALLINT UNSIGNED", "TINYINT SIGNED", "TINYINT UNSIGNED",
)

// clickHouseIntervalCalls maps each word a ClickHouse INTERVAL may end with
// to the function the server stores the INTERVAL as.
func clickHouseIntervalCalls() map[string]string {
	spellings := map[string][]string{
		"toIntervalNanosecond":  {"NANOSECOND", "NANOSECONDS", "SQL_TSI_NANOSECOND", "NS"},
		"toIntervalMicrosecond": {"MICROSECOND", "MICROSECONDS", "SQL_TSI_MICROSECOND"},
		"toIntervalMillisecond": {"MILLISECOND", "MILLISECONDS", "SQL_TSI_MILLISECOND", "MS"},
		"toIntervalSecond":      {"SECOND", "SECONDS", "SQL_TSI_SECOND", "SS", "S"},
		"toIntervalMinute":      {"MINUTE", "MINUTES", "SQL_TSI_MINUTE", "MI", "N"},
		"toIntervalHour":        {"HOUR", "HOURS", "SQL_TSI_HOUR", "HH", "H"},
		"toIntervalDay":         {"DAY", "DAYS", "SQL_TSI_DAY", "DD", "D"},
		"toIntervalWeek":        {"WEEK", "WEEKS", "SQL_TSI_WEEK", "WK", "WW"},
		"toIntervalMonth":       {"MONTH", "MONTHS", "SQL_TSI_MONTH", "MM", "M"},
		"toIntervalQuarter":     {"QUARTER", "QUARTERS", "SQL_TSI_QUARTER", "QQ", "Q"},
		"toIntervalYear":        {"YEAR", "YEARS", "SQL_TSI_YEAR", "YYYY", "YY"},
	}
	calls := make(map[string]string)
	for function, words := range spellings {
		for _, word := range words {
			calls[word] = function
		}
	}
	return calls
}

func wordSet(words ...string) map[string]bool {
	set := make(map[string]bool, len(words))
	for _, word := range words {
		set[word] = true
	}
	return set
}

type kind uint8

const (
	kindLiteral kind = iota + 1
	kindName
	kindWord
	kindSymbol
	kindOpen
	kindClose
	kindComma
	kindOpenBracket
	kindCloseBracket
	kindDot
)

type token struct {
	kind kind
	text string
	// raw is a number as the expression writes it, before
	// [table.decimalNumbers] rewrites text, and empty for every other token.
	raw string
}

// tokenize reads expression into the tokens the reader parses. Whitespace and
// comments separate tokens and are dropped. Adjacent symbol characters are
// read as the longest operators of the table they spell.
func (t *table) tokenize(expression string, lexing lexer.Options) ([]token, bool) {
	scan := lexer.NewLexerWithOptions(expression, lexing)
	read := tokens{table: t, lexing: lexing, wordEnd: -1}
	var run strings.Builder
	runEnd := -1
	flush := func() bool {
		if run.Len() == 0 {
			return true
		}
		symbols, ok := t.splitSymbols(run.String())
		run.Reset()
		read.list = append(read.list, symbols...)
		return ok
	}
	for {
		tok := scan.NextToken()
		if tok.Type == lexer.TokenOperator && t.isSymbol(tok.Value) {
			if run.Len() > 0 && tok.Start != runEnd && !flush() {
				return nil, false
			}
			run.WriteString(tok.Value)
			runEnd = tok.End
			continue
		}
		if !flush() {
			return nil, false
		}
		if tok.Type == lexer.TokenEOF {
			return read.list, true
		}
		if !read.add(tok) {
			return nil, false
		}
	}
}

// tokens collects what tokenize reads apart from symbols.
type tokens struct {
	table  *table
	lexing lexer.Options
	list   []token
	// wordEnd is where the last identifier ended, so that an introducer is
	// read only right before its string.
	wordEnd int
}

// add appends the token tok stands for, and reports false for a token the
// reader cannot read.
func (r *tokens) add(tok lexer.Token) bool {
	switch tok.Type {
	case lexer.TokenWhitespace, lexer.TokenComment:
		return true
	case lexer.TokenString:
		if r.table.doubleQuotedNames && strings.HasPrefix(tok.Value, `"`) {
			name, ok := lexer.StringValue(tok.Value, r.lexing)
			r.list = append(r.list, token{kind: kindName, text: name})
			return ok
		}
		literal, ok := r.prefixedString(tok)
		r.list = append(r.list, literal)
		return ok
	case lexer.TokenIdentifier:
		if r.followsZero(tok) {
			// The lexer reads 0x41 as 0 and x41.
			literal, ok := radixLiteral(tok.Value)
			r.list[len(r.list)-1] = literal
			r.wordEnd = tok.End
			return ok
		}
		next, ok := identifierToken(tok.Value)
		if ok && next.kind == kindLiteral {
			next.raw = tok.Value
			if r.table.decimalNumbers {
				next.text = decimalNumber(next.text)
			}
		}
		r.list = append(r.list, next)
		r.wordEnd = tok.End
		return ok
	case lexer.TokenOperator:
		if tok.Value == "." && (r.table.qualifiedNames || r.afterCastType()) {
			r.list = append(r.list, token{kind: kindDot})
			return true
		}
		next, ok := punctuation(tok.Value)
		r.list = append(r.list, next)
		return ok
	default:
		return false
	}
}

// afterCastType reports whether the list ends in a word right after ::, the
// schema of a type a cast names on a table that reads casts, as in
// 'a'::public.mood ([reader.wordCastType]).
func (r *tokens) afterCastType() bool {
	last := len(r.list) - 1
	return r.table.casts && last >= 1 && r.list[last].kind == kindWord &&
		r.list[last-1].kind == kindSymbol && r.list[last-1].text == "::"
}

// prefixedString reads the string token tok, together with the word before it
// that makes it another literal, as the literal the key prints, and removes
// such a word from the list.
//
// A string is its value, in single quotes with a quote doubled, so that a
// quote escaped with a backslash and a doubled quote give one key where the
// lexer reads both. Written right after X or B on a table that reads
// [table.binaryLiterals], it is bytes; right after N, a string with the
// table's [table.nationalIntroducer]; and after one of [table.introducers],
// the string itself. On a table that [table.keepsIntroducers], another
// introducer stays in front of it, and whitespace may separate any
// introducer from its string, as MySQL 26.10 reads _binary 'a'.
func (r *tokens) prefixedString(tok lexer.Token) (token, bool) {
	value, ok := lexer.StringValue(tok.Value, r.lexing)
	if !ok {
		return token{}, false
	}
	literal := token{kind: kindLiteral, text: "'" + strings.ReplaceAll(value, "'", "''") + "'"}
	last := len(r.list) - 1
	if last < 0 || r.list[last].kind != kindWord {
		return literal, true
	}
	word := strings.ToLower(r.list[last].text)
	adjacent := r.wordEnd == tok.Start
	introduced := adjacent || r.table.keepsIntroducers
	switch {
	case r.table.binaryLiterals && adjacent && word == "x":
		r.list = r.list[:last]
		return hexLiteral(value)
	case r.table.binaryLiterals && adjacent && word == "b":
		r.list = r.list[:last]
		return bitLiteral(value)
	case r.table.nationalIntroducer != "" && adjacent && word == "n":
		r.list = r.list[:last]
		literal.text = r.table.nationalIntroducer + literal.text
	case r.table.introducers[word] && introduced:
		r.list = r.list[:last]
	case r.table.keepsIntroducers && isIntroducer(word):
		r.list = r.list[:last]
		literal.text = word + literal.text
	}
	return literal, true
}

// isIntroducer reports whether word, in lower case, is spelled as a character
// set introducer: an underscore and the name of a character set.
func isIntroducer(word string) bool {
	name, found := strings.CutPrefix(word, "_")
	if !found || name == "" {
		return false
	}
	for i := range len(name) {
		ch := name[i]
		if (ch < 'a' || ch > 'z') && (ch < '0' || ch > '9') && ch != '_' {
			return false
		}
	}
	return true
}

// followsZero reports whether the identifier tok, written right after the
// literal 0, makes it a literal of bytes on a table that reads them: 0x41 or
// 0b0101. MySQL 26.10 reads 0X41 as a name, so only a lower-case x or b does.
func (r *tokens) followsZero(tok lexer.Token) bool {
	last := len(r.list) - 1
	if !r.table.binaryLiterals || last < 0 || r.wordEnd != tok.Start {
		return false
	}
	previous := r.list[last]
	return previous.kind == kindLiteral && previous.text == "0" &&
		(strings.HasPrefix(tok.Value, "x") || strings.HasPrefix(tok.Value, "b"))
}

// radixLiteral reads what follows the 0 of 0x41 or 0b0101 as the literal of
// bytes the key prints.
func radixLiteral(value string) (token, bool) {
	if digits, hex := strings.CutPrefix(value, "x"); hex && digits != "" {
		if len(digits)%2 == 1 {
			digits = "0" + digits
		}
		return hexLiteral(digits)
	}
	digits, _ := strings.CutPrefix(value, "b")
	if digits == "" {
		return token{}, false
	}
	return bitLiteral(digits)
}

// hexLiteral reads the digits of X'...' as the literal of bytes the key
// prints. MySQL refuses an odd number of digits there, and so does the key.
func hexLiteral(digits string) (token, bool) {
	if len(digits)%2 == 1 {
		return token{}, false
	}
	for i := range len(digits) {
		if !isHexDigit(digits[i]) {
			return token{}, false
		}
	}
	if digits == "" {
		return token{kind: kindLiteral, text: "X''"}, true
	}
	return token{kind: kindLiteral, text: "0x" + strings.ToLower(digits)}, true
}

func isHexDigit(ch byte) bool {
	return ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'f' || ch >= 'A' && ch <= 'F'
}

// bitLiteral reads the digits of B'...' as the literal of bytes the key
// prints: the bits padded with zeros on the left to whole bytes. MySQL 26.10
// stores b'0101' as 0x05 and b'100000000' as 0x0100. No bits are not read.
func bitLiteral(bits string) (token, bool) {
	if bits == "" || strings.Trim(bits, "01") != "" {
		return token{}, false
	}
	if extra := len(bits) % 8; extra != 0 {
		bits = strings.Repeat("0", 8-extra) + bits
	}
	const hexDigits = "0123456789abcdef"
	var b strings.Builder
	b.WriteString("0x")
	for i := 0; i < len(bits); i += 4 {
		nibble := 0
		for _, bit := range bits[i : i+4] {
			nibble = nibble<<1 | int(bit-'0')
		}
		b.WriteByte(hexDigits[nibble])
	}
	return token{kind: kindLiteral, text: b.String()}, true
}

// isSymbol reports whether value is one character an operator of the table is
// written with.
func (t *table) isSymbol(value string) bool {
	if len(value) != 1 {
		return false
	}
	for _, symbol := range t.symbols {
		if strings.Contains(symbol, value) {
			return true
		}
	}
	return false
}

// splitSymbols reads a run of adjacent symbol characters as the longest
// operators of the table it spells, and fails where no operator matches.
func (t *table) splitSymbols(run string) ([]token, bool) {
	var out []token
	for run != "" {
		matched := ""
		for _, symbol := range t.symbols {
			if strings.HasPrefix(run, symbol) {
				matched = symbol
				break
			}
		}
		if matched == "" {
			return nil, false
		}
		out = append(out, token{kind: kindSymbol, text: matched})
		run = run[len(matched):]
	}
	return out, true
}

// identifierToken classifies what the lexer reads as an identifier: a quoted
// name, a number or a word.
func identifierToken(value string) (token, bool) {
	switch {
	case strings.HasPrefix(value, "`"):
		if len(value) < 2 || !strings.HasSuffix(value, "`") {
			return token{}, false
		}
		return token{kind: kindName, text: strings.ReplaceAll(value[1:len(value)-1], "``", "`")}, true
	case value[0] >= '0' && value[0] <= '9':
		return token{kind: kindLiteral, text: value}, isNumber(value)
	default:
		return token{kind: kindWord, text: value}, true
	}
}

// decimalNumber writes the number value, which [isNumber] accepts, as its
// decimal value: no leading zero before another digit, and no trailing zero
// after the decimal point, which stays where value has one.
func decimalNumber(value string) string {
	whole, fraction, point := strings.Cut(value, ".")
	whole = strings.TrimLeft(whole, "0")
	if whole == "" {
		whole = "0"
	}
	if !point {
		return whole
	}
	return whole + "." + strings.TrimRight(fraction, "0")
}

// isNumber reports whether value is digits with at most one decimal point.
func isNumber(value string) bool {
	whole, fraction, _ := strings.Cut(value, ".")
	return whole != "" && allDigits(whole) && allDigits(fraction)
}

func allDigits(value string) bool {
	for i := range len(value) {
		if value[i] < '0' || value[i] > '9' {
			return false
		}
	}
	return true
}

func punctuation(value string) (token, bool) {
	switch value {
	case "(":
		return token{kind: kindOpen}, true
	case ")":
		return token{kind: kindClose}, true
	case ",":
		return token{kind: kindComma}, true
	case "[":
		return token{kind: kindOpenBracket}, true
	case "]":
		return token{kind: kindCloseBracket}, true
	default:
		return token{}, false
	}
}

// operation is what the reader read: the text the key prints for it, the
// precedence of its outermost operator, and how it reads under NOT.
type operation struct {
	// truthOperand is the value of a comparison with zero in a Boolean context.
	truthOperand *operation
	text         string
	precedence   int
	// truth reports that the operation answers true, false or NULL, as a
	// comparison does, so that NOT over NOT over it is the operation itself.
	truth bool
	// negation returns the operation NOT over this one is stored as on a table
	// that pushes NOT into the operation ([table.pushesNot]). Nil means NOT is
	// written before it.
	negation func() operation
	// tuple reports a tuple of two or more elements, which the key writes in
	// parentheses ([table.tuples]).
	tuple bool
	// listed reports a tuple written as a parenthesized list, () included.
	// ClickHouse 24.10 reads such a list after NOT as the arguments of a call
	// of not, and a group around a list of two or more as a tuple holding it.
	listed bool
}

// enclosed returns the operation's text, in parentheses where its precedence
// is below least, the precedence its place in the expression needs.
func (op operation) enclosed(least int) string {
	return enclose(op.text, op.precedence, least)
}

// atomOperation is a literal, a name, a function call or an INTERVAL, which
// no operator splits.
func atomOperation(text string) operation {
	return operation{text: text, precedence: atomPrecedence}
}

// tupleOperation is a tuple of two or more elements, whose texts elements
// holds, written as (a, b). listed reports that it is written as a
// parenthesized list.
func tupleOperation(elements []string, listed bool) operation {
	return operation{
		text:       "(" + strings.Join(elements, ", ") + ")",
		precedence: atomPrecedence,
		tuple:      true,
		listed:     listed,
	}
}

// complements maps a comparison to the one NOT over it is stored as, after
// [reader.spell].
var complements = map[string]string{
	"=": "<>", "<>": "=", "<": ">=", ">=": "<", ">": "<=", "<=": ">",
}

// deMorgan maps a logical operator to the one NOT over it joins the negated
// operands with.
var deMorgan = map[string]string{"AND": "OR", "OR": "AND"}

// truthOperators holds the binary operators that answer true, false or NULL.
var truthOperators = wordSet("=", "<>", "!=", "<", ">", "<=", ">=", "<=>", "AND", "OR", "XOR")

// reader parses tokens by precedence climbing and prints each operation as it
// closes, so a parenthesized group adds nothing of its own: the printer adds
// the parentheses an operand needs.
type reader struct {
	declared bool
	tokens   []token
	pos      int
	table    *table
	// lexing reads the type a string names in CAST(x, 'T') the way the
	// expression was read.
	lexing lexer.Options
	// lists holds the index of each opening parenthesis whose group holds a
	// comma of its own; see [parenthesizedLists].
	lists map[int]bool
	// plusOperands holds the index of each token a plus the reader read as
	// [table.unaryPlus] is written right before.
	plusOperands map[int]bool
	// casts reports that the reader built a cast into the key; see [Read].
	casts bool
	// eraseCasts takes every cast away from the key; see [ReadWithoutCasts].
	eraseCasts bool
}

// parenthesizedLists returns the index of each opening parenthesis in tokens
// whose group holds a comma outside any parenthesis or bracket in it. It says
// what follows IN, a list or one member, before either is read: reading the
// operand to learn that and reading it again would double the work at every
// nested IN. In tokens that do not nest the answer is of no use, and no
// expression is read from them.
func parenthesizedLists(tokens []token) map[int]bool {
	lists := make(map[int]bool)
	var open []int
	for index, tok := range tokens {
		switch tok.kind {
		case kindOpen, kindOpenBracket:
			open = append(open, index)
		case kindClose, kindCloseBracket:
			open = open[:max(len(open)-1, 0)]
		case kindComma:
			if len(open) > 0 && tokens[open[len(open)-1]].kind == kindOpen {
				lists[open[len(open)-1]] = true
			}
		}
	}
	return lists
}

func (r *reader) peek() (token, bool) {
	if r.pos >= len(r.tokens) {
		return token{}, false
	}
	return r.tokens[r.pos], true
}

// expression reads operations whose operators bind at least as tightly as
// minimum.
func (r *reader) expression(minimum int) (operation, bool) {
	return r.operations(minimum, minimum)
}

// operations is [reader.expression] whose first operand is read as the
// operand of an operator that needs at least first: the operand of a prefix
// word may open with that word again, as NOT NOT a does.
func (r *reader) operations(minimum, first int) (operation, bool) {
	left, ok := r.unary(first)
	if !ok {
		return operation{}, false
	}
	for {
		next, matched, read := r.wordOperation(left, minimum)
		switch {
		case !read:
			return operation{}, false
		case matched:
			left = next
			continue
		}
		operator, bound, found := r.binary()
		if !found || bound < minimum {
			return left, true
		}
		r.pos++
		if next, quantified, read := r.arrayMembership(r.spell(operator), left); quantified {
			if !read {
				return operation{}, false
			}
			left = next
			continue
		}
		right, ok := r.expression(bound + 1)
		if !ok {
			return operation{}, false
		}
		if like, found := r.table.likeOperators[operator]; found {
			left = r.memberOperation(like, left, right.enclosed(r.table.membership+1))
			continue
		}
		if operator == "+" && isInterval(left) && !isInterval(right) {
			// INTERVAL 1 DAY + d is d + INTERVAL 1 DAY, which is how both
			// servers store it.
			left, right = right, left
		}
		left = r.binaryOperation(r.spell(operator), bound, left, right)
	}
}

// wordOperation reads the operator spelled in words that follows left and
// binds at least minimum, with its other operands: IS NULL and the other
// postfix words, BETWEEN, IN and LIKE, and IS [NOT] DISTINCT FROM. It reports
// whether one follows, and false in read for one whose operands it cannot
// read.
func (r *reader) wordOperation(left operation, minimum int) (next operation, matched, read bool) {
	if operator, bound, words := r.postfix(); words > 0 && bound >= minimum {
		r.pos += words
		return r.postfixOperation(operator, bound, left), true, true
	}
	if comparisons, words := r.betweenAt(); words > 0 && r.table.between >= minimum {
		r.pos += words
		next, read = r.betweenBounds(left, comparisons)
		return next, true, read
	}
	if operator, words := r.membershipAt(); words > 0 && r.table.membership >= minimum {
		r.pos += words
		next, read = r.membership(left, operator)
		return next, true, read
	}
	if operator, words := r.distinctAt(); words > 0 && r.table.distinct >= minimum {
		r.pos += words
		right, read := r.expression(r.table.distinct + 1)
		if !read {
			return operation{}, true, false
		}
		return r.distinctOperation(operator, left, right), true, true
	}
	return left, false, true
}

// quantifiedMemberships maps the comparison before ANY or ALL over an array
// to the quantifier that makes it a membership, and the membership it is.
var quantifiedMemberships = map[string]struct{ quantifier, membership string }{
	"=":  {quantifier: "ANY", membership: "IN"},
	"<>": {quantifier: "ALL", membership: "NOT IN"},
}

// arrayMembership reads ANY (ARRAY[a, b]) after =, and ALL (ARRAY[a, b])
// after <>, as the list IN and NOT IN read, on a table that reads them
// ([table.arrayMembership]). The reader is right after comparison. It reports
// false in quantified where no such quantifier follows, and false in read for
// one it cannot read: an array of fewer than two elements, or one followed by
// an operator that binds tighter than comparison, since no measurement says
// how the engine groups it.
func (r *reader) arrayMembership(comparison string, left operation) (op operation, quantified, read bool) {
	membership, known := quantifiedMemberships[comparison]
	if !r.table.arrayMembership || !known || !r.atWord(membership.quantifier) {
		return operation{}, false, true
	}
	r.pos++
	if !r.consume(kindOpen) {
		return operation{}, true, false
	}
	// PostgreSQL 18 stores k IN ('a', 'b') on a varchar column as
	// (k)::text = ANY ((ARRAY['a'::character varying, ...])::text[]): the
	// array in a group, cast to an array of the column's type, which casts
	// each element.
	grouped := r.consume(kindOpen)
	if !r.consumeWord("ARRAY") || !r.consume(kindOpenBracket) {
		return operation{}, true, false
	}
	elements, ok := r.elements(kindCloseBracket)
	if ok && grouped {
		elements, ok = r.arrayCast(elements)
	}
	if !ok || len(elements) < 2 || !r.consume(kindClose) || r.bindsTighter(r.table.binary[comparison]) {
		return operation{}, true, false
	}
	return r.memberOperation(membership.membership, left, "("+strings.Join(elements, ", ")+")"), true, true
}

// arrayCast reads the close of the group around an array whose elements the
// reader has read, and the cast to an array type written after it,
// ::T[], and returns the elements, each cast to T as the cast casts it.
func (r *reader) arrayCast(elements []string) ([]string, bool) {
	if !r.consume(kindClose) {
		return nil, false
	}
	if next, more := r.peek(); !more || next.kind != kindSymbol || next.text != "::" {
		return nil, false
	}
	r.pos++
	typ, typed := r.wordCastType()
	if !typed || !r.consume(kindOpenBracket) || !r.consume(kindCloseBracket) {
		return nil, false
	}
	r.casts = true
	if r.eraseCasts {
		return elements, true
	}
	cast := make([]string, len(elements))
	for i, element := range elements {
		cast[i] = castOperation(atomOperation(element), typ).text
	}
	return cast, true
}

// binaryOperation writes left operator right, where operator, as spelled,
// binds at bound.
func (r *reader) binaryOperation(operator string, bound int, left, right operation) operation {
	if r.table.mysqlForms {
		switch operator {
		case "->", "->>":
			call := "json_extract(" + left.text + ", " + right.text + ")"
			if operator == "->>" {
				call = "json_unquote(" + call + ")"
			}
			return atomOperation(call)
		case "AND", "OR", "XOR":
			if left.truthOperand != nil {
				left = *left.truthOperand
			}
			if right.truthOperand != nil {
				right = *right.truthOperand
			}
		}
	}
	if r.table.pushesNot && (operator == "=" || operator == "<>") && left.text == "0" {
		// MySQL 26.10 stores NOT a as 0 = a, where MariaDB 12.3 stores
		// a = 0, so 0 compared for equality is written on the right.
		left, right = right, left
	}
	rightLeast := bound + 1
	if r.table.associative[operator] {
		rightLeast = bound
	}
	op := operation{
		text:       left.enclosed(bound) + " " + operator + " " + right.enclosed(rightLeast),
		precedence: bound,
		truth:      truthOperators[operator],
	}
	if r.table.mysqlForms && operator == "<>" && right.text == "0" {
		op.truthOperand = &left
	}
	if complement, found := complements[operator]; found {
		op.negation = func() operation { return r.binaryOperation(complement, bound, left, right) }
	}
	if joined, found := deMorgan[operator]; found {
		op.negation = func() operation {
			return r.binaryOperation(joined, r.table.binary[joined], r.not(left), r.not(right))
		}
	}
	return op
}

// not returns NOT over op as the table stores it. Where the table pushes NOT
// into the operation, that is op's negation where op has one, op = 0 where op
// is no truth value, and NOT written before op otherwise. Elsewhere it is NOT
// written before op.
func (r *reader) not(op operation) operation {
	switch {
	case r.table.pushesNot && op.negation != nil:
		return op.negation()
	case r.table.pushesNot && !op.truth:
		// MySQL 26.10 stores NOT a, NOT abs(a) and NOT (a + 1) as 0 = a,
		// 0 = abs(a) and 0 = (a + 1), and NOT NOT a as 0 <> a. MariaDB 12.3
		// stores NOT a as a = 0, and NOT abs(a) as !abs(a).
		return r.binaryOperation("=", r.table.binary["="], op, atomOperation("0"))
	}
	bound := r.table.prefixWords["NOT"]
	negated := operation{text: "NOT " + op.enclosed(bound+1), precedence: bound, truth: true}
	if r.table.pushesNot {
		negated.negation = func() operation { return op }
	}
	return negated
}

// binary returns the binary operator at the reader's position and its
// precedence, without consuming it.
func (r *reader) binary() (operator string, precedence int, found bool) {
	tok, more := r.peek()
	if !more {
		return "", 0, false
	}
	switch tok.kind {
	case kindSymbol:
		operator = tok.text
	case kindWord:
		operator = strings.ToUpper(tok.text)
	default:
		return "", 0, false
	}
	if r.table.mysqlForms && operator == "||" && !r.declared {
		return "", 0, false
	}
	precedence, found = r.table.binary[operator]
	return operator, precedence, found
}

// betweenComparisons are how an engine stores a BETWEEN: the words it keeps
// on a table that keeps them ([table.keepsBetween]), and otherwise the
// comparisons operand below low, join, operand above high.
type betweenComparisons struct {
	written            string
	below, above, join string
}

var (
	// withinBounds is what x BETWEEN low AND high is stored as.
	withinBounds = betweenComparisons{written: "BETWEEN", below: ">=", above: "<=", join: "AND"}
	// outsideBounds is what x NOT BETWEEN low AND high is stored as.
	outsideBounds = betweenComparisons{written: "NOT BETWEEN", below: "<", above: ">", join: "OR"}
)

// negation returns the comparisons of the BETWEEN NOT over this one is.
func (c betweenComparisons) negation() betweenComparisons {
	if c == withinBounds {
		return outsideBounds
	}
	return withinBounds
}

// betweenAt reports how many words of BETWEEN or NOT BETWEEN start at the
// reader's position, and the comparisons they stand for, without consuming
// them. It answers 0 words where the table does not read BETWEEN.
func (r *reader) betweenAt() (betweenComparisons, int) {
	if r.table.between == 0 {
		return betweenComparisons{}, 0
	}
	for index := r.pos; index < len(r.tokens) && index < r.pos+2; index++ {
		tok := r.tokens[index]
		switch {
		case tok.kind != kindWord:
			return betweenComparisons{}, 0
		case strings.EqualFold(tok.text, "BETWEEN") && index == r.pos:
			return withinBounds, 1
		case strings.EqualFold(tok.text, "BETWEEN"):
			return outsideBounds, 2
		case !strings.EqualFold(tok.text, "NOT"):
			return betweenComparisons{}, 0
		}
	}
	return betweenComparisons{}, 0
}

// betweenBounds reads the bounds of the BETWEEN whose words the reader has
// consumed, after operand, and writes the operation.
//
// On a table that keeps BETWEEN the upper bound may be a condition of its
// level, which takes what follows: see [MySQLOperators]. On the others an
// operand that binds no tighter than BETWEEN, such as a IS NULL or another
// BETWEEN, is not read, since no measurement says how the engine groups it.
func (r *reader) betweenBounds(operand operation, comparisons betweenComparisons) (operation, bool) {
	between := r.table.between
	upper := between
	if !r.table.keepsBetween {
		if operand.precedence <= between {
			return operation{}, false
		}
		upper = between + 1
	}
	low, ok := r.expression(between + 1)
	if !ok {
		return operation{}, false
	}
	if and, more := r.peek(); !more || and.kind != kindWord || !strings.EqualFold(and.text, "AND") {
		return operation{}, false
	}
	r.pos++
	high, ok := r.expression(upper)
	if !ok {
		return operation{}, false
	}
	return r.betweenOperation(operand, low, high, comparisons), true
}

// betweenOperation writes the BETWEEN of operand within or outside low and
// high as the engine stores it: as written on a table that keeps it, and
// otherwise as operand >= low AND operand <= high for [withinBounds] and
// operand < low OR operand > high for [outsideBounds].
func (r *reader) betweenOperation(operand, low, high operation, comparisons betweenComparisons) operation {
	if !r.table.keepsBetween {
		below := r.binaryOperation(comparisons.below, r.table.binary[comparisons.below], operand, low)
		above := r.binaryOperation(comparisons.above, r.table.binary[comparisons.above], operand, high)
		return r.binaryOperation(comparisons.join, r.table.binary[comparisons.join], below, above)
	}
	least := r.table.between + 1
	return operation{
		text: operand.enclosed(least) + " " + comparisons.written + " " +
			low.enclosed(least) + " AND " + high.enclosed(least),
		precedence: r.table.between,
		truth:      true,
		negation: func() operation {
			return r.betweenOperation(operand, low, high, comparisons.negation())
		},
	}
}

// distinctAt returns IS DISTINCT FROM or IS NOT DISTINCT FROM where its words
// start at the reader's position, and how many words it spans, without
// consuming it. It answers 0 words where neither starts there or the table
// does not read them.
func (r *reader) distinctAt() (operator string, words int) {
	if r.table.distinct == 0 {
		return "", 0
	}
	var spelled []string
	for index := r.pos; index < len(r.tokens) && index < r.pos+4; index++ {
		tok := r.tokens[index]
		if tok.kind != kindWord {
			return "", 0
		}
		spelled = append(spelled, strings.ToUpper(tok.text))
		switch joined := strings.Join(spelled, " "); joined {
		case "IS DISTINCT FROM", "IS NOT DISTINCT FROM":
			return joined, len(spelled)
		case "IS", "IS NOT", "IS DISTINCT", "IS NOT DISTINCT":
		default:
			return "", 0
		}
	}
	return "", 0
}

// distinctOperation writes left operator right, where operator is what
// [reader.distinctAt] returned. IS NOT DISTINCT FROM is written as <=>, as
// ClickHouse stores it, so a operand that binds no tighter than <=> takes
// parentheses: a IS NOT DISTINCT FROM b = c is a <=> (b = c).
func (r *reader) distinctOperation(operator string, left, right operation) operation {
	if operator == "IS NOT DISTINCT FROM" {
		return r.binaryOperation("<=>", r.table.binary["<=>"], left, right)
	}
	bound := r.table.distinct
	return operation{
		text:       left.enclosed(bound) + " " + operator + " " + right.enclosed(bound+1),
		precedence: bound,
		truth:      true,
	}
}

// membershipAt returns the operator whose words start at the reader's
// position, IN, LIKE, and REGEXP or RLIKE where the table reads them as calls
// ([table.regexpCalls]), each with or without NOT before it, and how many
// words it spans, without consuming it. It answers 0 words where none starts
// there or the table does not read them.
func (r *reader) membershipAt() (operator string, words int) {
	if r.table.membership == 0 {
		return "", 0
	}
	var spelled []string
	for index := r.pos; index < len(r.tokens) && index < r.pos+2; index++ {
		tok := r.tokens[index]
		if tok.kind != kindWord {
			return "", 0
		}
		word := strings.ToUpper(tok.text)
		spelled = append(spelled, word)
		switch {
		case word == "IN" || word == "LIKE" || r.table.regexpCalls && (word == "REGEXP" || word == "RLIKE"):
			return strings.Join(spelled, " "), len(spelled)
		case word != "NOT":
			return "", 0
		}
	}
	return "", 0
}

// membership reads the right operand of operator, which [reader.membershipAt]
// returned and whose words the reader has consumed, after the left operand
// left, and writes the operation.
func (r *reader) membership(left operation, operator string) (operation, bool) {
	level := r.table.membership
	name, negated := strings.CutPrefix(operator, "NOT ")
	switch name {
	case "IN":
		list, single, ok := r.members()
		switch {
		case !ok:
			return operation{}, false
		case single != nil:
			// MySQL 26.10 and MariaDB 12.3 store a IN (1) as a = 1, and
			// a NOT IN (1) as a <> 1.
			comparison := "="
			if negated {
				comparison = "<>"
			}
			return r.binaryOperation(comparison, r.table.binary[comparison], left, *single), true
		}
		return r.memberOperation(operator, left, list), true
	case "REGEXP", "RLIKE":
		pattern, ok := r.expression(level + 1)
		if !ok {
			return operation{}, false
		}
		call := atomOperation("regexp_like(" + left.text + ", " + pattern.text + ")")
		if negated {
			return r.not(call), true
		}
		return call, true
	}
	right, ok := r.expression(level + 1)
	if !ok {
		return operation{}, false
	}
	return r.memberOperation(operator, left, right.enclosed(level+1)), true
}

// memberOperation writes left operator right, where operator is IN or LIKE,
// with or without NOT before it.
func (r *reader) memberOperation(operator string, left operation, right string) operation {
	return operation{
		text:       left.enclosed(r.table.membership) + " " + operator + " " + right,
		precedence: r.table.membership,
		truth:      true,
		negation:   func() operation { return r.memberOperation(negatedOperator(operator), left, right) },
	}
}

// negatedOperator returns NOT operator, and operator without its NOT where it
// has one.
func negatedOperator(operator string) string {
	if positive, negated := strings.CutPrefix(operator, "NOT "); negated {
		return positive
	}
	return "NOT " + operator
}

// members reads the operand of IN and writes it in parentheses: a list of two
// or more where a parenthesized list follows IN. On a table that reads a list
// of one as its member ([table.singleMemberIn]) it returns that member, and
// IN takes nothing else. Elsewhere it is every operation that binds tighter
// than IN, so that a IN 1 + 2, a IN (1 + 2) and a IN (1) + 2 give one key, as
// ClickHouse 24.10 and 26.10 read them. A tuple there is the list it holds:
// ClickHouse 24.10 stores a IN tuple(1, 2) as a IN (1, 2). A list before an
// operator that binds tighter is not read, since no measurement says how the
// engine groups it.
func (r *reader) members() (list string, single *operation, ok bool) {
	level := r.table.membership
	if r.lists[r.pos] {
		list, ok := r.list()
		return list, nil, ok && !r.bindsTighter(level)
	}
	if r.table.singleMemberIn {
		if !r.consume(kindOpen) {
			return "", nil, false
		}
		member, ok := r.expression(0)
		if !ok || !r.consume(kindClose) || r.bindsTighter(level) {
			return "", nil, false
		}
		return "", &member, true
	}
	operand, ok := r.expression(level + 1)
	if operand.tuple {
		return operand.text, nil, ok
	}
	return "(" + operand.text + ")", nil, ok
}

// list reads the parenthesized list of two or more expressions at the
// reader's position, one of [reader.lists], and writes it.
func (r *reader) list() (string, bool) {
	if !r.consume(kindOpen) {
		return "", false
	}
	items, ok := r.elements(kindClose)
	if !ok {
		return "", false
	}
	return "(" + strings.Join(items, ", ") + ")", true
}

// postfix returns the postfix operator whose words start at the reader's
// position, its precedence and how many words it spans, without consuming
// it, and 0 words where none starts there.
func (r *reader) postfix() (operator string, precedence, words int) {
	var spelled []string
	for index := r.pos; index < len(r.tokens) && len(spelled) < 3; index++ {
		tok := r.tokens[index]
		if tok.kind != kindWord && (tok.kind != kindLiteral || !r.table.literals[strings.ToUpper(tok.text)]) {
			break
		}
		spelled = append(spelled, strings.ToUpper(tok.text))
		if bound, found := r.table.postfix[strings.Join(spelled, " ")]; found {
			operator, precedence, words = strings.Join(spelled, " "), bound, len(spelled)
		}
	}
	return operator, precedence, words
}

// postfixOperation writes operand operator, where operator binds at bound.
// NOT over IS x is IS NOT x, and NOT over IS NOT x is IS x, where the table
// reads both.
func (r *reader) postfixOperation(operator string, bound int, operand operation) operation {
	op := operation{text: operand.enclosed(bound) + " " + operator, precedence: bound, truth: true}
	complement, negates := strings.CutPrefix(operator, "IS NOT ")
	if negates {
		complement = "IS " + complement
	} else if rest, is := strings.CutPrefix(operator, "IS "); is {
		complement, negates = "IS NOT "+rest, true
	}
	if negates && r.table.postfix[complement] == bound {
		op.negation = func() operation { return r.postfixOperation(complement, bound, operand) }
	}
	return op
}

// unary reads a prefix operator and its operand, or an atom, as the operand
// of an operator that needs at least minimum.
func (r *reader) unary(minimum int) (operation, bool) {
	tok, more := r.peek()
	if !more {
		return operation{}, false
	}
	if tok.kind == kindWord {
		if bound, isPrefix := r.table.prefixWords[strings.ToUpper(tok.text)]; isPrefix {
			return r.prefixWord(strings.ToUpper(tok.text), bound, minimum)
		}
	}
	if tok.kind == kindSymbol && tok.text == "+" && r.table.unaryPlus {
		r.pos++
		if r.plusOperands == nil {
			r.plusOperands = make(map[int]bool)
		}
		r.plusOperands[r.pos] = true
		return r.unary(minimum)
	}
	bound, isPrefix := r.table.prefix[tok.text]
	if tok.kind != kindSymbol || !isPrefix {
		return r.atom()
	}
	r.pos++
	// ClickHouse folds a minus written right before a number into the
	// literal, and reads one before anything else, a group included, as
	// negate: -0 is the UInt8 literal 0, while -(0) and - -0 are negate(0),
	// an Int16 that makes -(0) + 18446744073709551614 an Int64 -2. A minus
	// written right after a unary plus is negate too: ClickHouse 24.10, 25.8,
	// 26.3 and 26.11 store +-0 as -(0).
	next, _ := r.peek()
	folded := next.kind == kindLiteral && !r.plusOperands[r.pos-1]
	operand, ok := r.unary(bound)
	if !ok {
		return operation{}, false
	}
	switch {
	case tok.text == "-" && folded && operand.text == "0" && r.table.decimalNumbers:
		return atomOperation(operand.text), true
	case tok.text == "-" && aboveInt64(operand.text):
		return operation{}, false
	case tok.text == "!" && r.table.pushesNot:
		// ! is NOT that binds tighter: MySQL 26.10 and MariaDB 12.3 store
		// !(a > 0) as a <= 0.
		return r.not(operand), true
	}
	return operation{text: tok.text + operand.enclosed(bound), precedence: bound}, true
}

// aboveInt64 reports whether text is an integer literal above
// 9223372036854775807, counting one written with more digits than that as
// above it. A minus written right before such a literal and one written before
// a group around it read differently: ClickHouse 24.10 and 26.10 fold
// -18446744073709551615 into one Float64 literal, -18446744073709552000, and
// read -(18446744073709551615) as negate over the UInt64, which wraps to 1.
// One key for both spellings would make the two defaults equal, so neither is
// read and the caller compares them as written.
func aboveInt64(text string) bool {
	if text == "" || !allDigits(text) {
		return false
	}
	const largest = "9223372036854775807"
	return len(text) > len(largest) || len(text) == len(largest) && text > largest
}

// prefixWord reads the operand of the prefix word operator, whose precedence
// is bound, and which the reader is at. An operator that needs more than
// bound cannot take it as an operand without a parenthesis, so the reading
// stops there rather than guess how the engine groups it. Before a
// parenthesis, a word of [table.calledPrefix] is read only where the group is
// its whole operand, so an index after the group is not taken into it:
// ClickHouse 24.10 stores NOT (a)[1] as (NOT a)[1] and 26.11 as
// NOT ((a)[1]). Nor is it read before a tuple written as a list, which the
// parenthesis may make the arguments of a call. NOT is the one prefix word a
// table holds.
func (r *reader) prefixWord(word string, bound, minimum int) (operation, bool) {
	if minimum > bound {
		return operation{}, false
	}
	r.pos++
	next, more := r.peek()
	if more && next.kind == kindOpen && r.table.calledPrefix[word] {
		group, ok := r.primary()
		if !ok || group.listed || r.bindsTighter(bound) {
			return operation{}, false
		}
		return r.not(group), true
	}
	operand, ok := r.operations(bound+1, bound)
	if !ok {
		return operation{}, false
	}
	return r.not(operand), true
}

// bindsTighter reports whether the operator at the reader's position binds
// tighter than bound.
func (r *reader) bindsTighter(bound int) bool {
	if _, precedence, words := r.postfix(); words > 0 {
		return precedence > bound
	}
	if _, words := r.membershipAt(); words > 0 {
		return r.table.membership > bound
	}
	if _, words := r.distinctAt(); words > 0 {
		return r.table.distinct > bound
	}
	_, precedence, found := r.binary()
	return found && precedence > bound
}

// atom reads what [reader.primary] reads and, on a table that reads arrays,
// each index in brackets after it. An index after a tuple is not read:
// ClickHouse 26.3 refuses (1, 'x')[1], since arrayElement takes no tuple.
func (r *reader) atom() (operation, bool) {
	start := r.pos
	op, ok := r.primary()
	// A cast to text is dropped only from a primary that is one string: a
	// group that begins with one, ('a' = x)::text, is another value.
	literal := ok && r.oneString(start)
	for primary := true; ok; primary = false {
		next, more := r.peek()
		if more && r.table.casts && next.kind == kindSymbol && next.text == "::" {
			if primary {
				if op, ok = r.castOperand(op, start); !ok {
					return operation{}, false
				}
			}
			if op, literal, ok = r.cast(op, literal); !ok {
				return operation{}, false
			}
			continue
		}
		if !r.table.arrays || !more || next.kind != kindOpenBracket {
			break
		}
		if op.tuple || op.listed {
			return operation{}, false
		}
		r.pos++
		var index operation
		if index, ok = r.expression(0); !ok || !r.consume(kindCloseBracket) {
			return operation{}, false
		}
		op, literal = atomOperation(op.enclosed(atomPrecedence)+"["+index.text+"]"), false
	}
	return op, ok
}

// oneString reports whether the primary read from the token at index start
// is one string literal.
func (r *reader) oneString(start int) bool {
	return r.pos == start+1 && r.tokens[start].kind == kindLiteral && strings.HasPrefix(r.tokens[start].text, "'")
}

// cast reads a :: and the type after it, written after op. A cast to text
// after a primary that is one string (literal) is dropped, since PostgreSQL
// writes every string with it; any other cast is kept and recorded in
// r.casts. It reports whether the result is still that one string.
func (r *reader) cast(op operation, literal bool) (result operation, oneString, ok bool) {
	r.pos++
	typ, typed := r.wordCastType()
	if !typed {
		return operation{}, false, false
	}
	if oneString = literal && r.table.textLiteralCasts && typ == "text"; oneString {
		return op, true, true
	}
	r.casts = true
	if r.eraseCasts {
		return op, false, true
	}
	return castOperation(op, typ), false, true
}

// castOperand returns the operand of a :: written right after op, the primary
// that starts at the token at index start, as ClickHouse stores it in
// CAST(x, 'T'). A name, a call, a word such as NULL or true, a CASE
// expression and an INTERVAL stay as they are, and a string stays the string.
// A number becomes the string of its digits as written, as ClickHouse stores
// 010::Int32 as CAST('010', 'Int32'), and stays the number right after a
// unary plus, as +010::Int32 is CAST(10, 'Int32'). A minus before a number is
// not read, since ClickHouse takes it into the string, spaces included, unless
// a unary plus is written right before the minus, which makes the minus negate:
// +-1::Int32 is -CAST('1', 'Int32'). Neither is an array or a group, which
// ClickHouse writes as the string of their text or its releases write
// differently; see [ClickHouseOperators].
func (r *reader) castOperand(op operation, start int) (operation, bool) {
	if r.table.castsAnyOperand {
		return op, true
	}
	tok := r.tokens[start]
	switch tok.kind {
	case kindName, kindWord:
		return op, true
	case kindLiteral:
		minus := start > 0 && r.tokens[start-1].kind == kindSymbol && r.tokens[start-1].text == "-"
		switch {
		case strings.HasPrefix(tok.text, "'"):
			return op, true
		case tok.raw == "":
			return operation{}, false
		case r.plusOperands[start]:
			return op, true
		case minus && !r.plusOperands[start-1]:
			return operation{}, false
		}
		return atomOperation("'" + tok.raw + "'"), true
	}
	return operation{}, false
}

// castType reads the type CAST(x AS T) names and returns it as the engine
// writes it in the string of CAST(x, 'T'): one space between two words, a
// comma and a space between arguments, and none inside parentheses, so
// Decimal( 10 , 2 ) is Decimal(10, 2). The type runs to the parenthesis that
// closes the call, which it consumes. It reports false for a type it does not
// read.
func (r *reader) castType() (string, bool) {
	var typ []token
	depth := 0
	for {
		tok, more := r.peek()
		switch {
		case depth == 0 && more && tok.kind == kindClose:
			r.pos++
			return r.table.typeText(typ)
		case !more, depth == 0 && tok.kind == kindComma:
			return "", false
		}
		switch tok.kind {
		case kindOpen:
			depth++
		case kindClose:
			depth--
		}
		typ = append(typ, tok)
		r.pos++
	}
}

// wordCastType reads the type written after :: and returns it as
// [reader.castType] does. The type is a word, or the words of a name in
// [table.multiWordTypes], and the arguments in parentheses after it: ClickHouse
// 24.10 and 26.11 store d::double precision + 1 as
// CAST(d, 'DOUBLE PRECISION') + 1 and s::char varying(10) as
// CAST(s, 'CHAR VARYING(10)'). It reports false for a type it does not read.
func (r *reader) wordCastType() (string, bool) {
	words := r.typeNameLength()
	if words == 0 {
		return "", false
	}
	typ := slices.Clone(r.tokens[r.pos : r.pos+words])
	r.pos += words
	// A type of a schema: CockroachDB 26.4 stores m IN ('a', 'b') on an enum
	// column as (m IN ('a'::public.mood, 'b'::public.mood)).
	for words == 1 && r.pos+1 < len(r.tokens) && r.tokens[r.pos].kind == kindDot && r.tokens[r.pos+1].kind == kindWord {
		typ = append(typ, r.tokens[r.pos], r.tokens[r.pos+1])
		r.pos += 2
	}
	if tok, more := r.peek(); !more || tok.kind != kindOpen {
		return r.table.typeText(typ)
	}
	depth := 0
	for {
		tok, more := r.peek()
		if !more {
			return "", false
		}
		switch tok.kind {
		case kindOpen:
			depth++
		case kindClose:
			depth--
		}
		typ = append(typ, tok)
		r.pos++
		if depth == 0 {
			return r.table.typeText(typ)
		}
	}
}

// typeNameLength returns how many words at the reader's position name the type
// of a :: cast: the most that spell a name in [table.multiWordTypes], else the
// one word there. It returns 0 when no word is there.
func (r *reader) typeNameLength() int {
	if tok, more := r.peek(); !more || tok.kind != kindWord {
		return 0
	}
	length := 1
	words := make([]string, 0, maxTypeNameWords)
	for i := r.pos; i < len(r.tokens) && len(words) < maxTypeNameWords && r.tokens[i].kind == kindWord; i++ {
		words = append(words, strings.ToUpper(r.tokens[i].text))
		if r.table.multiWordTypes[strings.Join(words, " ")] {
			length = len(words)
		}
	}
	return length
}

// typeText writes the tokens of a type as [reader.castType] says, a type name
// of several words that the engine stores in upper case in upper case
// ([table.upperTypeWords]), and a name such as a tuple element's as
// [typeName] writes it. A type that holds a symbol other than = and a minus is
// not read.
func (t *table) typeText(typ []token) (string, bool) {
	upper := t.upperTypeWords(typ)
	var b strings.Builder
	for i, tok := range typ {
		wordLike := tok.kind == kindWord || tok.kind == kindName || tok.kind == kindLiteral
		switch {
		case wordLike && i > 0 && (typ[i-1].kind == kindWord || typ[i-1].kind == kindName || typ[i-1].kind == kindLiteral):
			b.WriteByte(' ')
		case tok.kind == kindSymbol && tok.text == "=":
			b.WriteString(" = ")
			continue
		case tok.kind == kindSymbol && tok.text != "-":
			return "", false
		}
		text, ok := t.typeTokenText(tok, upper[i])
		if !ok {
			return "", false
		}
		b.WriteString(text)
	}
	return b.String(), b.Len() > 0
}

// typeTokenText writes one token of a type as [table.typeText] says: a word in
// lower case on a table that folds names, a word of a name in
// [table.multiWordTypes] in upper case where upper says so, and punctuation
// with the spacing the engine writes. It reports false for a token a type
// does not hold.
func (t *table) typeTokenText(tok token, upper bool) (string, bool) {
	switch {
	case t.foldsNames && tok.kind == kindWord:
		return identifier.FoldLower.Apply(tok.text), true
	case upper:
		return strings.ToUpper(tok.text), true
	case tok.kind == kindName:
		return typeName(tok.text), true
	case tok.kind == kindComma:
		return ", ", true
	case tok.kind == kindOpen:
		return "(", true
	case tok.kind == kindClose:
		return ")", true
	case tok.kind == kindDot:
		return ".", true
	case tok.kind == kindWord, tok.kind == kindLiteral, tok.kind == kindSymbol:
		return tok.text, true
	}
	return "", false
}

// upperTypeWords reports which tokens of typ are words of a name in
// [table.multiWordTypes] that stands where a type does: at the start of typ,
// or of an argument of another type. In an argument of Tuple that opens with
// two names or more, the first is the element's name and the type follows it:
// ClickHouse 24.10 and 26.11 read Tuple(int unsigned) as an element int of the
// type unsigned, and store Array(int unsigned) as Array(INT UNSIGNED) and
// Tuple(double double precision) as Tuple(double DOUBLE PRECISION).
func (t *table) upperTypeWords(typ []token) map[int]bool {
	if len(t.multiWordTypes) == 0 {
		return nil
	}
	upper := make(map[int]bool)
	tuples := []bool{false}
	start := 0
	for i := range typ {
		if i == start {
			first, end := start, nameRunEnd(typ, start)
			if tuples[len(tuples)-1] && end-first > 1 {
				first++
			}
			t.markTypeName(typ, first, end, upper)
		}
		switch typ[i].kind {
		case kindOpen:
			tuples = append(tuples, i > 0 && typ[i-1].kind == kindWord && strings.EqualFold(typ[i-1].text, "tuple"))
			start = i + 1
		case kindComma:
			start = i + 1
		case kindClose:
			tuples = tuples[:max(len(tuples)-1, 1)]
		}
	}
	return upper
}

// nameRunEnd returns where the run of names and words that begins at start in
// typ ends.
func nameRunEnd(typ []token, start int) int {
	end := start
	for end < len(typ) && (typ[end].kind == kindWord || typ[end].kind == kindName) {
		end++
	}
	return end
}

// markTypeName marks in upper the tokens of typ from start to end where they
// spell a name in [table.multiWordTypes]. The first word may be quoted, and
// the server stores it in upper case too: ClickHouse 24.10 and 26.11 store
// CAST(a AS `double` precision) and CAST(a AS "int" unsigned) as
// CAST(a, 'DOUBLE PRECISION') and CAST(a, 'INT UNSIGNED'), and refuse a quoted
// word after the first as a syntax error.
func (t *table) markTypeName(typ []token, start, end int, upper map[int]bool) {
	words := make([]string, 0, end-start)
	for i, tok := range typ[start:end] {
		if i > 0 && tok.kind != kindWord {
			return
		}
		words = append(words, strings.ToUpper(tok.text))
	}
	if !t.multiWordTypes[strings.Join(words, " ")] {
		return
	}
	for i := start; i < end; i++ {
		upper[i] = true
	}
}

// typeName writes a name that stands in a type, such as a tuple element's,
// bare where it is a plain identifier and quoted otherwise. ClickHouse 24.10
// and 26.11 store Tuple("x" UInt8) as Tuple(x UInt8) and keep `1x` and `a-b`
// quoted. They part on a name that is also a keyword, which 24.10 writes
// bare and 26.11 quotes, Tuple(`select` UInt8): writing it bare gives the two
// one spelling.
func typeName(name string) string {
	for i, ch := range name {
		letter := ch == '_' || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z'
		if !letter && (i == 0 || ch < '0' || ch > '9') {
			return quoteName(name)
		}
	}
	if name == "" {
		return quoteName(name)
	}
	return name
}

// castTypeString writes the type the string literal of CAST(x, 'T') names as
// [reader.castType] writes a type, so that a type the server stores in that
// string and one written after AS read alike. A string that does not read as
// a type stays as written.
func (r *reader) castTypeString(literal string) string {
	if len(literal) < 2 || !strings.HasPrefix(literal, "'") || !strings.HasSuffix(literal, "'") {
		return literal
	}
	typ, ok := r.table.tokenize(strings.ReplaceAll(literal[1:len(literal)-1], "''", "'"), r.lexing)
	if !ok || len(typ) == 0 {
		return literal
	}
	text, ok := r.table.typeText(typ)
	if !ok {
		return literal
	}
	return "'" + strings.ReplaceAll(text, "'", "''") + "'"
}

// castOperation writes the cast of operand to the type typ as ClickHouse
// stores it, CAST(x, 'T').
func castOperation(operand operation, typ string) operation {
	return atomOperation("CAST(" + operand.text + ", '" + strings.ReplaceAll(typ, "'", "''") + "')")
}

// caseCall reads a CASE expression, whose keyword the reader has consumed, as
// the call the table stores it as ([table.cases]).
func (r *reader) caseCall() (operation, bool) {
	name, arguments, branches := "multiIf", []string(nil), 0
	if !r.atWord("WHEN") {
		operand, ok := r.expression(0)
		if !ok {
			return operation{}, false
		}
		name, arguments = "caseWithExpression", append(arguments, operand.text)
	}
	for r.consumeWord("WHEN") {
		condition, ok := r.expression(0)
		if !ok || !r.consumeWord("THEN") {
			return operation{}, false
		}
		result, ok := r.expression(0)
		if !ok {
			return operation{}, false
		}
		arguments, branches = append(arguments, condition.text, result.text), branches+1
	}
	otherwise := operation{text: "NULL"}
	if r.consumeWord("ELSE") {
		var ok bool
		if otherwise, ok = r.expression(0); !ok {
			return operation{}, false
		}
	}
	if branches == 0 || !r.consumeWord("END") {
		return operation{}, false
	}
	if r.table.mysqlForms {
		name = "CASE:" + name
	}
	return atomOperation(name + "(" + strings.Join(append(arguments, otherwise.text), ", ") + ")"), true
}

// atWord reports whether the token at the reader's position is the word
// upper, in any case.
func (r *reader) atWord(upper string) bool {
	tok, more := r.peek()
	return more && tok.kind == kindWord && strings.EqualFold(tok.text, upper)
}

// consumeWord consumes the token at the reader's position where it is the word
// upper, in any case, and reports whether it was.
func (r *reader) consumeWord(upper string) bool {
	if !r.atWord(upper) {
		return false
	}
	r.pos++
	return true
}

// primary reads a literal, a name, a function call, a parenthesized group or,
// on a table that reads tuples, a parenthesized list.
func (r *reader) primary() (operation, bool) {
	tok, more := r.peek()
	if !more {
		return operation{}, false
	}
	r.pos++
	switch tok.kind {
	case kindLiteral:
		return atomOperation(tok.text), true
	case kindName:
		if next, more := r.peek(); more && next.kind == kindDot {
			return r.qualifiedName(tok.text)
		}
		if next, more := r.peek(); more && next.kind == kindOpen {
			return operation{}, false
		}
		return atomOperation(quoteName(tok.text)), true
	case kindWord:
		if next, more := r.peek(); more && next.kind == kindDot {
			return r.qualifiedName(tok.text)
		}
		return r.word(tok.text)
	case kindOpen:
		return r.group()
	case kindOpenBracket:
		if !r.table.arrays {
			return operation{}, false
		}
		elements, ok := r.elements(kindCloseBracket)
		if !ok {
			return operation{}, false
		}
		return atomOperation("[" + strings.Join(elements, ", ") + "]"), true
	default:
		return operation{}, false
	}
}

// qualifiedName reads the parts of a name qualified with a dot after its first
// part, first, which the reader has consumed, on a table that reads
// [table.qualifiedNames]. Each part is a name, quoted or not. A qualified name
// followed by a parenthesis is not read.
func (r *reader) qualifiedName(first string) (operation, bool) {
	parts := []string{quoteName(first)}
	for r.consume(kindDot) {
		part, more := r.peek()
		if !more || (part.kind != kindName && part.kind != kindWord) {
			return operation{}, false
		}
		r.pos++
		parts = append(parts, quoteName(part.text))
	}
	if next, more := r.peek(); more && next.kind == kindOpen {
		return operation{}, false
	}
	return atomOperation(strings.Join(parts, ".")), true
}

// group reads what follows an opening parenthesis the reader has consumed: a
// group, which adds nothing to the expression it holds, or on a table that
// reads tuples ([table.tuples]) a tuple of two or more, or () for the empty
// one. A comma after the last element is not read. A group around a tuple of
// two or more written as a list is not read either, since the releases of
// ClickHouse read it differently; one around () is the empty tuple on 24.10,
// 26.3 and 26.11.
func (r *reader) group() (operation, bool) {
	if r.table.tuples && r.consume(kindClose) {
		return operation{text: "tuple()", precedence: atomPrecedence, listed: true}, true
	}
	first, ok := r.expression(0)
	if !ok {
		return operation{}, false
	}
	if r.consume(kindClose) {
		if first.listed && first.tuple {
			return operation{}, false
		}
		first.listed = false
		return first, true
	}
	if !r.table.tuples || !r.consume(kindComma) {
		return operation{}, false
	}
	texts := []string{first.text}
	for {
		element, ok := r.expression(0)
		if !ok {
			return operation{}, false
		}
		texts = append(texts, element.text)
		if r.consume(kindClose) {
			return tupleOperation(texts, true), true
		}
		if !r.consume(kindComma) {
			return operation{}, false
		}
	}
}

// elements reads the expressions of a list separated by commas, which the
// reader is in, through the token of the kind closing that ends it, and
// returns the text of each. The list may be empty.
func (r *reader) elements(closing kind) ([]string, bool) {
	var texts []string
	if r.consume(closing) {
		return texts, true
	}
	for {
		element, ok := r.expression(0)
		if !ok {
			return nil, false
		}
		texts = append(texts, element.text)
		if r.consume(closing) {
			return texts, true
		}
		if !r.consume(kindComma) {
			return nil, false
		}
	}
}

// word reads a bare word: a literal, an INTERVAL, a function call or a name.
func (r *reader) word(word string) (operation, bool) {
	upper := strings.ToUpper(word)
	opens := r.consume(kindOpen)
	switch {
	case r.table.literals[upper] && !opens:
		return atomOperation(upper), true
	case upper == "INTERVAL" && (r.table.units != nil || r.table.intervalCalls != nil):
		if opens {
			r.pos--
		}
		return r.interval()
	case upper == "CASE" && r.table.cases:
		if opens {
			r.pos--
		}
		return r.caseCall()
	case r.table.niladic[upper] != "" && !opens:
		return atomOperation(r.table.niladic[upper] + "()"), true
	case opens && r.table.binaryCalls[strings.ToLower(word)] != "":
		return r.call(strings.ToLower(word))
	case r.table.keywords[upper] || r.table.literals[upper]:
		return operation{}, false
	case !opens && r.table.foldsNames:
		return atomOperation(quoteName(identifier.FoldLower.Apply(word))), true
	case !opens:
		return atomOperation(quoteName(word)), true
	}
	if r.table.functionCase {
		return r.call(word)
	}
	return r.call(strings.ToLower(word))
}

// call reads the arguments of a call of the function name, whose opening
// parenthesis the reader has consumed.
func (r *reader) call(name string) (operation, bool) {
	if r.table.mysqlForms {
		switch name {
		case "cast":
			return r.mysqlCast()
		case "json_value":
			return r.mysqlJSONValue()
		case "position":
			return r.mysqlPosition()
		case "trim":
			if r.atWord("LEADING") || r.atWord("TRAILING") || r.atWord("BOTH") {
				return r.mysqlTrim()
			}
		}
	}
	return r.ordinaryCall(name)
}

// ordinaryCall reads a function whose arguments follow the dialect's
// standard call grammar, including aliases for operators.
func (r *reader) ordinaryCall(name string) (operation, bool) {
	arguments, cast, ok := r.arguments(name)
	switch {
	case !ok:
		return operation{}, false
	case cast != nil:
		return *cast, true
	}
	if operator, shifts := r.table.shifts[name]; shifts && len(arguments) == 2 && isInterval(arguments[1]) {
		return r.binaryOperation(operator, r.table.binary[operator], arguments[0], arguments[1]), true
	}
	if operator, found := r.table.binaryCalls[name]; found {
		if len(arguments) != 2 {
			return operation{}, false
		}
		return r.binaryOperation(operator, r.table.binary[operator], arguments[0], arguments[1]), true
	}
	if synonym, found := r.table.synonyms[name]; found {
		name = synonym
	}
	if r.table.casts && strings.EqualFold(name, "cast") {
		name = "CAST"
	}
	texts := make([]string, len(arguments))
	for i, argument := range arguments {
		texts[i] = argument.text
	}
	if r.table.casts && name == "CAST" && len(texts) == 2 {
		texts[1] = r.castTypeString(texts[1])
	}
	if r.table.arrays && name == "array" {
		return atomOperation("[" + strings.Join(texts, ", ") + "]"), true
	}
	if r.table.tuples && name == "tuple" && len(texts) > 1 {
		return tupleOperation(texts, false), true
	}
	return atomOperation(name + "(" + strings.Join(texts, ", ") + ")"), true
}

// arguments reads the arguments of a call of name, whose opening parenthesis
// the reader has consumed, through the parenthesis that closes it. A call of
// cast whose first argument AS follows is the cast it writes, returned in
// cast, on a table that reads [table.casts].
func (r *reader) arguments(name string) (arguments []operation, cast *operation, ok bool) {
	if r.consume(kindClose) {
		return nil, nil, true
	}
	for {
		argument, read := r.expression(0)
		if !read {
			return nil, nil, false
		}
		arguments = append(arguments, argument)
		if r.table.casts && len(arguments) == 1 && strings.EqualFold(name, "cast") && r.consumeWord("AS") {
			typ, typed := r.castType()
			if !typed {
				return nil, nil, false
			}
			r.casts = true
			if r.eraseCasts {
				return nil, &argument, true
			}
			return nil, new(castOperation(argument, typ)), true
		}
		if r.consume(kindClose) {
			return arguments, nil, true
		}
		if !r.consume(kindComma) {
			return nil, nil, false
		}
	}
}

// interval reads the expression and the unit of an INTERVAL, whose keyword the
// reader has consumed. On a table with [table.intervalCalls] it is the call
// the unit maps to, with the expression as its argument. A string that holds
// its amounts and their units is the whole INTERVAL ([reader.intervalString]),
// so an operator after it takes the INTERVAL as its operand: ClickHouse 26.3
// stores INTERVAL '1 day' + d as toIntervalDay(1) + d.
func (r *reader) interval() (operation, bool) {
	if next, more := r.peek(); more && next.kind == kindLiteral {
		if call, read := r.intervalString(atomOperation(next.text)); read {
			r.pos++
			return call, true
		}
	}
	amount, ok := r.expression(0)
	if !ok {
		return operation{}, false
	}
	unit, more := r.peek()
	if !more || unit.kind != kindWord {
		return r.intervalString(amount)
	}
	word := strings.ToUpper(unit.text)
	if r.table.intervalCalls != nil {
		function, found := r.table.intervalCalls[word]
		if !found {
			return operation{}, false
		}
		r.pos++
		return atomOperation(function + "(" + amount.text + ")"), true
	}
	if !r.table.units[word] {
		return operation{}, false
	}
	r.pos++
	return atomOperation("INTERVAL " + amount.enclosed(atomPrecedence) + " " + word), true
}

// intervalAmount is the amount an INTERVAL string may hold: an optional minus
// sign and a number without a leading zero, with or without a fraction.
var intervalAmount = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?$`)

// intervalString reads INTERVAL 'n unit', the amount and the unit in one
// string, on a table with [table.intervalCalls], as the call the engine stores
// it as. Measured on ClickHouse 24.10 and 26.3, INTERVAL '2 days' is stored as
// toIntervalDay(2), INTERVAL ' 3  hour ' as toIntervalHour(3) and INTERVAL
// '-1.5 day' as toIntervalDay(-1.5), with every unit spelling INTERVAL n UNIT
// takes. A string of several amounts, each with its unit, is the tuple of the
// calls in the order written: the same lines and 26.11 store INTERVAL
// '1 day 2 hour' as (toIntervalDay(1), toIntervalHour(2)), and '1 day 1 day'
// as (toIntervalDay(1), toIntervalDay(1)). A string that holds anything else,
// such as an amount without its unit, is not read.
func (r *reader) intervalString(amount operation) (operation, bool) {
	text := amount.text
	if r.table.intervalCalls == nil || amount.precedence != atomPrecedence ||
		len(text) < 2 || text[0] != '\'' || text[len(text)-1] != '\'' || strings.ContainsAny(text[1:len(text)-1], `'\`) {
		return operation{}, false
	}
	fields := strings.Fields(text[1 : len(text)-1])
	if len(fields) == 0 || len(fields)%2 != 0 {
		return operation{}, false
	}
	calls := make([]string, 0, len(fields)/2)
	for part := range slices.Chunk(fields, 2) {
		function, found := r.table.intervalCalls[strings.ToUpper(part[1])]
		if !found || !intervalAmount.MatchString(part[0]) {
			return operation{}, false
		}
		calls = append(calls, function+"("+intervalNumber(part[0])+")")
	}
	if len(calls) == 1 {
		return atomOperation(calls[0]), true
	}
	return tupleOperation(calls, false), true
}

// intervalNumber writes the amount of an INTERVAL string, which
// [intervalAmount] accepts, as the reader writes the number the engine stores
// for it: ClickHouse 26.3 stores INTERVAL '1.0 day' as toIntervalDay(1.),
// '2.50 hour' as toIntervalHour(2.5) and '-0 day' as toIntervalDay(0). The
// digits take [decimalNumber], and the minus follows the rule [reader.unary]
// reads a minus before a number with. Only ClickHouse's table holds
// [table.intervalCalls], and it reads numbers as [table.decimalNumbers] says.
func intervalNumber(amount string) string {
	digits, negative := strings.CutPrefix(amount, "-")
	digits = decimalNumber(digits)
	if !negative || digits == "0" {
		return digits
	}
	return "-" + digits
}

// isInterval reports whether an operand is an INTERVAL. No other atom the key
// prints begins with the word: a name is quoted, a function name is in lower
// case and a literal word is NULL, TRUE or FALSE.
func isInterval(op operation) bool {
	return op.precedence == atomPrecedence && strings.HasPrefix(op.text, "INTERVAL ")
}

func (r *reader) consume(want kind) bool {
	tok, more := r.peek()
	if !more || tok.kind != want {
		return false
	}
	r.pos++
	return true
}

func (r *reader) spell(operator string) string {
	if spelled, found := r.table.spelling[operator]; found {
		return spelled
	}
	return operator
}

// enclose wraps the text of an operand in parentheses where its precedence
// is below least, the precedence its place in the expression needs.
func enclose(text string, precedence, least int) string {
	if precedence < least {
		return "(" + text + ")"
	}
	return text
}

func quoteName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}
