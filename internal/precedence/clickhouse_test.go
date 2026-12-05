package precedence_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lexer"
	"ptah.run/internal/precedence"
)

// clickHouseLexing reads text the way the ClickHouse dialect's lexer does:
// standard strings with backslash escapes.
var clickHouseLexing = lexer.Options{StandardStrings: true, BackslashEscapes: true}

// TestCanonical_ClickHouse_HappyPath pins the key for a declared expression
// and for the spelling ClickHouse 26.10 stores for it. Each stored spelling is
// what formatQuerySingleLine prints for the declared one on ClickHouse 26.10
// and 24.10, the text system.columns.default_expression reports for a default
// declared that way.
func TestCanonical_ClickHouse_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		stored   string
		want     string
	}{
		{name: "multiplication before addition", declared: "2 * 3 + 1", stored: "(2 * 3) + 1", want: "2 * 3 + 1"},
		{name: "addition after multiplication", declared: "1 + 2 * 3", stored: "1 + (2 * 3)", want: "1 + 2 * 3"},
		{name: "a group precedence needs", declared: "(1 + 2) * 3", stored: "(1 + 2) * 3", want: "(1 + 2) * 3"},
		{name: "a comparison after addition", declared: "1 + 2 > 2", stored: "(1 + 2) > 2", want: "1 + 2 > 2"},
		{name: "subtraction groups to the left", declared: "a - b - c", stored: "(a - b) - c", want: "`a` - `b` - `c`"},
		{name: "a right-hand group of one precedence", declared: "a - (b - c)", stored: "a - (b - c)", want: "`a` - (`b` - `c`)"},
		{name: "IS NOT NULL after addition", declared: "1 + 2 IS NOT NULL", stored: "(1 + 2) IS NOT NULL", want: "1 + 2 IS NOT NULL"},
		{name: "IS NULL after a comparison", declared: "a = 1 IS NULL", stored: "(a = 1) IS NULL", want: "`a` = 1 IS NULL"},
		{name: "NOT after AND", declared: "1 + 2 AND NOT 3", stored: "(1 + 2) AND (NOT 3)", want: "1 + 2 AND NOT 3"},
		{name: "NOT before a comparison", declared: "NOT a = 1", stored: "NOT (a = 1)", want: "NOT `a` = 1"},
		{name: "NOT before IS NULL", declared: "NOT a IS NULL", stored: "NOT (a IS NULL)", want: "NOT `a` IS NULL"},
		{name: "NOT before addition", declared: "NOT 1 + 2", stored: "NOT (1 + 2)", want: "NOT 1 + 2"},
		{name: "NOT before AND", declared: "NOT a AND b", stored: "(NOT a) AND b", want: "NOT `a` AND `b`"},
		{name: "NOT twice", declared: "NOT NOT a", stored: "NOT (NOT a)", want: "NOT (NOT `a`)"},
		{name: "NOT before a negation", declared: "NOT -a", stored: "NOT (-a)", want: "NOT -`a`"},
		{name: "AND before OR", declared: "a = 1 OR b = 2 AND c = 3", stored: "(a = 1) OR ((b = 2) AND (c = 3))", want: "`a` = 1 OR `b` = 2 AND `c` = 3"},
		{name: "a group before AND", declared: "(a = 1 OR b = 2) AND c = 3", stored: "((a = 1) OR (b = 2)) AND (c = 3)", want: "(`a` = 1 OR `b` = 2) AND `c` = 3"},
		{name: "OR before NOT and AND", declared: "a OR NOT b AND c", stored: "a OR ((NOT b) AND c)", want: "`a` OR NOT `b` AND `c`"},
		{name: "two IS NULL predicates", declared: "a IS NULL AND b IS NOT NULL", stored: "(a IS NULL) AND (b IS NOT NULL)", want: "`a` IS NULL AND `b` IS NOT NULL"},
		{name: "comparisons group to the left", declared: "a < b = c > 1", stored: "((a < b) = c) > 1", want: "`a` < `b` = `c` > 1"},
		{name: "a negation before multiplication", declared: "-a * 2", stored: "(-a) * 2", want: "-`a` * 2"},
		{name: "a negated group", declared: "-(1 + 2)", stored: "-(1 + 2)", want: "-(1 + 2)"},
		{name: "a negative operand", declared: "1 - -2", stored: "1 - -2", want: "1 - -2"},
		{name: "<> is !=", declared: "a <> b", stored: "a != b", want: "`a` != `b`"},
		{name: "== is =", declared: "a == b", stored: "a = b", want: "`a` = `b`"},
		{name: "a function keeps its case", declared: "plus(1, 2 * 3)", stored: "plus(1, 2 * 3)", want: "plus(1, 2 * 3)"},
		{name: "a double-quoted name", declared: `"a" + 1`, stored: "a + 1", want: "`a` + 1"},
		{name: "a backquoted name", declared: "`a` % 3 * 2", stored: "(a % 3) * 2", want: "`a` % 3 * 2"},
		{name: "a string", declared: "concat('x', 'y')", stored: "concat('x', 'y')", want: "concat('x', 'y')"},
		{name: "a decimal with a trailing zero", declared: "1.0 + 2", stored: "1. + 2", want: "1. + 2"},
		{name: "a decimal with trailing zeros", declared: "a * 1.50", stored: "a * 1.5", want: "`a` * 1.5"},
		{name: "a leading zero", declared: "010 * 2", stored: "10 * 2", want: "10 * 2"},
		{name: "a negative zero", declared: "-0 + a", stored: "0 + a", want: "0 + `a`"},
		{name: "a negated zero in parentheses", declared: "a - -(0)", stored: "a - -(0)", want: "`a` - -0"},
		{name: "a minus before a negative zero", declared: "- -0", stored: "-(0)", want: "-0"},
		{name: "a negative zero after a space", declared: "a - - 0", stored: "a - 0", want: "`a` - 0"},
		{name: "IS NOT NULL after a comparison", declared: "a = 1 IS NOT NULL", stored: "(a = 1) IS NOT NULL", want: "`a` = 1 IS NOT NULL"},
		{name: "IS NOT NULL before a comparison", declared: "a IS NOT NULL = b", stored: "(a IS NOT NULL) = b", want: "(`a` IS NOT NULL) = `b`"},
		{name: "NOT before IS NOT NULL", declared: "NOT a IS NOT NULL", stored: "NOT (a IS NOT NULL)", want: "NOT `a` IS NOT NULL"},
		{name: "IS NOT NULL after NOT and a comparison", declared: "NOT a = 1 IS NOT NULL", stored: "NOT ((a = 1) IS NOT NULL)", want: "NOT `a` = 1 IS NOT NULL"},
		{name: "a negated integer at the top of the Int64 range", declared: "-9223372036854775807", stored: "-9223372036854775807", want: "-9223372036854775807"},
		{name: "an integer above the Int64 range", declared: "18446744073709551615 + 1", stored: "18446744073709551615 + 1", want: "18446744073709551615 + 1"},
		{name: "BETWEEN", declared: "x BETWEEN 1 AND 3", stored: "(x >= 1) AND (x <= 3)", want: "`x` >= 1 AND `x` <= 3"},
		{name: "NOT BETWEEN", declared: "x NOT BETWEEN 1 AND 3", stored: "(x < 1) OR (x > 3)", want: "`x` < 1 OR `x` > 3"},
		{name: "BETWEEN before AND", declared: "x BETWEEN 1 AND 3 AND y", stored: "((x >= 1) AND (x <= 3)) AND y", want: "`x` >= 1 AND `x` <= 3 AND `y`"},
		{name: "BETWEEN before OR", declared: "x BETWEEN 1 AND 3 OR y", stored: "((x >= 1) AND (x <= 3)) OR y", want: "`x` >= 1 AND `x` <= 3 OR `y`"},
		{name: "NOT BETWEEN before AND", declared: "x NOT BETWEEN 1 AND 3 AND y", stored: "((x < 1) OR (x > 3)) AND y", want: "(`x` < 1 OR `x` > 3) AND `y`"},
		{name: "BETWEEN bounds that add and multiply", declared: "x BETWEEN 1 + 1 AND 3 * 2", stored: "(x >= (1 + 1)) AND (x <= (3 * 2))", want: "`x` >= 1 + 1 AND `x` <= 3 * 2"},
		{name: "BETWEEN after addition", declared: "x + 1 BETWEEN 1 AND 3", stored: "((x + 1) >= 1) AND ((x + 1) <= 3)", want: "`x` + 1 >= 1 AND `x` + 1 <= 3"},
		{name: "NOT before BETWEEN", declared: "NOT x BETWEEN 1 AND 3", stored: "NOT ((x >= 1) AND (x <= 3))", want: "NOT (`x` >= 1 AND `x` <= 3)"},
		{name: "IS NULL after BETWEEN", declared: "x BETWEEN 1 AND 3 IS NULL", stored: "((x >= 1) AND (x <= 3)) IS NULL", want: "(`x` >= 1 AND `x` <= 3) IS NULL"},
		{name: "a comparison in the upper bound", declared: "x BETWEEN 1 AND 3 = 1", stored: "(x >= 1) AND (x <= (3 = 1))", want: "`x` >= 1 AND `x` <= (3 = 1)"},
		{name: "a comparison in the lower bound", declared: "x BETWEEN a = 1 AND 3", stored: "(x >= (a = 1)) AND (x <= 3)", want: "`x` >= (`a` = 1) AND `x` <= 3"},
		{name: "a comparison before BETWEEN", declared: "a = x BETWEEN 1 AND 3", stored: "((a = x) >= 1) AND ((a = x) <= 3)", want: "`a` = `x` >= 1 AND `a` = `x` <= 3"},
		{name: "a negative bound", declared: "x BETWEEN -1 AND 3", stored: "(x >= -1) AND (x <= 3)", want: "`x` >= -1 AND `x` <= 3"},
		{name: "grouped bounds", declared: "x BETWEEN (1) AND (3)", stored: "(x >= (1)) AND (x <= (3))", want: "`x` >= 1 AND `x` <= 3"},
		{name: "IN and NOT IN after OR", declared: "a IN (1, 2) OR b NOT IN (3)", stored: "(a IN (1, 2)) OR (b NOT IN (3))", want: "`a` IN (1, 2) OR `b` NOT IN (3)"},
		{name: "LIKE and NOT LIKE after AND", declared: "s LIKE 'a%' AND s NOT LIKE 'b%'", stored: "(s LIKE 'a%') AND (s NOT LIKE 'b%')", want: "`s` LIKE 'a%' AND `s` NOT LIKE 'b%'"},
		{name: "IN of one value", declared: "a IN 1", stored: "a IN (1)", want: "`a` IN (1)"},
		{name: "IN of a sum", declared: "a IN 1 + 2", stored: "a IN (1 + 2)", want: "`a` IN (1 + 2)"},
		// ClickHouse 24.10 prints a IN (1 + 2) for this one.
		{name: "IN of a group and a sum", declared: "a IN (1) + 2", stored: "a IN ((1) + 2)", want: "`a` IN (1 + 2)"},
		{name: "IN after an addition", declared: "a + 1 NOT IN (2, 3)", stored: "(a + 1) NOT IN (2, 3)", want: "`a` + 1 NOT IN (2, 3)"},
		{name: "IN after a minus", declared: "-a IN (1)", stored: "(-a) IN (1)", want: "-`a` IN (1)"},
		{name: "IN beside a comparison", declared: "a IN (1, 2) = b IN (3)", stored: "((a IN (1, 2)) = b) IN (3)", want: "`a` IN (1, 2) = `b` IN (3)"},
		{name: "IN twice", declared: "a IN (1, 2) IN (1)", stored: "(a IN (1, 2)) IN (1)", want: "`a` IN (1, 2) IN (1)"},
		{name: "a comparison after NOT IN", declared: "a NOT IN (1) = 0", stored: "(a NOT IN (1)) = 0", want: "`a` NOT IN (1) = 0"},
		{name: "a comparison after LIKE", declared: "s LIKE 'a' = 1", stored: "(s LIKE 'a') = 1", want: "`s` LIKE 'a' = 1"},
		{name: "NOT before IN", declared: "NOT a IN (1)", stored: "NOT (a IN (1))", want: "NOT `a` IN (1)"},
		{name: "IN after IS NULL", declared: "a IS NULL IN (1)", stored: "(a IS NULL) IN (1)", want: "(`a` IS NULL) IN (1)"},
		{name: "LIKE of a call", declared: "s LIKE concat('a', '%')", stored: "s LIKE concat('a', '%')", want: "`s` LIKE concat('a', '%')"},
		{name: "an INTERVAL", declared: "toDateTime(v) + INTERVAL 1 DAY", stored: "toDateTime(v) + toIntervalDay(1)", want: "toDateTime(`v`) + toIntervalDay(1)"},
		{name: "an INTERVAL in lower case", declared: "d + interval 3 month", stored: "d + toIntervalMonth(3)", want: "`d` + toIntervalMonth(3)"},
		// ClickHouse 24.10 prints d + toIntervalHour(1 + 1) for this one.
		{name: "an INTERVAL amount in parentheses", declared: "d + INTERVAL (1 + 1) HOUR", stored: "d + toIntervalHour((1 + 1))", want: "`d` + toIntervalHour(1 + 1)"},
		{name: "an INTERVAL amount without parentheses", declared: "INTERVAL 1 + 1 DAY", stored: "toIntervalDay(1 + 1)", want: "toIntervalDay(1 + 1)"},
		{name: "an INTERVAL amount that is a comparison", declared: "INTERVAL a = 1 DAY", stored: "toIntervalDay(a = 1)", want: "toIntervalDay(`a` = 1)"},
		{name: "an INTERVAL of a column named like its unit", declared: "d + INTERVAL d D", stored: "d + toIntervalDay(d)", want: "`d` + toIntervalDay(`d`)"},
		{name: "an INTERVAL of a string", declared: "INTERVAL '1' DAY", stored: "toIntervalDay('1')", want: "toIntervalDay('1')"},
		{name: "an INTERVAL with its unit in the string", declared: "d + INTERVAL '2 days'", stored: "d + toIntervalDay(2)", want: "`d` + toIntervalDay(2)"},
		{name: "an INTERVAL string with spaces around", declared: "INTERVAL ' 3  hour '", stored: "toIntervalHour(3)", want: "toIntervalHour(3)"},
		{name: "an INTERVAL string with a short unit", declared: "INTERVAL '1 d'", stored: "toIntervalDay(1)", want: "toIntervalDay(1)"},
		{name: "an INTERVAL string with a negative fraction", declared: "INTERVAL '-1.5 day'", stored: "toIntervalDay(-1.5)", want: "toIntervalDay(-1.5)"},
		{name: "an INTERVAL string before another", declared: "d + INTERVAL '1 day' + INTERVAL '2 hour'", stored: "(d + toIntervalDay(1)) + toIntervalHour(2)", want: "`d` + toIntervalDay(1) + toIntervalHour(2)"},
		{name: "an INTERVAL string first", declared: "INTERVAL '1 day' + d", stored: "toIntervalDay(1) + d", want: "toIntervalDay(1) + `d`"},
		{name: "an INTERVAL string before a tighter operator", declared: "INTERVAL '2 day' * 3", stored: "toIntervalDay(2) * 3", want: "toIntervalDay(2) * 3"},
		{name: "an INTERVAL string amount with a zero fraction", declared: "INTERVAL '1.0 day'", stored: "toIntervalDay(1.)", want: "toIntervalDay(1.)"},
		{name: "an INTERVAL string amount with a trailing zero", declared: "INTERVAL '2.50 hour'", stored: "toIntervalHour(2.5)", want: "toIntervalHour(2.5)"},
		{name: "an INTERVAL string amount of minus zero", declared: "INTERVAL '-0 day'", stored: "toIntervalDay(0)", want: "toIntervalDay(0)"},
		{name: "an INTERVAL string amount of minus zero with a fraction", declared: "INTERVAL '-0.0 day'", stored: "toIntervalDay(-0.)", want: "toIntervalDay(-0.)"},
		{name: "an INTERVAL string amount of zero with a fraction", declared: "INTERVAL '0.0 day'", stored: "toIntervalDay(0.)", want: "toIntervalDay(0.)"},
		{name: "an INTERVAL string of two amounts with fractions", declared: "INTERVAL '1.0 day -2.50 hour'", stored: "(toIntervalDay(1.), toIntervalHour(-2.5))", want: "(toIntervalDay(1.), toIntervalHour(-2.5))"},
		{name: "a negative INTERVAL amount", declared: "INTERVAL -1 DAY", stored: "toIntervalDay(-1)", want: "toIntervalDay(-1)"},
		{name: "two INTERVALs added", declared: "d + INTERVAL 1 SECOND + INTERVAL 30 MINUTE", stored: "(d + toIntervalSecond(1)) + toIntervalMinute(30)", want: "`d` + toIntervalSecond(1) + toIntervalMinute(30)"},
		{name: "an INTERVAL written first", declared: "INTERVAL 1 DAY + d", stored: "toIntervalDay(1) + d", want: "toIntervalDay(1) + `d`"},
		{name: "an INTERVAL multiplied", declared: "INTERVAL 1 DAY * 2", stored: "toIntervalDay(1) * 2", want: "toIntervalDay(1) * 2"},
		{name: "an INTERVAL negated", declared: "-INTERVAL 1 DAY", stored: "-toIntervalDay(1)", want: "-toIntervalDay(1)"},
		{name: "IS NULL after an INTERVAL", declared: "INTERVAL 1 DAY IS NULL", stored: "toIntervalDay(1) IS NULL", want: "toIntervalDay(1) IS NULL"},
		// ClickHouse 26.11 keeps the parentheses of this one, and 24.10
		// prints d + toIntervalDay(1).
		{name: "a group around a sum with an INTERVAL", declared: "(d + toIntervalDay(1))", stored: "d + toIntervalDay(1)", want: "`d` + toIntervalDay(1)"},
		{name: "an array of strings", declared: "['a','b']", stored: "['a', 'b']", want: "['a', 'b']"},
		{name: "an array with spaces inside its brackets", declared: "[ 1 , 2 ]", stored: "[1, 2]", want: "[1, 2]"},
		{name: "an array of arrays", declared: "[[1,2],[3]]", stored: "[[1, 2], [3]]", want: "[[1, 2], [3]]"},
		{name: "an empty array", declared: "[ ]", stored: "[]", want: "[]"},
		{name: "an array of operations", declared: "[1+1, 2*3+1]", stored: "[1 + 1, (2 * 3) + 1]", want: "[1 + 1, 2 * 3 + 1]"},
		{name: "an array of decimals", declared: "[1.50, 010]", stored: "[1.5, 10]", want: "[1.5, 10]"},
		// ClickHouse 26.11 keeps array(1, 2) as written.
		{name: "a call of array", declared: "array(1, 2)", stored: "[1, 2]", want: "[1, 2]"},
		{name: "a call of array without arguments", declared: "array()", stored: "[]", want: "[]"},
		{name: "an array in a comparison", declared: "has(tags, 'a') AND tags = ['a', 'b']", stored: "has(tags, 'a') AND (tags = ['a', 'b'])", want: "has(`tags`, 'a') AND `tags` = ['a', 'b']"},
		// ClickHouse 24.10 prints a IN [1, 2] for both, and 26.11 keeps each
		// as written.
		{name: "IN of an array", declared: "a IN [1, 2]", stored: "a IN ([1, 2])", want: "`a` IN ([1, 2])"},
		// The stored spellings below are what system.columns reports on
		// ClickHouse 24.10 and 26.11 for a default declared that way.
		{name: "an element of an array literal", declared: "[1,2][1]", stored: "[1, 2][1]", want: "[1, 2][1]"},
		{name: "an element of a column", declared: "a[1]", stored: "a[1]", want: "`a`[1]"},
		{name: "an element before an addition", declared: "[1,2][1] + 1", stored: "([1, 2][1]) + 1", want: "[1, 2][1] + 1"},
		{name: "a negated element", declared: "-[1,2][1]", stored: "-([1, 2][1])", want: "-[1, 2][1]"},
		{name: "an element of an element", declared: "[[1,2],[3]][1][2]", stored: "([[1, 2], [3]][1])[2]", want: "[[1, 2], [3]][1][2]"},
		{name: "an element of a group", declared: "(a + b)[1]", stored: "(a + b)[1]", want: "(`a` + `b`)[1]"},
		{name: "an element of a call", declared: "array(1, 2)[2]", stored: "[1, 2][2]", want: "[1, 2][2]"},
		{name: "an operation as the index", declared: "a[1+1]", stored: "a[1 + 1]", want: "`a`[1 + 1]"},
		{name: "a tuple without spaces", declared: "(1,'x')", stored: "(1, 'x')", want: "(1, 'x')"},
		// ClickHouse 26.3 and 26.11 keep a call of tuple as written.
		{name: "a call of tuple", declared: "tuple(1, 'x')", stored: "(1, 'x')", want: "(1, 'x')"},
		{name: "a tuple of operations", declared: "(1+2, 3*4+1)", stored: "(1 + 2, (3 * 4) + 1)", want: "(1 + 2, 3 * 4 + 1)"},
		{name: "a tuple holding a tuple", declared: "((1,2),3)", stored: "((1, 2), 3)", want: "((1, 2), 3)"},
		{name: "a tuple holding a group", declared: "(1, (2))", stored: "(1, 2)", want: "(1, 2)"},
		{name: "a call of tuple holding a call of tuple", declared: "tuple(tuple(1, 2))", stored: "tuple((1, 2))", want: "tuple((1, 2))"},
		{name: "a group around a call of tuple", declared: "(tuple(1, 2))", stored: "(1, 2)", want: "(1, 2)"},
		{name: "a call of tuple with one argument", declared: "tuple( 1 )", stored: "tuple(1)", want: "tuple(1)"},
		{name: "the empty tuple", declared: "()", stored: "tuple()", want: "tuple()"},
		{name: "a group around the empty tuple", declared: "(())", stored: "tuple()", want: "tuple()"},
		// ClickHouse 24.10 reads NOT () as a call of not without arguments.
		{name: "NOT before a group around the empty tuple", declared: "NOT (())", stored: "NOT tuple()", want: "NOT tuple()"},
		{name: "an array of tuples", declared: "[(1,'x'), (2, 'y')]", stored: "[(1, 'x'), (2, 'y')]", want: "[(1, 'x'), (2, 'y')]"},
		{name: "tuples compared", declared: "tuple(1, 2) = (1,2)", stored: "(1, 2) = (1, 2)", want: "(1, 2) = (1, 2)"},
		{name: "a negated tuple", declared: "- (1, 2)", stored: "-(1, 2)", want: "-(1, 2)"},
		// ClickHouse 26.3 and 26.11 keep a IN tuple(1, 2) as written.
		{name: "IN of a call of tuple", declared: "a IN tuple(1, 2)", stored: "a IN (1, 2)", want: "`a` IN (1, 2)"},
		{name: "IN of a group around a call of tuple", declared: "a IN (tuple(1, 2))", stored: "a IN (1, 2)", want: "`a` IN (1, 2)"},
		{name: "IN of the empty tuple", declared: "a IN ()", stored: "a IN tuple()", want: "`a` IN (tuple())"},
		{name: "a tuple IN a list of tuples", declared: "(a,b) IN ((1,2),(3,4))", stored: "(a, b) IN ((1, 2), (3, 4))", want: "(`a`, `b`) IN ((1, 2), (3, 4))"},
		{name: "an INTERVAL string of two amounts", declared: "INTERVAL '1 day 2 hour'", stored: "(toIntervalDay(1), toIntervalHour(2))", want: "(toIntervalDay(1), toIntervalHour(2))"},
		{name: "an INTERVAL string of two amounts with spaces around", declared: "d + INTERVAL ' 1  day   2 hours '", stored: "d + (toIntervalDay(1), toIntervalHour(2))", want: "`d` + (toIntervalDay(1), toIntervalHour(2))"},
		{name: "an INTERVAL string of two short units", declared: "INTERVAL '1 d 2 h'", stored: "(toIntervalDay(1), toIntervalHour(2))", want: "(toIntervalDay(1), toIntervalHour(2))"},
		{name: "an INTERVAL string with a negative second amount", declared: "INTERVAL '1 day -2 hour'", stored: "(toIntervalDay(1), toIntervalHour(-2))", want: "(toIntervalDay(1), toIntervalHour(-2))"},
		{name: "an INTERVAL string of one unit twice", declared: "INTERVAL '1 day 1 day'", stored: "(toIntervalDay(1), toIntervalDay(1))", want: "(toIntervalDay(1), toIntervalDay(1))"},
		{name: "an INTERVAL string of three amounts", declared: "INTERVAL '1 day 2 hour 3 minute'", stored: "(toIntervalDay(1), toIntervalHour(2), toIntervalMinute(3))", want: "(toIntervalDay(1), toIntervalHour(2), toIntervalMinute(3))"},
		// ClickHouse 26.11 keeps the parentheses of this one.
		{name: "a group around an INTERVAL string of two amounts", declared: "(INTERVAL '1 day 2 hour')", stored: "(toIntervalDay(1), toIntervalHour(2))", want: "(toIntervalDay(1), toIntervalHour(2))"},
		// ClickHouse 24.10, 26.3 and 26.11 store a cast written with AS or
		// :: as CAST(x, 'T'), the type as they print it, and a call of cast
		// in any case as CAST.
		{name: "a cast written with ::", declared: "a::Int32", stored: "CAST(a, 'Int32')", want: "CAST(`a`, 'Int32')"},
		{name: "a cast written with AS", declared: "CAST(a AS Decimal(10,2))", stored: "CAST(a, 'Decimal(10, 2)')", want: "CAST(`a`, 'Decimal(10, 2)')"},
		{name: "a cast in lower case with spaces in its type", declared: "cast(a AS Nullable( Int32 ))", stored: "CAST(a, 'Nullable(Int32)')", want: "CAST(`a`, 'Nullable(Int32)')"},
		{name: "a cast to a nested type", declared: "a::LowCardinality(Nullable(String))", stored: "CAST(a, 'LowCardinality(Nullable(String))')", want: "CAST(`a`, 'LowCardinality(Nullable(String))')"},
		{name: "a cast to a type with a string argument", declared: "CAST(a AS DateTime64(3,'UTC'))", stored: `CAST(a, 'DateTime64(3, \'UTC\')')`, want: "CAST(`a`, 'DateTime64(3, ''UTC'')')"},
		{name: "a cast to an enum", declared: "CAST(a AS Enum8('x'=1,'y'=-2))", stored: `CAST(a, 'Enum8(\'x\' = 1, \'y\' = -2)')`, want: "CAST(`a`, 'Enum8(''x'' = 1, ''y'' = -2)')"},
		{name: "a cast to a tuple of named elements", declared: "CAST(a AS Tuple(x Int32,y String))", stored: "CAST(a, 'Tuple(x Int32, y String)')", want: "CAST(`a`, 'Tuple(x Int32, y String)')"},
		{name: "a cast to a map", declared: "CAST(a AS Map(String,Array(Int32)))", stored: "CAST(a, 'Map(String, Array(Int32))')", want: "CAST(`a`, 'Map(String, Array(Int32))')"},
		{name: "a cast of an operation", declared: "CAST(a + 1 AS Int32)", stored: "CAST(a + 1, 'Int32')", want: "CAST(`a` + 1, 'Int32')"},
		// They store a type name of several words in upper case wherever a
		// type stands, keep a name of one word as written, and read the first
		// of two names or more in a tuple argument as the element's name.
		{name: "a cast to a type of two words", declared: "CAST(a AS Double Precision)", stored: "CAST(a, 'DOUBLE PRECISION')", want: "CAST(`a`, 'DOUBLE PRECISION')"},
		{name: "a cast to a type of two words in lower case", declared: "CAST(a AS int unsigned)", stored: "CAST(a, 'INT UNSIGNED')", want: "CAST(`a`, 'INT UNSIGNED')"},
		{name: "a cast to a type of three words with an argument", declared: "CAST(a AS national char varying(10))", stored: "CAST(a, 'NATIONAL CHAR VARYING(10)')", want: "CAST(`a`, 'NATIONAL CHAR VARYING(10)')"},
		{name: "a type of two words inside other types", declared: "a::LowCardinality(Nullable(char varying))", stored: "CAST(a, 'LowCardinality(Nullable(CHAR VARYING))')", want: "CAST(`a`, 'LowCardinality(Nullable(CHAR VARYING))')"},
		{name: "a type of two words cast with ::", declared: "d::double precision + 1", stored: "CAST(d, 'DOUBLE PRECISION') + 1", want: "CAST(`d`, 'DOUBLE PRECISION') + 1"},
		{name: "a type of two words with an argument cast with ::", declared: "s::char varying(10)", stored: "CAST(s, 'CHAR VARYING(10)')", want: "CAST(`s`, 'CHAR VARYING(10)')"},
		{name: "a type of three words cast with ::", declared: "s::national char varying", stored: "CAST(s, 'NATIONAL CHAR VARYING')", want: "CAST(`s`, 'NATIONAL CHAR VARYING')"},
		{name: "a type of four words cast with ::", declared: "s::national character large object", stored: "CAST(s, 'NATIONAL CHARACTER LARGE OBJECT')", want: "CAST(`s`, 'NATIONAL CHARACTER LARGE OBJECT')"},
		{name: "a type of two words that begins a longer name cast with ::", declared: "s::national char", stored: "CAST(s, 'NATIONAL CHAR')", want: "CAST(`s`, 'NATIONAL CHAR')"},
		{name: "a type of two words as a map value", declared: "CAST(a AS Map(String, double precision))", stored: "CAST(a, 'Map(String, DOUBLE PRECISION)')", want: "CAST(`a`, 'Map(String, DOUBLE PRECISION)')"},
		{name: "types of two words in tuple elements", declared: "CAST(a AS Tuple(x Double Precision, y int unsigned))", stored: "CAST(a, 'Tuple(x DOUBLE PRECISION, y INT UNSIGNED)')", want: "CAST(`a`, 'Tuple(x DOUBLE PRECISION, y INT UNSIGNED)')"},
		{name: "a tuple element named as the type begins", declared: "CAST(a AS Tuple(double double precision))", stored: "CAST(a, 'Tuple(double DOUBLE PRECISION)')", want: "CAST(`a`, 'Tuple(double DOUBLE PRECISION)')"},
		{name: "a tuple element of two words is a name and a type", declared: "CAST(a AS Tuple(int unsigned))", stored: "CAST(a, 'Tuple(int unsigned)')", want: "CAST(`a`, 'Tuple(int unsigned)')"},
		{name: "a type of two words in a tuple in an array", declared: "CAST(a AS Array(Tuple(n bigint unsigned)))", stored: "CAST(a, 'Array(Tuple(n BIGINT UNSIGNED))')", want: "CAST(`a`, 'Array(Tuple(n BIGINT UNSIGNED))')"},
		{name: "a type of two words after a tuple in a variant", declared: "CAST(a AS Variant(Tuple(t UInt8), int unsigned))", stored: "CAST(a, 'Variant(Tuple(t UInt8), INT UNSIGNED)')", want: "CAST(`a`, 'Variant(Tuple(t UInt8), INT UNSIGNED)')"},
		{name: "a type of two words whose first word is quoted", declared: "CAST(a AS `double` precision)", stored: "CAST(a, 'DOUBLE PRECISION')", want: "CAST(`a`, 'DOUBLE PRECISION')"},
		{name: "a type of two words whose first word is double-quoted", declared: `CAST(a AS "int" unsigned)`, stored: "CAST(a, 'INT UNSIGNED')", want: "CAST(`a`, 'INT UNSIGNED')"},
		{name: "a tuple element whose type opens with a quoted word", declared: "CAST(a AS Tuple(x `int` unsigned))", stored: "CAST(a, 'Tuple(x INT UNSIGNED)')", want: "CAST(`a`, 'Tuple(x INT UNSIGNED)')"},
		{name: "a type of one word keeps its case", declared: "CAST(a AS int)", stored: "CAST(a, 'int')", want: "CAST(`a`, 'int')"},
		{name: "a quoted tuple element name", declared: `CAST(a AS Tuple("x" UInt8))`, stored: "CAST(a, 'Tuple(x UInt8)')", want: "CAST(`a`, 'Tuple(x UInt8)')"},
		{name: "a tuple element name that needs quotes", declared: "CAST(a AS Tuple(`my x` UInt8))", stored: "CAST(a, 'Tuple(`my x` UInt8)')", want: "CAST(`a`, 'Tuple(`my x` UInt8)')"},
		{name: "a tuple element name that opens with a digit", declared: `CAST(a AS Tuple("1x" UInt8))`, stored: "CAST(a, 'Tuple(`1x` UInt8)')", want: "CAST(`a`, 'Tuple(`1x` UInt8)')"},
		// 26.11 quotes a tuple element name that is a keyword, and 24.10
		// writes it bare.
		{name: "a keyword tuple element name as 26.11 stores it", declared: `CAST(a AS Tuple("select" UInt8))`, stored: "CAST(a, 'Tuple(`select` UInt8)')", want: "CAST(`a`, 'Tuple(select UInt8)')"},
		{name: "a keyword tuple element name as 24.10 stores it", declared: `CAST(a AS Tuple("select" UInt8))`, stored: "CAST(a, 'Tuple(select UInt8)')", want: "CAST(`a`, 'Tuple(select UInt8)')"},
		// A type written in the string of CAST(x, 'T') is stored as written.
		{name: "a type of two words in the string of a cast", declared: "CAST(a, 'double precision')", stored: "CAST(a, 'double precision')", want: "CAST(`a`, 'DOUBLE PRECISION')"},
		{name: "a type of two words after AS against one in a string", declared: "CAST(a AS double precision)", stored: "CAST(a, 'DOUBLE PRECISION')", want: "CAST(`a`, 'DOUBLE PRECISION')"},
		{name: "a string that names no type", declared: "CAST(a, 'x!')", stored: "CAST(a, 'x!')", want: "CAST(`a`, 'x!')"},
		{name: "a call of cast in lower case", declared: "cast(a, 'Int32')", stored: "CAST(a, 'Int32')", want: "CAST(`a`, 'Int32')"},
		{name: "two casts written with ::", declared: "a::Int32::Int64", stored: "CAST(CAST(a, 'Int32'), 'Int64')", want: "CAST(CAST(`a`, 'Int32'), 'Int64')"},
		{name: "a number cast with ::", declared: "010::Int32", stored: "CAST('010', 'Int32')", want: "CAST('010', 'Int32')"},
		{name: "a decimal cast with ::", declared: "1.50::Decimal(10,2)", stored: "CAST('1.50', 'Decimal(10, 2)')", want: "CAST('1.50', 'Decimal(10, 2)')"},
		{name: "a string cast with ::", declared: "'x'::String", stored: "CAST('x', 'String')", want: "CAST('x', 'String')"},
		{name: "a call cast with ::", declared: "toDate(0)::Date", stored: "CAST(toDate(0), 'Date')", want: "CAST(toDate(0), 'Date')"},
		{name: "NULL cast with ::", declared: "NULL::Nullable(Int8)", stored: "CAST(NULL, 'Nullable(Int8)')", want: "CAST(NULL, 'Nullable(Int8)')"},
		{name: "an element cast with ::", declared: "a[1]::Int8", stored: "CAST(a[1], 'Int8')", want: "CAST(`a`[1], 'Int8')"},
		{name: "a negated name cast with ::", declared: "-a::Int32", stored: "-CAST(a, 'Int32')", want: "-CAST(`a`, 'Int32')"},
		{name: "a cast before an addition", declared: "a::Int32 + 1", stored: "CAST(a, 'Int32') + 1", want: "CAST(`a`, 'Int32') + 1"},
		// They store CASE WHEN as multiIf and CASE x WHEN as
		// caseWithExpression, each ending with NULL where CASE has no ELSE.
		{name: "CASE without ELSE", declared: "CASE WHEN a THEN 1 WHEN b THEN 2 END", stored: "multiIf(a, 1, b, 2, NULL)", want: "multiIf(`a`, 1, `b`, 2, NULL)"},
		{name: "CASE with ELSE in lower case", declared: "case when a > 0 then 1 else 0 end", stored: "multiIf(a > 0, 1, 0)", want: "multiIf(`a` > 0, 1, 0)"},
		{name: "CASE of an operand", declared: "CASE a WHEN 1 THEN 2 ELSE 3 END", stored: "caseWithExpression(a, 1, 2, 3)", want: "caseWithExpression(`a`, 1, 2, 3)"},
		{name: "CASE of an operand without ELSE", declared: "CASE a + 1 WHEN 1 THEN 2 END", stored: "caseWithExpression(a + 1, 1, 2, NULL)", want: "caseWithExpression(`a` + 1, 1, 2, NULL)"},
		{name: "a negated CASE", declared: "-CASE WHEN a THEN 1 END", stored: "-multiIf(a, 1, NULL)", want: "-multiIf(`a`, 1, NULL)"},
		{name: "a CASE cast with ::", declared: "CASE WHEN a THEN 1 END::Int8", stored: "CAST(multiIf(a, 1, NULL), 'Int8')", want: "CAST(multiIf(`a`, 1, NULL), 'Int8')"},
		// ClickHouse 24.10, 25.8, 26.3 and 26.11 store a negation of CASE and
		// of INTERVAL as negate over the call, and a :: after an INTERVAL as
		// a cast of the call.
		{name: "a negated CASE before an addition", declared: "-CASE WHEN a > 0 THEN 1 ELSE 0 END + 1", stored: "(-multiIf(a > 0, 1, 0)) + 1", want: "-multiIf(`a` > 0, 1, 0) + 1"},
		{name: "a negated CASE before a multiplication", declared: "- CASE WHEN a > 0 THEN 1 ELSE 0 END * 2", stored: "(-multiIf(a > 0, 1, 0)) * 2", want: "-multiIf(`a` > 0, 1, 0) * 2"},
		{name: "a negated CASE of an operand", declared: "-case a when 1 then 2 else 3 end", stored: "-caseWithExpression(a, 1, 2, 3)", want: "-caseWithExpression(`a`, 1, 2, 3)"},
		{name: "a negated CASE cast with ::", declared: "-CASE WHEN a > 0 THEN 1 ELSE 0 END::Int64", stored: "-CAST(multiIf(a > 0, 1, 0), 'Int64')", want: "-CAST(multiIf(`a` > 0, 1, 0), 'Int64')"},
		{name: "a negated INTERVAL before an addition", declared: "-INTERVAL 1 DAY + d", stored: "(-toIntervalDay(1)) + d", want: "-toIntervalDay(1) + `d`"},
		{name: "a negated INTERVAL string before an addition", declared: "-INTERVAL '1 day' + d", stored: "(-toIntervalDay(1)) + d", want: "-toIntervalDay(1) + `d`"},
		{name: "an INTERVAL cast with ::", declared: "INTERVAL 1 DAY::IntervalDay", stored: "CAST(toIntervalDay(1), 'IntervalDay')", want: "CAST(toIntervalDay(1), 'IntervalDay')"},
		{name: "an INTERVAL cast to String with ::", declared: "INTERVAL 1 DAY::String", stored: "CAST(toIntervalDay(1), 'String')", want: "CAST(toIntervalDay(1), 'String')"},
		{name: "an INTERVAL string cast with ::", declared: "INTERVAL '1 day'::IntervalDay", stored: "CAST(toIntervalDay(1), 'IntervalDay')", want: "CAST(toIntervalDay(1), 'IntervalDay')"},
		{name: "an INTERVAL string of two amounts cast with ::", declared: "INTERVAL '1 day 2 hour'::String", stored: "CAST((toIntervalDay(1), toIntervalHour(2)), 'String')", want: "CAST((toIntervalDay(1), toIntervalHour(2)), 'String')"},
		{name: "an INTERVAL cast with :: after an addition", declared: "d + INTERVAL 1 DAY::IntervalDay", stored: "d + CAST(toIntervalDay(1), 'IntervalDay')", want: "`d` + CAST(toIntervalDay(1), 'IntervalDay')"},
		{name: "a negated INTERVAL cast with ::", declared: "-INTERVAL 1 DAY::IntervalDay", stored: "-CAST(toIntervalDay(1), 'IntervalDay')", want: "-CAST(toIntervalDay(1), 'IntervalDay')"},
		{name: "an INTERVAL amount cast with ::", declared: "INTERVAL 1::UInt8 DAY + d", stored: "toIntervalDay(CAST('1', 'UInt8')) + d", want: "toIntervalDay(CAST('1', 'UInt8')) + `d`"},
		{name: "an INTERVAL amount of a name cast with ::", declared: "d + INTERVAL a::UInt8 DAY", stored: "d + toIntervalDay(CAST(a, 'UInt8'))", want: "`d` + toIntervalDay(CAST(`a`, 'UInt8'))"},
		// The same lines drop a unary plus. A number right after one stays
		// the number in a cast, and a minus right after one is negate.
		{name: "a unary plus before a name", declared: "+a", stored: "a", want: "`a`"},
		{name: "a unary plus before a call", declared: "+abs(a)", stored: "abs(a)", want: "abs(`a`)"},
		{name: "a unary plus before a group", declared: "+(a + 1)", stored: "(a + 1)", want: "`a` + 1"},
		{name: "a unary plus before a multiplication", declared: "+a * 2", stored: "a * 2", want: "`a` * 2"},
		{name: "a unary plus after an addition", declared: "1 + +2", stored: "1 + 2", want: "1 + 2"},
		{name: "two unary pluses", declared: "+ +a", stored: "a", want: "`a`"},
		{name: "a negated unary plus", declared: "-+a", stored: "-a", want: "-`a`"},
		{name: "a unary plus before a string", declared: "+'x'", stored: "'x'", want: "'x'"},
		{name: "a unary plus before NULL", declared: "+NULL", stored: "NULL", want: "NULL"},
		{name: "a unary plus before an array", declared: "+[1]", stored: "[1]", want: "[1]"},
		{name: "a unary plus before a decimal", declared: "+1.50", stored: "1.5", want: "1.5"},
		{name: "a unary plus before a negative number", declared: "+-1", stored: "-(1)", want: "-1"},
		{name: "a negated unary plus before zero", declared: "-+0", stored: "-(0)", want: "-0"},
		{name: "a negation between two minuses and a plus", declared: "-+-a", stored: "-(-a)", want: "--`a`"},
		{name: "a unary plus before a number cast with ::", declared: "+010::Int32", stored: "CAST(10, 'Int32')", want: "CAST(10, 'Int32')"},
		{name: "a unary plus before a decimal cast with ::", declared: "+1.50::Float64", stored: "CAST(1.5, 'Float64')", want: "CAST(1.5, 'Float64')"},
		{name: "a unary plus before a string cast with ::", declared: "+'1'::Int32", stored: "CAST('1', 'Int32')", want: "CAST('1', 'Int32')"},
		{name: "a negated unary plus before a number cast with ::", declared: "- +1::Int32", stored: "-CAST(1, 'Int32')", want: "-CAST(1, 'Int32')"},
		{name: "a unary plus before a negative number cast with ::", declared: "+-1::Int32", stored: "-CAST('1', 'Int32')", want: "-CAST('1', 'Int32')"},
		{name: "a unary plus before a name cast with ::", declared: "+a::Int64", stored: "CAST(a, 'Int64')", want: "CAST(`a`, 'Int64')"},
		{name: "a unary plus before CASE", declared: "+CASE WHEN a > 0 THEN 1 ELSE 0 END * 2", stored: "multiIf(a > 0, 1, 0) * 2", want: "multiIf(`a` > 0, 1, 0) * 2"},
		{name: "a unary plus before INTERVAL", declared: "+INTERVAL 1 DAY + d", stored: "toIntervalDay(1) + d", want: "toIntervalDay(1) + `d`"},
		{name: "a unary plus before an INTERVAL cast with ::", declared: "+INTERVAL 1 DAY::IntervalDay + d", stored: "CAST(toIntervalDay(1), 'IntervalDay') + d", want: "CAST(toIntervalDay(1), 'IntervalDay') + `d`"},
		// <=> binds with the comparisons, and IS NOT DISTINCT FROM, stored
		// as <=>, binds with IS DISTINCT FROM between IS NULL and BETWEEN.
		{name: "IS NOT DISTINCT FROM", declared: "a IS NOT DISTINCT FROM b", stored: "a <=> b", want: "`a` <=> `b`"},
		{name: "IS DISTINCT FROM", declared: "a is distinct from b", stored: "a IS DISTINCT FROM b", want: "`a` IS DISTINCT FROM `b`"},
		{name: "<=> after an addition", declared: "a <=> b + 1", stored: "a <=> (b + 1)", want: "`a` <=> `b` + 1"},
		{name: "NOT before <=>", declared: "NOT a <=> b", stored: "NOT (a <=> b)", want: "NOT `a` <=> `b`"},
		{name: "<=> after a comparison", declared: "a = b <=> c", stored: "(a = b) <=> c", want: "`a` = `b` <=> `c`"},
		{name: "<=> after IN", declared: "a IN (1, 2) <=> b", stored: "(a IN (1, 2)) <=> b", want: "`a` IN (1, 2) <=> `b`"},
		{name: "IS NULL after <=>", declared: "(a <=> b) IS NULL", stored: "(a <=> b) IS NULL", want: "`a` <=> `b` IS NULL"},
		{name: "IS NOT DISTINCT FROM before a comparison", declared: "a IS NOT DISTINCT FROM b = c", stored: "a <=> (b = c)", want: "`a` <=> (`b` = `c`)"},
		{name: "IS DISTINCT FROM before BETWEEN", declared: "a IS DISTINCT FROM b BETWEEN 1 AND 2", stored: "a IS DISTINCT FROM ((b >= 1) AND (b <= 2))", want: "`a` IS DISTINCT FROM (`b` >= 1 AND `b` <= 2)"},
		{name: "IS NULL after IS DISTINCT FROM", declared: "a IS DISTINCT FROM b IS NULL", stored: "(a IS DISTINCT FROM b) IS NULL", want: "`a` IS DISTINCT FROM `b` IS NULL"},
		{name: "NOT before IS DISTINCT FROM", declared: "NOT a IS DISTINCT FROM b", stored: "NOT (a IS DISTINCT FROM b)", want: "NOT `a` IS DISTINCT FROM `b`"},
		{name: "AND after IS DISTINCT FROM", declared: "a IS DISTINCT FROM b AND c", stored: "(a IS DISTINCT FROM b) AND c", want: "`a` IS DISTINCT FROM `b` AND `c`"},
		{name: "IS DISTINCT FROM twice", declared: "a IS DISTINCT FROM b IS DISTINCT FROM c", stored: "(a IS DISTINCT FROM b) IS DISTINCT FROM c", want: "`a` IS DISTINCT FROM `b` IS DISTINCT FROM `c`"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			declared, declaredRead := precedence.Canonical(test.declared, precedence.ClickHouseOperators, clickHouseLexing)
			stored, storedRead := precedence.Canonical(test.stored, precedence.ClickHouseOperators, clickHouseLexing)

			c.Assert(declaredRead, qt.IsTrue)
			c.Assert(storedRead, qt.IsTrue)
			c.Assert(declared, qt.Equals, test.want)
			c.Assert(stored, qt.Equals, test.want)
		})
	}
}

// TestCanonical_ClickHouse_IntervalUnits pins the call each unit word of an
// INTERVAL reads as, in any case. Each is what formatQuerySingleLine prints for
// INTERVAL 1 and the word on ClickHouse 24.10 and 26.11.
func TestCanonical_ClickHouse_IntervalUnits(t *testing.T) {
	tests := []struct {
		word string
		want string
	}{
		{word: "NANOSECOND", want: "toIntervalNanosecond(1)"},
		{word: "nanoseconds", want: "toIntervalNanosecond(1)"},
		{word: "SQL_TSI_NANOSECOND", want: "toIntervalNanosecond(1)"},
		{word: "NS", want: "toIntervalNanosecond(1)"},
		{word: "MICROSECOND", want: "toIntervalMicrosecond(1)"},
		{word: "MICROSECONDS", want: "toIntervalMicrosecond(1)"},
		{word: "SQL_TSI_MICROSECOND", want: "toIntervalMicrosecond(1)"},
		{word: "MILLISECOND", want: "toIntervalMillisecond(1)"},
		{word: "MILLISECONDS", want: "toIntervalMillisecond(1)"},
		{word: "SQL_TSI_MILLISECOND", want: "toIntervalMillisecond(1)"},
		{word: "ms", want: "toIntervalMillisecond(1)"},
		{word: "Second", want: "toIntervalSecond(1)"},
		{word: "SECONDS", want: "toIntervalSecond(1)"},
		{word: "SQL_TSI_SECOND", want: "toIntervalSecond(1)"},
		{word: "SS", want: "toIntervalSecond(1)"},
		{word: "S", want: "toIntervalSecond(1)"},
		{word: "MINUTE", want: "toIntervalMinute(1)"},
		{word: "MINUTES", want: "toIntervalMinute(1)"},
		{word: "SQL_TSI_MINUTE", want: "toIntervalMinute(1)"},
		{word: "MI", want: "toIntervalMinute(1)"},
		{word: "N", want: "toIntervalMinute(1)"},
		{word: "HOUR", want: "toIntervalHour(1)"},
		{word: "HOURS", want: "toIntervalHour(1)"},
		{word: "SQL_TSI_HOUR", want: "toIntervalHour(1)"},
		{word: "HH", want: "toIntervalHour(1)"},
		{word: "H", want: "toIntervalHour(1)"},
		{word: "day", want: "toIntervalDay(1)"},
		{word: "DAYS", want: "toIntervalDay(1)"},
		{word: "SQL_TSI_DAY", want: "toIntervalDay(1)"},
		{word: "DD", want: "toIntervalDay(1)"},
		{word: "D", want: "toIntervalDay(1)"},
		{word: "WEEK", want: "toIntervalWeek(1)"},
		{word: "WEEKS", want: "toIntervalWeek(1)"},
		{word: "SQL_TSI_WEEK", want: "toIntervalWeek(1)"},
		{word: "WK", want: "toIntervalWeek(1)"},
		{word: "WW", want: "toIntervalWeek(1)"},
		{word: "MONTH", want: "toIntervalMonth(1)"},
		{word: "MONTHS", want: "toIntervalMonth(1)"},
		{word: "SQL_TSI_MONTH", want: "toIntervalMonth(1)"},
		{word: "MM", want: "toIntervalMonth(1)"},
		{word: "M", want: "toIntervalMonth(1)"},
		{word: "QUARTER", want: "toIntervalQuarter(1)"},
		{word: "QUARTERS", want: "toIntervalQuarter(1)"},
		{word: "SQL_TSI_QUARTER", want: "toIntervalQuarter(1)"},
		{word: "QQ", want: "toIntervalQuarter(1)"},
		{word: "Q", want: "toIntervalQuarter(1)"},
		{word: "YEAR", want: "toIntervalYear(1)"},
		{word: "YEARS", want: "toIntervalYear(1)"},
		{word: "SQL_TSI_YEAR", want: "toIntervalYear(1)"},
		{word: "YYYY", want: "toIntervalYear(1)"},
		{word: "YY", want: "toIntervalYear(1)"},
	}

	for _, test := range tests {
		t.Run(test.word, func(t *testing.T) {
			c := qt.New(t)

			got, read := precedence.Canonical("INTERVAL 1 "+test.word, precedence.ClickHouseOperators, clickHouseLexing)

			c.Assert(read, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestCanonical_ClickHouse_DistinctExpressions pins pairs of expressions that
// ClickHouse evaluates differently, which must keep different keys.
func TestCanonical_ClickHouse_DistinctExpressions(t *testing.T) {
	tests := []struct {
		name  string
		left  string
		right string
	}{
		{name: "a group around the addition", left: "(1 + 2) * 3", right: "1 + 2 * 3"},
		{name: "a right-hand subtraction", left: "a - (b - c)", right: "a - b - c"},
		{name: "NOT around AND", left: "NOT (a AND b)", right: "NOT a AND b"},
		{name: "IS NULL around NOT", left: "(NOT a) IS NULL", right: "NOT a IS NULL"},
		{name: "IS NULL and IS NOT NULL", left: "a IS NULL", right: "a IS NOT NULL"},
		{name: "a group around OR", left: "(a OR b) AND c", right: "a OR b AND c"},
		{name: "function names in two cases", left: "myFunc(1)", right: "myfunc(1)"},
		{name: "names in two cases", left: "a + 1", right: "A + 1"},
		{name: "a name and a string", left: `"a"`, right: "'a'"},
		{name: "a negated sum", left: "-(1 + 2)", right: "-1 + 2"},
		{name: "a decimal and its tenth", left: "1.5", right: "1.05"},
		{name: "a negative float zero", left: "-0.0 + a", right: "0 + a"},
		// -(0) is negate(0), an Int16, so adding it to the largest UInt64
		// but one gives the Int64 -2, where 0 is a UInt8 and the sum stays
		// 18446744073709551614.
		{name: "a negated zero in parentheses", left: "-(0) + 18446744073709551614", right: "0 + 18446744073709551614"},
		{name: "a minus before a negative zero", left: "- -0 + a", right: "-0 + a"},
		// A unary plus keeps the minus after it from folding into the zero,
		// and keeps a number cast with :: a number.
		{name: "a unary plus before a negative zero", left: "+-0 + a", right: "-0 + a"},
		{name: "a number cast with :: after a unary plus", left: "+1::Int32", right: "1::Int32"},
		{name: "a number cast with :: after a unary plus and after an addition", left: "+1::Int32", right: "0 + 1::Int32"},
		{name: "BETWEEN and NOT BETWEEN", left: "x BETWEEN 1 AND 3", right: "x NOT BETWEEN 1 AND 3"},
		{name: "an AND inside the upper bound", left: "x BETWEEN 1 AND (3 AND y)", right: "x BETWEEN 1 AND 3 AND y"},
		{name: "IN and NOT IN", left: "a IN (1, 2)", right: "a NOT IN (1, 2)"},
		{name: "LIKE and NOT LIKE", left: "s LIKE 'a'", right: "s NOT LIKE 'a'"},
		{name: "a list and a sum", left: "a IN (1, 2)", right: "a IN (1 + 2)"},
		{name: "a comparison inside IN", left: "a IN (1 = 1)", right: "a IN 1 = 1"},
		{name: "a group around IN after a comparison", left: "a = (b IN (1))", right: "a = b IN (1)"},
		{name: "IN around NOT", left: "(NOT a) IN (1)", right: "NOT a IN (1)"},
		{name: "INTERVALs of two units", left: "d + INTERVAL 1 DAY", right: "d + INTERVAL 1 HOUR"},
		{name: "INTERVALs of two amounts", left: "d + INTERVAL 1 DAY", right: "d + INTERVAL 2 DAY"},
		{name: "an INTERVAL added and subtracted", left: "d + INTERVAL 1 DAY", right: "d - INTERVAL 1 DAY"},
		{name: "an INTERVAL and the call of another unit", left: "INTERVAL 1 MONTH", right: "toIntervalMinute(1)"},
		{name: "arrays in two orders", left: "[1, 2]", right: "[2, 1]"},
		{name: "an array and a group", left: "[1]", right: "(1)"},
		{name: "an array inside an array", left: "[[1, 2]]", right: "[1, 2]"},
		{name: "an array and a call of tuple", left: "array(1, 2)", right: "tuple(1, 2)"},
		{name: "a call of array and of another function", left: "array(1, 2)", right: "arrayOf(1, 2)"},
		{name: "an element and an array", left: "[1, 2][1]", right: "[1, 2]"},
		{name: "two indexes", left: "a[1]", right: "a[2]"},
		{name: "an element of a sum and a sum with an element", left: "(a + b)[1]", right: "a + b[1]"},
		{name: "a negated element and an element of a negation", left: "-[1, 2][1]", right: "(-[1, 2])[1]"},
		{name: "tuples in two orders", left: "(1, 2)", right: "(2, 1)"},
		{name: "a tuple and an array", left: "(1, 2)", right: "[1, 2]"},
		{name: "a tuple holding the pair and the pair", left: "tuple((1, 2))", right: "(1, 2)"},
		{name: "a call of tuple with one argument and its argument", left: "tuple(1)", right: "(1)"},
		{name: "the empty tuple and the empty array", left: "()", right: "[]"},
		{name: "a call of tuple and of a function spelled in another case", left: "tuple(1, 2)", right: "Tuple(1, 2)"},
		{name: "IN of a list and of a tuple holding it", left: "a IN (1, 2)", right: "a IN tuple((1, 2))"},
		{name: "INTERVAL strings in two orders", left: "INTERVAL '1 day 2 hour'", right: "INTERVAL '2 hour 1 day'"},
		{name: "an INTERVAL string of one amount and of it twice", left: "INTERVAL '1 day'", right: "INTERVAL '1 day 1 day'"},
		{name: "an INTERVAL string of two amounts and their sum", left: "INTERVAL '1 day 2 hour'", right: "INTERVAL 1 DAY + INTERVAL 2 HOUR"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			left, leftRead := precedence.Canonical(test.left, precedence.ClickHouseOperators, clickHouseLexing)
			right, rightRead := precedence.Canonical(test.right, precedence.ClickHouseOperators, clickHouseLexing)

			c.Assert(leftRead, qt.IsTrue)
			c.Assert(rightRead, qt.IsTrue)
			c.Assert(left, qt.Not(qt.Equals), right)
		})
	}
}

// TestCanonical_ClickHouse_FailurePath pins the expressions the ClickHouse
// table does not read. NOT before a group followed by IS NULL, IN, LIKE or an
// arithmetic operator is read as a call by ClickHouse 24.10 and as the start
// of NOT's operand by 26.10, and a prefix NOT after an operator that binds
// tighter has no grouping the table can state. BETWEEN after an operand that
// binds no tighter, or with a bound that does not, is not read, nor is a list
// after IN before an operator that binds tighter, and ClickHouse writes || back
// as another expression. A minus before an integer above the Int64 range means
// one value written right before the integer and another written before a
// group around it. An INTERVAL is read only with a unit word ClickHouse reads
// after its amount, or with a string of amounts each followed by such a word.
// An index after the group of a NOT is not read, since ClickHouse 24.10 stores
// NOT (a)[1] as (NOT a)[1] and 26.11 as NOT ((a)[1]), nor is one after a list
// of IN, which is a tuple, or after a tuple, which ClickHouse 26.3 refuses. A
// group around a tuple written as a list is a tuple holding it on ClickHouse
// 24.10 where its elements are literals and the tuple itself where they are
// not, while 26.3 and 26.11 read the tuple itself, so no such group is read;
// nor is NOT before a tuple written as a list, () included, which 24.10 reads
// as a call of not.
func TestCanonical_ClickHouse_FailurePath(t *testing.T) {
	tests := []struct {
		name       string
		expression string
	}{
		{name: "NOT before a group and IS NULL", expression: "NOT (a) IS NULL"},
		{name: "NOT before a group and an addition", expression: "NOT (1) + 2"},
		{name: "NOT after a comparison", expression: "a = NOT b"},
		{name: "NOT after a negation", expression: "-NOT a"},
		{name: "BETWEEN after IS NULL", expression: "a IS NULL BETWEEN 1 AND 2"},
		{name: "BETWEEN twice", expression: "x BETWEEN 1 AND 3 BETWEEN 0 AND 1"},
		{name: "BETWEEN without AND", expression: "x BETWEEN 1 OR 3"},
		{name: "BETWEEN with NOT in a bound", expression: "x BETWEEN NOT 1 AND 3"},
		{name: "BETWEEN with IS NULL in a bound", expression: "x BETWEEN a IS NULL AND 3"},
		{name: "BETWEEN without an upper bound", expression: "x BETWEEN 1 AND"},
		{name: "NOT before a group and IN", expression: "NOT (a) IN (1)"},
		{name: "NOT before a group and LIKE", expression: "NOT (s) LIKE 'a'"},
		{name: "a list before an addition", expression: "a IN (1, 2) + 3"},
		{name: "IN of a list in a group", expression: "a IN ((1, 2))"},
		{name: "IN without an operand", expression: "a IN"},
		{name: "NOT twice before IN", expression: "a NOT NOT IN (1)"},
		{name: "ILIKE", expression: "s ILIKE 'x'"},
		{name: "GLOBAL IN", expression: "a GLOBAL IN (1)"},
		{name: "concatenation", expression: "a || b"},
		{name: "an INTERVAL string with an amount without its unit", expression: "INTERVAL '1 day 2'"},
		{name: "an INTERVAL string with a comma between its amounts", expression: "INTERVAL '1 day, 2 hour'"},
		{name: "an INTERVAL string with an unknown second unit", expression: "INTERVAL '1 day 2 fortnight'"},
		{name: "an INTERVAL string with a leading zero", expression: "INTERVAL '01 day'"},
		{name: "an INTERVAL string with an unknown unit", expression: "INTERVAL '1 fortnight'"},
		{name: "an INTERVAL string without a unit", expression: "INTERVAL '1'"},
		{name: "a lambda", expression: "arrayMap(x -> x + 1, a)"},
		{name: "a ternary", expression: "a ? 1 : 2"},
		{name: "a minus and a number cast with ::", expression: "-1::Int32"},
		{name: "an array cast with ::", expression: "[1]::Array(Int8)"},
		{name: "a group cast with ::", expression: "(1)::Int8"},
		{name: "a minus and a number cast with :: after a unary plus", expression: "+(-1::Int32)"},
		{name: "a unary plus before a radix number cast with ::", expression: "+0x41::Int32"},
		{name: "a unary plus and nothing after it", expression: "+"},
		{name: ":: without a type", expression: "a::"},
		{name: ":: before a number", expression: "a::1"},
		{name: "a cast with AS without a type", expression: "CAST(a AS )"},
		{name: "a cast with AS and a second argument", expression: "CAST(a AS Int32, 1)"},
		{name: "a cast with AS without its closing parenthesis", expression: "CAST(a AS Int32"},
		{name: "a cast to a type that holds an operator", expression: "CAST(a AS Decimal(10 + 1, 2))"},
		{name: "CASE without WHEN", expression: "CASE ELSE 1 END"},
		{name: "CASE without END", expression: "CASE WHEN a THEN 1"},
		{name: "CASE without THEN", expression: "CASE WHEN a 1 END"},
		{name: "IS DISTINCT without FROM", expression: "a IS DISTINCT b"},
		{name: "IS DISTINCT FROM without an operand", expression: "a IS DISTINCT FROM"},
		{name: "a qualified name", expression: "t.a + 1"},
		{name: "IS without NULL", expression: "a IS 1"},
		{name: "an index after a list of IN", expression: "a IN (1, 2)[1]"},
		{name: "an index after the group of NOT", expression: "NOT (a)[1]"},
		{name: "an index without its closing bracket", expression: "a[1"},
		{name: "an empty index", expression: "a[]"},
		{name: "a group around a tuple", expression: "((1, 2))"},
		{name: "groups around a tuple", expression: "(((1, 'x')))"},
		{name: "a group around a tuple of operations", expression: "((1 + 1, 2))"},
		{name: "a group around a tuple inside a tuple", expression: "(((1, 2)), 3)"},
		{name: "a group around a tuple inside an array", expression: "[((1, 2))]"},
		{name: "a group around a tuple as an argument", expression: "f(((1, 2)))"},
		{name: "a group around a tuple in a comparison", expression: "((1, 2)) = (1, 2)"},
		{name: "NOT before a tuple", expression: "NOT (1, 2)"},
		{name: "NOT before the empty tuple", expression: "NOT ()"},
		{name: "NOT before a tuple and AND", expression: "NOT (1, 2) AND b"},
		{name: "a comma after the last element of a tuple", expression: "(1, 2,)"},
		{name: "a tuple of one written with a comma", expression: "(1,)"},
		{name: "a tuple with an empty element", expression: "(1,,2)"},
		{name: "a tuple without its closing parenthesis", expression: "(1, 2"},
		{name: "an element of a tuple", expression: "(1, 2).1"},
		{name: "a named element of a tuple", expression: "tuple(1 AS a, 2)"},
		{name: "an index after a tuple", expression: "(1, 'x')[1]"},
		{name: "an index after a call of tuple", expression: "tuple(1, 2)[1]"},
		{name: "an index after the empty tuple", expression: "()[1]"},
		{name: "an array without its closing bracket", expression: "[1, 2"},
		{name: "an array with a comma after its last element", expression: "[1, 2,]"},
		{name: "an array closed by a parenthesis", expression: "[1, 2)"},
		{name: "a closing bracket alone", expression: "1]"},
		// ClickHouse folds a minus written right before an integer into the
		// literal and reads one before a group as negate, and the two differ
		// above the Int64 range: -18446744073709551615 is
		// -18446744073709552000 and -(18446744073709551615) is 1.
		{name: "a minus before the largest UInt64", expression: "-18446744073709551615"},
		{name: "a minus before a group around the largest UInt64", expression: "-(18446744073709551615)"},
		{name: "a minus and a space before the largest UInt64", expression: "- 18446744073709551615 + 1"},
		{name: "a minus before 2 to the 63", expression: "-9223372036854775808"},
		{name: "a minus before a group around 2 to the 63", expression: "-(9223372036854775808)"},
		{name: "a minus before 2 to the 63 with a leading zero", expression: "a * -09223372036854775808"},
		{name: "an INTERVAL without a unit", expression: "d + INTERVAL 1"},
		{name: "an INTERVAL with a unit ClickHouse does not read", expression: "d + INTERVAL 1 FORTNIGHT"},
		{name: "an INTERVAL with a short form of MICROSECOND", expression: "INTERVAL 1 MCS"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, read := precedence.Canonical(test.expression, precedence.ClickHouseOperators, clickHouseLexing)

			c.Assert(read, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// TestKeyword_ClickHouse reads the words ClickHouse's operator table holds as
// keywords, operators and literals, in any case, and every other word as a
// name: a column, a function or a type.
func TestKeyword_ClickHouse(t *testing.T) {
	tests := []struct {
		word string
		want bool
	}{
		{word: "AND", want: true},
		{word: "and", want: true},
		{word: "Or", want: true},
		{word: "NOT", want: true},
		{word: "is", want: true},
		{word: "ILIKE", want: true},
		{word: "in", want: true},
		{word: "between", want: true},
		{word: "NULL", want: true},
		{word: "true", want: true},
		{word: "interval", want: true},
		// A unit ends an INTERVAL and is a name everywhere else, such as a
		// column d.
		{word: "d", want: false},
		{word: "DAY", want: false},
		{word: "v", want: false},
		{word: "V", want: false},
		{word: "length", want: false},
		{word: "Int64", want: false},
		{word: "toInt64", want: false},
	}
	for _, test := range tests {
		t.Run(test.word, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(precedence.Keyword(precedence.ClickHouseOperators, test.word), qt.Equals, test.want)
		})
	}
}

// TestKeyword_AnUnknownSchemeReadsEveryWordAsAName holds a scheme no table
// declares to no keyword at all.
func TestKeyword_AnUnknownSchemeReadsEveryWordAsAName(t *testing.T) {
	c := qt.New(t)

	c.Assert(precedence.Keyword("no-such-scheme", "AND"), qt.IsFalse)
}
