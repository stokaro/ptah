package compound_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lexer"
	"ptah.run/internal/routineext/compound"
)

// closedBody returns the text of body up to and including the first token
// after which no construct is open, having been open, or all of body when
// that never happens; and the depth after the last token.
func closedBody(body string) (closed string, depth int) {
	blocks := compound.NewBlocks()
	l := lexer.NewLexerWithOptions(body, lexer.Options{})
	var depths, ends []int
	for tok := l.NextToken(); tok.Type != lexer.TokenEOF; tok = l.NextToken() {
		blocks.Token(tok)
		depths = append(depths, blocks.Depth())
		ends = append(ends, tok.End)
	}
	depth = blocks.Depth()
	// A last entry that reads as closed makes "never closed" all of body.
	depths = append(depths, 0)
	ends = append(ends, len(body))
	opened := max(slices.IndexFunc(depths, func(d int) bool { return d > 0 }), 0)
	return body[:ends[opened+slices.Index(depths[opened:], 0)]], depth
}

// TestBlocks_ClosesAtTheLastEnd reads bodies in the SQL/PSM form whose BEGIN,
// IF, REPEAT, CASE and FOR words open a block only where a statement starts,
// and finds each body closed at its own last END, not before it.
func TestBlocks_ClosesAtTheLastEnd(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "an IF whose condition starts with a subquery", body: "BEGIN IF (SELECT COUNT(*) FROM t) > 0 THEN SET a = 1; END IF; END"},
		{name: "an IF whose condition is parenthesized terms", body: "BEGIN IF (a) OR (b) THEN SET a = 1; END IF; END"},
		{name: "an IF() call before a CASE expression", body: "BEGIN SET x = IF(a, 1, 2) + CASE WHEN b THEN 1 END; END"},
		{name: "an IF() call after a CASE expression's THEN", body: "BEGIN SET x = CASE WHEN a THEN IF(b, 1, 2) ELSE REPEAT('x', 2) END; END"},
		{name: "REPEAT() and the IF EXISTS guards", body: "BEGIN SET s = REPEAT('x', 3); DROP TABLE IF EXISTS t; CREATE TABLE IF NOT EXISTS t (id int); END"},
		{name: "an IF NOT EXISTS condition", body: "BEGIN IF NOT EXISTS (SELECT 1 FROM t) THEN INSERT INTO t VALUES (1); END IF; END"},
		{name: "a parenthesized IF condition", body: "BEGIN IF (seen = 0) THEN SET seen = 1; END IF; END"},
		{name: "an IF in an ELSE and a nested IF", body: "BEGIN IF a THEN IF b THEN SET c = 1; END IF; ELSE IF d THEN SET c = 2; END IF; END IF; END"},
		{name: "a CASE statement", body: "BEGIN CASE WHEN a THEN IF b THEN SET c = 1; END IF; ELSE SET c = 2; END CASE; END"},
		{name: "a labeled LOOP and a REPEAT statement", body: "BEGIN l: LOOP REPEAT SET i = i + 1; UNTIL i > 3 END REPEAT; LEAVE l; END LOOP l; END"},
		{name: "a WHILE with an IF() condition", body: "BEGIN WHILE IF(a, 1, 0) < 3 DO SET a = a + 1; END WHILE; END"},
		{name: "a handler whose statement is an IF", body: "BEGIN DECLARE CONTINUE HANDLER FOR SQLEXCEPTION IF a THEN SET b = 1; END IF; SET c = 1; END"},
		{name: "a handler after two conditions", body: "BEGIN DECLARE EXIT HANDLER FOR SQLSTATE '23000', NOT FOUND IF a THEN SET b = 1; END IF; END"},
		{name: "a handler whose statement calls IF()", body: "BEGIN DECLARE EXIT HANDLER FOR 1062, NOT FOUND SET x = IF(a, 1, 2); END"},
		{name: "a handler on a named condition", body: "BEGIN DECLARE CONTINUE HANDLER FOR dup SET x = IF(a, 1, 2); END"},
		{name: "a handler with a BEGIN block", body: "BEGIN DECLARE CONTINUE HANDLER FOR NOT FOUND BEGIN SET done = 1; END; END"},
		{name: "a declaration whose default calls IF()", body: "BEGIN DECLARE x INT DEFAULT IF(1, 2, 3); DECLARE c CURSOR FOR SELECT id FROM t FOR UPDATE; END"},
		{name: "a MariaDB FOR loop over a range", body: "BEGIN FOR i IN 1 .. 3 DO IF i > 1 THEN SET a = i; END IF; END FOR; END"},
		{name: "a MariaDB FOR loop over a cursor", body: "BEGIN l: FOR r IN c DO SET a = r.id; END FOR l; END"},
		{name: "a BEGIN ATOMIC body calling repeat()", body: "BEGIN ATOMIC SELECT s || repeat('x', 3); END"},
		{name: "a BEGIN NOT ATOMIC body", body: "BEGIN NOT ATOMIC IF a THEN SET b = 1; END IF; END"},
		{name: "columns named begin and end", body: "BEGIN SELECT begin, end FROM t; SET x = (SELECT end FROM t LIMIT 1); END"},
		{name: "a trigger setting a column named end", body: "BEGIN SET NEW.end = NEW.begin + 1; END"},
		{name: "labeled blocks around a column named begin", body: "BEGIN l: BEGIN SELECT begin FROM t; END l; END"},
		{name: "a REPEAT whose UNTIL holds a CASE expression", body: "BEGIN REPEAT SET n = n - 1; UNTIL CASE WHEN n > 0 THEN 0 ELSE 1 END = 1 END REPEAT; SELECT 1; END"},
		{name: "nested REPEATs, the inner UNTIL holding a CASE expression", body: "BEGIN REPEAT REPEAT SET n = n - 1; UNTIL CASE n WHEN 0 THEN 1 END = 1 END REPEAT; UNTIL m < 1 END REPEAT; END"},
		{name: "a CASE expression after another and a comma", body: "BEGIN SELECT CASE WHEN a THEN 1 END, CASE WHEN b THEN 'x' ELSE 'y' END FROM t; SELECT 2; END"},
		{name: "an IF() call in a CASE expression after another", body: "BEGIN SET x = CASE WHEN a THEN 1 END + CASE WHEN b THEN IF(c, 1, 2) ELSE 0 END; SET y = 1; END"},
		{name: "a CASE expression after another in parentheses", body: "BEGIN SET s = CONCAT(CASE WHEN a THEN 'a' END, CASE WHEN b THEN 'b' ELSE '' END); SET n = 1; END"},
		{name: "a qualified column named end in a CASE expression", body: "BEGIN SELECT CASE WHEN t.end < NOW() THEN 'past' ELSE 'future' END AS x FROM t; SELECT 2; END"},
		{name: "a column named end after WHEN", body: "BEGIN SELECT CASE WHEN end < NOW() THEN 'past' ELSE 'future' END AS x FROM t; SELECT 2; END"},
		{name: "a column named end after CASE and ELSE", body: "BEGIN SELECT CASE end WHEN NULL THEN 1 ELSE end END AS x FROM t; SELECT 2; END"},
		{name: "a column named end after THEN", body: "BEGIN SELECT CASE WHEN a THEN end ELSE 0 END AS x FROM t; SELECT 2; END"},
		{name: "a column named end after AND, NOT and SELECT", body: "BEGIN SELECT CASE WHEN a = 1 AND NOT end THEN (SELECT end FROM t LIMIT 1) END AS x FROM t; SELECT 2; END"},
		{name: "a column named end after an operator", body: "BEGIN SELECT CASE WHEN a < end THEN 1 END AS x FROM t; SELECT 2; END"},
		{name: "a column named case after a dot", body: "BEGIN SELECT t.case, t.end FROM t; SELECT 2; END"},
		{name: "a column named end after UNTIL", body: "BEGIN REPEAT SET k = k + 1; UNTIL end IS NULL OR k > 3 END REPEAT; SELECT 2; END"},
		{name: "a CASE expression ending with quoted operands", body: "BEGIN SET x = CASE WHEN a THEN \"x\" ELSE `c` END; SELECT 2; END"},
		{name: "a column named until before a column named end", body: "BEGIN SELECT until FROM t ORDER BY end; SELECT 2; END"},
		{name: "user variables named after block words", body: "BEGIN SET @case = 1; SET @loop = 2; SET @while = @case; SET @end = @begin; SELECT @if; END"},
		{name: "system variables and a quoted user variable", body: "BEGIN SET @@session.sql_mode = @@global.sql_mode; SET @'case' = 1; SELECT 2; END"},
		{name: "a handler on a SQLSTATE running a labeled block", body: "BEGIN DECLARE EXIT HANDLER FOR SQLSTATE '23000' l: BEGIN SET b = 1; END l; SET c = 1; END"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			closed, depth := closedBody(test.body)

			c.Assert(closed, qt.Equals, test.body)
			c.Assert(depth, qt.Equals, 0)
		})
	}
}

// TestBlocks_StaysOpen leaves a construct open in a body cut short.
func TestBlocks_StaysOpen(t *testing.T) {
	tests := []struct {
		name      string
		body      string
		wantDepth int
	}{
		{name: "inside an IF", body: "BEGIN IF (a) OR (b) THEN SET c = 1;", wantDepth: 2},
		{name: "inside a WHILE condition", body: "BEGIN WHILE a < 3", wantDepth: 2},
		{name: "inside a FOR loop", body: "BEGIN FOR i IN 1 .. 3 DO SET a = i;", wantDepth: 2},
		{name: "after a column named begin", body: "BEGIN SELECT begin FROM t;", wantDepth: 1},
		{name: "after a column named end", body: "BEGIN IF a THEN SELECT end FROM t;", wantDepth: 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, depth := closedBody(test.body)

			c.Assert(depth, qt.Equals, test.wantDepth)
		})
	}
}
