package lintscan

import (
	"slices"
	"strings"

	"ptah.run/core/lintext"
)

// blockGrammar is how a procedural language writes a block.
type blockGrammar struct {
	// loopHead is the word that ends the head of a WHILE or a FOR loop.
	loopHead string
	// sections says a DECLARE opens a section that BEGIN ends. Otherwise each
	// DECLARE is a statement of the block, and may declare a handler.
	sections bool
	// rollsBack says an error a block handles undoes the block.
	rollsBack bool
	// dynamic are the words that run the text after them. Empty is a language
	// whose dynamic SQL is a statement of its own ([Mode.Carries]).
	dynamic []string
	// quiet are the first words of statements that run no SQL.
	quiet []string
	// calls says a statement that opens with a name calls the routine of that
	// name.
	calls bool
}

var (
	plpgsql = blockGrammar{
		loopHead: "LOOP", sections: true, rollsBack: true, dynamic: []string{"EXECUTE"},
		quiet: []string{
			"PERFORM", "RAISE", "ASSERT", "GET", "OPEN", "FETCH", "MOVE", "CLOSE", "NULL", "COMMIT", "ROLLBACK",
		},
	}
	plsql = blockGrammar{
		loopHead: "LOOP", sections: true, dynamic: []string{"EXECUTE", "IMMEDIATE"}, calls: true,
		quiet: []string{"RAISE", "OPEN", "FETCH", "CLOSE", "NULL", "PIPE", "PRAGMA", "COMMIT", "ROLLBACK", "SAVEPOINT"},
	}
	psm = blockGrammar{
		loopHead: "DO",
		quiet: []string{
			"SIGNAL", "RESIGNAL", "GET", "OPEN", "FETCH", "CLOSE", "COMMIT", "ROLLBACK", "SAVEPOINT",
		},
	}
)

// blockPlace is where the text of a [blockReader] stands in its carrier.
type blockPlace struct {
	// line is the line of the carrier the text starts on, and spelled says
	// that the text's own line ends count from there.
	line    int
	spelled bool
}

// blockReader reads the SQL statements out of a carrier. The words that open
// and close a block, a branch or a loop are reserved in each of the languages,
// so the first word of a statement says what it is.
type blockReader struct {
	mode    Mode
	grammar blockGrammar
	text    string
	place   blockPlace

	tokens    []lintToken
	locations map[int]codeLocation
	// closers maps each opening parenthesis to the one that closes it, by the
	// index of its token.
	closers map[int]int
	at      int
	// doubleQuoted says a double-quoted text is a string where a statement
	// takes only a string or a variable, as MySQL's PREPARE does.
	doubleQuoted bool
	// ids numbers the branches, and frames are the open parts of the body.
	ids    branchIDs
	frames []frame
	// jumps says a GOTO was read, and jumped is the index of the first
	// statement behind it.
	jumps  bool
	jumped int
	// routines are the routines the body declares.
	routines map[string]bool

	carried Carried
}

func newBlockReader(mode Mode, text string, place blockPlace) *blockReader {
	all := scanSQL(text, mode)
	reader := &blockReader{
		mode: mode, text: text, place: place, tokens: codeTokens(all), locations: codeLocations(all),
		frames: []frame{{kind: frameBlock}}, routines: make(map[string]bool),
	}
	reader.pairParentheses()
	return reader
}

// body reads the text as a block of the language grammar describes.
func (r *blockReader) body(grammar blockGrammar) {
	r.grammar = grammar
	for r.at < len(r.tokens) {
		before := r.at
		if r.top().declaring {
			r.declaration()
		} else {
			r.statement()
		}
		r.at = max(r.at, before+1)
	}
}

// statement reads one statement of the body, or the head of one that holds
// others.
func (r *blockReader) statement() {
	first := r.tokens[r.at]
	if first.kind != tokWord || r.labelAt(r.at) {
		r.unnamed()
		return
	}
	switch word := strings.ToUpper(first.text); word {
	case "DECLARE":
		r.declare()
	case "BEGIN":
		r.open(frameBlock)
		r.at++
		if r.wordAt(r.at, "NOT") && r.wordAt(r.at+1, "ATOMIC") {
			r.at += 2
		}
	case "IF", "CASE", "LOOP", "WHILE", "FOR", "FOREACH", "FORALL", "REPEAT":
		r.holds(word)
	case "ELSE":
		r.arm()
		r.at++
	case "ELSIF", "ELSEIF", "WHEN":
		r.arm()
		r.head("THEN")
	case "EXCEPTION":
		r.rescued()
		r.at++
	case "UNTIL":
		// No semicolon stands between the condition and END REPEAT.
		end := r.after("END") - 1
		r.express(r.at+1, end)
		r.at = end
	case "END":
		r.at = r.end(r.at)
		r.closePart()
	default:
		r.simple(word)
		r.completed()
	}
}

// holds reads the head of a statement that holds others, which opens with
// word.
func (r *blockReader) holds(word string) {
	switch word {
	case "IF":
		r.openBranch(frameChoice)
		r.head("THEN")
	case "CASE":
		r.openBranch(frameChoice)
		when := max(r.at+1, r.after("WHEN")-1)
		r.express(r.at+1, when)
		r.at = when
	case "LOOP", "REPEAT":
		// The body of either runs at least once.
		r.open(frameLoop)
		r.at++
	case "FORALL":
		r.forAll()
	default:
		r.openBranch(frameLoop)
		r.loopHead(word == "FOR")
	}
}

// simple reads a statement that opens with word and holds no other.
func (r *blockReader) simple(word string) {
	end := r.end(r.at)
	switch {
	case r.runsText(r.at):
		r.dynamic(r.at+len(r.grammar.dynamic)-1, end)
	case word == "GOTO":
		r.leave(leavesAll)
		r.jump()
	case word == "RETURN" || word == "LEAVE" || word == "ITERATE":
		r.express(r.at+1, end)
		r.leave(leavesAll)
	case word == "EXIT" || word == "CONTINUE":
		r.express(r.at+1, end)
		how := leavesAll
		if r.at+1 >= len(r.tokens) || r.tokens[r.at+1].kind == tokSemicolon || r.wordAt(r.at+1, "WHEN") {
			how = leavesLoop
		}
		r.leave(how)
	case slices.Contains(r.grammar.quiet, word):
		r.express(r.at+1, end)
	case r.assigns():
		r.express(r.at, end)
	case r.grammar.calls && !opensPLSQLStatement(word):
		r.calls(end)
	default:
		r.static(r.at, end)
	}
	r.at = end
}

// opensPLSQLStatement reports a word that opens a SQL statement of PL/SQL,
// where any other word is the name of a procedure. The words after the first
// line open one in the blocks MariaDB reads as PL/SQL, and none is a name in
// Oracle's.
func opensPLSQLStatement(word string) bool {
	return slices.Contains([]string{
		"SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "WITH", "LOCK", "SET",
		"ALTER", "CREATE", "DROP", "GRANT", "RENAME", "REPLACE", "REVOKE", "TRUNCATE",
	}, word)
}

// calls records a statement that is the call of a routine, which may leave its
// parentheses out.
func (r *blockReader) calls(end int) {
	r.express(r.at, end)
	if name := r.tokens[r.at].upper(); !slices.ContainsFunc(r.tokens[r.at:end], func(tok lintToken) bool { return tok.text == "(" }) &&
		!r.routines[name] {
		r.carried.Expressions = append(r.carried.Expressions, name, "(", ")")
	}
}

// runsText reports whether the statement at at runs a text.
func (r *blockReader) runsText(at int) bool {
	if len(r.grammar.dynamic) == 0 {
		return false
	}
	for i, word := range r.grammar.dynamic {
		if !r.wordAt(at+i, word) {
			return false
		}
	}
	return true
}

// unnamed moves past a semicolon, a label, an option of the block, or an
// assignment to a quoted name.
func (r *blockReader) unnamed() {
	switch {
	case r.symbolAt(r.at, "<<"):
		r.target()
		for r.at < len(r.tokens) && !r.symbolAt(r.at, ">>") {
			r.at++
		}
		r.at = r.past(r.at, len(">>"))
	case r.labelAt(r.at):
		r.at += 2
	case r.symbolAt(r.at, "#"):
		// An option of PL/pgSQL, such as #variable_conflict use_column, ends
		// with its line.
		line := r.tokens[r.at].line
		for r.at < len(r.tokens) && r.tokens[r.at].line == line {
			r.at++
		}
	default:
		end := r.end(r.at)
		r.express(r.at, end)
		r.at = end
	}
}

// labelAt reports a name followed by a colon, which labels a block or a loop
// of SQL/PSM.
func (r *blockReader) labelAt(at int) bool {
	return r.symbolAt(at+1, ":") && !r.symbolAt(at+1, ":=")
}

// declare reads a DECLARE: the start of a section in PL/pgSQL and PL/SQL, and
// one declaration of a variable, a cursor or a handler in SQL/PSM.
func (r *blockReader) declare() {
	if r.grammar.sections {
		r.open(frameBlock).declaring = true
		r.at++
		return
	}
	end := r.end(r.at)
	for at := r.at + 1; at < min(r.at+3, end); at++ {
		if r.wordAt(at, "HANDLER") && r.wordAt(at+1, "FOR") {
			r.handler(r.tokens[at-1].upper(), at+2)
			return
		}
	}
	r.express(r.at+1, end)
	r.at = end
}

// handler reads the conditions a handler of kind is for, from the token at
// start, and moves to the statement it runs. An EXIT handler ends the block at
// the statement that raised the condition. A CONTINUE handler goes on behind
// it, and where the condition is NOT FOUND alone, that was a query with no row,
// so every statement of the block did run.
func (r *blockReader) handler(kind string, start int) {
	at, errors := start, false
	for {
		switch {
		case r.wordAt(at, "SQLSTATE"):
			at++
			if r.wordAt(at, "VALUE") {
				at++
			}
			errors = true
		case r.wordAt(at, "NOT"):
			at++
		default:
			errors = true
		}
		at++
		if !r.symbolAt(at, ",") {
			break
		}
		at++
	}
	block := r.top()
	switch {
	case kind == "CONTINUE":
		block.skips = block.skips || errors
	case !block.stops:
		block.stops, block.id = true, r.ids.next()
	}
	r.openBranch(frameHandler)
	r.at = at
}

// declaration reads one declaration of a DECLARE section. A declaration names
// a variable first, and BEGIN is no name there. PL/SQL also defines routines
// there, whose bodies run where the block calls them.
func (r *blockReader) declaration() {
	if r.wordAt(r.at, "BEGIN") {
		r.top().declaring = false
		r.at++
		return
	}
	if r.grammar.calls && (r.wordAt(r.at, "PROCEDURE") || r.wordAt(r.at, "FUNCTION")) {
		for at := r.at + 1; at < len(r.tokens) && r.tokens[at].kind != tokSemicolon; at++ {
			if !r.wordAt(at, "IS") && !r.wordAt(at, "AS") {
				continue
			}
			r.routines[r.tokens[r.at+1].upper()] = true
			r.openBranch(frameRoutine).declaring = true
			r.at = at + 1
			return
		}
	}
	end := r.end(r.at)
	r.express(r.at+1, end)
	r.at = end
}

// assigns reports a statement that gives a variable, a field or an element of
// one a value. No SQL statement has one of these symbols after its first word,
// and a call of a routine in a package or a schema has the dot alone.
func (r *blockReader) assigns() bool {
	if !r.grammar.calls {
		return slices.ContainsFunc([]string{":=", "=", ".", "["}, func(symbol string) bool { return r.symbolAt(r.at+1, symbol) })
	}
	for at := r.at + 1; at < len(r.tokens) && r.tokens[at].kind != tokSemicolon; at++ {
		if r.symbolAt(at, ":=") {
			return true
		}
	}
	return false
}

// loopHead reads the head of a loop that a condition, a range or a query runs,
// and moves to the statements of the loop.
func (r *blockReader) loopHead(rows bool) {
	loop := r.after(r.grammar.loopHead)
	query := r.at + 1
	for rows && query < loop && !r.wordAt(query-1, "IN") {
		query++
	}
	switch {
	case !rows || query >= loop:
		r.express(r.at+1, loop)
	case r.runsText(query):
		r.dynamic(query+len(r.grammar.dynamic)-1, loop-1)
	case r.tokens[query].kind == tokWord &&
		slices.Contains([]string{"WITH", "INSERT", "UPDATE", "DELETE", "MERGE"}, r.tokens[query].upper()):
		r.static(query, loop-1)
	default:
		r.express(query, loop)
	}
	r.at = loop
}

// forAll reads FORALL i IN range [SAVE EXCEPTIONS] statement, which runs the
// statement for each index of the range.
func (r *blockReader) forAll() {
	end := r.end(r.at)
	at := r.at + 1
	for at < end && !opensPLSQLStatement(r.tokens[at].upper()) && !r.runsText(at) {
		at++
	}
	r.openBranch(frameLoop)
	if r.runsText(at) {
		r.dynamic(at+len(r.grammar.dynamic)-1, end)
	} else {
		r.static(at, end)
	}
	r.at = end
	r.closePart()
}

// head reads the condition in front of the next word, and moves behind it.
func (r *blockReader) head(word string) {
	end := r.after(word)
	r.express(r.at+1, end)
	r.at = end
}

// after returns the index behind the next word of the statement at r.at that
// ends its head. A word inside parentheses, or inside a CASE expression, is
// part of the head.
func (r *blockReader) after(word string) int {
	cases := 0
	for i := r.at + 1; i < len(r.tokens); i++ {
		if closer, ok := r.closers[i]; ok {
			i = closer
			continue
		}
		token := r.tokens[i]
		switch {
		case cases == 0 && isWord(token, word):
			return i + 1
		case isWord(token, "CASE"):
			cases++
		case isWord(token, "END") && cases > 0:
			cases--
		}
	}
	return len(r.tokens)
}

// end returns the index behind the semicolon that ends the statement at start.
// A semicolon in the body of a routine the statement defines does not end it.
func (r *blockReader) end(start int) int {
	var bodies bodies
	defines := r.wordAt(start, "CREATE")
	if defines {
		bodies = newBodies(r.mode)
	}
	for i := start; i < len(r.tokens); i++ {
		token := r.tokens[i]
		if token.kind != tokSemicolon {
			if defines {
				bodies.observe(token)
			}
			continue
		}
		if !defines || !bodies.keeps(token) {
			return i + 1
		}
	}
	return len(r.tokens)
}

// wordAt reports whether word stands at the token at index.
func (r *blockReader) wordAt(index int, word string) bool {
	return index >= 0 && index < len(r.tokens) && isWord(r.tokens[index], word)
}

// symbolAt reports whether symbol stands at the token at index.
func (r *blockReader) symbolAt(index int, symbol string) bool {
	return index >= 0 && index < len(r.tokens) && r.tokens[index].kind == tokOp &&
		strings.HasPrefix(r.text[r.tokens[index].start:], symbol)
}

// past returns the index of the first token behind the length bytes of a
// symbol that starts at the token at index.
func (r *blockReader) past(index, length int) int {
	if index >= len(r.tokens) {
		return index
	}
	end := r.tokens[index].start + length
	for index < len(r.tokens) && r.tokens[index].start < end {
		index++
	}
	return index
}

// static reads the SQL statement the text writes from the token at start to
// the one before end, its semicolon excluded.
func (r *blockReader) static(start, end int) {
	if end > start && r.tokens[end-1].kind == tokSemicolon {
		end--
	}
	if end <= start {
		return
	}
	text := r.text[r.tokens[start].start:r.tokens[end-1].end]
	r.add(start, []lintext.Statement{statement(text, scanSQL(text, r.mode), r.mode)}, false)
}

// add records statements that run where the token at start stands, and what
// the carriers among them run.
func (r *blockReader) add(start int, statements []lintext.Statement, partial bool) {
	location := r.locations[r.tokens[start].start]
	line := r.place.line
	if r.place.spelled {
		line += location.line - 1
	}
	for _, stmt := range statements {
		stmt.Start, stmt.End, stmt.Line = 0, 0, line
		stmt.Comments = slices.Concat(location.comments, stmt.Comments)
		stmt.Branches = r.branches()
		r.carried.Statements = append(r.carried.Statements, CarriedStatement{Statement: stmt, Partial: partial})
		inner, ok := r.mode.Carries(stmt)
		if !ok {
			continue
		}
		var placed []CarriedStatement
		placed, r.ids.last = inner.Within(stmt.Branches, r.ids.last)
		for _, nested := range placed {
			nested.Line, nested.Partial = line, nested.Partial || partial
			nested.Comments = slices.Concat(stmt.Comments, nested.Comments)
			r.carried.Statements = append(r.carried.Statements, nested)
		}
		r.unread(inner.Unread)
		r.carried.Expressions = append(r.carried.Expressions, inner.Expressions...)
	}
}

func (r *blockReader) unread(reason string) {
	if r.carried.Unread == "" {
		r.carried.Unread = reason
	}
}

// express records the words from the token at start to the one before end as
// an expression, a routine the body declares left out.
func (r *blockReader) express(start, end int) {
	for i := start; i < min(end, len(r.tokens)); i++ {
		word := r.tokens[i].upper()
		if r.routines[word] {
			continue
		}
		r.carried.Expressions = append(r.carried.Expressions, word)
	}
}

// pairParentheses fills closers.
func (r *blockReader) pairParentheses() {
	r.closers = make(map[int]int)
	var open []int
	for i := range r.tokens {
		switch {
		case r.symbolAt(i, "("):
			open = append(open, i)
		case r.symbolAt(i, ")") && len(open) > 0:
			r.closers[open[len(open)-1]] = i
			open = open[:len(open)-1]
		}
	}
}

// closing returns the index of the parenthesis that closes the one at start,
// or the last index before end where none does, and -1 where start opens none.
func (r *blockReader) closing(start, end int) int {
	if start >= end || !r.symbolAt(start, "(") {
		return -1
	}
	if closer, closed := r.closers[start]; closed && closer < end {
		return closer
	}
	return end - 1
}
