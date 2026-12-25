package lintscan

import (
	"slices"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/lexer"
)

// Block is what the body of an anonymous DO block runs. The server runs the
// body as part of the migration, unlike the body of a routine, which it stores.
type Block struct {
	// Statements are the SQL statements the body holds, in the order it writes
	// them, whether or not a condition of the block lets each run.
	Statements []BlockStatement
	// Unread says what of the body the reader does not read, as the end of a
	// sentence about the block, and is empty where it read the whole body.
	Unread string
}

// BlockStatement is one SQL statement of a [Block].
type BlockStatement struct {
	// Statement is the statement. Its Line counts from the first line of the
	// DO statement, and its Start and End are not set: a body is one token of
	// the file, and it may write a statement with quotes the server undoes.
	lintext.Statement
	// Partial marks a statement the block builds when it runs. Statement holds
	// the text its literals spell, with an underscore for each other part, as
	// in `DROP TABLE _` for `EXECUTE 'DROP TABLE ' || name`.
	Partial bool
}

// The reasons of [Block.Unread].
const (
	unreadDynamicSQL = "runs SQL it builds when it runs"
	unreadLanguage   = "is written in "
)

// DoBlock reads the body of statement, a DO block of the mode's dialect. ok is
// false for any other statement. A body in another language than PL/pgSQL holds
// no statements and is unread.
func (m Mode) DoBlock(statement lintext.Statement) (block Block, ok bool) {
	if m.doLanguage == "" || len(statement.Words) == 0 || statement.Words[0] != "DO" {
		return Block{}, false
	}
	text := statement.SQL
	if statement.Runs != "" {
		text = statement.Runs
	}
	literal, language, ok := m.doBody(text)
	if !ok {
		return Block{}, false
	}
	if language != descriptor.DoBlocksPLpgSQL {
		return Block{Unread: unreadLanguage + language}, true
	}
	body, ok := lexer.StringValue(literal.text, m.lexical)
	if !ok {
		return Block{}, false
	}
	// A line of the body is a line of the statement where the literal spells
	// a line end as itself. An escape string may spell one as \n.
	spelled := strings.HasPrefix(literal.text, "$") || strings.HasPrefix(literal.text, "'")
	reader := blockReader{mode: m, body: body, line: literal.line, spelled: spelled}
	reader.read()
	return reader.block, true
}

// doBody returns the literal that holds the body of the DO block text, and the
// language of the body in lower case. The clauses stand in either order.
func (m Mode) doBody(text string) (literal lintToken, language string, ok bool) {
	language = m.doLanguage
	tokens := codeTokens(scanSQL(text, m))
	for i, token := range tokens {
		switch {
		case i > 0 && isWord(tokens[i-1], "LANGUAGE"):
			language = m.languageName(token)
		case token.kind == tokString && !ok:
			literal, ok = token, true
		}
	}
	return literal, language, ok
}

// languageName is the language a LANGUAGE clause names, as a word, a quoted
// name or a string.
func (m Mode) languageName(token lintToken) string {
	name := strings.Trim(token.text, `"`)
	if token.kind == tokString {
		name, _ = lexer.StringValue(token.text, m.lexical)
	}
	return strings.ToLower(name)
}

// codeTokens returns tokens without white space, comments and the markers of
// executable comments.
func codeTokens(tokens []lintToken) []lintToken {
	return slices.DeleteFunc(slices.Clone(tokens), lintToken.trivia)
}

func isWord(token lintToken, word string) bool {
	return token.kind == tokWord && strings.EqualFold(token.text, word)
}

// blockReader reads the SQL statements out of a PL/pgSQL body. The words that
// open and close a block, a branch or a loop are reserved in PL/pgSQL, so the
// first word of a statement says what it is.
type blockReader struct {
	mode Mode
	body string
	// line is the line of the DO statement the body starts on, and spelled
	// says that the body's own line ends count from there.
	line    int
	spelled bool

	tokens    []lintToken
	locations map[int]codeLocation
	// closers maps each opening parenthesis to the one that closes it, by the
	// index of its token.
	closers map[int]int
	at      int
	block   Block
}

func (r *blockReader) read() {
	all := scanSQL(r.body, r.mode)
	r.tokens, r.locations = codeTokens(all), codeLocations(all)
	r.pairParentheses()
	for r.at < len(r.tokens) {
		r.statement()
	}
}

// statement reads one statement of the body, or the head of one that holds
// others, and moves past at least one token.
func (r *blockReader) statement() {
	first := r.tokens[r.at]
	if first.kind != tokWord {
		r.unnamed()
		return
	}
	switch strings.ToUpper(first.text) {
	case "DECLARE":
		r.declarations()
	case "BEGIN", "LOOP", "ELSE", "EXCEPTION":
		r.at++
	case "IF", "ELSIF", "ELSEIF", "WHEN":
		r.at = r.after("THEN")
	case "WHILE", "FOREACH":
		r.at = r.after("LOOP")
	case "CASE":
		r.at = max(r.at+1, r.after("WHEN")-1)
	case "FOR":
		r.loopOverQuery()
	case "EXECUTE":
		end := r.end(r.at)
		r.dynamic(r.at, end)
		r.at = end
	case "END", "RETURN", "PERFORM", "RAISE", "ASSERT", "GET", "OPEN", "FETCH", "MOVE", "CLOSE", "EXIT", "CONTINUE", "NULL",
		"COMMIT", "ROLLBACK":
		r.at = r.end(r.at)
	default:
		end := r.end(r.at)
		if !r.assigns() {
			r.static(r.at, end)
		}
		r.at = end
	}
}

// unnamed moves past a semicolon, a label, or an assignment to a quoted name.
func (r *blockReader) unnamed() {
	if r.symbolAt(r.at, "<<") {
		for r.at < len(r.tokens) && !r.symbolAt(r.at, ">>") {
			r.at++
		}
		r.at = r.past(r.at, len(">>"))
		return
	}
	r.at = r.end(r.at)
}

// declarations moves to the BEGIN after a DECLARE section. A declaration names
// a variable first, and BEGIN is no name there.
func (r *blockReader) declarations() {
	r.at++
	for r.at < len(r.tokens) && !isWord(r.tokens[r.at], "BEGIN") {
		r.at = r.end(r.at)
	}
}

// assigns reports a statement that gives a variable, a field or an element of
// one a value. No SQL statement has one of these symbols after its first word.
func (r *blockReader) assigns() bool {
	return slices.ContainsFunc([]string{":=", "=", ".", "["}, func(symbol string) bool { return r.symbolAt(r.at+1, symbol) })
}

// loopOverQuery reads the head of a FOR loop, whose rows a query returns, and
// moves to the statements of the loop.
func (r *blockReader) loopOverQuery() {
	loop := r.after("LOOP")
	query := r.at + 1
	for query < loop && !isWord(r.tokens[query-1], "IN") {
		query++
	}
	switch {
	case query >= loop:
	case isWord(r.tokens[query], "EXECUTE"):
		r.dynamic(query, loop-1)
	case r.tokens[query].kind == tokWord && slices.Contains([]string{"WITH", "INSERT", "UPDATE", "DELETE", "MERGE"}, r.tokens[query].upper()):
		r.static(query, loop-1)
	}
	r.at = loop
}

// after returns the index behind the next word of the statement at r.at that
// ends its head. A word inside parentheses, or inside a CASE expression, is
// part of the head.
func (r *blockReader) after(word string) int {
	parentheses, cases := 0, 0
	for i := r.at + 1; i < len(r.tokens); i++ {
		token := r.tokens[i]
		switch {
		case r.symbolAt(i, "("):
			parentheses++
		case r.symbolAt(i, ")"):
			parentheses--
		case parentheses > 0:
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
	bodies := newBodies(r.mode)
	for i := start; i < len(r.tokens); i++ {
		token := r.tokens[i]
		if token.kind != tokSemicolon {
			bodies.observe(token)
			continue
		}
		if !bodies.keeps(token) {
			return i + 1
		}
	}
	return len(r.tokens)
}

// symbolAt reports whether symbol stands at the token at index.
func (r *blockReader) symbolAt(index int, symbol string) bool {
	return index < len(r.tokens) && r.tokens[index].kind == tokOp && strings.HasPrefix(r.body[r.tokens[index].start:], symbol)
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

// static reads the SQL statement the body writes from the token at start to
// the one before end, its semicolon excluded.
func (r *blockReader) static(start, end int) {
	if end > start && r.tokens[end-1].kind == tokSemicolon {
		end--
	}
	if end <= start {
		return
	}
	text := r.body[r.tokens[start].start:r.tokens[end-1].end]
	r.add(start, []lintext.Statement{statement(text, scanSQL(text, r.mode), r.mode)}, false)
}

// add records statements that run where the token at start stands, and what
// the DO blocks among them run.
func (r *blockReader) add(start int, statements []lintext.Statement, partial bool) {
	location := r.locations[r.tokens[start].start]
	line := r.line
	if r.spelled {
		line += location.line - 1
	}
	for _, stmt := range statements {
		stmt.Start, stmt.End, stmt.Line = 0, 0, line
		stmt.Comments = slices.Concat(location.comments, stmt.Comments)
		r.block.Statements = append(r.block.Statements, BlockStatement{Statement: stmt, Partial: partial})
		inner, ok := r.mode.DoBlock(stmt)
		if !ok {
			continue
		}
		for _, nested := range inner.Statements {
			nested.Line, nested.Partial = line, nested.Partial || partial
			nested.Comments = slices.Concat(stmt.Comments, nested.Comments)
			r.block.Statements = append(r.block.Statements, nested)
		}
		r.unread(inner.Unread)
	}
}

func (r *blockReader) unread(reason string) {
	if r.block.Unread == "" {
		r.block.Unread = reason
	}
}

// dynamic reads the text an EXECUTE at start runs. The text is SQL, not
// PL/pgSQL, and may hold several statements. An INTO and a USING clause after
// the text belong to the EXECUTE.
func (r *blockReader) dynamic(start, end int) {
	last := start + 1
	for depth := 0; last < end; last++ {
		token := r.tokens[last]
		if r.symbolAt(last, "(") {
			depth++
		}
		if r.symbolAt(last, ")") {
			depth--
		}
		if token.kind == tokSemicolon || depth == 0 && (isWord(token, "INTO") || isWord(token, "USING")) {
			break
		}
	}
	text, whole := r.spelledText(start+1, last)
	if !whole {
		r.unread(unreadDynamicSQL)
	}
	if strings.Trim(text, "_") != "" {
		r.add(start, Split(text, r.mode), !whole)
	}
}

// unknownPart stands for a part of a statement that only the run knows.
const unknownPart = "_"

// spelledText is the text of the string expression from the token at start to
// the one before end: a literal, literals and other operands joined with ||,
// or a format of a literal. [unknownPart] stands for an operand or a
// placeholder of the format, and whole is false where the text has one.
func (r *blockReader) spelledText(start, end int) (text string, whole bool) {
	for start < end && r.closing(start, end) == end-1 {
		start, end = start+1, end-1
	}
	var b strings.Builder
	whole = true
	for start < end {
		operand := start
		for operand < end && !r.symbolAt(operand, "||") {
			operand = max(r.closing(operand, end), operand) + 1
		}
		operand = min(operand, end)
		part, known := r.operandText(start, operand)
		b.WriteString(part)
		whole = whole && known
		start = r.past(operand, len("||"))
	}
	return b.String(), whole
}

// operandText is the text of one operand of a string expression.
func (r *blockReader) operandText(start, end int) (text string, known bool) {
	switch {
	case start >= end:
		return "", true
	case r.closing(start, end) == end-1:
		return r.spelledText(start, end)
	case isWord(r.tokens[start], "FORMAT") && start+2 < end && r.symbolAt(start+1, "(") && r.tokens[start+2].kind == tokString:
		pattern, ok := lexer.StringValue(r.tokens[start+2].text, r.mode.lexical)
		if ok {
			return formattedText(pattern)
		}
	case r.tokens[start].kind == tokString && (start+1 == end || r.symbolAt(start+1, "::")):
		if value, ok := lexer.StringValue(r.tokens[start].text, r.mode.lexical); ok {
			return value, true
		}
	}
	return unknownPart, false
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

// formattedText is the text PostgreSQL's format builds from pattern, with
// [unknownPart] for each argument. A placeholder is a percent sign, a position,
// flags and a width that may each be left out, and s, I or L. %L writes the
// argument as a literal, and %% is a percent sign.
func formattedText(pattern string) (text string, whole bool) {
	var b strings.Builder
	whole = true
	for {
		before, after, found := strings.Cut(pattern, "%")
		b.WriteString(before)
		if !found {
			return b.String(), whole
		}
		conversion := strings.TrimLeft(after, "0123456789$-*")
		if conversion == "" {
			return b.String(), whole
		}
		switch conversion[0] {
		case '%':
			b.WriteByte('%')
		case 'L':
			b.WriteString("'" + unknownPart + "'")
			whole = false
		default:
			b.WriteString(unknownPart)
			whole = false
		}
		pattern = conversion[1:]
	}
}
