package sqlserverbatch

import (
	"strings"
	"unicode"

	"ptah.run/internal/lexer"
)

// ExecText returns the text an EXEC statement runs when the statement writes
// that text as string literals, with or without the N in front of each:
//
//	EXEC ('...')
//	EXECUTE (N'...' + '...')
//	EXEC ('...') AS USER = 'app'
//	EXEC sp_executesql N'...'
//	EXEC sys.sp_executesql @stmt = N'...', N'@p int', @p = 1
//	EXEC [sp_executesql] N'...'
//	sp_executesql N'...'
//
// The last form opens its batch, where the server needs no EXEC. The text is the
// value of the literals, each doubled quote read as one. ok is false for every
// other statement, and for an EXEC whose text the server computes when it runs
// it, from a variable, or sends to a linked server with AT. [ExecDatabase] names
// the database the text runs in where that is another one. [ExecUnread] says why
// nothing that reads the migration file sees that text whole.
func ExecText(statement string) (text string, ok bool) {
	literal, ok := ExecLiteral(statement)
	return literal.Text, ok
}

// Literal is the text the string literals of an EXEC spell ([ExecLiteral]),
// and where it stands in the statement.
type Literal struct {
	// Text is the value of the literals in their order, each doubled quote
	// read as one.
	Text string
	// parts are the literals of the text.
	parts []literalPart
}

// literalPart is one string literal of a [Literal].
type literalPart struct {
	// text is where the literal's value starts in the text.
	text int
	// start and end are the byte range of the value in the statement, inside
	// the quotes, doubled quotes included.
	start, end int
}

// Range returns the byte range of the statement that holds the bytes of l.Text
// from start to end, of which there is at least one. A range that spans two
// literals takes in what joins them.
func (l Literal) Range(start, end int) (from, to int) {
	last := l.offset(end - 1)
	if l.Text[end-1] == '\'' {
		last++
	}
	return l.offset(start), last + 1
}

// offset returns the byte offset in the statement of byte i of l.Text. Each
// doubled quote before i is two bytes of the statement and one of the text, so
// the two offsets part where a literal holds one.
func (l Literal) offset(i int) int {
	part := l.parts[0]
	for _, next := range l.parts[1:] {
		if next.text <= i {
			part = next
		}
	}
	at := part.start
	for read := part.text; read < i && at < part.end; read++ {
		if l.Text[read] == '\'' {
			at++
		}
		at++
	}
	return at
}

// ExecLiteral is [ExecText] that also says where the text stands in
// statement, so a reader that reports positions can report the statements
// the text holds at their place in the file.
func ExecLiteral(statement string) (Literal, bool) {
	exec, ok := readExec(statement)
	if !ok || exec.remote || exec.computed {
		return Literal{}, false
	}
	return exec.literal, true
}

// ExecUnread reports an EXEC that runs a text the statement does not write
// whole: one a variable is a part of, or one sent to a linked server with AT.
// text is what its literals spell, with an underscore for each variable, and
// empty for a text another server runs. ok is false for any other statement,
// an EXEC of a procedure among them.
func ExecUnread(statement string) (text string, ok bool) {
	exec, ok := readExec(statement)
	switch {
	case !ok || !exec.remote && !exec.computed:
		return "", false
	case exec.remote:
		return "", true
	default:
		return exec.literal.Text, true
	}
}

// ExecDatabase is the server and the database an EXEC of a text runs it in, as
// the statement writes them. Each is empty where the statement names none, and
// with both empty the text runs in the database of the session. sp_executesql
// runs where the name in front of it says, as in
//
//	EXEC other.sys.sp_executesql N'...'
//	EXEC other..sp_executesql N'...'
//	EXEC srv.other.sys.sp_executesql N'...'
//
// The server may be the one that runs the statement, under a name of its own.
func ExecDatabase(statement string) (server, database string) {
	exec, _ := readExec(statement)
	return exec.server, exec.database
}

// execution is the text an EXEC runs.
type execution struct {
	// literal is what the literals of the text spell, with an underscore for
	// each variable among them, and computed says it has one.
	literal  Literal
	computed bool
	// remote says an AT names the linked server that runs the text.
	remote bool
	// server and database are those in front of sp_executesql, as written.
	server, database string
}

// readExec reads an EXEC that runs a text: one with the text in parentheses,
// and sp_executesql, which may open its batch with no EXEC.
func readExec(statement string) (execution, bool) {
	trimmed := strings.TrimSpace(statement)
	lead := len(statement) - len(strings.TrimLeftFunc(statement, unicode.IsSpace))
	p, err := newParser(trimmed)
	if err != nil {
		return execution{}, false
	}
	end := len(p.tokens)
	if end > 0 && p.tokens[end-1].Type == lexer.TokenSemicolon {
		end--
	}
	first := 0
	if word := p.keyword(0); word == "EXEC" || word == "EXECUTE" {
		first = 1
	}
	if first == 1 && p.op(first, "(") {
		return p.execParenthesized(lead, end)
	}
	// The status of the procedure may be stored: EXEC @rc = sp_executesql ...
	if p.variable(first) && p.op(first+1, "=") {
		first += 2
	}
	name := p.afterName(first)
	if name == first {
		return execution{}, false
	}
	server, database, procedure := p.procedureName(first, name)
	if !strings.EqualFold(strings.Trim(procedure, `[]"`), "sp_executesql") {
		return execution{}, false
	}
	first = name
	// The server takes the first argument for the text whatever name it has:
	// @stmt, @statement or any other.
	if first < end && p.variable(first) && p.op(first+1, "=") {
		first += 2
	}
	// The argument of a procedure is one value, never a concatenation.
	exec, next, ok := p.execText(first, lead)
	exec.server, exec.database = server, database
	return exec, ok && (next == end || p.op(next, ",")) && next <= first+2
}

// procedureName splits the name whose tokens stand from first to end into its
// parts, as written. A part the name leaves out is empty.
func (p *parser) procedureName(first, end int) (server, database, procedure string) {
	parts := []string{"", "", "", ""}
	for index := first; index < end; index++ {
		if p.op(index, ".") {
			parts = append(parts, "")
			continue
		}
		parts[len(parts)-1] = p.tokens[index].Value
	}
	parts = parts[len(parts)-4:]
	return parts[0], parts[1], parts[3]
}

// execParenthesized reads the EXEC ( text ) whose words end at end.
func (p *parser) execParenthesized(lead, end int) (execution, bool) {
	exec, next, ok := p.execText(2, lead)
	if !ok {
		return execution{}, false
	}
	// Arguments for the text's parameter markers may follow it.
	if p.op(next, ",") {
		next = p.closingParenthesis(1)
	}
	if next < 0 || !p.op(next, ")") {
		return execution{}, false
	}
	exec.remote, ok = p.execOptions(next+1, end)
	return exec, ok
}

// execOptions reads what may stand between the parenthesis that closes the
// text of an EXEC and the statement's end: AS and the user or the login that
// runs it, or AT and the linked server that does. ok is false where anything
// else stands there.
func (p *parser) execOptions(index, end int) (remote, ok bool) {
	switch {
	case index == end:
		return false, true
	case p.keyword(index) == "AS":
		return false, true
	case p.keyword(index) == "AT":
		return true, true
	default:
		return false, false
	}
}

// execText reads the text of an EXEC at index, string literals and variables
// joined with +, and returns it and the index after it. Its positions count
// from lead bytes before the text the parser read.
func (p *parser) execText(index, lead int) (execution, int, bool) {
	var exec execution
	for {
		if literal, next, ok := p.literal(index); ok {
			part := literalPart{text: len(exec.literal.Text), start: lead + literal.Start + 1, end: lead + literal.End - 1}
			exec.literal.parts = append(exec.literal.parts, part)
			exec.literal.Text += strings.ReplaceAll(literal.Value[1:len(literal.Value)-1], "''", "'")
			index = next
		} else {
			if !p.variable(index) {
				return execution{}, 0, false
			}
			exec.literal.Text += "_"
			exec.computed = true
			index++
		}
		if !p.op(index, "+") {
			return exec, index, true
		}
		index++
	}
}

// variable reports whether a variable stands at index.
func (p *parser) variable(index int) bool {
	return index < len(p.tokens) && strings.HasPrefix(p.tokens[index].Value, "@")
}

// literal returns the token of the string literal at index, past the N that
// may stand against its opening quote, and the index after it.
func (p *parser) literal(index int) (lexer.Token, int, bool) {
	if index < len(p.tokens) && strings.EqualFold(p.tokens[index].Value, "N") && index+1 < len(p.tokens) &&
		p.tokens[index+1].Start == p.tokens[index].End {
		index++
	}
	if index >= len(p.tokens) {
		return lexer.Token{}, 0, false
	}
	tok := p.tokens[index]
	if tok.Type != lexer.TokenString || len(tok.Value) < 2 || tok.Value[0] != '\'' || tok.Value[len(tok.Value)-1] != '\'' {
		return lexer.Token{}, 0, false
	}
	return tok, index + 1, true
}

// CalledProcedure returns the name of the procedure that text, one batch, calls
// when that call is all the batch does:
//
//	EXEC p
//	EXECUTE @result = dbo.p 1
//	dbo.p 1
//	INSERT INTO t EXEC p
//
// name holds the parts the batch writes, without brackets or quotes. ok is
// false for every other batch, for an EXEC that names the procedure in a
// variable, and for one that sends the call to a linked server.
func CalledProcedure(text string) (name []string, ok bool) {
	statements, err := Read(text)
	if err != nil || len(statements) != 1 {
		return nil, false
	}
	call := statements[0]
	if call.Kind == Simple && len(call.Statements) == 1 {
		// The EXEC whose rows an INSERT stores.
		call = call.Statements[0]
	}
	p, err := newParser(call.SQL)
	if err != nil {
		return nil, false
	}
	at := 0
	if call.Kind == Simple && isExecute(p.keyword(0)) && p.word(1) != "AS" {
		at = 1
	} else if call.Kind != Call {
		return nil, false
	}
	variable := func() bool { return at < len(p.tokens) && strings.HasPrefix(p.tokens[at].Value, "@") }
	if variable() && p.op(at+1, "=") {
		at += 2
	}
	if variable() {
		return nil, false
	}
	end := p.afterName(at)
	for ; at < end; at++ {
		if !p.op(at, ".") {
			name = append(name, plainName(p.tokens[at].Value))
		}
	}
	return name, len(name) > 0
}

// plainName is a name without the brackets or the double quotes around it.
func plainName(name string) string {
	switch {
	case len(name) < 2:
		return name
	case name[0] == '[' && name[len(name)-1] == ']':
		return strings.ReplaceAll(name[1:len(name)-1], "]]", "]")
	case name[0] == '"' && name[len(name)-1] == '"':
		return strings.ReplaceAll(name[1:len(name)-1], `""`, `"`)
	default:
		return name
	}
}
