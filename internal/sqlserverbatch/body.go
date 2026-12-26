package sqlserverbatch

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlcompound"
)

// ErrAmbiguousBody is what the error of [Body.EndsBefore] and [RoutineEnd]
// matches with [errors.Is] when the text leaves untold where a routine's body
// ends.
var ErrAmbiguousBody = errors.New("cannot tell where the routine body ends")

// AmbiguousBodyError reports a declaration after the first statement of a
// routine's body, where the text does not say whether it is part of the body.
type AmbiguousBodyError struct {
	// Offset is where in the text the declaration starts.
	Offset int
	// Keyword is the word it starts with, in upper case.
	Keyword string
}

// Error returns [ErrAmbiguousBody]'s text and the remedy.
func (e *AmbiguousBodyError) Error() string {
	return fmt.Sprintf("%s: %s", ErrAmbiguousBody, e.Remedy())
}

// Remedy says what the reader found, how the server reads it and what to write.
func (e *AmbiguousBodyError) Remedy() string {
	return e.Keyword + " can be part of the body or stand after it, and no GO line follows. " +
		"SQL Server reads it as part of the body; write GO where the body ends"
}

// Unwrap returns [ErrAmbiguousBody].
func (e *AmbiguousBodyError) Unwrap() error {
	return ErrAmbiguousBody
}

// Body follows the body of a procedure or a trigger, token by token, and says
// where it ends before its batch does. The server stores the whole batch as
// the body, so a script that writes no GO after a routine loses the statements
// it meant to run next: they become part of the body, and nothing says so.
//
// Two readers ask, and one type answers both: the schema file reader
// (internal/routineext/sqlserver), which takes the body into the desired
// schema, and the statement splitter of ptah.run/core/sqlutil with its check
// VerifyRoutineBodiesEnd, which decide what a migration sends. A declaration
// that one of them read as the next object and the other as part of the body
// would be an object the schema holds and the migration never creates, or the
// reverse, so neither may keep a list of its own of what counts as a
// declaration or of where the end is untold. The type stands in this package
// because both read their batches with it already, and it needs nothing of
// either.
//
// Feed it every token in order: ask [Body.EndsBefore] at each, then give it to
// [Body.Read]. The zero value is not ready for use; see [NewBody].
type Body struct {
	// header reports that the AS that opens the body is not read yet, and
	// parens counts the parentheses open in the header, and in the body outside
	// every block.
	header bool
	parens int
	// previous and beforePrevious are the last two significant tokens read,
	// in upper case.
	previous, beforePrevious string
	depth                    Depth
	// started reports that the body has a token, start is where the first one
	// stands, and opensWithBlock reports that it opened a block.
	started, opensWithBlock bool
	start                   int
	// closed is the offset after the END that closed the last open block, or
	// 0 while none has, and trailing reports a token other than a semicolon
	// after it.
	closed   int
	trailing bool
	// firstClosed is closed for the first such END, and extended reports a
	// token other than a semicolon after it, so that a body that opens with a
	// block is more than that block.
	firstClosed int
	extended    bool
	// catch reports an END whose CATCH completes the block it closes.
	catch bool
	// later reports that the statement being read, outside every block or with
	// the open block in it, is not the body's first. The first one is the
	// body's whatever follows, and a later one may stand after the body.
	later bool
	// ended reports a semicolon or the END of a block after which only ELSE
	// goes on with the statement, branch an IF, a WHILE or an ELSE whose own
	// statement has not started, and ifLater the later of the last IF, which
	// its ELSE belongs to.
	ended, branch, ifLater bool
	// lastEnd is the offset after the last significant token.
	lastEnd int
}

// NewBody returns the follower of a body. With header, the tokens start in the
// routine's header, before the AS that opens the body; without it, at the
// body's first token.
func NewBody(header bool) *Body {
	return &Body{header: header}
}

// Start returns where the body's first token stands, and false while none was
// read.
func (b *Body) Start() (int, bool) {
	return b.start, b.started
}

// InBlock reports whether a BEGIN ... END block of the body is open.
func (b *Body) InBlock() bool {
	return b.depth.Blocks > 0
}

// End is where a body that runs to limit ends: at the END of its last block
// where nothing but semicolons and comments follows it.
func (b *Body) End(limit int) int {
	if b.closed > 0 && !b.trailing {
		return b.closed
	}
	return limit
}

// EndsBefore reports whether the body ends before the statement that tok, a
// token of text, starts, and where. It ends in two places: before a statement
// that must open its batch ([OpensBatch]), which no body holds, and at the END
// of a body that is one block, where the statement right after it declares an
// object.
//
// Any other declaration in a statement after the body's first leaves the end
// untold, also one in a block of that statement, as in IF OBJECT_ID('t') IS
// NULL BEGIN CREATE TABLE t (id int) END. The error is an
// [*AmbiguousBodyError]. stated says whether the text itself ends the body
// after tok, with a GO line or a delimiter the script declared. Then the
// server's reading holds, and a declaration is part of the body. It is asked
// only where the answer decides.
func (b *Body) EndsBefore(text string, tok lexer.Token, stated func() bool) (end int, ends bool, err error) {
	if b.header || !b.started || b.depth.Cases > 0 || !b.statementMayStart() {
		return 0, false, nil
	}
	keyword := strings.ToUpper(tok.Value)
	if !slices.Contains(boundaryKeywords, keyword) {
		return 0, false, nil
	}
	// Outside a block the declaration starts a statement of the body, unless
	// it is the one an IF, a WHILE or an ELSE runs.
	later := b.later || !b.InBlock() && (b.ended || !b.branch)
	switch {
	case OpensBatch(text[tok.Start:]):
		if b.InBlock() {
			return 0, false, nil
		}
		return b.End(b.lastEnd), true, nil
	case !later || !b.declaresObject(text, keyword, tok) || stated():
		return 0, false, nil
	case b.opensWithBlock && !b.extended && !b.InBlock():
		return b.firstClosed, true, nil
	default:
		return 0, false, &AmbiguousBodyError{Offset: tok.Start, Keyword: keyword}
	}
}

// Read takes tok, a token of text, into the body.
func (b *Body) Read(text string, tok lexer.Token) {
	switch {
	case trivia(tok):
	case tok.Type == lexer.TokenSemicolon:
		b.previous, b.lastEnd = ";", tok.End
		b.ended = b.ended || b.started && !b.depth.open()
	case b.catch && strings.EqualFold(tok.Value, "CATCH"):
		b.note("CATCH", tok)
		b.catch = false
		b.close(tok.End)
	case b.header:
		value := strings.ToUpper(tok.Value)
		previous, beforePrevious := b.previous, b.beforePrevious
		b.note(value, tok)
		b.readHeader(value, previous, beforePrevious)
	default:
		b.readBody(text, tok)
	}
}

func (b *Body) readBody(text string, tok lexer.Token) {
	first, variable := !b.started, b.previous == "@"
	if !b.depth.open() {
		b.follow(text, tok, first)
	}
	b.note(strings.ToUpper(tok.Value), tok)
	if tok.Type != lexer.TokenIdentifier || variable {
		return
	}
	closed := b.depth.Read(text, tok)
	b.opensWithBlock = b.opensWithBlock || first && b.depth.Blocks == 1
	if !closed {
		return
	}
	// END TRY is followed by its CATCH block, and END CATCH closes with the
	// word after it.
	switch nextWord(text, tok.End) {
	case "TRY":
	case "CATCH":
		b.catch = true
	default:
		b.close(tok.End)
	}
}

// follow keeps later up to date at tok, a token of text outside every block.
// first reports the body's first token.
func (b *Body) follow(text string, tok lexer.Token, first bool) {
	word := strings.ToUpper(tok.Value)
	if b.ended && word != "ELSE" {
		b.later, b.branch = true, false
	}
	b.ended = false
	switch {
	case word == "(":
		b.parens++
	case word == ")":
		b.parens--
	case b.parens > 0 || tok.Type != lexer.TokenIdentifier || b.previous == "@" || b.previous == ".":
	case word == "ELSE":
		b.later, b.branch = b.ifLater, true
	case word == "BEGIN" && nextWord(text, tok.End) == "CATCH":
		// The block goes on with the TRY block before it.
	case word == "UPDATE" && nextWord(text, tok.End) == "(":
		// UPDATE(column) is a condition of a trigger.
	case slices.Contains(statementWords, word):
		b.later = b.later || !first && !b.branch
		b.branch = word == "IF" || word == "WHILE"
		if word == "IF" {
			b.ifLater = b.later
		}
	}
}

// readHeader follows the header to the AS that opens the body, which is
// neither the AS of EXECUTE AS nor one that precedes a parameter's type, as in
// @a AS INT.
func (b *Body) readHeader(value, previous, beforePrevious string) {
	switch value {
	case "(":
		b.parens++
	case ")":
		b.parens--
	case "AS":
		b.header = b.parens > 0 || previous == "EXECUTE" || previous == "EXEC" || beforePrevious == "@"
	}
}

// note records the significant token tok, whose value in upper case is value.
func (b *Body) note(value string, tok lexer.Token) {
	if !b.started && !b.header {
		b.started, b.start = true, tok.Start
	}
	b.trailing = b.trailing || b.closed > 0
	b.extended = b.extended || b.firstClosed > 0
	b.beforePrevious, b.previous = b.previous, value
	b.lastEnd = tok.End
}

// close records the END of a block that left none open.
func (b *Body) close(end int) {
	b.ended = true
	b.closed, b.trailing = end, false
	if b.firstClosed == 0 {
		b.firstClosed = end
	}
}

// statementMayStart reports whether the token before the current one leaves
// room for a statement to start: GRANT CREATE TABLE and REVOKE GRANT OPTION
// FOR CREATE TABLE name a permission, and WITH GRANT OPTION a clause.
func (b *Body) statementMayStart() bool {
	return !slices.Contains([]string{"GRANT", "DENY", "REVOKE", "FOR", "WITH", ",", "@", ".", "("}, b.previous)
}

// boundaryKeywords are the words a statement starts with that can end the
// body before it: the ones that open a batch and the declarations.
var boundaryKeywords = []string{"CREATE", "ALTER", "GRANT", "DENY", "REVOKE", "EXEC", "EXECUTE"}

// declaresObject reports whether the statement of text that starts at tok with
// keyword, one of [boundaryKeywords], is one a schema file or a migration may
// state on its own.
func (b *Body) declaresObject(text, keyword string, tok lexer.Token) bool {
	// How far the name of a table, of an index with the table it is on, or of
	// a called procedure reaches.
	const enough = 16
	words := leadingWords(text[tok.End:], enough)
	switch {
	case keyword == "GRANT" || keyword == "DENY" || keyword == "REVOKE":
		return true
	case len(words) == 0:
		return false
	case keyword == "CREATE":
		return !namesTemporary(words)
	case keyword == "ALTER":
		return slices.Contains([]string{"TABLE", "SCHEMA", "SEQUENCE", "ROLE", "AUTHORIZATION", "SECURITY"}, words[0]) &&
			!namesTemporary(words)
	default:
		return commentCall(words) || b.guarded() && schemaCall(words)
	}
}

// guarded reports whether the current token follows a condition that ends in
// IS NULL.
func (b *Body) guarded() bool {
	return b.beforePrevious == "IS" && b.previous == "NULL"
}

// commentCall reports whether the words after EXEC call the procedure that
// gives an object its comment, with or without a variable for its return code.
func commentCall(words []string) bool {
	if at := slices.Index(words, "="); words[0] == "@" && at >= 0 {
		words = words[at+1:]
	}
	return strings.Trim(lastPart(words), "[]") == "SP_ADDEXTENDEDPROPERTY"
}

// schemaCall reports whether the words after EXEC are the call Ptah writes
// for a schema, which SQL Server creates in no other way under a condition:
//
//	IF SCHEMA_ID('app') IS NULL
//	    EXEC('CREATE SCHEMA [app]');
//
// Any other dynamic SQL is a statement of the body, whatever its text creates.
func schemaCall(words []string) bool {
	if len(words) < 3 || words[0] != "(" || words[2] != ")" {
		return false
	}
	return strings.HasPrefix(words[1], "'CREATE SCHEMA [") && strings.HasSuffix(words[1], "]'")
}

// namesTemporary reports whether the words after CREATE or ALTER name a
// temporary table, or an index or statistics on one, which declare nothing.
func namesTemporary(words []string) bool {
	table := words[1:]
	if words[0] != "TABLE" {
		table = words[slices.Index(words, "ON")+1:]
	}
	return strings.HasPrefix(strings.TrimPrefix(lastPart(table), "["), "#")
}

// lastPart returns the last part of the name words start with, whose parts a
// period separates, or "" for no words.
func lastPart(words []string) string {
	for i, word := range words {
		if word != "." && (i+1 == len(words) || words[i+1] != ".") {
			return word
		}
	}
	return ""
}

// RoutineEnd reports whether the routine that text starts with ends before
// text does, and where, as [Body.EndsBefore] says. stated says whether the
// script ends the routine itself where text ends, with a GO line or a
// delimiter it declared. The error is an [*AmbiguousBodyError] whose offset is
// in text.
//
// It answers for a CREATE, an ALTER or a CREATE OR ALTER of a procedure or a
// trigger, comments before it included. Any other text ends nowhere sooner: a
// function's body is one block or one RETURN, and the server refuses a batch
// with a declaration after it.
func RoutineEnd(text string, stated bool) (end int, ends bool, err error) {
	header, ok := routineHeader(text)
	if !ok {
		return 0, false, nil
	}
	body := NewBody(true)
	lex := lexer.NewLexerWithOptions(text, dialectlexer.Options(platform.SQLServer))
	for tok := lex.NextToken(); tok.Type != lexer.TokenEOF; tok = lex.NextToken() {
		if tok.Start < header || trivia(tok) {
			continue
		}
		end, ends, err := body.EndsBefore(text, tok, func() bool { return stated })
		if ends || err != nil {
			return end, ends, err
		}
		body.Read(text, tok)
	}
	return 0, false, nil
}

// routineHeader returns the offset after the words that open a procedure's or
// a trigger's definition at the start of text, and false for any other text.
func routineHeader(text string) (int, bool) {
	// The words that tell are the first four: CREATE OR ALTER PROCEDURE.
	const enough = 4
	p := &parser{text: text, tokens: leadingTokens(text, enough)}
	if !p.module(0) {
		return 0, false
	}
	at := slices.IndexFunc(p.tokens, func(tok lexer.Token) bool {
		return slices.Contains([]string{"PROC", "PROCEDURE", "TRIGGER"}, strings.ToUpper(tok.Value))
	})
	if at < 0 {
		return 0, false
	}
	return p.tokens[at].End, true
}

// Depth counts the BEGIN ... END blocks and the CASE expressions open at a
// token of a routine's body. The zero value has none open.
//
// It follows a body to where it ends and does not check it, as [Read] does:
// text whose blocks the server refuses is still followed.
type Depth struct {
	Blocks, Cases int
}

// open reports whether a block or a CASE is open. No statement of the body
// itself starts inside either.
func (d *Depth) open() bool {
	return d.Blocks > 0 || d.Cases > 0
}

// Read takes tok, an identifier of text that is no variable's name, and
// reports whether it is the END that closed the last open block.
func (d *Depth) Read(text string, tok lexer.Token) (closed bool) {
	switch strings.ToUpper(tok.Value) {
	case "BEGIN":
		if sqlcompound.SQLServerBeginOpensBlock(nextWord(text, tok.End)) {
			d.Blocks++
		}
	case "CASE":
		d.Cases++
	case "END":
		switch {
		case !sqlcompound.SQLServerEndClosesBlock(nextWord(text, tok.End)):
		case d.Cases > 0:
			d.Cases--
		case d.Blocks > 0:
			d.Blocks--
			return d.Blocks == 0
		}
	}
	return false
}

// nextWord returns the first significant token of text from offset on, in
// upper case, or "" at the end of text.
func nextWord(text string, offset int) string {
	words := leadingWords(text[offset:], 1)
	if len(words) == 0 {
		return ""
	}
	return words[0]
}

// leadingWords returns up to limit significant tokens of text, in upper case,
// through the first semicolon.
func leadingWords(text string, limit int) []string {
	words := make([]string, 0, limit)
	for _, tok := range leadingTokens(text, limit) {
		if tok.Type == lexer.TokenSemicolon {
			break
		}
		words = append(words, strings.ToUpper(tok.Value))
	}
	return words
}

// leadingTokens returns up to limit significant tokens of text.
func leadingTokens(text string, limit int) []lexer.Token {
	tokens := make([]lexer.Token, 0, limit)
	lex := lexer.NewLexerWithOptions(text, dialectlexer.Options(platform.SQLServer))
	for tok := lex.NextToken(); tok.Type != lexer.TokenEOF && len(tokens) < limit; tok = lex.NextToken() {
		if !trivia(tok) {
			tokens = append(tokens, tok)
		}
	}
	return tokens
}

// trivia reports whitespace and comments, which are no word of a statement.
func trivia(tok lexer.Token) bool {
	return tok.Type == lexer.TokenWhitespace || tok.Type == lexer.TokenComment
}
