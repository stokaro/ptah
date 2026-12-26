package lintscan

import (
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/lintext"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/dumprestriction"
	"ptah.run/internal/lexer"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlcompound"
)

// Split cuts sql into the statements of mode's dialect and renders each in
// the forms rules read (see [lintext.Statement]).
//
// The scanner keeps a semicolon inside a string, a comment, an executable
// comment or a dollar-quoted body from ending a statement, and so does a
// semicolon inside a compound routine body. That question is
// [sqlcompound]'s, the same one core/sqlutil asks, because a linter that
// answered it differently cut `CREATE PROCEDURE p() BEGIN … ; … END` into
// fragments no parser could model: the routine reached the change model as
// nothing at all, and every body statement after the first reached the rules
// as a statement the migration performs (stokaro/ptah#2069).
//
// A statement's comments are those directly above it. A blank line detaches
// a comment from whatever comes next, and a comment on the line the previous
// statement ends on belongs to that statement: a suppression directive has to
// sit directly above its statement. Measured against atlas community version
// v1.3.0 on `-- atlas:nolint DS103`, a blank line, then a DROP COLUMN, it
// reports data-dependent/alter-column-type and exits 1, while the same two lines with no blank line
// between them exit 0.
//
// A batch separator on a line of its own, SQL Server's GO, ends the statement
// before it as the migrator's splitter ends it, and the separator, its count
// and the comments on its line belong to no statement. Read as a word, GO
// opened the next statement, and every rule that reads a statement's first
// words passed over it: a DROP TABLE after a GO line was not linted at all.
// T-SQL also uses the shared batch reader to find unseparated statements and
// the statements a control-flow block runs. Stored module bodies stay whole.
func Split(sql string, mode Mode) []lintext.Statement {
	if mode.transactSQL {
		return splitTransactSQL(sql, mode)
	}
	return splitSemicolons(sql, mode)
}

// splitSemicolons reads delimiter-separated statements and compound routine
// bodies. It also retains text the T-SQL reader cannot classify, so ordinary
// parse diagnostics can report that incomplete analysis.
//
// A line the migrator's splitter sends nowhere belongs to no statement here
// either: a terminator line, which also ends the statement before it, and a
// \restrict or \unrestrict line of a PostgreSQL dump.
func splitSemicolons(sql string, mode Mode) []lintext.Statement {
	cut := cutter{sql: sql, mode: mode, bodies: newBodies(mode)}
	toks := mode.tokens(sql, scanSQL(sql, mode))
	for i := 0; i < len(toks); i++ {
		tok := toks[i]
		if mode.terminates(sql, tok) || !cut.started() && mode.opensDumpRestriction(sql, tok) {
			i = lineEnd(toks, i)
			cut.batchEnd(tok.line)
			continue
		}
		if end, ok := cut.bodies.inline(sql, tok); ok {
			tok = lintToken{kind: tokString, text: sql[tok.start:end], start: tok.start, end: end, line: tok.line}
			line := tok.line + strings.Count(tok.text, "\n")
			toks = append(toks[:i+1:i+1], mode.tokens(sql, scanAfter(sql, end, line, mode))...)
			cut.code(tok)
			continue
		}
		cut.read(tok)
	}
	cut.end()
	return cut.statements
}

// tokens marks in toks, tokens of sql, the ends no semicolon writes: the
// mode's batch separator lines and the script's client delimiters.
func (m Mode) tokens(sql string, toks []lintToken) []lintToken {
	return delimiterEnds(sql, batchEnds(sql, toks, m), m)
}

// opensDumpRestriction reports whether tok, the first token of a statement,
// opens a \restrict or \unrestrict line ([dumprestriction.Opens]).
func (m Mode) opensDumpRestriction(sql string, tok lintToken) bool {
	if tok.kind != tokOp {
		return false
	}
	return dumprestriction.Opens(
		lexer.Token{Type: lexer.TokenOperator, Value: tok.text},
		*lexer.NewLexerWithOptions(sql[tok.end:], m.lexical),
	)
}

// lineEnd is the index of the token that ends the line toks[i] stands on, or
// of the last token.
func lineEnd(toks []lintToken, i int) int {
	for i+1 < len(toks) && !endsLine(toks[i]) {
		i++
	}
	return i
}

// cutter collects tokens into statements.
type cutter struct {
	sql        string
	mode       Mode
	bodies     bodies
	statements []lintext.Statement
	// toks are the tokens of the statement being read: its first code token,
	// at first, and the ones after it, with the marker of the executable
	// comment that holds the first token before them, when one does. last is
	// the last token that belongs to the statement; white space and comments
	// after it do not. A statement has started when toks holds a code token.
	toks        []lintToken
	first, last int
	// marker is the marker of an executable comment that has opened since the
	// last statement ended and holds no code yet.
	marker []lintToken
	// markers counts the executable comments opened inside the statement.
	markers int
	// pending are the comments read since the last statement ended, and
	// comments those that stand above the statement being read.
	pending, comments []string
	// ended is the line the last statement ended on.
	ended int
}

func (c *cutter) started() bool { return len(c.toks) > 0 }

// read takes the next token.
func (c *cutter) read(tok lintToken) {
	switch tok.kind {
	case tokBatchEnd:
		c.batchEnd(tok.line)
	case tokSemicolon:
		c.semicolon(tok)
	case tokWhitespace, tokComment:
		c.trivia(tok)
	case tokMarkerOpen, tokMarkerClose:
		c.executableMarker(tok)
	default:
		c.bodies.observe(tok)
		c.code(tok)
	}
}

// batchEnd ends the statement being read at a line that belongs to none.
func (c *cutter) batchEnd(line int) {
	c.end()
	c.pending = nil
	c.ended = line
}

// semicolon takes a semicolon: body text, which extends the statement exactly
// as a word would, so a routine keeps the semicolons it was written with, the
// end of the statement, or both, for a PL/SQL block whose own syntax requires
// it.
func (c *cutter) semicolon(tok lintToken) {
	if c.bodies.keeps(tok) {
		c.code(tok)
		return
	}
	if c.bodies.ownsTerminator() {
		c.code(tok)
	}
	c.bodies.reset()
	if c.started() {
		c.end()
		c.ended = tok.line
	}
}

// trivia takes white space or a comment, which starts no statement and is not
// part of one it trails.
func (c *cutter) trivia(tok lintToken) {
	switch {
	case c.started():
		c.toks = append(c.toks, tok)
	case tok.kind == tokComment:
		if tok.line != c.ended {
			c.pending = append(c.pending, tok.text)
		}
	case strings.Count(tok.text, "\n") > 1:
		c.pending = nil
	}
}

// executableMarker takes a marker of an executable comment. A comment that
// opens and closes inside the statement belongs to it whole.
func (c *cutter) executableMarker(tok lintToken) {
	opens := tok.kind == tokMarkerOpen
	if !c.started() {
		c.marker = nil
		if opens {
			c.marker = []lintToken{tok}
		}
		return
	}
	c.toks = append(c.toks, tok)
	switch {
	case opens:
		c.markers++
	case c.markers > 0:
		c.markers--
		c.last = len(c.toks) - 1
	}
}

// code takes a token of the statement's text.
func (c *cutter) code(tok lintToken) {
	if !c.started() {
		c.toks = append(c.toks, c.marker...)
		c.first = len(c.toks)
		c.comments = slices.Clone(c.pending)
		c.pending, c.marker, c.markers = nil, nil, 0
	}
	c.toks = append(c.toks, tok)
	c.last = len(c.toks) - 1
}

// end renders the statement being read, if one has started, and starts the
// next. An executable comment that opens before the statement's first word and
// closes inside it belongs to its text; one that holds the whole statement
// does not.
func (c *cutter) end() {
	c.bodies.reset()
	if !c.started() {
		return
	}
	toks := c.toks[c.first : c.last+1]
	if closesBeforeOpening(toks) {
		toks = c.toks[:c.last+1]
	}
	start, end := toks[0].start, toks[len(toks)-1].end
	stmt := statement(c.sql[start:end], toks, c.mode)
	stmt.Start, stmt.End, stmt.Line, stmt.Comments = start, end, toks[0].line, c.comments
	c.statements = append(c.statements, stmt)
	c.toks, c.comments = nil, nil
}

// closesBeforeOpening reports whether toks close an executable comment that
// opened before them.
func closesBeforeOpening(toks []lintToken) bool {
	depth := 0
	for _, tok := range toks {
		switch tok.kind {
		case tokMarkerOpen:
			depth++
		case tokMarkerClose:
			depth--
		}
		if depth < 0 {
			return true
		}
	}
	return false
}

// statement renders the statement whose text is text and whose tokens are
// toks in the forms rules read. Its place in the file is the caller's to add.
func statement(text string, toks []lintToken, mode Mode) lintext.Statement {
	runs := executed(toks)
	words := mode.spellings.shared(wordsOf(toks))
	stmt := lintext.Statement{SQL: text, Runs: runs, Canonical: canonical(toks), Words: words.upper, SourceWords: words.source}
	if runs == "" {
		runs = text
	}
	stmt.Routine = routineOf(runs, mode)
	return stmt
}

// executed is the text the server runs for a statement with an executable
// comment in it: the statement without the comment's markers. It is empty for
// any other statement, which runs as it is written.
func executed(toks []lintToken) string {
	marked := slices.ContainsFunc(toks, func(tok lintToken) bool {
		return tok.kind == tokMarkerOpen || tok.kind == tokMarkerClose
	})
	if !marked {
		return ""
	}
	var b strings.Builder
	for _, tok := range toks {
		if tok.kind == tokMarkerOpen || tok.kind == tokMarkerClose {
			b.WriteByte(' ')
			continue
		}
		b.WriteString(tok.text)
	}
	return strings.TrimSpace(b.String())
}

// bodies follows the compound body of the statement being read, by the
// question core/sqlutil asks of the same text: which semicolons are body text.
//
// The migrator's splitter reads an executable comment as one token that opens
// and closes nothing. sent is fed what that splitter is fed, so a semicolon
// outside such a comment ends a statement where the migrator ends it: a body
// that opens in a comment some server skips must not take in the statements
// after it. run is fed the comment's text as well, and answers for a semicolon
// inside one, so a trigger mysqldump wraps in a comment stays whole.
type bodies struct {
	sent, run  sqlcompound.State
	executable bool
}

func newBodies(mode Mode) bodies {
	return bodies{
		sent: sqlcompound.New(mode.dialect), run: sqlcompound.New(mode.dialect), executable: mode.executableComments,
	}
}

func (b *bodies) observe(tok lintToken) {
	if !tok.embedded {
		observeCompoundToken(&b.sent, tok)
	}
	if b.executable {
		observeCompoundToken(&b.run, tok)
	}
}

// keeps reports whether tok, a semicolon, is body text.
func (b *bodies) keeps(tok lintToken) bool {
	kept := b.executable && b.run.KeepSemicolonInsideStatement()
	if tok.embedded {
		return kept
	}
	return b.sent.KeepSemicolonInsideStatement()
}

// ownsTerminator reports that the semicolon [bodies.keeps] just declined is
// part of the statement as well as its end.
func (b *bodies) ownsTerminator() bool { return b.sent.TerminatorBelongsToStatement() }

func (b *bodies) reset() {
	b.sent.Reset()
	b.run.Reset()
}

// inline reports whether tok opens the code of an inline call spec, and where
// the code ends ([sqlcompound.State.InlineBody]).
func (b *bodies) inline(sql string, tok lintToken) (int, bool) {
	if tok.trivia() || tok.kind == tokBatchEnd {
		return 0, false
	}
	return b.sent.InlineBody(sql, tok.start)
}

// observeCompoundToken feeds one token to the compound-body tracker the way
// core/sqlutil feeds it the same text, so the linter and the migrator cut a
// statement at the same semicolon. Words and punctuation are fed on every
// dialect: YQL reads the braces around a lambda's body, PL/SQL reads the
// parentheses inside a unit, and a routine's header is read by its parameter
// list.
//
// The shared lexer reads a backticked or bracketed name as an identifier and
// a double-quoted one as a string, on every dialect, so core/sqlutil feeds the
// first as a word and the second as a literal, and so does this. Both matter
// to MySQL. Left out, the backticked label of CREATE PROCEDURE p() `l`: BEGIN
// and the backticked name of ALTER EVENT `e` DO BEGIN leave BEGIN opening no
// body, and the quoted operand of ELSE `c` END leaves its END reading as a
// column.
func observeCompoundToken(compound *sqlcompound.State, tok lintToken) {
	switch {
	case tok.kind == tokWord, tok.kind == tokQuotedIdent && !strings.HasPrefix(tok.text, `"`):
		compound.Word(tok.text)
	case tok.kind == tokOp:
		compound.Symbol(tok.text)
	case tok.kind == tokString, tok.kind == tokQuotedIdent:
		compound.Literal()
	}
}

// canonical renders a statement in its display form: comments removed,
// every whitespace run collapsed to one space, everything except string
// literals and quoted identifiers uppercased.
func canonical(toks []lintToken) string {
	var b strings.Builder
	pendingSpace := false
	for _, tok := range toks {
		if tok.trivia() {
			// A comment separates tokens exactly like whitespace does
			// (DROP/*x*/TABLE must not canonicalize to DROPTABLE).
			pendingSpace = b.Len() > 0
			continue
		}
		if pendingSpace {
			b.WriteByte(' ')
			pendingSpace = false
		}
		b.WriteString(tok.upper())
	}
	return b.String()
}

// upper is the token's text as rules compare it: a bare word in upper case,
// and a string literal or a quoted identifier as written, so a quoted name
// never collides with a SQL keyword.
func (t lintToken) upper() string {
	if t.kind == tokString || t.kind == tokQuotedIdent {
		return t.text
	}
	return strings.ToUpper(t.text)
}

// Words renders sql as the word sequence rules scan (see
// [lintext.Statement.Words]).
func Words(sql string, mode Mode) []string {
	return wordsOf(scanSQL(sql, mode)).upper
}

// statementWords are the words of a statement in both forms, one entry of
// each per token.
type statementWords struct {
	upper, source []string
}

func wordsOf(toks []lintToken) statementWords {
	var words statementWords
	for _, tok := range toks {
		if tok.trivia() {
			continue
		}
		words.upper = append(words.upper, tok.upper())
		words.source = append(words.source, tok.text)
	}
	return words
}

// routineOf parses a statement that defines a routine, returning nil for one
// that does not and for a mode no dialect was given to.
//
// A cheap word test comes first so that an ordinary migration, which defines
// no routine, pays nothing.
func routineOf(sql string, mode Mode) *lintext.Routine {
	if strings.TrimSpace(mode.dialect) == "" || !MayDefineRoutine(sql) {
		return nil
	}
	list, err := parser.NewParser(sql, parser.WithDialect(mode.dialect), parser.WithSingleBatch()).Parse()
	if err != nil || list == nil {
		return nil
	}
	for _, node := range list.Statements {
		if body, ok := routineBodySQL(node); ok {
			return &lintext.Routine{BodyWords: Words(body, mode)}
		}
	}
	return nil
}

// MayDefineRoutine is the cheap test that keeps the routine parse off every
// statement that cannot define a routine. The lint host asks it too, for a run
// whose statements nothing parsed because it named no dialect.
func MayDefineRoutine(sql string) bool {
	upper := strings.ToUpper(sql)
	return strings.Contains(upper, "FUNCTION") || strings.Contains(upper, "PROCEDURE")
}

// routineBodySQL returns the body text of whichever node a routine arrived as.
//
// Two node types, because a CREATE FUNCTION the shared grammar reads is a
// function node and a routine a dialect's routine grammar reads is a routine
// node. The third, the opaque node, is the one the parser preserves verbatim
// when no grammar claimed it, so there is no parsed body to read.
func routineBodySQL(node ast.Node) (string, bool) {
	switch routine := node.(type) {
	case *ast.CreateFunctionNode:
		return routine.Body, true
	case *ast.RoutineNode:
		return routine.Body.SQL, true
	default:
		return "", false
	}
}

// batchEnds returns toks with each batch separator line of mode's dialect --
// the separator, the count and the comments after it, and the line break that
// ends the line -- as one tokBatchEnd token.
func batchEnds(sql string, toks []lintToken, mode Mode) []lintToken {
	if mode.scripts.BatchSeparator == "" {
		return toks
	}
	marked := make([]lintToken, 0, len(toks))
	for i := 0; i < len(toks); i++ {
		if !mode.separates(sql, toks[i]) {
			marked = append(marked, toks[i])
			continue
		}
		first := toks[i]
		i = lineEnd(toks, i)
		marked = append(marked, lintToken{
			kind: tokBatchEnd, text: sql[first.start:toks[i].end], start: first.start, end: toks[i].end, line: first.line,
		})
	}
	return marked
}

// delimiterEnds marks where the script's client delimiter directives end a
// statement: each `DELIMITER` line, and each delimiter one declared, becomes a
// batch end that belongs to no statement. Under `DELIMITER //` a statement
// runs to the `//` whatever a body the block tracker reads in it holds open,
// as the statement splitter of `migrations up` cuts it, so the linter reads
// the statements the migrator runs ([clientdelimiter.Script.Boundaries]). A
// token a boundary falls inside, such as `END$$`, which MySQL's lexer reads
// as one name, is cut around it.
func delimiterEnds(sql string, toks []lintToken, mode Mode) []lintToken {
	boundaries := dialectlexer.ClientDelimiters(sql, mode.dialect, capability.Capabilities{}).Boundaries()
	if len(boundaries) == 0 {
		return toks
	}
	marked := make([]lintToken, 0, len(toks)+len(boundaries))
	next := 0
	for _, tok := range toks {
		for {
			for next < len(boundaries) && boundaries[next].End <= tok.start {
				next++
			}
			if next == len(boundaries) || boundaries[next].Start >= tok.end {
				marked = append(marked, tok)
				break
			}
			span := boundaries[next]
			if tok.start < span.Start {
				marked = append(marked, tokenPart(sql, tok, tok.start, span.Start))
			}
			if last := len(marked) - 1; last < 0 || marked[last].kind != tokBatchEnd || marked[last].start != span.Start {
				marked = append(marked, lintToken{
					kind: tokBatchEnd, text: sql[span.Start:span.End], start: span.Start, end: span.End,
					line: tok.line + strings.Count(sql[tok.start:max(tok.start, span.Start)], "\n"),
				})
			}
			if tok.end <= span.End {
				break
			}
			tok = tokenPart(sql, tok, span.End, tok.end)
		}
	}
	return marked
}

// tokenPart is the part of tok from start to end, of tok's kind.
func tokenPart(sql string, tok lintToken, start, end int) lintToken {
	return lintToken{
		kind: tok.kind, text: sql[start:end], start: start, end: end,
		line: tok.line + strings.Count(sql[tok.start:start], "\n"), embedded: tok.embedded,
	}
}

// endsLine reports whether tok ends the line it is on: whitespace or a comment
// that holds a line break.
func endsLine(tok lintToken) bool {
	return (tok.kind == tokWhitespace || tok.kind == tokComment) && strings.ContainsAny(tok.text, "\r\n")
}
