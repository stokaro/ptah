package sqlutil

import (
	"slices"
	"strings"
	"unicode"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/clientdelimiter"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlbatch"
	"ptah.run/internal/sqlcompound"
	"ptah.run/internal/sqlserverbatch"
)

// splitTransactSQL cuts a script of a dialect whose text is T-SQL
// (sqlserverbatch.Reads) into the statements Ptah sends one by one: sent holds
// each as [SplitSQLStatementsForDialect] returns it, and sources each as
// [SplitSourceStatements] does, so the two lists are cut at the same places.
// sent is never nil, as [SplitSQLStatementsForDialect] promises.
//
// A GO line ends a batch, as [SplitSQLStatementsForDialect] documents. Inside a
// batch a piece never ends inside a statement: statements end where SQL Server
// ends them, as internal/sqlserverbatch reads the batch, so a BEGIN ... END
// block, a TRY block with its CATCH block, and an IF or a WHILE with the
// statements it runs are each one statement. A piece ends at the semicolon
// after a statement. A MERGE keeps its semicolon, which the server requires
// (Msg 10713); every other statement is sent without the one that ends it.
//
// Statements written with no semicolon between them stay in one piece, which
// the server runs as one batch, as sqlcmd sends them. Each piece runs as a
// batch of its own, and a variable lives in its batch, so cutting them apart
// would end the scope of a DECLARE before the statement that reads it. For the
// same reason a statement that needs the rest of its batch keeps it in its
// piece, semicolons included, up to the GO line (see [batchScoped] and
// [readLater]): a DECLARE whose variable a later statement reads, a label and
// a GOTO, which jump within the batch, and a RETURN, which ends it.
//
// The server reads the rest of a batch as the body of CREATE PROCEDURE,
// FUNCTION, TRIGGER or VIEW, and as the elements of CREATE SCHEMA, and each
// must open its batch (Msg 111). Such a statement starts a piece of its own,
// and the piece ends as the compound-body reader ends it: a procedure,
// function or trigger at the first semicolon after the END that closes its
// BEGIN ... END body, and at the end of the batch when its body has no BEGIN;
// a view and CREATE SCHEMA at the first semicolon after them. What follows
// runs as a batch of its own, so a migration need not write GO after each
// routine. A batch whose statement boundaries the reader cannot find is cut by
// the compound-body reader alone.
func splitTransactSQL(sql, dialect string, caps capability.Capabilities) ([]string, []SourceStatement) {
	text, origins := clientDelimitersFor(sql, dialect, caps)
	options := dialectlexer.ForSession(dialect, caps)
	sent := make([]string, 0)
	var sources []SourceStatement
	for _, batch := range transactSQLBatches(text, options, batchSeparator(dialect)) {
		pieces := transactSQLPieces{sql: sql, text: text, origins: origins, options: options}
		pieces.cut(batch, transactSQLCuts(text, batch, dialect, options))
		for range batch.count {
			sent = append(sent, pieces.sent...)
			sources = append(sources, pieces.sources...)
		}
	}
	return sent, sources
}

// transactSQLBatch is text[start:end], one batch of a script, which runs count
// times: a GO line with a count repeats the batch, and GO 0 discards it.
type transactSQLBatch struct {
	start, end, count int
}

// transactSQLBatches returns the batches of text, which the separator ends
// where it stands alone on its line (see [sqlbatch.SeparatorAt]). The rest of
// the separator's line belongs to no batch.
func transactSQLBatches(text string, options lexer.Options, separator string) []transactSQLBatch {
	var batches []transactSQLBatch
	start := 0
	skipping := false
	lexr := lexer.NewLexerWithOptions(text, options)
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		if skipping {
			if (token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment) && strings.ContainsAny(token.Value, "\r\n") {
				skipping = false
				start = token.End
			}
			continue
		}
		if separator == "" || !token.MatchIdentifierValue(separator) {
			continue
		}
		count, ok := sqlbatch.SeparatorAt(text, token.Start, token.End)
		if !ok {
			continue
		}
		batches = append(batches, transactSQLBatch{start: start, end: token.Start, count: count})
		skipping = true
		start = len(text)
	}
	if start < len(text) {
		batches = append(batches, transactSQLBatch{start: start, end: len(text), count: 1})
	}
	return batches
}

// transactSQLCut is where a piece of a batch ends: end is the offset after
// it, and semicolon the offset of the semicolon that ends it, or -1 for a piece
// that the next statement ends. keep reports that the server requires the
// semicolon, so the piece is sent with it.
type transactSQLCut struct {
	end, semicolon int
	keep           bool
}

// transactSQLCuts returns where the pieces of batch end, in order. A
// statement with no semicolon after it takes no cut of its own, so it joins
// the statement after it, and the comments after the last one stay with it.
// Only a statement that must open its batch cuts the text before it, at the
// end of the statement before it, so the comments between them go with the
// statement that opens the batch.
func transactSQLCuts(text string, batch transactSQLBatch, dialect string, options lexer.Options) []transactSQLCut {
	var cuts []transactSQLCut
	for start := batch.start; start < batch.end; {
		statements, err := sqlserverbatch.Read(text[start:batch.end])
		if err != nil {
			return append(cuts, compoundCuts(text, start, batch.end, dialect, options, 0)...)
		}
		segment := transactSQLSegment{
			text: text, start: start, end: batch.end, dialect: dialect, options: options,
			gap: start, pending: -1, held: transactSQLCut{end: -1},
		}
		var read []transactSQLCut
		read, start = segment.cut(statements)
		cuts = append(cuts, read...)
	}
	return cuts
}

// transactSQLSegment collects the cuts of the statements one read of
// text[start:end] returns. gap is where the last statement ended, and pending
// the end of a statement with no semicolon after it, which a statement that
// opens its batch cuts after. Once a statement needs the rest of the batch,
// scoped holds the cuts back, and held is the cut after the last statement,
// made where the piece ends.
type transactSQLSegment struct {
	text       string
	start, end int
	dialect    string
	options    lexer.Options
	cuts       []transactSQLCut
	gap        int
	pending    int
	scoped     bool
	held       transactSQLCut
}

// cut returns the cuts of statements and where the segment ends: after the
// first piece of a statement that must open its batch, or at the end of the
// batch.
func (s *transactSQLSegment) cut(statements []sqlserverbatch.Statement) ([]transactSQLCut, int) {
	for i, statement := range statements {
		if opensBatch(statement) {
			return s.open(statement)
		}
		s.add(statement, statements[i+1:])
	}
	if s.held.end >= 0 {
		s.cuts = append(s.cuts, s.held)
	}
	return append(s.cuts, semicolonCuts(s.text, s.gap, s.end, s.options)...), s.end
}

// add cuts before and after a statement that needs no batch of its own;
// rest is the statements after it.
func (s *transactSQLSegment) add(statement sqlserverbatch.Statement, rest []sqlserverbatch.Statement) {
	if !s.scoped {
		s.cuts = append(s.cuts, semicolonCuts(s.text, s.gap, s.start+statement.Start, s.options)...)
	}
	s.gap = s.start + statement.End
	s.scoped = s.scoped || batchScoped(statement) || readLater(statement, rest, s.options)
	terminated := strings.HasSuffix(statement.SQL, ";")
	after := transactSQLCut{end: s.gap, semicolon: s.gap - 1, keep: statement.KeepsSemicolon}
	switch {
	case s.scoped && terminated:
		s.held, s.pending = after, -1
	case !terminated:
		s.held.end, s.pending = -1, s.gap
	default:
		s.cuts, s.pending = append(s.cuts, after), -1
	}
}

// open cuts before a statement that must open its batch and after its first
// piece, and returns the cuts and where that piece ends. The piece a scoped
// statement holds ends here too.
func (s *transactSQLSegment) open(statement sqlserverbatch.Statement) ([]transactSQLCut, int) {
	at := s.start + statement.Start
	if s.held.end >= 0 {
		s.cuts = append(s.cuts, s.held)
	}
	s.cuts = append(s.cuts, semicolonCuts(s.text, s.gap, at, s.options)...)
	if s.pending >= 0 {
		s.cuts = append(s.cuts, transactSQLCut{end: s.pending, semicolon: -1})
	}
	first := compoundCuts(s.text, at, s.end, s.dialect, s.options, 1)
	next := s.end
	if len(first) > 0 {
		next = first[0].end
	}
	return append(s.cuts, first...), next
}

// opensBatch reports whether statement must open its batch, so it starts a
// piece of its own.
func opensBatch(statement sqlserverbatch.Statement) bool {
	return statement.Kind == sqlserverbatch.Module || statement.Kind == sqlserverbatch.Schema
}

// batchScoped reports whether statement jumps within its batch or ends it:
// it is a label, which a GOTO reaches, or it is or runs a GOTO, or a RETURN,
// which ends the batch, so the statements after it do not run. A statement an
// IF, a WHILE or a block runs counts too. CREATE SCHEMA and a module start a
// piece of their own and never count.
func batchScoped(statement sqlserverbatch.Statement) bool {
	switch statement.Kind {
	case sqlserverbatch.Label:
		return true
	case sqlserverbatch.Module, sqlserverbatch.Schema:
		return false
	}
	word := firstWord(statement.SQL)
	return strings.EqualFold(word, "GOTO") || strings.EqualFold(word, "RETURN") || slices.ContainsFunc(statement.Statements, batchScoped)
}

// readLater reports whether a statement of rest, before the next one that
// opens its batch, reads a variable, table variable or cursor that a DECLARE
// in statement declares. T-SQL scopes each to its batch rather than its
// block, so a DECLARE inside a BEGIN ... END block, an IF or a WHILE counts
// too. A DECLARE nothing later reads leaves the cuts as they are, so a block
// that declares and reads its own variable stays a piece of its own.
func readLater(statement sqlserverbatch.Statement, rest []sqlserverbatch.Statement, options lexer.Options) bool {
	declared := declaredNames(statement, options)
	if len(declared) == 0 {
		return false
	}
	for _, later := range rest {
		if opensBatch(later) {
			return false
		}
		if slices.ContainsFunc(sqlNames(later.SQL, options), func(name string) bool { return slices.Contains(declared, name) }) {
			return true
		}
	}
	return false
}

// declaredNames returns the names the DECLARE statements of statement name,
// at any depth, in lower case: each variable and table variable with its @,
// a cursor without one, and a variable an initializer reads, which can only
// make the piece longer. The names compare as the default case-insensitive
// collation compares them.
func declaredNames(statement sqlserverbatch.Statement, options lexer.Options) []string {
	var names []string
	if strings.EqualFold(firstWord(statement.SQL), "DECLARE") {
		words := sqlNames(statement.SQL, options)
		for i, word := range words {
			// The word after DECLARE names a cursor when it has no @:
			// DECLARE c CURSOR FOR ...
			if strings.HasPrefix(word, "@") || i == 1 {
				names = append(names, word)
			}
		}
	}
	for _, nested := range statement.Statements {
		names = append(names, declaredNames(nested, options)...)
	}
	return names
}

// sqlNames returns the names text spells, in lower case: an @ and the word
// that touches it as one variable name, and every other word, which is how a
// cursor is named. Strings and comments name nothing.
func sqlNames(text string, options lexer.Options) []string {
	var names []string
	scan := lexer.NewLexerWithOptions(text, options)
	variable := -1
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		switch {
		case token.Type == lexer.TokenOperator && token.Value == "@":
			variable = token.End
		case token.Type == lexer.TokenIdentifier && variable == token.Start:
			names = append(names, "@"+strings.ToLower(token.Value))
		case token.Type == lexer.TokenIdentifier:
			names = append(names, strings.ToLower(token.Value))
		}
	}
	return names
}

// firstWord returns the leading letters of text.
func firstWord(text string) string {
	if end := strings.IndexFunc(text, func(r rune) bool { return !unicode.IsLetter(r) }); end >= 0 {
		return text[:end]
	}
	return text
}

// semicolonCuts returns a cut after each semicolon in text[start:end], which
// holds no statement: the semicolons the reader passes over between two
// statements, which end an empty piece each.
func semicolonCuts(text string, start, end int, options lexer.Options) []transactSQLCut {
	if start >= end {
		return nil
	}
	var cuts []transactSQLCut
	lexr := lexer.NewLexerWithOptions(text[start:end], options)
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		if token.Type == lexer.TokenSemicolon {
			cuts = append(cuts, transactSQLCut{end: start + token.End, semicolon: start + token.Start})
		}
	}
	return cuts
}

// compoundCuts returns the cuts the compound-body reader makes in
// text[start:end], at most limit of them when limit is positive: one after each
// semicolon outside the body of a routine (see [sqlcompound.State]).
func compoundCuts(text string, start, end int, dialect string, options lexer.Options, limit int) []transactSQLCut {
	var cuts []transactSQLCut
	state := sqlcompound.New(dialect)
	lexr := lexer.NewLexerWithOptions(text[start:end], options)
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		if token.Type != lexer.TokenSemicolon {
			observeToken(&state, token)
			continue
		}
		if state.KeepSemicolonInsideStatement() {
			continue
		}
		cuts = append(cuts, transactSQLCut{end: start + token.End, semicolon: start + token.Start})
		state.Reset()
		if len(cuts) == limit {
			break
		}
	}
	return cuts
}

// transactSQLPieces collects the pieces of one batch of text, the script sql
// with its client delimiters rewritten (see [clientDelimitersFor]).
type transactSQLPieces struct {
	sql     string
	text    string
	origins clientdelimiter.Origins
	options lexer.Options
	sent    []string
	sources []SourceStatement
}

// cut adds the pieces cuts make of batch. A piece is sent trimmed and without
// the semicolon that ends it, unless the cut keeps it; a piece with nothing in
// it is not sent. Its source runs from the end of the piece before it through
// its semicolon.
func (p *transactSQLPieces) cut(batch transactSQLBatch, cuts []transactSQLCut) {
	previous := batch.start
	for _, cut := range cuts {
		body := p.text[previous:cut.end]
		if cut.semicolon >= 0 && !cut.keep {
			body = p.text[previous:cut.semicolon]
		}
		p.add(body, SourceStatement{
			Text:            p.text[previous:cut.end],
			Terminated:      cut.semicolon >= 0,
			ClientDelimited: cut.semicolon >= 0 && standsForClientDelimiter(p.sql, p.origins, cut.semicolon),
		})
		previous = cut.end
	}
	p.add(p.text[previous:batch.end], SourceStatement{Text: p.text[previous:batch.end]})
}

func (p *transactSQLPieces) add(body string, source SourceStatement) {
	if body = strings.TrimSpace(body); body != "" {
		p.sent = append(p.sent, body)
	}
	p.sources = appendSourceStatement(p.sources, source, p.options)
}
