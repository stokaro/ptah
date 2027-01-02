package sqlutil

import (
	"errors"
	"strings"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/clientdelimiter"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlbatch"
	"ptah.run/internal/sqlcompound"
	"ptah.run/internal/sqlserverbatch"
)

// splitTransactSQL cuts a script of a dialect whose text is T-SQL
// (sqlserverbatch.Reads) into the statements Ptah sends one by one. The sent of
// the result holds each as [SplitStatementsWithCommentsForDialect] returns it, and its
// sources each as [SplitSourceStatements] does, so the two lists are cut at the
// same places. sent is never nil, as [SplitStatementsWithCommentsForDialect] promises.
//
// A GO line ends a batch, as [SplitStatementsWithCommentsForDialect] documents. Inside a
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
// same reason a DECLARE keeps the statements after it in its piece,
// semicolons included, through the last one that reads a variable, table
// variable or cursor it declares (see [lastReader]). A statement in the piece
// that declares a name read further on extends the piece to that reader. The
// statements after the last reader are cut as any others, so a statement the
// server compiles with its batch, such as an UPDATE of a column an ALTER
// TABLE adds, never shares a batch with that ALTER only because a DECLARE
// came first (Msg 207).
//
// The server reads the rest of a batch as the body of CREATE PROCEDURE,
// FUNCTION, TRIGGER or VIEW, and as the elements of CREATE SCHEMA, and each
// must open its batch (Msg 111). Such a statement starts a piece of its own,
// and the piece ends as the compound-body reader ends it: a procedure,
// function or trigger at the first semicolon after the END that closes its
// BEGIN ... END body, and at the end of the batch when its body has no BEGIN;
// a view and CREATE SCHEMA at the first semicolon after them. A procedure or a
// trigger ends sooner where [sqlserverbatch.RoutineEnd] says: before a
// statement that must open its batch, and at the END of a body that is one
// block, where a declaration follows it with neither a semicolon nor a GO.
// What follows runs as a batch of its own, so a migration need not write GO
// after each routine. A batch whose statement boundaries the reader cannot find
// is cut by the compound-body reader alone.
//
// A delimiter the script declared ends a statement as a GO line does, whatever
// it holds open ([clientdelimiter.Script.Statement]).
func splitTransactSQL(sql, dialect string, caps capability.Capabilities) transactSQLScript {
	written := clientDelimitersFor(sql, dialect, caps)
	options := dialectlexer.ForSession(dialect, caps)
	script := transactSQLScript{sent: make([]string, 0)}
	for _, batch := range sqlbatch.Batches(written.Text, options, batchSeparator(dialect)) {
		pieces := transactSQLPieces{sql: sql, text: written.Text, origins: written.Origins, options: options}
		var cuts []transactSQLCut
		for _, region := range transactSQLRegions(written, batch, dialect, options) {
			cuts = region.appendCuts(cuts, batch.Start)
			if script.ambiguous == nil && region.ambiguous != nil {
				script.ambiguous = ambiguousRoutineBody(sql, written.Origins, region.ambiguous)
			}
		}
		pieces.cut(batch, cuts)
		for range batch.Count {
			script.sent = append(script.sent, pieces.sent...)
			script.sources = append(script.sources, pieces.sources...)
		}
	}
	return script
}

// transactSQLScript is what [splitTransactSQL] cuts a script into.
type transactSQLScript struct {
	sent    []string
	sources []SourceStatement
	// ambiguous is the first place that leaves untold where a routine's body
	// ends, or nil. The pieces hold the routine as SQL Server reads it, with
	// what follows as part of the body; see [VerifyRoutineBodiesEnd].
	ambiguous *PositionError
}

// transactSQLRegion is text[start:end], a batch or the part of one that a
// declared delimiter ends, which is cut on its own.
type transactSQLRegion struct {
	text       string
	start, end int
	// semicolon is the offset of the semicolon the declared delimiter is read
	// as, which no statement of the region holds, or -1.
	semicolon int
	// stated reports that the script itself ends the region, with a GO line or
	// a declared delimiter.
	stated  bool
	dialect string
	options lexer.Options
	// ambiguous is the first routine of the region that leaves untold where
	// its body ends, its offset in text, or nil.
	ambiguous *sqlserverbatch.AmbiguousBodyError
}

// transactSQLRegions divides batch at the statements script delimits itself.
// A script with no delimiter directive has one region a batch.
func transactSQLRegions(script clientdelimiter.Script, batch sqlbatch.Batch, dialect string, options lexer.Options) []*transactSQLRegion {
	var regions []*transactSQLRegion
	start := batch.Start
	add := func(end, semicolon int, stated bool) {
		if start < end {
			regions = append(regions, &transactSQLRegion{
				text: script.Text, start: start, end: end, semicolon: semicolon, stated: stated, dialect: dialect, options: options,
			})
			start = end
		}
	}
	for _, piece := range script.Statements(batch.Start, batch.End) {
		add(piece.Start, -1, false)
		semicolon := -1
		if piece.End < piece.Next && piece.Next <= batch.End {
			semicolon = piece.Next - 1
		}
		add(min(piece.Next, batch.End), semicolon, true)
	}
	add(batch.End, -1, batch.End < len(script.Text))
	return regions
}

// appendCuts adds the cuts of the region to cuts, those of the batch that
// starts at batchStart before it. A statement that no semicolon ends stops at
// the end of the region; comments alone there stand above the next statement
// and stay with it.
func (r *transactSQLRegion) appendCuts(cuts []transactSQLCut, batchStart int) []transactSQLCut {
	cuts = append(cuts, r.cuts()...)
	last := batchStart
	if len(cuts) > 0 {
		last = cuts[len(cuts)-1].end
	}
	if last < r.end && trimLeadingSQLTrivia(r.text[last:r.end], r.options) != "" {
		cuts = append(cuts, transactSQLCut{end: r.end, semicolon: r.semicolon})
	}
	return cuts
}

// transactSQLCut is where a piece of a batch ends: end is the offset after
// it, and semicolon the offset of the semicolon that ends it, or -1 for a piece
// that the next statement ends. keep reports that the server requires the
// semicolon, so the piece is sent with it.
type transactSQLCut struct {
	end, semicolon int
	keep           bool
}

// cuts returns where the pieces of the region end, in order. A statement with
// no semicolon after it takes no cut of its own, so it joins the statement
// after it, and the comments after the last one stay with it. Only a statement
// that must open its batch cuts the text before it, at the end of the statement
// before it, so the comments between them go with the statement that opens the
// batch.
func (r *transactSQLRegion) cuts() []transactSQLCut {
	var cuts []transactSQLCut
	for start := r.start; start < r.end; {
		// A statement that opens its batch needs only the compound reader.
		// Reading the whole suffix here tokenizes every later routine again.
		if sqlserverbatch.OpensBatch(r.text[start:r.end]) {
			first, found := r.compoundCut(start)
			if !found {
				break
			}
			cuts = append(cuts, first)
			start = first.end
			continue
		}
		statements, err := sqlserverbatch.Read(r.text[start:r.end])
		if err != nil {
			return append(cuts, r.compoundCuts(start, 0)...)
		}
		segment := transactSQLSegment{region: r, start: start, gap: start, pending: -1, holds: -1}
		var read []transactSQLCut
		read, start = segment.cut(statements)
		cuts = append(cuts, read...)
	}
	return cuts
}

// transactSQLSegment collects the cuts of the statements one read of the
// region from start on returns. gap is where the last statement ended, and
// pending the end of a statement with no semicolon after it, which a statement
// that opens its batch cuts after. holds is the index of the last statement the
// piece being cut has to reach, because it reads a name that a statement in
// the piece declares (see [lastReader]), or -1.
type transactSQLSegment struct {
	region  *transactSQLRegion
	start   int
	cuts    []transactSQLCut
	gap     int
	pending int
	holds   int
}

// cut returns the cuts of statements and where the segment ends: after the
// first piece of a statement that must open its batch, or at the end of the
// batch.
func (s *transactSQLSegment) cut(statements []sqlserverbatch.Statement) ([]transactSQLCut, int) {
	names := batchNames(statements, s.region.options)
	for i, statement := range statements {
		if opensBatch(statement) {
			return s.open(statement)
		}
		s.add(statement, i, names)
	}
	return append(s.cuts, s.region.semicolonCuts(s.gap, s.region.end)...), s.region.end
}

// add cuts before and after statement, the statement at index i, which needs
// no batch of its own; names holds what each statement of the segment
// declares and reads. A statement before the last one its piece has to reach
// takes no cut, and neither do the semicolons after it.
func (s *transactSQLSegment) add(statement sqlserverbatch.Statement, i int, names []transactSQLNames) {
	if i > s.holds {
		s.cuts = append(s.cuts, s.region.semicolonCuts(s.gap, s.start+statement.Start)...)
	}
	s.gap = s.start + statement.End
	s.holds = max(s.holds, lastReader(names, i))
	switch {
	case !strings.HasSuffix(statement.SQL, ";"):
		s.pending = s.gap
	case i < s.holds:
		s.pending = -1
	default:
		s.cuts = append(s.cuts, transactSQLCut{end: s.gap, semicolon: s.gap - 1, keep: statement.KeepsSemicolon})
		s.pending = -1
	}
}

// open cuts before a statement that must open its batch and after its first
// piece, and returns the cuts and where that piece ends. No statement after
// it reads a name declared before it (see [batchNames]), so no piece is
// held open here.
func (s *transactSQLSegment) open(statement sqlserverbatch.Statement) ([]transactSQLCut, int) {
	at := s.start + statement.Start
	s.cuts = append(s.cuts, s.region.semicolonCuts(s.gap, at)...)
	if s.pending >= 0 {
		s.cuts = append(s.cuts, transactSQLCut{end: s.pending, semicolon: -1})
	}
	first := s.region.compoundCuts(at, 1)
	next := s.region.end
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

// semicolonCuts returns a cut after each semicolon in text[start:end], which
// holds no statement: the semicolons the reader passes over between two
// statements, which end an empty piece each.
func (r *transactSQLRegion) semicolonCuts(start, end int) []transactSQLCut {
	if start >= end {
		return nil
	}
	var cuts []transactSQLCut
	lexr := lexer.NewLexerWithOptions(r.text[start:end], r.options)
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		if token.Type == lexer.TokenSemicolon {
			cuts = append(cuts, transactSQLCut{end: start + token.End, semicolon: start + token.Start})
		}
	}
	return cuts
}

// compoundCuts returns the cuts the compound-body reader makes in the region
// from start on, at most limit of them when limit is positive.
func (r *transactSQLRegion) compoundCuts(start, limit int) []transactSQLCut {
	var cuts []transactSQLCut
	for limit <= 0 || len(cuts) < limit {
		cut, found := r.compoundCut(start)
		if !found {
			break
		}
		cuts = append(cuts, cut)
		start = cut.end
	}
	return cuts
}

// compoundCut returns where the piece that begins at start ends before the
// region does: after the first semicolon outside the body of a routine, or
// sooner where the routine itself ends ([sqlserverbatch.RoutineEnd]). A routine
// that leaves its end untold is kept whole and recorded.
func (r *transactSQLRegion) compoundCut(start int) (transactSQLCut, bool) {
	cut, found := r.compoundSemicolon(start)
	limit := r.end
	if found {
		limit = cut.end
	}
	end, ends, err := sqlserverbatch.RoutineEnd(r.text[start:limit], r.stated)
	if ends {
		return transactSQLCut{end: start + end, semicolon: -1}, true
	}
	if ambiguous, ok := errors.AsType[*sqlserverbatch.AmbiguousBodyError](err); ok && r.ambiguous == nil {
		r.ambiguous = &sqlserverbatch.AmbiguousBodyError{Offset: start + ambiguous.Offset, Keyword: ambiguous.Keyword}
	}
	return cut, found
}

// compoundSemicolon returns the cut after the first semicolon from start on
// that stands outside the body of a routine (see [sqlcompound.State]). A body
// that runs on past its blocks still ends before a statement that must open its
// batch, which the server takes in no body.
func (r *transactSQLRegion) compoundSemicolon(start int) (transactSQLCut, bool) {
	state := sqlcompound.New(r.dialect)
	lexr := lexer.NewLexerWithOptions(r.text[start:r.end], r.options)
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		if token.Type != lexer.TokenSemicolon {
			observeToken(&state, token)
			continue
		}
		if state.KeepSemicolonInsideStatement() &&
			(!state.RunsPastBlocks() || !sqlserverbatch.OpensBatch(r.text[start+token.End:r.end])) {
			continue
		}
		return transactSQLCut{end: start + token.End, semicolon: start + token.Start}, true
	}
	return transactSQLCut{}, false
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
func (p *transactSQLPieces) cut(batch sqlbatch.Batch, cuts []transactSQLCut) {
	previous := batch.Start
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
	p.add(p.text[previous:batch.End], SourceStatement{Text: p.text[previous:batch.End]})
}

func (p *transactSQLPieces) add(body string, source SourceStatement) {
	if body = strings.TrimSpace(body); body != "" {
		p.sent = append(p.sent, body)
	}
	p.sources = appendSourceStatement(p.sources, source, p.options)
}
