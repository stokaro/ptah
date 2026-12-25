package lintscan

import (
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/sqlserverbatch"
	"ptah.run/internal/sqlserverexec"
)

// splitTransactSQL reads each GO-delimited batch before exposing statements
// to the rules. Splitting at semicolons first would break control flow and
// hide a statement whose boundary requires no delimiter.
func splitTransactSQL(sql string, mode Mode) []lintext.Statement {
	tokens := batchEnds(sql, scanSQL(sql, mode), mode)
	locations := codeLocations(tokens)
	start := 0
	if strings.HasPrefix(sql, "\uFEFF") {
		start = len("\uFEFF")
	}
	var statements []lintext.Statement
	for _, token := range tokens {
		if token.kind != tokBatchEnd {
			continue
		}
		statements = append(statements, transactSQLBatch(sql[start:token.start], start, mode, locations)...)
		start = token.end
	}
	return append(statements, transactSQLBatch(sql[start:], start, mode, locations)...)
}

// transactSQLBatch reads the pieces the migrator sends before looking inside
// them. A semicolon after a routine's outer END closes its piece, so the next
// statement is executable even without GO. A routine body within one piece
// stays stored text.
func transactSQLBatch(sql string, offset int, mode Mode, locations map[int]codeLocation) []lintext.Statement {
	pieces, ok := transactSQLPieces(sql, offset, mode, locations)
	if !ok {
		return transactSQLFallback(sql, offset, mode, locations)
	}
	var statements []lintext.Statement
	for _, piece := range pieces {
		statements = append(statements, transactSQLPiece(sql[piece.start:piece.end], offset+piece.start, mode, locations)...)
	}
	return statements
}

// transactSQLPieces projects the emitted source text back onto the file.
// Text is verbatim except for a client delimiter's synthetic final semicolon,
// which belongs to no source range. An unprojectable rewrite keeps the
// delimiter-based analysis rather than losing any input.
func transactSQLPieces(sql string, offset int, mode Mode, locations map[int]codeLocation) ([]transactSQLRange, bool) {
	var pieces []transactSQLRange
	after := 0
	for _, piece := range sqlutil.SplitSourceStatements(sql, mode.dialect) {
		text := piece.Text
		if piece.ClientDelimited {
			text = strings.TrimSuffix(text, ";")
		}
		start := transactSQLPieceStart(sql, text, after, offset, locations)
		if start < 0 {
			return nil, false
		}
		after = start + len(text)
		pieces = append(pieces, transactSQLRange{start: start, end: after})
	}
	return pieces, true
}

// transactSQLPieceStart matches only at a code token, never in a preceding
// comment or quoted value that happens to contain the same SQL text.
func transactSQLPieceStart(sql, text string, after, offset int, locations map[int]codeLocation) int {
	for start := after; start < len(sql); start++ {
		matched := strings.Index(sql[start:], text)
		if matched < 0 {
			return -1
		}
		start += matched
		if _, ok := locations[offset+start]; ok {
			return start
		}
	}
	return -1
}

// transactSQLPiece maps the reader's ranges back to the file. An unreadable
// piece keeps its parse diagnostics through the delimiter-based analysis.
func transactSQLPiece(sql string, offset int, mode Mode, locations map[int]codeLocation) []lintext.Statement {
	parsed, err := sqlserverbatch.Read(sql)
	if err != nil {
		return transactSQLFallback(sql, offset, mode, locations)
	}
	var statements []lintext.Statement
	for _, span := range transactSQLRanges(parsed) {
		// A statement takes the line it stands on, counted from its anchor,
		// since a statement an EXEC's literal holds has no token of its own: the
		// literal is one. It takes the comments above the anchor, so a directive
		// above an EXEC, or above the INSERT that stores its rows, covers what
		// the EXEC runs.
		location := locations[offset+span.anchor]
		location.line += strings.Count(sql[span.anchor:span.start], "\n")
		source := sql[span.start:span.end]
		stmt := transactSQLStatement(span.runs(sql), offset+span.start, offset+span.end, location, mode)
		if stmt.SQL != source {
			stmt.Runs, stmt.SQL = stmt.SQL, source
		}
		stmt.Conditional = span.conditional
		statements = append(statements, stmt)
	}
	return statements
}

// transactSQLStatement renders text, which the server runs for the source
// range from start to end.
func transactSQLStatement(text string, start, end int, location codeLocation, mode Mode) lintext.Statement {
	stmt := statement(text, scanSQL(text, mode), mode)
	stmt.Start, stmt.End, stmt.Line, stmt.Comments = start, end, location.line, location.comments
	return stmt
}

func transactSQLFallback(sql string, offset int, mode Mode, locations map[int]codeLocation) []lintext.Statement {
	statements := splitSemicolons(sql, mode)
	for i := range statements {
		stmt := &statements[i]
		stmt.Start += offset
		stmt.End += offset
		location := locations[stmt.Start]
		stmt.Line, stmt.Comments = location.line, location.comments
	}
	return statements
}

type transactSQLRange struct {
	start, end int
	// text is what the server runs where it is not the source range: a
	// statement the literal of an EXEC holds (sqlserverbatch.ExecLiteral),
	// where the literal doubles a quote, and an INSERT that stores the rows of
	// an EXEC, whose range ends before the EXEC. Empty is the source range.
	text string
	// anchor is where the statement the file writes starts, whose comments the
	// range takes: the range's own start, the EXEC of a literal, or the INSERT
	// that stores the rows of an EXEC.
	anchor int
	// conditional marks a statement the server may skip
	// ([sqlserverbatch.Statement.SkipsSome]).
	conditional bool
}

// runs is what the server runs for the range of sql.
func (r transactSQLRange) runs(sql string) string {
	if r.text != "" {
		return r.text
	}
	return sql[r.start:r.end]
}

// transactSQLRanges keeps a condition or schema header separate from its
// statements. The parser can report an unread condition, and a directive
// above a header belongs only to that header. An INSERT that stores the rows of
// an EXEC is read whole, since its prefix is not a complete INSERT, and what the
// EXEC runs follows it as statements of their own. A Module stores its body rather than
// executing it. An EXEC of one string literal stands for the statements the
// literal holds, as the migrator and the safety rating read it
// (sqlserverbatch.Leaves); an EXEC of a variable or a concatenation, and a
// literal the reader cannot read, stay one statement.
func transactSQLRanges(statements []sqlserverbatch.Statement) []transactSQLRange {
	var spans []transactSQLRange
	for _, stmt := range statements {
		switch stmt.Kind {
		case sqlserverbatch.Block:
			spans = append(spans, heldRanges(stmt)...)
		case sqlserverbatch.If, sqlserverbatch.While, sqlserverbatch.Schema:
			spans = append(spans, transactSQLRange{start: stmt.Start, end: stmt.Start + len(strings.TrimSuffix(stmt.Head, ";")), anchor: stmt.Start})
			spans = append(spans, heldRanges(stmt)...)
		default:
			if inner, ok := execRanges(stmt); ok {
				spans = append(spans, inner...)
				continue
			}
			end := stmt.End
			if stmt.Kind != sqlserverbatch.Module && strings.HasSuffix(stmt.SQL, ";") {
				end--
			}
			if len(stmt.Statements) == 0 {
				spans = append(spans, transactSQLRange{start: stmt.Start, end: end, anchor: stmt.Start})
				continue
			}
			head := strings.TrimRight(stmt.SQL[:stmt.Statements[0].Start-stmt.Start], " \t\r\n")
			spans = append(spans, transactSQLRange{
				start: stmt.Start, end: stmt.Start + len(head), text: strings.TrimSuffix(stmt.SQL, ";"), anchor: stmt.Start,
			})
			for _, span := range transactSQLRanges(stmt.Statements) {
				span.anchor = stmt.Start
				spans = append(spans, span)
			}
		}
	}
	return spans
}

// heldRanges are the ranges of the statements stmt holds.
func heldRanges(stmt sqlserverbatch.Statement) []transactSQLRange {
	spans := transactSQLRanges(stmt.Statements)
	for i := range spans {
		spans[i].conditional = spans[i].conditional || stmt.SkipsSome
	}
	return spans
}

// execRanges returns the ranges of the statements an EXEC of one string
// literal runs, mapped from the literal's text onto the file. ok is false for
// any other statement and for a literal that holds nothing the reader reads.
//
// The lookup batches Ptah writes stay whole too: the drop of a constraint
// the server named ([sqlserverexec.GeneratedDrop]), the enable or disable of
// one ([sqlserverexec.GeneratedState]), and the drop or replacement of a
// default by a lookup of its name ([sqlserverexec.DefaultDrop],
// [sqlserverexec.DefaultReplace]). Each literal holds a lookup and an EXEC of
// the name it finds, and none of those statements says what the whole
// statement does; the lint rules read each back by its shape, among them the
// rule that lets a constraint's add-back follow one.
func execRanges(stmt sqlserverbatch.Statement) ([]transactSQLRange, bool) {
	if stmt.Kind != sqlserverbatch.Simple || lookupBatch(stmt.SQL) {
		return nil, false
	}
	literal, ok := sqlserverbatch.ExecLiteral(stmt.SQL)
	if !ok {
		return nil, false
	}
	inner, err := sqlserverbatch.Read(literal.Text)
	if err != nil || len(inner) == 0 {
		return nil, false
	}
	var spans []transactSQLRange
	for _, span := range transactSQLRanges(inner) {
		spans = append(spans, transactSQLRange{
			start:       stmt.Start + literal.Offset(span.start),
			end:         stmt.Start + literal.Offset(span.end),
			text:        span.runs(literal.Text),
			anchor:      stmt.Start,
			conditional: span.conditional,
		})
	}
	return spans, true
}

// lookupBatch reports one of the lookup batches [execRanges] keeps whole.
func lookupBatch(sql string) bool {
	if _, ok := sqlserverexec.ReadGeneratedDrop(sql); ok {
		return true
	}
	if _, ok := sqlserverexec.ReadGeneratedState(sql); ok {
		return true
	}
	if _, ok := sqlserverexec.ReadDefaultDrop(sql); ok {
		return true
	}
	_, ok := sqlserverexec.ReadDefaultReplace(sql)
	return ok
}

type codeLocation struct {
	line     int
	comments []string
}

// codeLocations attaches comments before ranges are flattened. A code
// token, a blank line or GO detaches pending comments; a comment on the line
// of the preceding code is not the next statement's suppression directive.
func codeLocations(tokens []lintToken) map[int]codeLocation {
	locations := make(map[int]codeLocation)
	var pending []string
	lastCodeLine := 0
	for _, token := range tokens {
		switch token.kind {
		case tokWhitespace:
			if strings.Count(token.text, "\n") > 1 {
				pending = nil
			}
		case tokComment:
			if token.line != lastCodeLine {
				pending = append(pending, token.text)
			}
		case tokBatchEnd:
			pending = nil
			lastCodeLine = token.line
		default:
			locations[token.start] = codeLocation{line: token.line, comments: pending}
			pending = nil
			lastCodeLine = token.line + strings.Count(token.text, "\n")
		}
	}
	return locations
}
