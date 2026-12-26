package lintscan

import (
	"cmp"
	"slices"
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
	reader := &rangeReader{}
	for _, token := range tokens {
		if token.kind != tokBatchEnd {
			continue
		}
		statements = append(statements, reader.batch(sql[start:token.start], start, mode, locations)...)
		start = token.end
	}
	return append(statements, reader.batch(sql[start:], start, mode, locations)...)
}

// rangeReader reads the statements of one text out of what [sqlserverbatch]
// finds in it, and numbers the branches and the EXEC texts they stand in.
type rangeReader struct{ branches, texts branchIDs }

// batch reads the pieces the migrator sends before looking inside
// them. A semicolon after a routine's outer END closes its piece, so the next
// statement is executable even without GO. A routine body within one piece
// stays stored text.
func (r *rangeReader) batch(sql string, offset int, mode Mode, locations map[int]codeLocation) []lintext.Statement {
	pieces, ok := transactSQLPieces(sql, offset, mode, locations)
	if !ok {
		return transactSQLFallback(sql, offset, mode, locations)
	}
	var statements []lintext.Statement
	for _, piece := range pieces {
		statements = append(statements, r.piece(sql[piece.start:piece.end], offset+piece.start, mode, locations)...)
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

// piece maps the reader's ranges back to the file. An unreadable
// piece keeps its parse diagnostics through the delimiter-based analysis.
func (r *rangeReader) piece(sql string, offset int, mode Mode, locations map[int]codeLocation) []lintext.Statement {
	parsed, err := sqlserverbatch.Read(sql)
	if err != nil {
		return transactSQLFallback(sql, offset, mode, locations)
	}
	var statements []lintext.Statement
	for _, span := range r.text(parsed) {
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
		stmt.Branches, stmt.Text, stmt.Database = span.branches, span.execText, span.database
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
	// branches are [lintext.Statement.Branches].
	branches []lintext.Branch
	// execText and database are [lintext.Statement.Text] and Database.
	execText int
	database string
	// jumps marks a GOTO, and label the place one jumps to.
	jumps, label bool
}

// runs is what the server runs for the range of sql.
func (r transactSQLRange) runs(sql string) string {
	if r.text != "" {
		return r.text
	}
	return sql[r.start:r.end]
}

// text lists the statements the server runs from statements, which are a whole
// text. The ones between a GOTO and a later label are in a branch of their own,
// since the jump may pass over them, also into a block.
func (r *rangeReader) text(statements []sqlserverbatch.Statement) []transactSQLRange {
	spans, _ := r.ranges(statements)
	first := slices.IndexFunc(spans, func(span transactSQLRange) bool { return span.jumps })
	if first < 0 {
		return spans
	}
	for i := range spans {
		if spans[i].label && i > first {
			inBranch(spans[first+1:i], lintext.Branch{ID: r.branches.next()})
		}
	}
	return spans
}

// ranges lists the statements the server runs from statements, and says how
// they may leave the text.
//
// It keeps a condition or schema header separate from its statements. The
// parser can report an unread condition, and a directive above a header belongs
// only to that header. An INSERT that stores the rows of an EXEC is read whole,
// since its prefix is not a complete INSERT, and what the EXEC runs follows it
// as statements of their own. A Module stores its body rather than executing
// it. An EXEC of string literals stands for the statements the literals hold,
// as the migrator and the safety rating read it (sqlserverbatch.Leaves); an
// EXEC of a variable, and a text the reader cannot read, stay one statement.
//
// What stands after a statement that may leave the text runs only where it did
// not, so it is a branch of its own, with a step for each such statement.
func (r *rangeReader) ranges(statements []sqlserverbatch.Statement) ([]transactSQLRange, leaving) {
	var spans []transactSQLRange
	left, rest := stays, lintext.Branch{}
	for _, stmt := range statements {
		read, leaves := r.statement(stmt)
		if rest.Step > 0 {
			inBranch(read, rest)
		}
		spans = append(spans, read...)
		if leaves == stays {
			continue
		}
		if rest.Step == 0 {
			rest.ID = r.branches.next()
		}
		rest.Step++
		left = max(left, leaves)
	}
	return spans, left
}

// inBranch puts spans in branch.
func inBranch(spans []transactSQLRange, branch lintext.Branch) {
	for i := range spans {
		spans[i].branches = append([]lintext.Branch{branch}, spans[i].branches...)
	}
}

// statement is [rangeReader.ranges] for one statement.
func (r *rangeReader) statement(stmt sqlserverbatch.Statement) ([]transactSQLRange, leaving) {
	whole := transactSQLRange{start: stmt.Start, end: stmt.End, anchor: stmt.Start}
	switch stmt.Kind {
	case sqlserverbatch.Block:
		return r.held(stmt)
	case sqlserverbatch.If, sqlserverbatch.While, sqlserverbatch.Schema:
		whole.end = stmt.Start + len(strings.TrimSuffix(stmt.Head, ";"))
		held, leaves := r.held(stmt)
		if stmt.Kind == sqlserverbatch.While && leaves == leavesLoop {
			leaves = stays
		}
		return append([]transactSQLRange{whole}, held...), leaves
	}
	if inner, ok := r.execRanges(stmt); ok {
		return inner, stays
	}
	if stmt.Kind != sqlserverbatch.Module && strings.HasSuffix(stmt.SQL, ";") {
		whole.end--
	}
	if len(stmt.Statements) == 0 {
		whole.label = stmt.Kind == sqlserverbatch.Label
		whole.jumps = firstWord(stmt.SQL) == "GOTO"
		return []transactSQLRange{whole}, leavesOf(stmt.SQL)
	}
	whole.end = stmt.Start + len(strings.TrimRight(stmt.SQL[:stmt.Statements[0].Start-stmt.Start], " \t\r\n"))
	whole.text = strings.TrimSuffix(stmt.SQL, ";")
	inner, _ := r.ranges(stmt.Statements)
	for i := range inner {
		inner[i].anchor = stmt.Start
	}
	return append([]transactSQLRange{whole}, inner...), stays
}

// leavesOf says how sql, a statement that holds no other, may leave the text.
func leavesOf(sql string) leaving {
	switch firstWord(sql) {
	case "BREAK", "CONTINUE":
		return leavesLoop
	case "RETURN", "GOTO":
		return leavesAll
	default:
		return stays
	}
}

// firstWord is the keyword sql starts with, in upper case.
func firstWord(sql string) string {
	end := strings.IndexFunc(sql, func(r rune) bool { return r < 'A' || r > 'Z' && r < 'a' || r > 'z' })
	if end < 0 {
		end = len(sql)
	}
	return strings.ToUpper(sql[:end])
}

// held are the statements stmt holds. Each of its arms is a branch, and a TRY
// or CATCH block, unlike the statement of an IF, may also stop at any of its
// statements.
func (r *rangeReader) held(stmt sqlserverbatch.Statement) ([]transactSQLRange, leaving) {
	if len(stmt.Arms) == 0 {
		return r.ranges(stmt.Statements)
	}
	var spans []transactSQLRange
	left := stays
	for arm, first := range stmt.Arms {
		end := len(stmt.Statements)
		if arm+1 < len(stmt.Arms) {
			end = stmt.Arms[arm+1]
		}
		branch := lintext.Branch{ID: r.branches.next()}
		if stmt.Kind != sqlserverbatch.Block {
			read, leaves := r.ranges(stmt.Statements[first:end])
			inBranch(read, branch)
			spans, left = append(spans, read...), max(left, leaves)
			continue
		}
		for _, inner := range stmt.Statements[first:end] {
			read, leaves := r.statement(inner)
			branch.Step++
			inBranch(read, branch)
			spans, left = append(spans, read...), max(left, leaves)
		}
	}
	return spans, left
}

// execRanges returns the ranges of the statements an EXEC of string literals
// runs, mapped from the text they spell onto the file. ok is false for any
// other statement and for a text that holds nothing the reader reads.
//
// The lookup batches Ptah writes stay whole too: the drop of a constraint
// the server named ([sqlserverexec.GeneratedDrop]), the enable or disable of
// one ([sqlserverexec.GeneratedState]), and the drop or replacement of a
// default by a lookup of its name ([sqlserverexec.DefaultDrop],
// [sqlserverexec.DefaultReplace]). Each literal holds a lookup and an EXEC of
// the name it finds, and none of those statements says what the whole
// statement does; the lint rules read each back by its shape, among them the
// rule that lets a constraint's add-back follow one.
func (r *rangeReader) execRanges(stmt sqlserverbatch.Statement) ([]transactSQLRange, bool) {
	if stmt.Kind != sqlserverbatch.Simple && stmt.Kind != sqlserverbatch.Call || lookupBatch(stmt.SQL) {
		return nil, false
	}
	literal, ok := sqlserverbatch.ExecLiteral(stmt.SQL)
	if !ok {
		return nil, false
	}
	statements, err := sqlserverbatch.Read(literal.Text)
	if err != nil || len(statements) == 0 {
		return nil, false
	}
	number := r.texts.next()
	server, database := sqlserverbatch.ExecDatabase(stmt.SQL)
	if server != "" {
		database = server + "." + database
	}
	inner := r.text(statements)
	spans := make([]transactSQLRange, 0, len(inner))
	for _, span := range inner {
		start, end := literal.Range(span.start, span.end)
		spans = append(spans, transactSQLRange{
			start:    stmt.Start + start,
			end:      stmt.Start + end,
			text:     span.runs(literal.Text),
			anchor:   stmt.Start,
			branches: span.branches,
			execText: cmp.Or(span.execText, number),
			database: databaseOf(server, database, span.database),
		})
	}
	return spans, true
}

// databaseOf is the database a text runs in where the EXEC around it names
// outer, on server if that is not empty, and its own EXEC names inner. A database
// that a text on another server names is one of that server.
func databaseOf(server, outer, inner string) string {
	if server != "" && inner != "" {
		return outer + "." + inner
	}
	return cmp.Or(inner, outer)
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
