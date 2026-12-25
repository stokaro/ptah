package lintscan

import (
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/lintext"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dialectlexer"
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
func splitSemicolons(sql string, mode Mode) []lintext.Statement {
	var statements []lintext.Statement
	start := -1
	end := 0
	startLine := 0
	lastStatementEndLine := 0
	var pending, active []string
	compound := sqlcompound.New(mode.dialect)
	emit := func() {
		statements = append(statements, statement(sql[start:end], start, end, startLine, active, mode))
	}
	for _, tok := range delimiterEnds(sql, batchEnds(sql, scanSQL(sql, mode), mode), mode) {
		observeCompoundToken(&compound, tok)
		switch tok.kind {
		case tokBatchEnd:
			compound.Reset()
			if start >= 0 {
				emit()
				start = -1
				active = nil
			}
			pending = nil
			lastStatementEndLine = tok.line
		case tokSemicolon:
			if compound.KeepSemicolonInsideStatement() {
				// Body text. It extends the statement exactly as a word would,
				// so a routine keeps the semicolons it was written with.
				end = tok.end
				continue
			}
			if compound.TerminatorBelongsToStatement() {
				// PL/SQL: the block's own syntax requires this semicolon, so it
				// is the last byte of the statement rather than the client's
				// terminator.
				end = tok.end
			}
			compound.Reset()
			if start >= 0 {
				emit()
				start = -1
				active = nil
				lastStatementEndLine = tok.line
			}
		case tokWhitespace:
			// Never starts a statement; keep end untouched so trailing
			// comments and whitespace are not part of the statement text.
			if start < 0 && strings.Count(tok.text, "\n") > 1 {
				pending = nil
			}
		case tokComment:
			if start < 0 && tok.line != lastStatementEndLine {
				pending = append(pending, tok.text)
			}
		default:
			if start < 0 {
				start = tok.start
				startLine = tok.line
				active = slices.Clone(pending)
				pending = nil
			}
			end = tok.end
		}
	}
	if start >= 0 {
		emit()
	}
	return statements
}

// statement renders one statement's text in the forms rules read.
func statement(text string, start, end, line int, comments []string, mode Mode) lintext.Statement {
	return lintext.Statement{
		Start: start, End: end, Line: line, SQL: text,
		Canonical:   canonical(text, mode),
		Words:       Words(text, mode),
		SourceWords: sourceWords(text, mode),
		Routine:     routineOf(text, mode),
		Comments:    comments,
	}
}

// observeCompoundToken feeds one token to the compound-body tracker the way
// core/sqlutil feeds it the same text, so the linter and the migrator cut a
// statement at the same semicolon. Words and punctuation are fed on every
// dialect: YQL reads the braces around a lambda's body, PL/SQL reads the
// parentheses inside a unit, and every other grammar ignores punctuation.
//
// The shared lexer reads a backticked name as an identifier and a
// double-quoted one as a string, on every dialect, so core/sqlutil feeds the
// first as a word and the second as a literal, and so does this. Both matter
// to MySQL. Left out, the backticked label of CREATE PROCEDURE p() `l`: BEGIN
// and the backticked name of ALTER EVENT `e` DO BEGIN leave BEGIN opening no
// body, and the quoted operand of ELSE `c` END leaves its END reading as a
// column.
func observeCompoundToken(compound *sqlcompound.State, tok lintToken) {
	switch {
	case tok.kind == tokWord, tok.kind == tokQuotedIdent && strings.HasPrefix(tok.text, "`"):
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
func canonical(sql string, mode Mode) string {
	var b strings.Builder
	pendingSpace := false
	for _, tok := range scanSQL(sql, mode) {
		switch tok.kind {
		case tokComment, tokWhitespace:
			// A comment separates tokens exactly like whitespace does
			// (DROP/*x*/TABLE must not canonicalize to DROPTABLE).
			pendingSpace = b.Len() > 0
		case tokString, tokQuotedIdent:
			if pendingSpace {
				b.WriteByte(' ')
				pendingSpace = false
			}
			b.WriteString(tok.text)
		default:
			if pendingSpace {
				b.WriteByte(' ')
				pendingSpace = false
			}
			b.WriteString(strings.ToUpper(tok.text))
		}
	}
	return b.String()
}

// Words renders sql as the word sequence rules scan (see
// [lintext.Statement.Words]). String literals and quoted identifiers keep
// their quotes and case, so quoted names never collide with SQL keywords in
// the scans.
func Words(sql string, mode Mode) []string {
	var words []string
	for _, tok := range scanSQL(sql, mode) {
		switch tok.kind {
		case tokComment, tokWhitespace:
			continue
		case tokString, tokQuotedIdent:
			words = append(words, tok.text)
		default:
			words = append(words, strings.ToUpper(tok.text))
		}
	}
	return words
}

func sourceWords(sql string, mode Mode) []string {
	var words []string
	for _, tok := range scanSQL(sql, mode) {
		switch tok.kind {
		case tokComment, tokWhitespace:
			continue
		default:
			words = append(words, tok.text)
		}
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
	if mode.batchSeparator == "" {
		return toks
	}
	marked := make([]lintToken, 0, len(toks))
	for i := 0; i < len(toks); i++ {
		if !mode.separates(sql, toks[i]) {
			marked = append(marked, toks[i])
			continue
		}
		first := toks[i]
		for i+1 < len(toks) && !endsLine(toks[i]) {
			i++
		}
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
		line: tok.line + strings.Count(sql[tok.start:start], "\n"),
	}
}

// endsLine reports whether tok ends the line it is on: whitespace or a comment
// that holds a line break.
func endsLine(tok lintToken) bool {
	return (tok.kind == tokWhitespace || tok.kind == tokComment) && strings.ContainsAny(tok.text, "\r\n")
}
