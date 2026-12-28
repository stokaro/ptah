// Package batchflow finds the T-SQL RETURN and GOTO statements whose effect
// changes because Ptah sends a batch as pieces.
//
// The statement splitter of ptah.run/core/sqlutil sends each statement of a
// SQL Server batch that ends at a semicolon as a batch of its own, and keeps a
// BEGIN ... END block, an IF with what it runs, and a procedure, function or
// trigger body each in one piece. A RETURN and a GOTO act on the batch they
// run in, so they act on their piece and not on the batch the script writes:
// a RETURN skips nothing after its piece, and a GOTO fails when its label is
// in another piece (Msg 133). Measured on SQL Server 2025 with sqlcmd, which
// sends the script as one batch, the same text skips the statements after
// the RETURN (stokaro/ptah#7066).
//
// The migration linter and the SQL linter both report what [Find] returns, in
// the words of [Message], so the two linters read one script the same way.
// Find reads the batches and the pieces the splitter sends, so a piece the
// splitter keeps whole is one piece here too.
package batchflow

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlbatch"
	"ptah.run/internal/sqlserverbatch"
)

// Kind is the statement a [Finding] is about.
type Kind int

const (
	// Return is a RETURN with pieces after its own in the batch: the server
	// runs them whether the RETURN runs or not.
	Return Kind = iota + 1
	// Goto is a GOTO whose label is not in its piece: the server refuses the
	// piece (Msg 133).
	Goto
)

// Finding is one RETURN or GOTO whose effect changes because its batch is sent
// as pieces.
type Finding struct {
	// Kind says which statement it is.
	Kind Kind
	// Offset is the byte offset of the RETURN or GOTO word in the script.
	Offset int
	// Piece is the byte offset in the script of the piece the RETURN or GOTO
	// is in: the statement Ptah sends, which a suppression directive written
	// above it names.
	Piece int
	// Label is the label a GOTO names, as written, and empty for a RETURN.
	Label string
}

// Message is what a linter reports for f: what the server does with the
// statement Ptah sends, and the fix.
func Message(f Finding) string {
	if f.Kind == Goto {
		return fmt.Sprintf("Ptah sends each statement of a SQL Server batch on its own, so this GOTO cannot reach "+
			"the label %s in another statement and the server refuses it (Msg 133); put the GOTO and its label "+
			"in one BEGIN ... END block", f.Label)
	}
	return "Ptah sends each statement of a SQL Server batch on its own, so this RETURN ends only its own statement " +
		"and the statements after it still run; put the RETURN and the statements it guards in one BEGIN ... END block, " +
		"which the server compiles as one batch, so a statement that reads a column the block adds runs through EXEC"
}

// Find returns the RETURN and GOTO statements of script whose effect changes
// because its batches are sent as pieces, in script order. It reads a script
// of a dialect whose text is T-SQL ([sqlserverbatch.Reads]) and returns
// nothing for any other.
//
// A piece that defines a procedure, function or trigger is the module's body,
// where a RETURN and a GOTO keep their effect, and is not read. A RETURN in
// the last piece of its batch skips what it would skip in one batch. A RETURN
// with a statement after it in its own piece guards that statement: the
// writer put the guarded statements in the piece, as the fix [Message] names
// does, so it is not reported. A RETURN at the end of one branch does not
// guard the other branch. It can only guard the pieces after it. A GOTO
// whose label is in its own piece reaches it. A label no GOTO of another piece
// names changes nothing, so a label is reported through the GOTO that names
// it.
func Find(script, dialect string) []Finding {
	if !sqlserverbatch.Reads(dialect) {
		return nil
	}
	described, _ := platform.Lookup(dialect)
	options := dialectlexer.Options(dialect)
	var findings []Finding
	for _, batch := range sqlbatch.Batches(script, options, described.Scripts.BatchSeparator) {
		if batch.Count == 0 {
			continue
		}
		findings = append(findings, batchFindings(script, batch, dialect, options)...)
	}
	return findings
}

// batchFindings reads the pieces of one batch.
func batchFindings(script string, batch sqlbatch.Batch, dialect string, options lexer.Options) []Finding {
	text := script[batch.Start:batch.End]
	pieces := sqlutil.SplitSourceStatements(text, dialect)
	var findings []Finding
	cursor := 0
	for i, piece := range pieces {
		at := strings.Index(text[cursor:], piece.Text)
		if at < 0 {
			// A piece the script does not hold verbatim, such as one a
			// client delimiter closes, cannot be placed; the pieces after
			// it are not read either.
			return findings
		}
		start := cursor + at
		cursor = start + len(piece.Text)
		read := readPiece(piece.Text, options)
		if read.module {
			continue
		}
		for _, ret := range read.returns {
			if i < len(pieces)-1 {
				findings = append(findings, Finding{Kind: Return, Offset: batch.Start + start + ret, Piece: batch.Start + start})
			}
		}
		for _, jump := range read.gotos {
			if !read.labeled(jump.label) {
				findings = append(findings, Finding{Kind: Goto, Offset: batch.Start + start + jump.offset, Label: jump.label, Piece: batch.Start + start})
			}
		}
	}
	return findings
}

// piece is what one piece holds: whether it defines a module, the offsets of
// the RETURN words with no statement after them in the piece, the GOTO words,
// and the labels the piece declares.
type piece struct {
	module  bool
	returns []int
	gotos   []jump
	labels  []string
}

// jump is a GOTO at offset naming label.
type jump struct {
	offset int
	label  string
}

// labeled reports whether the piece declares label. A label is compared
// without its brackets and without regard to case, so a GOTO that the
// collation would not match is not reported here: one batch refuses it too.
func (p piece) labeled(label string) bool {
	for _, declared := range p.labels {
		if strings.EqualFold(unbracketed(declared), unbracketed(label)) {
			return true
		}
	}
	return false
}

// unbracketed is name without the brackets that delimit it.
func unbracketed(name string) string {
	if len(name) >= 2 && name[0] == '[' && name[len(name)-1] == ']' {
		return strings.ReplaceAll(name[1:len(name)-1], "]]", "]")
	}
	return name
}

// readPiece lexes text and reads its RETURN and GOTO words and its labels. A
// label is a word followed by one colon, which T-SQL writes nowhere else
// outside a string: the scope qualifier of OBJECT::name has two.
func readPiece(text string, options lexer.Options) piece {
	var tokens []lexer.Token
	lexr := lexer.NewLexerWithOptions(text, options)
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	var read piece
	read.module = definesModule(tokens)
	if read.module {
		return read
	}
	var ends map[int]bool
	for i, token := range tokens {
		switch {
		case token.MatchIdentifierValue("RETURN"):
			if ends == nil {
				ends = branchEnds(text)
			}
			if ends[token.Start] || closesPiece(tokens[i+1:]) {
				read.returns = append(read.returns, token.Start)
			}
		case token.MatchIdentifierValue("GOTO") && i+1 < len(tokens) && tokens[i+1].Type == lexer.TokenIdentifier:
			read.gotos = append(read.gotos, jump{offset: token.Start, label: tokens[i+1].Value})
		case token.Type == lexer.TokenIdentifier && singleColon(tokens, i+1):
			read.labels = append(read.labels, token.Value)
		}
	}
	return read
}

// branchEnds records the last statement of each path through a piece.
// ELSE and CATCH start separate arms. A statement after the enclosing
// IF or TRY still runs on that path, so only descend through final arms.
func branchEnds(text string) map[int]bool {
	ends := make(map[int]bool)
	statements, err := sqlserverbatch.Read(text)
	if err != nil {
		// closesPiece can still recognize a plain RETURN at the end.
		return ends
	}
	var visit func(sqlserverbatch.Statement)
	visit = func(stmt sqlserverbatch.Statement) {
		if len(stmt.Statements) == 0 {
			ends[stmt.Start] = true
			return
		}
		for i, child := range stmt.Statements {
			if i+1 == len(stmt.Statements) || slices.Contains(stmt.Arms, i+1) {
				visit(child)
			}
		}
	}
	visit(sqlserverbatch.Statement{Statements: statements})
	return ends
}

// closesPiece reports whether tokens, the rest of a piece after a RETURN,
// hold nothing but semicolons and the END of the blocks around it, so the
// RETURN skips nothing in its piece.
func closesPiece(tokens []lexer.Token) bool {
	for _, token := range tokens {
		if token.Value != ";" && !token.MatchIdentifierValue("END") {
			return false
		}
	}
	return true
}

// singleColon reports whether tokens[i] is a colon with no colon after it.
// The lexer reads the scope qualifier :: as two colons.
func singleColon(tokens []lexer.Token, i int) bool {
	return i < len(tokens) && tokens[i].Value == ":" && (i+1 == len(tokens) || tokens[i+1].Value != ":")
}

// definesModule reports whether tokens open CREATE [OR ALTER] or ALTER of a
// procedure, a function or a trigger, whose body the piece is.
func definesModule(tokens []lexer.Token) bool {
	i := 0
	switch {
	case len(tokens) > 2 && tokens[0].MatchIdentifierValue("CREATE") && tokens[1].MatchIdentifierValue("OR") && tokens[2].MatchIdentifierValue("ALTER"):
		i = 3
	case len(tokens) > 0 && (tokens[0].MatchIdentifierValue("CREATE") || tokens[0].MatchIdentifierValue("ALTER")):
		i = 1
	default:
		return false
	}
	if i >= len(tokens) {
		return false
	}
	return slices.ContainsFunc([]string{"PROC", "PROCEDURE", "FUNCTION", "TRIGGER"}, tokens[i].MatchIdentifierValue)
}
