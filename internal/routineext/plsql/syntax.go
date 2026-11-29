package plsql

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
	"ptah.run/internal/oracleroutine"
	"ptah.run/internal/routineext"
	"ptah.run/internal/sqlcompound"
)

type syntax struct{}

// Create reads CREATE [OR REPLACE] FUNCTION or PROCEDURE. Oracle has no CREATE
// PROC, so that target is refused rather than read by the shared grammar.
func (syntax) Create(p routineext.Cursor, target string, statementStart int) (ast.Node, error) {
	kind := ast.RoutineKindFunction
	switch target {
	case "FUNCTION":
	case "PROCEDURE":
		kind = ast.RoutineKindProcedure
	default:
		return nil, ptaherr.At(p.Current().Start, fmt.Errorf("unsupported CREATE target: %s", target))
	}
	sql, err := collect(p, statementStart)
	if err != nil {
		return nil, err
	}
	return parseRoutineSQL(sql, p.Dialect(), kind, p.FamilyOptions(), statementStart+leadingSpace(p.Input()[statementStart:]))
}

// Definer refuses CREATE ... DEFINER, a clause of the MySQL family that Oracle
// does not have.
func (syntax) Definer(p routineext.Cursor, _ int) (ast.Node, error) {
	return nil, ptaherr.At(p.Current().Start, fmt.Errorf("unsupported CREATE target: %s", p.Current().Value))
}

// collect reads the routine from statementStart through the semicolon that
// ends it, cutting where the Oracle statement splitter cuts: the block tracker
// of package sqlcompound decides which semicolon is body text, so a reader and
// an executor of one script agree on where each unit ends. The tracker reads
// the CREATE prefix the parser consumed before handing the statement over.
//
// The semicolon after the body's END belongs to the unit, so it stays in the
// text. Inline MLE code is no SQL, and the cursor is moved past it whole.
func collect(p routineext.Cursor, statementStart int) (string, error) {
	state := sqlcompound.New(p.Dialect())
	prefix := lexer.NewLexerWithOptions(p.Input()[statementStart:p.Current().Start], p.FamilyOptions())
	for token := prefix.NextToken(); token.Type != lexer.TokenEOF; token = prefix.NextToken() {
		observe(&state, token)
	}
	for !p.AtEnd() {
		if err := p.CheckTimeout(); err != nil {
			return "", err
		}
		token := *p.Current()
		if end, ok := inlineCode(&state, p.Input(), token); ok {
			if err := skipTo(p, end); err != nil {
				return "", err
			}
			continue
		}
		if token.Type == lexer.TokenSemicolon && !state.KeepSemicolonInsideStatement() {
			sql := p.Statement(statementStart)
			if !state.TerminatorBelongsToStatement() {
				sql = p.Fragment(statementStart, token.Start)
			}
			p.Advance()
			return sql, nil
		}
		observe(&state, token)
		p.Advance()
	}
	if state.Unterminated() {
		return "", ptaherr.At(p.Current().Start, fmt.Errorf("unterminated CREATE routine body"))
	}
	return p.Fragment(statementStart, p.Previous().End), nil
}

// observe feeds the tracker the words and the operators it reads.
func observe(state *sqlcompound.State, token lexer.Token) {
	switch token.Type {
	case lexer.TokenIdentifier:
		state.Word(token.Value)
	case lexer.TokenOperator:
		state.Symbol(token.Value)
	}
}

// inlineCode reports whether token opens the code of an inline MLE call spec,
// and where the code ends in input.
func inlineCode(state *sqlcompound.State, input string, token lexer.Token) (int, bool) {
	if token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment {
		return 0, false
	}
	return state.InlineBody(input, token.Start)
}

// skipTo moves the cursor to the first token at or after end. A token that
// starts inside the code and runs past it, such as a string the code never
// closes, is refused: the cursor cannot resume at end.
func skipTo(p routineext.Cursor, end int) error {
	for !p.AtEnd() && p.Current().Start < end {
		if p.Current().End > end {
			return ptaherr.At(p.Current().Start, fmt.Errorf("cannot read past the inline MLE code that ends at offset %d", end))
		}
		p.Advance()
	}
	return nil
}

// leadingSpace is the length of the white space text opens with, which a
// statement's collected text leaves out.
func leadingSpace(text string) int {
	return len(text) - len(strings.TrimLeft(text, " \t\r\n"))
}

// headerClauses are the words that open a clause of a PL/SQL routine header
// between the signature and IS or AS, and so also end a function's return
// type, which may be several words, such as TIMESTAMP WITH TIME ZONE.
var headerClauses = map[string]bool{
	"AUTHID": true, "DETERMINISTIC": true, "PARALLEL_ENABLE": true, "RESULT_CACHE": true, "PIPELINED": true,
	"AGGREGATE": true, "ACCESSIBLE": true, "SHARING": true, "DEFAULT": true, "SQL_MACRO": true,
}

// header reads the significant tokens of one collected routine statement.
type header struct {
	sql    string
	offset int
	tokens []lexer.Token
	pos    int
}

func (h *header) current() lexer.Token {
	if h.pos >= len(h.tokens) {
		return lexer.Token{Type: lexer.TokenEOF, Start: len(h.sql), End: len(h.sql)}
	}
	return h.tokens[h.pos]
}

func (h *header) word(word string) bool {
	token := h.current()
	return token.MatchIdentifierValue(word)
}

func (h *header) operator(value string) bool {
	token := h.current()
	return token.MatchOperatorValue(value)
}

func (h *header) at(format string, args ...any) error {
	return ptaherr.At(h.offset+h.current().Start, fmt.Errorf(format, args...))
}

func (h *header) expect(words ...string) error {
	for _, word := range words {
		if !h.word(word) {
			return h.at("expected %s, got %s", word, h.current().Value)
		}
		h.pos++
	}
	return nil
}

// bodyStart reports IS or AS, which end the header.
func (h *header) bodyStart() bool { return h.word("IS") || h.word("AS") }

// clauseStart reports a word that opens a header clause.
func (h *header) clauseStart() bool {
	token := h.current()
	return token.Type == lexer.TokenIdentifier && headerClauses[strings.ToUpper(token.Value)]
}

// span reads tokens up to the next header clause or IS or AS outside
// parentheses, and returns their source text.
func (h *header) span() string {
	start, end, depth := h.current().Start, h.current().Start, 0
	for h.current().Type != lexer.TokenEOF {
		if depth == 0 && (h.clauseStart() || h.bodyStart()) {
			break
		}
		switch {
		case h.operator("("):
			depth++
		case h.operator(")"):
			depth--
		}
		end = h.current().End
		h.pos++
	}
	return strings.TrimSpace(h.sql[start:end])
}

// parseRoutineSQL reads the header of a collected routine statement:
//
//	CREATE [OR REPLACE] {FUNCTION | PROCEDURE} name [(parameters)]
//	  [RETURN type] [clause ...] {IS | AS} body
//
// The parameters keep their source text, mode and NOCOPY included, as a
// declaration writes them, and so does the return type. offset is where sql
// starts in the document, for the positions of a refusal.
func parseRoutineSQL(sql, dialect string, kind ast.RoutineKind, options lexer.Options, offset int) (*ast.RoutineNode, error) {
	h := &header{sql: sql, offset: offset}
	scan := lexer.NewLexerWithOptions(sql, options)
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			h.tokens = append(h.tokens, token)
		}
	}
	if err := h.refuseConditionalHeader(kind); err != nil {
		return nil, err
	}
	routine := ast.NewRoutine(sql, dialect, kind)
	if err := h.expect("CREATE"); err != nil {
		return nil, err
	}
	if h.word("OR") {
		if err := h.expect("OR", "REPLACE"); err != nil {
			return nil, err
		}
	}
	if err := h.expect(strings.ToUpper(string(kind))); err != nil {
		return nil, err
	}
	name, err := h.name()
	if err != nil {
		return nil, err
	}
	routine.Name = name
	if h.operator("(") {
		if routine.Parameters, err = h.parameters(); err != nil {
			return nil, err
		}
	}
	if err := h.returns(routine, kind); err != nil {
		return nil, err
	}
	if err := h.clauses(routine); err != nil {
		return nil, err
	}
	if !h.bodyStart() {
		return nil, h.at("expected IS or AS before the %s body, got %s", kind, h.current().Value)
	}
	routine.Body = ast.RoutineBody{SQL: oracleroutine.Body(sql)}
	return routine, nil
}

// conditionalDirectives are the words of an Oracle conditional compilation
// directive, which the lexer reads as one token each.
var conditionalDirectives = map[string]bool{
	"$IF": true, "$THEN": true, "$ELSIF": true, "$ELSE": true, "$END": true, "$ERROR": true,
}

// refuseConditionalHeader refuses a conditional compilation directive written
// before the IS or AS that opens the body: in the name, the parameters, the
// return type or a clause. The server compiles the branch its compilation
// flags select, so the header the catalog reports cannot be read from the
// statement, and a declaration compared with it would plan a change on every
// run. A directive inside the body is the body's text and is kept.
func (h *header) refuseConditionalHeader(kind ast.RoutineKind) error {
	depth := 0
	for _, token := range h.tokens {
		value := strings.ToUpper(token.Value)
		switch {
		case token.Type == lexer.TokenIdentifier && conditionalDirectives[value]:
			return ptaherr.At(h.offset+token.Start, fmt.Errorf(
				"conditional compilation (%s) in the %s header is not supported: the compilation flags choose "+
					"which header the server creates, so the schema cannot state it; write the header without "+
					"directives, or keep them inside the body",
				token.Value, kind))
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth == 0 && token.Type == lexer.TokenIdentifier && (value == "IS" || value == "AS"):
			return nil
		}
	}
	return nil
}

// name reads the routine's name, with its schema, as the statement writes it.
func (h *header) name() (string, error) {
	start := h.current().Start
	for {
		token := h.current()
		quoted := token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`)
		if token.Type != lexer.TokenIdentifier && !quoted {
			return "", h.at("expected a routine name, got %s", token.Value)
		}
		h.pos++
		if !h.operator(".") {
			return h.sql[start:token.End], nil
		}
		h.pos++
	}
}

// parameters reads the parenthesized parameter list, and returns it without
// the parentheses.
func (h *header) parameters() (string, error) {
	open := h.current()
	h.pos++
	for depth := 1; h.current().Type != lexer.TokenEOF; h.pos++ {
		switch {
		case h.operator("("):
			depth++
		case h.operator(")"):
			depth--
		}
		if depth == 0 {
			text := strings.TrimSpace(h.sql[open.End:h.current().Start])
			h.pos++
			return text, nil
		}
	}
	return "", ptaherr.At(h.offset+open.Start, fmt.Errorf("unterminated routine parameters"))
}

// returns reads a function's RETURN type, which a procedure does not have.
func (h *header) returns(routine *ast.RoutineNode, kind ast.RoutineKind) error {
	if kind == ast.RoutineKindProcedure {
		if h.word("RETURN") {
			return h.at("a procedure has no RETURN type")
		}
		return nil
	}
	if err := h.expect("RETURN"); err != nil {
		return err
	}
	routine.Returns = h.span()
	if routine.Returns == "" {
		return h.at("expected the function's return type, got %s", h.current().Value)
	}
	return nil
}

// clauses reads the header clauses before IS or AS, each once. AUTHID sets the
// security mode the catalog reports, DEFINER or INVOKER; every clause is kept
// as an option for the converter to accept or refuse.
func (h *header) clauses(routine *ast.RoutineNode) error {
	seen := make(map[string]bool)
	for h.clauseStart() {
		keyword := strings.ToUpper(h.current().Value)
		if seen[keyword] {
			return h.at("the %s states %s more than once", routine.Kind, keyword)
		}
		seen[keyword] = true
		written := h.current().Value
		h.pos++
		text := strings.Join(strings.Fields(written+" "+h.span()), " ")
		switch upper := strings.ToUpper(text); {
		case upper == "AUTHID DEFINER":
			routine.Security, text = oracleroutine.Security, upper
		case upper == "AUTHID CURRENT_USER":
			routine.Security, text = "INVOKER", upper
		case keyword == "AUTHID":
			return h.at("expected AUTHID DEFINER or AUTHID CURRENT_USER, got %s", text)
		case upper == "DETERMINISTIC":
			text = upper
		case keyword == "DETERMINISTIC":
			return h.at("expected DETERMINISTIC alone, got %s", text)
		}
		routine.Options = append(routine.Options, ast.RoutineOption{Text: text})
	}
	return nil
}
