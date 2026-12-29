package mysql

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/routineext"
	"ptah.run/internal/routineext/compound"
)

func parseMySQLRoutineSQL(sql, dialect string, kind ast.RoutineKind) (*ast.RoutineNode, error) {
	parser := newMySQLRoutineParser(sql, dialect, kind)
	return parser.parse()
}

type mysqlRoutineParser struct {
	input  string
	tokens []lexer.Token

	dialect string
	kind    ast.RoutineKind
}

func newMySQLRoutineParser(sql, dialect string, kind ast.RoutineKind) mysqlRoutineParser {
	trimmed := strings.TrimSpace(sql)
	return mysqlRoutineParser{
		input:   trimmed,
		tokens:  tokenizeMySQLRoutineSQL(trimmed, dialect),
		dialect: dialect,
		kind:    kind,
	}
}

// tokenizeMySQLRoutineSQL reads a routine with the dialect's own string
// grammar, so a doubled quote inside a literal stays inside it, as it does on
// the server.
func tokenizeMySQLRoutineSQL(sql, dialect string) []lexer.Token {
	l := lexer.NewLexerWithOptions(sql, dialectlexer.Options(dialect))
	tokens := make([]lexer.Token, 0)
	for {
		tok := l.NextToken()
		tokens = append(tokens, tok)
		if tok.Type == lexer.TokenEOF {
			return tokens
		}
	}
}

func (p mysqlRoutineParser) parse() (*ast.RoutineNode, error) {
	routine := ast.NewRoutine(p.input, p.dialect, p.kind)
	targetIdx, err := p.findRoutineTarget()
	if err != nil {
		return nil, err
	}

	routine.Definer = p.collectDefiner(targetIdx)
	afterParamsIdx, bodyIdx, err := p.parseRoutineHeader(targetIdx, routine)
	if err != nil {
		return nil, err
	}
	if bodyIdx == -1 {
		return nil, ptaherr.At(p.tokens[afterParamsIdx].Start, fmt.Errorf("unsupported MySQL routine body"))
	}

	optionsIdx := afterParamsIdx
	if routine.Kind == ast.RoutineKindFunction {
		routine.Returns, optionsIdx, err = p.collectFunctionReturns(afterParamsIdx, bodyIdx)
		if err != nil {
			return nil, err
		}
	}
	if p.tokens[bodyIdx].MatchIdentifierValue("USING") {
		return nil, ptaherr.At(p.tokens[bodyIdx].Start, fmt.Errorf("%w: USING library imports on a MySQL routine", ptaherr.ErrUnsupportedFeature))
	}
	routine.Options, err = p.collectRoutineCharacteristics(optionsIdx, bodyIdx)
	if err != nil {
		// The compound statement reader can locate a block even when the
		// text between the parameter list and BEGIN is unsupported.
		if p.tokens[bodyIdx].MatchIdentifierValue("BEGIN") {
			if body, bodyErr := p.parseRoutineBody(bodyIdx); bodyErr == nil {
				routine.Body = body
				return nil, &routineext.HeaderError{Err: err, Routine: routine}
			}
		}
		return nil, err
	}
	if routine.Comment, err = p.collectRoutineComment(optionsIdx, bodyIdx); err != nil {
		return nil, err
	}

	body, err := p.parseRoutineBody(bodyIdx)
	if err != nil {
		return nil, err
	}
	routine.Body = body

	return routine, nil
}

// parseRoutineHeader reads the routine's name and parameters after its
// target into routine, and returns the index after the parameters and the
// index of the token that opens the body, or -1 for the body where none is
// found. [Collect] finds the body by it too, so the reader and the cursor
// agree on where the body starts.
func (p mysqlRoutineParser) parseRoutineHeader(targetIdx int, routine *ast.RoutineNode) (afterParamsIdx, bodyIdx int, err error) {
	afterNameIdx, err := p.parseRoutineName(targetIdx, routine)
	if err != nil {
		return -1, -1, err
	}
	afterParamsIdx, err = p.parseRoutineParameters(afterNameIdx, routine)
	if err != nil {
		return -1, -1, err
	}
	return afterParamsIdx, p.findRoutineBodyStart(afterParamsIdx), nil
}

// bodyStartIndex returns the index of the token that opens the routine's body,
// or -1 where the header does not read or no body is found.
func (p mysqlRoutineParser) bodyStartIndex() int {
	targetIdx, err := p.findRoutineTarget()
	if err != nil {
		return -1
	}
	_, bodyIdx, err := p.parseRoutineHeader(targetIdx, &ast.RoutineNode{})
	if err != nil {
		return -1
	}
	return bodyIdx
}

func (p mysqlRoutineParser) findRoutineTarget() (int, error) {
	for i, tok := range p.tokens {
		if tok.Type != lexer.TokenIdentifier {
			continue
		}
		if tok.MatchIdentifierValue("FUNCTION") && p.kind == ast.RoutineKindFunction {
			return i, nil
		}
		if tok.MatchIdentifierValue("PROCEDURE") && p.kind == ast.RoutineKindProcedure {
			return i, nil
		}
	}
	return -1, fmt.Errorf("expected CREATE %s target", strings.ToUpper(string(p.kind)))
}

func (p mysqlRoutineParser) collectDefiner(targetIdx int) string {
	createIdx := p.findFirstIdentifier("CREATE")
	if createIdx == -1 || createIdx >= targetIdx {
		return ""
	}

	for i := createIdx + 1; i < targetIdx; i++ {
		if !p.tokens[i].MatchIdentifierValue("DEFINER") {
			continue
		}
		return strings.TrimSpace(p.rawFragment(p.tokens[i].Start, p.tokens[targetIdx].Start))
	}
	return ""
}

func (p mysqlRoutineParser) parseRoutineName(targetIdx int, routine *ast.RoutineNode) (int, error) {
	nameStartIdx := p.nextSignificant(targetIdx + 1)
	if nameStartIdx == -1 {
		return -1, fmt.Errorf("expected MySQL routine name")
	}

	for i := nameStartIdx; i < len(p.tokens); i++ {
		if p.tokens[i].MatchOperatorValue("(") {
			routine.Name = strings.TrimSpace(p.rawFragment(p.tokens[nameStartIdx].Start, p.tokens[i].Start))
			return i, nil
		}
	}
	return -1, fmt.Errorf("expected parameter list for MySQL routine %s", p.rawToken(nameStartIdx))
}

func (p mysqlRoutineParser) parseRoutineParameters(openParenIdx int, routine *ast.RoutineNode) (int, error) {
	closeParenIdx, err := p.matchingParen(openParenIdx)
	if err != nil {
		return -1, err
	}
	routine.Parameters = strings.TrimSpace(p.rawFragment(p.tokens[openParenIdx].End, p.tokens[closeParenIdx].Start))
	return closeParenIdx + 1, nil
}

func (p mysqlRoutineParser) matchingParen(openParenIdx int) (int, error) {
	depth := 0
	for i := openParenIdx; i < len(p.tokens); i++ {
		switch {
		case p.tokens[i].MatchOperatorValue("("):
			depth++
		case p.tokens[i].MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				return i, nil
			}
		}
	}
	return -1, fmt.Errorf("unterminated MySQL routine parameter list")
}

// findRoutineBodyStart returns the index of the token that opens the routine's
// body, or -1.
//
// A procedure's body is the statement after its characteristics: a BEGIN ...
// END block, a labeled block, the source of a routine in another language, or
// any one statement. MySQL 26.10 and MariaDB 12.3 accept `CREATE PROCEDURE p()
// SELECT id FROM t` and store `SELECT id FROM t` as its body, as they store a
// trigger's single statement. A function's header holds a return type a
// characteristic word may follow, so its body is found by the word that opens
// it: BEGIN, RETURN, the AS of a source, or a flow-control statement, whose
// RETURN is inside it. [compound.BodyStart] decides both, and the statement
// splitter asks it too, so a body written without BEGIN is one statement to
// both.
//
// A body that is a flow-control statement is refused, so the routine is kept
// as text the schema model refuses by name. Read from its first RETURN, a
// function's body is cut short.
func (p mysqlRoutineParser) findRoutineBodyStart(startIdx int) int {
	start := compound.FunctionBodyStart()
	if p.kind == ast.RoutineKindProcedure {
		start = compound.ProcedureBodyStart()
	}
	var read []int
	for i := p.nextSignificant(startIdx); i != -1; i = p.nextSignificant(i + 1) {
		read = append(read, i)
		switch start.Token(p.tokens[i]) {
		case compound.AtToken:
			return i
		case compound.AtLabel:
			return read[len(read)-3]
		case compound.AtPrevious:
			return read[len(read)-2]
		}
	}
	return -1
}

// opensFlowControl reports whether idx opens a flow-control statement, IF,
// CASE, LOOP, WHILE or REPEAT, or the label of one, which a routine's body may
// be without BEGIN ... END. MySQL 26.10 stores `IF x > 0 THEN RETURN 1; ELSE
// RETURN 0; END IF` as the body of a function so written. The word is read
// where a routine's body starts, which is a statement's start, so an IF there
// is the statement whatever follows it.
func (p mysqlRoutineParser) opensFlowControl(idx int) bool {
	if colonIdx := p.nextSignificant(idx + 1); colonIdx != -1 && p.tokens[colonIdx].MatchOperatorValue(":") {
		next := p.nextSignificant(colonIdx + 1)
		return next != -1 && slices.ContainsFunc([]string{"LOOP", "WHILE", "REPEAT"}, p.tokens[next].MatchIdentifierValue)
	}
	return slices.ContainsFunc([]string{"IF", "CASE", "LOOP", "WHILE", "REPEAT"}, p.tokens[idx].MatchIdentifierValue)
}

// isSourceAfterAS reports whether idx is the AS that introduces the source of
// a routine in another language: a string, in quotes or dollar quotes, as in
// LANGUAGE JAVASCRIPT AS $$ return 1; $$. A routine in SQL has no AS.
func (p mysqlRoutineParser) isSourceAfterAS(idx int) bool {
	if !p.tokens[idx].MatchIdentifierValue("AS") {
		return false
	}
	sourceIdx := p.nextSignificant(idx + 1)
	return sourceIdx != -1 && p.tokens[sourceIdx].Type == lexer.TokenString
}

func (p mysqlRoutineParser) isOuterBodyLabel(idx int) bool {
	colonIdx := p.nextSignificant(idx + 1)
	if colonIdx == -1 || !p.tokens[colonIdx].MatchOperatorValue(":") {
		return false
	}
	beginIdx := p.nextSignificant(colonIdx + 1)
	return beginIdx != -1 && p.tokens[beginIdx].MatchIdentifierValue("BEGIN")
}

// collectFunctionReturns consumes the type and returns the first token
// outside it. Searching ahead for the first known characteristic would
// absorb an unknown clause into the type. The body opens with a
// significant token, so the search always finds a token by bodyIdx.
func (p mysqlRoutineParser) collectFunctionReturns(startIdx, bodyIdx int) (string, int, error) {
	returns := p.nextSignificant(startIdx)
	if returns >= bodyIdx || !p.tokens[returns].MatchIdentifierValue("RETURNS") {
		return "", 0, ptaherr.At(p.tokens[returns].Start, fmt.Errorf("%w: expected RETURNS after MySQL function parameters, found %s",
			ptaherr.ErrUnsupportedFeature, abbreviatedToken(p.rawToken(returns))))
	}
	first := p.nextSignificant(returns + 1)
	if first >= bodyIdx || !returnTypeWord(p.tokens[first]) {
		return "", 0, ptaherr.At(p.tokens[returns].Start, fmt.Errorf("%w: expected a MySQL function return type after RETURNS, found %s",
			ptaherr.ErrUnsupportedFeature, abbreviatedToken(p.rawToken(first))))
	}

	end := p.returnTypeNameEnd(first, bodyIdx)
	if open := p.nextSignificant(end); open >= 0 && open < bodyIdx && p.tokens[open].MatchOperatorValue("(") {
		closeIdx, err := p.matchingParen(open)
		if err != nil || closeIdx >= bodyIdx {
			return "", 0, ptaherr.At(p.tokens[open].Start, fmt.Errorf("%w: unterminated MySQL function return type", ptaherr.ErrUnsupportedFeature))
		}
		end = closeIdx + 1
	}
	for i := p.nextSignificant(end); i >= 0 && i < bodyIdx; i = p.nextSignificant(end) {
		next := p.returnTypeModifierEnd(i, bodyIdx)
		if next == i {
			break
		}
		end = next
	}
	return p.rawFragment(p.tokens[first].Start, p.tokens[end-1].End), end, nil
}

func returnTypeWord(tok lexer.Token) bool {
	return tok.Type == lexer.TokenIdentifier && !isMySQLRoutineCharacteristicStart(tok) && !tok.MatchIdentifierValue("USING")
}

func (p mysqlRoutineParser) returnTypeNameEnd(first, bodyIdx int) int {
	second := p.nextSignificant(first + 1)
	if second < 0 || second >= bodyIdx {
		return first + 1
	}
	tok := p.tokens[second]
	switch strings.ToUpper(p.tokens[first].Value) {
	case "DOUBLE":
		return p.afterOptionalKeyword(first, bodyIdx, "PRECISION")
	case "NATIONAL":
		if tok.MatchIdentifierValue("VARCHAR") {
			return second + 1
		}
		if tok.MatchIdentifierValue("CHAR") || tok.MatchIdentifierValue("CHARACTER") {
			return p.afterOptionalKeyword(second, bodyIdx, "VARYING")
		}
	case "CHAR", "CHARACTER", "NCHAR":
		return p.afterOptionalKeyword(first, bodyIdx, "VARYING")
	case "LONG":
		if tok.MatchIdentifierValue("VARCHAR") || tok.MatchIdentifierValue("VARBINARY") {
			return second + 1
		}
	}
	return first + 1
}

// returnTypeModifierEnd leaves the cursor on any word outside the type
// grammar so collectRoutineCharacteristics can check it by name.
func (p mysqlRoutineParser) returnTypeModifierEnd(i, bodyIdx int) int {
	switch strings.ToUpper(p.tokens[i].Value) {
	case "SIGNED", "UNSIGNED", "ZEROFILL", "BINARY", "ASCII", "UNICODE", "BYTE":
		return i + 1
	case "CHARACTER", "CHARSET", "COLLATE":
		value := p.nextSignificant(i + 1)
		if p.tokens[i].MatchIdentifierValue("CHARACTER") {
			if value < 0 || value >= bodyIdx || !p.tokens[value].MatchIdentifierValue("SET") {
				return i
			}
			value = p.nextSignificant(value + 1)
		}
		if value >= 0 && value < bodyIdx && (returnTypeWord(p.tokens[value]) || p.tokens[value].Type == lexer.TokenString) {
			return value + 1
		}
	}
	return i
}

func (p mysqlRoutineParser) collectRoutineCharacteristics(startIdx, bodyIdx int) ([]ast.RoutineOption, error) {
	characteristics := make([]ast.RoutineOption, 0)
	for i := startIdx; i < bodyIdx; i++ {
		if isMySQLRoutineCharacteristicStart(p.tokens[i]) {
			characteristic, nextIdx := p.collectRoutineCharacteristic(i, bodyIdx)
			if characteristic != "" {
				characteristics = append(characteristics, ast.RoutineOption{Text: characteristic})
			}
			i = nextIdx - 1
			continue
		}
		if !isMySQLRoutineTrivia(p.tokens[i]) {
			return nil, ptaherr.At(p.tokens[i].Start, fmt.Errorf("%w: MySQL routine clause %s", ptaherr.ErrUnsupportedFeature, abbreviatedToken(p.tokens[i].Value)))
		}
	}
	return characteristics, nil
}

// collectRoutineComment reads the text of the routine's COMMENT
// characteristic, unquoted as the server reads it. Where the characteristic is
// written more than once the last one counts, as on the server: measured on
// MySQL 26.7.0 and MariaDB 12.3.3, `COMMENT 'a' COMMENT 'b'` reports b. A
// COMMENT that
// is not followed by a string is refused, so the routine is kept as text the
// schema model refuses by name rather than read without its comment.
func (p mysqlRoutineParser) collectRoutineComment(startIdx, bodyIdx int) (string, error) {
	comment := ""
	for i := startIdx; i < bodyIdx; i++ {
		if !p.tokens[i].MatchIdentifierValue("COMMENT") {
			continue
		}
		valueIdx := p.nextSignificant(i + 1)
		if valueIdx == -1 {
			return "", ptaherr.At(p.tokens[i].Start, fmt.Errorf("expected a string after COMMENT"))
		}
		text, ok := lexer.StringValue(p.tokens[valueIdx].Value, dialectlexer.Options(p.dialect))
		if !ok {
			return "", ptaherr.At(p.tokens[valueIdx].Start, fmt.Errorf("%s is not a string constant the server reads, for a routine comment",
				abbreviatedToken(p.tokens[valueIdx].Value)))
		}
		comment = text
		i = valueIdx
	}
	return comment, nil
}

func (p mysqlRoutineParser) collectRoutineCharacteristic(startIdx, bodyIdx int) (string, int) {
	endIdx := p.routineCharacteristicEnd(startIdx, bodyIdx)
	end := p.tokens[endIdx].Start
	if endIdx >= bodyIdx {
		end = p.tokens[bodyIdx].Start
	}
	return strings.TrimSpace(p.rawFragment(p.tokens[startIdx].Start, end)), endIdx
}

func (p mysqlRoutineParser) routineCharacteristicEnd(startIdx, bodyIdx int) int {
	switch strings.ToUpper(p.tokens[startIdx].Value) {
	case "COMMENT", "LANGUAGE":
		return p.afterSignificantTokens(startIdx, bodyIdx, 1)
	case "NOT":
		return p.afterOptionalKeyword(startIdx, bodyIdx, "DETERMINISTIC")
	case "NO", "CONTAINS":
		return p.afterOptionalKeyword(startIdx, bodyIdx, "SQL")
	case "READS", "MODIFIES":
		return p.afterOptionalKeywords(startIdx, bodyIdx, "SQL", "DATA")
	case "SQL":
		if nextIdx := p.nextSignificant(startIdx + 1); nextIdx != -1 && nextIdx < bodyIdx && p.tokens[nextIdx].MatchIdentifierValue("SECURITY") {
			mode := p.nextSignificant(nextIdx + 1)
			if mode >= 0 && mode < bodyIdx && (p.tokens[mode].MatchIdentifierValue("DEFINER") || p.tokens[mode].MatchIdentifierValue("INVOKER")) {
				return mode + 1
			}
			return nextIdx + 1
		}
	}
	return min(startIdx+1, bodyIdx)
}

func (p mysqlRoutineParser) afterOptionalKeyword(startIdx, bodyIdx int, keyword string) int {
	return p.afterOptionalKeywords(startIdx, bodyIdx, keyword)
}

func (p mysqlRoutineParser) afterOptionalKeywords(startIdx, bodyIdx int, keywords ...string) int {
	endIdx := startIdx + 1
	for _, keyword := range keywords {
		nextIdx := p.nextSignificant(endIdx)
		if nextIdx == -1 || nextIdx >= bodyIdx || !p.tokens[nextIdx].MatchIdentifierValue(keyword) {
			return endIdx
		}
		endIdx = nextIdx + 1
	}
	return min(endIdx, bodyIdx)
}

func (p mysqlRoutineParser) afterSignificantTokens(startIdx, bodyIdx, count int) int {
	endIdx := startIdx + 1
	for range count {
		nextIdx := p.nextSignificant(endIdx)
		if nextIdx == -1 || nextIdx >= bodyIdx {
			return min(endIdx, bodyIdx)
		}
		endIdx = nextIdx + 1
	}
	return min(endIdx, bodyIdx)
}

func (p mysqlRoutineParser) parseRoutineBody(bodyIdx int) (ast.RoutineBody, error) {
	switch {
	case p.isOuterBodyLabel(bodyIdx):
		bodySQL, err := p.collectCompoundBodySQL(bodyIdx)
		if err != nil {
			return ast.RoutineBody{}, err
		}
		return ast.RoutineBody{SQL: bodySQL}, nil
	case p.tokens[bodyIdx].MatchIdentifierValue("BEGIN"):
		bodySQL, err := p.collectCompoundBodySQL(bodyIdx)
		if err != nil {
			return ast.RoutineBody{}, err
		}
		return ast.RoutineBody{SQL: bodySQL}, nil
	case p.tokens[bodyIdx].MatchIdentifierValue("RETURN"):
		bodySQL := strings.TrimSpace(p.rawFragment(p.tokens[bodyIdx].Start, p.statementEndFrom(bodyIdx)))
		return ast.RoutineBody{SQL: bodySQL}, nil
	case p.isSourceAfterAS(bodyIdx):
		return p.parseRoutineSource(bodyIdx)
	case p.opensFlowControl(bodyIdx):
		return ast.RoutineBody{}, ptaherr.At(p.tokens[bodyIdx].Start, fmt.Errorf(
			"a %s body that is a %s statement without BEGIN ... END is not read", p.kind, strings.ToUpper(p.tokens[bodyIdx].Value)))
	case p.kind == ast.RoutineKindProcedure:
		return ast.RoutineBody{SQL: strings.TrimSpace(p.input[p.tokens[bodyIdx].Start:])}, nil
	default:
		return ast.RoutineBody{}, ptaherr.At(p.tokens[bodyIdx].Start, fmt.Errorf("unsupported MySQL routine body"))
	}
}

// parseRoutineSource reads the source of a routine in another language, the
// string after asIdx, as the server stores it: the text between the quotes,
// with a literal's escapes undone and a dollar-quoted one taken as written.
// Text after the string is refused, as the server refuses it.
func (p mysqlRoutineParser) parseRoutineSource(asIdx int) (ast.RoutineBody, error) {
	sourceIdx := p.nextSignificant(asIdx + 1)
	source, ok := lexer.StringValue(p.tokens[sourceIdx].Value, dialectlexer.Options(p.dialect))
	if !ok {
		return ast.RoutineBody{}, ptaherr.At(p.tokens[sourceIdx].Start, fmt.Errorf("%s is not a string constant the server reads, for a routine source",
			abbreviatedToken(p.tokens[sourceIdx].Value)))
	}
	if after := p.nextSignificant(sourceIdx + 1); after != -1 {
		return ast.RoutineBody{}, ptaherr.At(p.tokens[after].Start, fmt.Errorf("unexpected %s after the routine source",
			abbreviatedToken(p.tokens[after].Value)))
	}
	return ast.RoutineBody{SQL: source}, nil
}

func (p mysqlRoutineParser) collectCompoundBodySQL(beginIdx int) (string, error) {
	bodyStartIdx := beginIdx
	bodyLabel := ""
	if p.isOuterBodyLabel(beginIdx) {
		bodyLabel = p.tokens[beginIdx].Value
		colonIdx := p.nextSignificant(beginIdx + 1)
		beginIdx = p.nextSignificant(colonIdx + 1)
	}

	blocks := compound.NewBlocks()
	for i := beginIdx; i < len(p.tokens); i++ {
		blocks.Token(p.tokens[i])
		if blocks.Depth() == 0 && p.tokens[i].MatchIdentifierValue("END") {
			end := p.compoundBodyEnd(i, bodyLabel)
			return strings.TrimSpace(p.rawFragment(p.tokens[bodyStartIdx].Start, end)), nil
		}
	}

	return "", ptaherr.At(p.tokens[beginIdx].Start, fmt.Errorf("unterminated MySQL routine body"))
}

func (p mysqlRoutineParser) compoundBodyEnd(endIdx int, bodyLabel string) int {
	nextIdx := p.nextSignificant(endIdx + 1)
	if bodyLabel != "" && nextIdx != -1 && strings.EqualFold(p.tokens[nextIdx].Value, bodyLabel) {
		return p.tokens[nextIdx].End
	}
	return p.tokens[endIdx].End
}

func (p mysqlRoutineParser) statementEndFrom(startIdx int) int {
	for i := startIdx; i < len(p.tokens); i++ {
		if p.tokens[i].Type == lexer.TokenSemicolon || p.tokens[i].Type == lexer.TokenEOF {
			return p.tokens[i].Start
		}
	}
	return len(p.input)
}

func (p mysqlRoutineParser) findFirstIdentifier(value string) int {
	for i, tok := range p.tokens {
		if tok.MatchIdentifierValue(value) {
			return i
		}
	}
	return -1
}

func (p mysqlRoutineParser) nextSignificant(startIdx int) int {
	return nextSignificantMySQLRoutineToken(p.tokens, startIdx)
}

func nextSignificantMySQLRoutineToken(tokens []lexer.Token, startIdx int) int {
	for i := max(startIdx, 0); i < len(tokens); i++ {
		if !isMySQLRoutineTrivia(tokens[i]) && tokens[i].Type != lexer.TokenEOF {
			return i
		}
	}
	return -1
}

func isMySQLRoutineTrivia(tok lexer.Token) bool {
	return tok.Type == lexer.TokenWhitespace || tok.Type == lexer.TokenComment
}

func (p mysqlRoutineParser) rawToken(idx int) string {
	if idx < 0 || idx >= len(p.tokens) {
		return ""
	}
	return p.tokens[idx].Value
}

func (p mysqlRoutineParser) rawFragment(start, end int) string {
	return rawMySQLRoutineFragment(p.input, start, end)
}

func rawMySQLRoutineFragment(input string, start, end int) string {
	if start < 0 || start > end || end > len(input) {
		return ""
	}
	return input[start:end]
}

func isMySQLRoutineCharacteristicStart(tok lexer.Token) bool {
	if tok.Type != lexer.TokenIdentifier {
		return false
	}
	return slices.Contains(mysqlRoutineCharacteristicKeywords, strings.ToUpper(tok.Value))
}

var mysqlRoutineCharacteristicKeywords = []string{
	"COMMENT",
	"CONTAINS",
	"DETERMINISTIC",
	"LANGUAGE",
	"MODIFIES",
	"NO",
	"NOT",
	"READS",
	"SQL",
}

func parseRoutine(p routineext.Cursor, statementStart int, kind ast.RoutineKind) (ast.Node, error) {
	sql, err := Collect(p, statementStart)
	if err != nil {
		return nil, err
	}
	routine, err := parseMySQLRoutineSQL(sql, p.Dialect(), kind)
	// Preserve the diagnostic for a known unsupported header. An opaque
	// routine reports only its first line, which may omit the clause.
	if errors.Is(err, ptaherr.ErrUnsupportedFeature) {
		return nil, err
	}
	if err != nil {
		return ast.NewOpaqueRoutine(sql, p.Dialect(), kind), nil
	}
	return routine, nil
}

// Collect reads the complete compound routine from the shared cursor.
//
// The body's blocks are read from the body's first word, which starts a
// statement, so an IF or a REPEAT there opens a block and one later in the
// statement opens none ([compound.Blocks]). The header before it is not read
// for blocks: MariaDB's CREATE PROCEDURE IF NOT EXISTS holds an IF that opens
// nothing.
func Collect(p routineext.Cursor, statementStart int) (string, error) {
	bodyStart := statementStart + routineBodyStart(p.Input()[statementStart:], p.Dialect())
	blocks := compound.NewBlocks()
	for !p.AtEnd() {
		if err := p.CheckTimeout(); err != nil {
			return "", err
		}

		// A delimiter the script declared ends the routine whatever the
		// blocks hold open, as it ends the statement `migrations up` sends.
		// A semicolon written before it, as in `END;//`, is the routine's
		// own, and the one the delimiter is read as is consumed here.
		if p.Delimited(statementStart) {
			sql := strings.TrimSuffix(strings.TrimSpace(p.Fragment(statementStart, p.Current().Start)), ";")
			if p.Current().Type == lexer.TokenSemicolon {
				p.Advance()
			}
			return sql, nil
		}
		// A CASE statement holds semicolons before its END CASE, as a block
		// does; a CASE expression holds none.
		if p.Current().Type == lexer.TokenSemicolon && blocks.Depth() == 0 {
			sql := p.Fragment(statementStart, p.Current().Start)
			p.Advance()
			return sql, nil
		}
		if p.Current().Start >= bodyStart {
			blocks.Token(*p.Current())
		}
		p.Advance()
	}

	if blocks.Depth() > 0 {
		return "", ptaherr.At(p.Current().Start, fmt.Errorf("unterminated CREATE routine body"))
	}
	return p.Fragment(statementStart, p.Previous().End), nil
}

// routineBodyStart returns the offset in sql, the text from a CREATE FUNCTION
// or CREATE PROCEDURE on, of the token that opens the routine's body, found as
// [mysqlRoutineParser.parse] finds it. The header holds no semicolon and the
// body's first word stands before the body's first semicolon, so the text up
// to the first semicolon is read. Where no body is found it returns 0, and the
// blocks are read from the CREATE.
func routineBodyStart(sql, dialect string) int {
	header := sql
	l := lexer.NewLexerWithOptions(sql, dialectlexer.Options(dialect))
	for tok := l.NextToken(); tok.Type != lexer.TokenEOF; tok = l.NextToken() {
		if tok.Type == lexer.TokenSemicolon {
			header = sql[:tok.Start]
			break
		}
	}
	kind := ast.RoutineKindProcedure
	if routineKindIsFunction(header, dialect) {
		kind = ast.RoutineKindFunction
	}
	parser := newMySQLRoutineParser(header, dialect, kind)
	bodyIdx := parser.bodyStartIndex()
	if bodyIdx == -1 {
		return 0
	}
	leading := len(header) - len(strings.TrimLeftFunc(header, unicode.IsSpace))
	return leading + parser.tokens[bodyIdx].Start
}

// routineKindIsFunction reports whether the first FUNCTION or PROCEDURE word of
// header is FUNCTION.
func routineKindIsFunction(header, dialect string) bool {
	for _, tok := range tokenizeMySQLRoutineSQL(header, dialect) {
		switch {
		case tok.MatchIdentifierValue("FUNCTION"):
			return true
		case tok.MatchIdentifierValue("PROCEDURE"):
			return false
		}
	}
	return false
}

func abbreviatedToken(token string) string {
	const limit = 40
	if len(token) <= limit {
		return token
	}
	return token[:limit] + "..."
}

func (syntax) Create(p routineext.Cursor, target string, statementStart int) (ast.Node, error) {
	if target == "PROCEDURE" {
		return parseRoutine(p, statementStart, ast.RoutineKindProcedure)
	}
	if target == "PROC" {
		return p.Fallback(target, statementStart)
	}
	return parseRoutine(p, statementStart, ast.RoutineKindFunction)
}

func (syntax) Definer(p routineext.Cursor, statementStart int) (ast.Node, error) {
	for !p.AtEnd() {
		if err := p.CheckTimeout(); err != nil {
			return nil, err
		}
		switch {
		case p.Current().MatchIdentifierValue("FUNCTION"):
			return parseRoutine(p, statementStart, ast.RoutineKindFunction)
		case p.Current().MatchIdentifierValue("PROCEDURE"):
			return parseRoutine(p, statementStart, ast.RoutineKindProcedure)
		case p.Current().Type == lexer.TokenSemicolon:
			return nil, ptaherr.At(p.Current().Start, fmt.Errorf("unsupported CREATE DEFINER target"))
		default:
			p.Advance()
		}
	}
	return nil, ptaherr.At(p.Current().Start, fmt.Errorf("unsupported CREATE DEFINER target"))
}

type syntax struct{}
