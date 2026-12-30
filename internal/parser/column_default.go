package parser

import (
	"cmp"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"ptah.run/core/ast"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/core/sqlext"
	"ptah.run/internal/defaultlit"
	"ptah.run/internal/lexer"
	"ptah.run/internal/precedence"
)

func (p *Parser) handleStringLiteral() (*ast.DefaultValue, error) {
	value := p.current.Value
	if (p.target.grammar.Columns.StoredStringDefaults || p.providerEngine()) && !isDoubleQuotedIdentifierToken(p.current) {
		// The server stores one spelling of a string default whichever the
		// file used, so the default is kept in that spelling: kept as
		// written, `$$x$$` and `E'x'` compare unequal to the 'x' the server
		// reports, and the plan writes their quoting into the default.
		//
		// A provider engine's default reaches its provider in the standard
		// spelling, which every provider reads as a literal: the lexical
		// rules a provider states (query.lexical) let its text hold E'x',
		// U&'x' and $$x$$, and a provider that read one as written would
		// store its quoting as the default's text.
		text, err := p.stringConstant("the default value")
		if err != nil {
			return nil, err
		}
		value = quotedStringConstant(text)
		if p.target.grammar.Columns.StoredStringEscapes {
			value = escapedStringConstant(text)
		}
	} else {
		p.advance()
		if p.target.mysqlStrings {
			value = p.mysqlStringConstant(value)
		}
	}

	// PostgreSQL type casts such as '{}'::jsonb or '{}'::uuid[]
	casts, err := p.parsePostgresCasts()
	if err != nil {
		return nil, err
	}
	return &ast.DefaultValue{Value: value + casts, ValueSet: true}, nil
}

func (p *Parser) parseArrayLiteral(value string) (*string, error) {
	var result *string

	p.skipWhitespace()

	if !p.current.MatchOperatorValue("[") {
		return result, nil
	}

	// Parse array literal
	var arrayLiteral strings.Builder
	arrayLiteral.WriteString(value + "[")
	open := p.current.Start
	p.advance()

	// Collect array elements
	for {
		if p.endsGroups() {
			return result, unterminatedGroup(open, "array literal in default")
		}
		if p.current.MatchOperatorValue("]") {
			arrayLiteral.WriteString("]")
			p.advance()
			break
		}
		if p.current.MatchOperatorValue("[") {
			return result, ptaherr.At(p.current.Start, fmt.Errorf("nested arrays are not supported"))
		}

		arrayLiteral.WriteString(p.current.Value)
		p.advance()
	}

	casts, err := p.parsePostgresCasts()
	if err != nil {
		return nil, err
	}
	return new(arrayLiteral.String() + casts), nil
}

func (p *Parser) handleFunctionCallOrKeyword() (result *ast.DefaultValue, uncalled string, err error) {
	start := p.current.Start
	value := p.current.Value
	p.advance()

	upperValue := strings.ToUpper(value)
	if p.introducesString(value) {
		literal, err := p.readIntroducedString(value)
		return literal, "", err
	}
	if literal, ok := p.gluedLiteral(value, upperValue); ok {
		return literal, "", nil
	}

	// A function may be schema-qualified: pg_catalog.now(), public.nextval(...).
	for p.current.MatchOperatorValue(".") {
		p.advance()
		part, err := p.expectIdentifier()
		if err != nil {
			return nil, "", fmt.Errorf("expected function name after '.' in default: %w", err)
		}
		value += "." + part
	}

	if err := p.refuseEmptyNiladicCall(value); err != nil {
		return nil, "", err
	}
	// Check if it's a function call
	if p.current.Type == lexer.TokenOperator && p.current.Value == "(" {
		call, err := p.parseDefaultFunctionCall(start)
		return call, "", err
	}

	// NULL is SQL, not the string 'NULL'. Keep it on the expression side so
	// the SQL source reader and every renderer preserve the missing value.
	if upperValue == "NULL" {
		casts, err := p.parsePostgresCasts()
		if err != nil {
			return nil, "", err
		}
		return &ast.DefaultValue{Expression: value + casts}, "", nil
	}
	// A precision such as CURRENT_TIMESTAMP(3) was already read as a call.
	if p.isNiladicCurrentTimeKeyword(upperValue) {
		return &ast.DefaultValue{Expression: value}, "", nil
	}
	// Read as a value, Oracle's SYSDATE would render as the string 'SYSDATE'.
	if p.isNiladicFunction(upperValue) {
		return &ast.DefaultValue{Expression: value}, "", nil
	}

	switch upperValue {
	case "CURRENT_TIMESTAMP", "NOW", "CURRENT_DATE", "CURRENT_TIME", "GEN_RANDOM_UUID":
		return &ast.DefaultValue{Expression: value + "()"}, "", nil
	case "ARRAY":
		array, err := p.arrayConstructorDefault(start, value)
		return array, "", err
	}

	// Some dialects allow casts on names and others only on literals.
	if p.defaultAcceptsCast(upperValue) {
		casts, err := p.parsePostgresCasts()
		if err != nil {
			return nil, "", err
		}
		if casts != "" {
			return &ast.DefaultValue{Expression: value + casts}, "", nil
		}
	}

	// Regular identifier/keyword
	result, uncalled = p.uncalledWord(value)
	return result, uncalled, nil
}

// sqlNiladicFunctions are the functions the SQL standard calls without
// parentheses, beside the current-time ones. A document read for no dialect,
// or for one a provider serves, keeps each as an expression: no descriptor
// says otherwise, and read as a value it would be written as a string.
var sqlNiladicFunctions = []string{
	"CURRENT_CATALOG", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_USER", "SESSION_USER", "SYSTEM_USER", "USER",
}

// isNiladicFunction reports whether name, in upper case, is a function a
// default calls without parentheses.
func (p *Parser) isNiladicFunction(name string) bool {
	if !p.target.known {
		return slices.Contains(sqlNiladicFunctions, name)
	}
	return slices.Contains(p.target.grammar.Columns.NiladicFunctions, name)
}

// uncalledWord reads a word a default writes alone that is no keyword and no
// function the dialect knows. It is an expression where the engine reads it as
// a column or a function, and a value everywhere else. The second result is
// the word, for [Parser.refuseBareWord], and empty where the token is a number,
// a boolean or a parameter, which are no words.
func (p *Parser) uncalledWord(value string) (*ast.DefaultValue, string) {
	first, _ := utf8.DecodeRuneInString(value)
	if !unicode.IsLetter(first) && first != '_' ||
		strings.EqualFold(value, "TRUE") || strings.EqualFold(value, "FALSE") {
		return &ast.DefaultValue{Value: value, ValueSet: true}, ""
	}
	if p.target.grammar.Columns.BareWordExpressions {
		return &ast.DefaultValue{Expression: value}, ""
	}
	return &ast.DefaultValue{Value: value, ValueSet: true}, value
}

// refuseBareWord refuses a default that is the word alone, at start, where the
// dialect's descriptor sets [descriptor.ColumnGrammar.BareWordRefusal]. Read
// as a value, the word would be written as a string the author did not write,
// as `DEFAULT nonsense` became 'nonsense'. Any other token after the word, as
// in date '2024-01-01' or CASE WHEN, is left to the reading of the column,
// which refuses it.
func (p *Parser) refuseBareWord(word string, start int) error {
	refusal := p.target.grammar.Columns.BareWordRefusal
	if word == "" || refusal == "" || !p.atColumnEnd() {
		return nil
	}
	// ON NULL is Oracle's clause before the default, not a word of its own.
	if strings.EqualFold(word, "ON") && p.current.MatchIdentifierValue("NULL") {
		return ptaherr.At(start, fmt.Errorf("%w: DEFAULT ON NULL", ptaherr.ErrUnsupportedFeature))
	}
	return ptaherr.At(start, fmt.Errorf(
		"DEFAULT %s is a bare word, not a string: write DEFAULT '%s' for the string; %s", word, word, refusal))
}

// atColumnEnd reports whether the cursor is where a column definition may go
// on after a complete default: the end of its statement, a comma or a closing
// parenthesis, or a clause of the column.
func (p *Parser) atColumnEnd() bool {
	return p.atStatementEnd() ||
		p.current.MatchOperatorValue(",") || p.current.MatchOperatorValue(")") || p.currentIsColumnPart()
}

// arrayConstructorDefault reads a default that opens with the word ARRAY,
// which value holds and start locates, as a PostgreSQL array constructor such
// as ARRAY[]::TEXT[]. A grammar that declares no constructor
// ([descriptor.ColumnGrammar.ArrayConstructors]) refuses it at the word.
func (p *Parser) arrayConstructorDefault(start int, value string) (*ast.DefaultValue, error) {
	if p.target.known && !p.target.grammar.Columns.ArrayConstructors {
		return nil, ptaherr.At(start, fmt.Errorf("%s has no ARRAY[...] constructor", p.dialect))
	}
	pArrayLiteral, err := p.parseArrayLiteral(value)
	if err != nil {
		return nil, err
	}
	if pArrayLiteral == nil {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected '[' after ARRAY"))
	}
	return &ast.DefaultValue{Expression: *pArrayLiteral}, nil
}

// sequenceReferenceTokens returns how many tokens the default at the cursor
// spends reading a sequence pseudocolumn the dialect's descriptor names among
// [descriptor.ColumnGrammar.SequencePseudocolumns], and 0 where it reads none.
// The reference is a sequence name, optionally after a schema and a dot, then
// a dot and the pseudocolumn, each part bare or double-quoted and written
// without spaces, as in seq.NEXTVAL, app."Seq".CURRVAL or the
// "APP"."SEQ"."NEXTVAL" Oracle stores. An argument list after it makes the
// words a call instead. It leaves the parser where it is.
//
// Read as a value, seq.NEXTVAL renders as the string 'seq.NEXTVAL', and a
// default starting with a double-quoted name is refused at the dot.
func (p *Parser) sequenceReferenceTokens() int {
	pseudocolumns := p.target.grammar.Columns.SequencePseudocolumns
	if len(pseudocolumns) == 0 || !isNamePartToken(p.current) {
		return 0
	}
	scan := *p.lexer
	last := p.current
	for parts, tokens := 1, 1; ; parts, tokens = parts+1, tokens+2 {
		dot := scan.NextToken()
		if !dot.MatchOperatorValue(".") {
			if parts < 2 || dot.MatchOperatorValue("(") || !slices.Contains(pseudocolumns, storedNamePart(last.Value)) {
				return 0
			}
			return tokens
		}
		part := scan.NextToken()
		if parts == 3 || !isNamePartToken(part) {
			return 0
		}
		last = part
	}
}

// nextValueTokens returns how many tokens the default at the cursor spends
// reading a sequence's next value through the clause the dialect's descriptor
// names in [descriptor.ColumnGrammar.NextValueClause], and 0 where it reads
// none. The clause's words are separated by space, and the sequence name
// follows them, optionally after a schema and a dot, each part bare,
// bracketed or double-quoted, as in NEXT VALUE FOR dbo.seq or the
// NEXT VALUE FOR [dbo].[seq] SQL Server stores. It leaves the parser where it
// is.
//
// Read as a value, NEXT is a word and VALUE is refused as a column attribute.
func (p *Parser) nextValueTokens() int {
	words := strings.Fields(p.target.grammar.Columns.NextValueClause)
	if len(words) == 0 || p.current.Type != lexer.TokenIdentifier || !strings.EqualFold(p.current.Value, words[0]) {
		return 0
	}
	scan := *p.lexer
	tokens := 1
	significant := func() lexer.Token {
		for {
			tok := scan.NextToken()
			tokens++
			if tok.Type != lexer.TokenWhitespace && tok.Type != lexer.TokenComment {
				return tok
			}
		}
	}
	for _, word := range words[1:] {
		if tok := significant(); tok.Type != lexer.TokenIdentifier || !strings.EqualFold(tok.Value, word) {
			return 0
		}
	}
	if !isNamePartToken(significant()) {
		return 0
	}
	if dot := scan.NextToken(); !dot.MatchOperatorValue(".") {
		return tokens
	}
	if !isNamePartToken(scan.NextToken()) {
		return 0
	}
	return tokens + 2
}

// readSequenceReference reads the tokens [Parser.sequenceReferenceTokens] or
// [Parser.nextValueTokens] counted, and keeps them as the expression written.
func (p *Parser) readSequenceReference(tokens int) *ast.DefaultValue {
	start := p.current.Start
	for range tokens {
		p.advance()
	}
	return &ast.DefaultValue{Expression: p.input[start:p.previous.End]}
}

// refuseEmptyNiladicCall refuses name followed by an empty argument list,
// with the parser just after name, where the dialect's descriptor names name
// among [descriptor.ColumnGrammar.EmptyCallFunctions]. The refusal names the
// bare spelling. A precision, as in SYSTIMESTAMP(3), passes.
func (p *Parser) refuseEmptyNiladicCall(name string) error {
	columns := p.target.grammar.Columns
	if !slices.Contains(columns.EmptyCallFunctions, strings.ToUpper(name)) {
		return nil
	}
	scan := *p.lexer
	open, _, empty := emptyArgumentList(p.current, &scan)
	if !empty {
		return nil
	}
	return ptaherr.At(open, fmt.Errorf(
		"%s() writes an empty argument list: write DEFAULT %s; %s", name, name, columns.EmptyCallRefusal))
}

// refuseParenthesizedEmptyCall refuses a parenthesized default, the group
// from start to end, that calls a function of
// [descriptor.ColumnGrammar.EmptyCallFunctions] with an empty argument list,
// as in DEFAULT (SYSDATE() + 1). The refusal writes the group with the bare
// spelling of every such call.
func (p *Parser) refuseParenthesizedEmptyCall(start, end int) error {
	columns := p.target.grammar.Columns
	if len(columns.EmptyCallFunctions) == 0 {
		return nil
	}
	scan := p.lexer.Range(start, end)
	var bare strings.Builder
	from, first, name := start, -1, ""
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenIdentifier || !slices.Contains(columns.EmptyCallFunctions, strings.ToUpper(token.Value)) {
			continue
		}
		after := *scan
		open, closed, empty := emptyArgumentList(after.NextToken(), &after)
		if !empty {
			continue
		}
		if first < 0 {
			first, name = open, token.Value
		}
		bare.WriteString(p.input[from:token.End])
		*scan = after
		from = closed
	}
	if first < 0 {
		return nil
	}
	bare.WriteString(p.input[from:end])
	return ptaherr.At(first, fmt.Errorf(
		"%s() writes an empty argument list: write DEFAULT %s; %s", name, bare.String(), columns.EmptyCallRefusal))
}

// emptyArgumentList reports whether token and the tokens scan yields after it
// open an argument list and close it before any argument, past whitespace and
// comments, and answers where the list opens and where it ends.
func emptyArgumentList(token lexer.Token, scan *lexer.Lexer) (open, closed int, empty bool) {
	for token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment {
		token = scan.NextToken()
	}
	if !token.MatchOperatorValue("(") {
		return 0, 0, false
	}
	open = token.Start
	for {
		token = scan.NextToken()
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			return open, token.End, token.MatchOperatorValue(")")
		}
	}
}

// isNiladicCurrentTimeKeyword keeps the SQL Server CURRENT_TIMESTAMP rule
// separate from engines that accept the whole current-time keyword family.
func (p *Parser) isNiladicCurrentTimeKeyword(value string) bool {
	if value == "CURRENT_TIMESTAMP" && p.target.grammar.Columns.CurrentTimestampNiladic {
		return true
	}
	return p.target.grammar.Columns.CurrentTimeKeywords && slices.Contains([]string{
		"CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME", "LOCALTIMESTAMP", "LOCALTIME",
	}, value)
}

// parseDefaultFunctionCall reads a function call in a default, from the name
// that starts at start through the parenthesis that closes its arguments, and
// any casts after it.
//
// The arguments are kept as written. A call reached with any argument --
// nextval('t_id_seq'::regclass), which pg_dump writes for every serial
// column, or lower('X') -- was refused when only an empty argument list was
// read (stokaro/ptah#3611).
func (p *Parser) parseDefaultFunctionCall(start int) (*ast.DefaultValue, error) {
	open := p.current.Start
	depth := 0
	for {
		switch {
		case p.endsGroups():
			return nil, unterminatedGroup(open, "argument list in default")
		case p.current.MatchOperatorValue("("):
			depth++
		case p.current.MatchOperatorValue(")"):
			depth--
		}
		end := p.current.End
		p.advance()
		if depth == 0 {
			casts, err := p.parsePostgresCasts()
			if err != nil {
				return nil, err
			}
			return &ast.DefaultValue{Expression: strings.TrimSpace(p.input[start:end]) + casts}, nil
		}
	}
}

func (p *Parser) defaultAcceptsCast(word string) bool {
	columns := p.target.grammar.Columns
	return columns.WordCasts || columns.LiteralCasts && (isNumeric(word) || word == "TRUE" || word == "FALSE")
}

func (p *Parser) handleNumber() (*ast.DefaultValue, error) {
	prefix := ""
	if p.current.MatchOperatorValue("-") || p.current.MatchOperatorValue("+") {
		prefix = p.current.Value
		p.advance()
		p.skipWhitespace()
	}
	if p.current.MatchOperatorValue(".") {
		prefix += "."
		p.advance()
	}
	if p.current.Type != lexer.TokenIdentifier || !isNumeric(p.current.Value) {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unexpected token for default value: %s", p.current.Value))
	}
	value := prefix + p.current.Value
	p.advance()
	if p.target.grammar.Columns.LiteralCasts {
		casts, err := p.parsePostgresCasts()
		if err != nil {
			return nil, err
		}
		if casts != "" {
			return &ast.DefaultValue{Expression: value + casts}, nil
		}
	}
	return &ast.DefaultValue{Value: value, ValueSet: true}, nil
}

// parseDefaultValue parses a default value (literal or function call), with
// the sequence each nextval, currval and setval names by a string of one name
// part resolved along the search path ([Parser.sequencesOnPath]), and the
// functions it calls and the types it casts to read along the path
// ([Parser.expressionOnPath]). A literal keeps its casts in Value, as
// `'x'::mood`, so the casts there are read too.
func (p *Parser) parseDefaultValue() (*ast.DefaultValue, error) {
	value, err := p.parseDefaultValueAsWritten()
	if err != nil || value == nil {
		return value, err
	}
	if value.Expression, err = p.sequencesOnPath(value.Expression); err != nil {
		return nil, ptaherr.At(p.current.Start, err)
	}
	if value.Expression, err = p.expressionOnPath(value.Expression); err != nil {
		return nil, ptaherr.At(p.current.Start, err)
	}
	if value.Value, err = p.expressionOnPath(value.Value); err != nil {
		return nil, ptaherr.At(p.current.Start, err)
	}
	return value, nil
}

// sequenceArgument is the call of a sequence function on a string constant
// with no dot in it: the sequence named by one part.
var sequenceArgument = regexp.MustCompile(`(?i)\b((?:pg_catalog\.)?(?:nextval|currval|setval)\s*\(\s*')([^'.]+')`)

// sequencesOnPath writes the schema a SET search_path selected in front of
// each sequence a default names by a string of one name part. PostgreSQL
// casts the string to regclass when it creates the default and keeps the
// sequence, not its name, so `DEFAULT nextval('s'::regclass)` after `SET
// search_path TO app` reads app.s, and pg_dump before version 10.3 wrote
// every serial column's default this way after `SET search_path = app,
// pg_catalog`. The plan creates the default in a session that set no path.
//
// After a path of several schemas each sequence takes the first schema of the
// path in which the document declares a relation of its name, and one it
// declares in none is refused; see [Parser.foundOnPath]. The server reads the
// string as a name part, folding it unless it is quoted, and so does the
// lookup.
func (p *Parser) sequencesOnPath(expression string) (string, error) {
	if !p.target.grammar.Statements.SearchPath || !p.searchPath || (p.usedDatabase == "" && p.path == nil) {
		return expression, nil
	}
	var refusal error
	qualified := sequenceArgument.ReplaceAllStringFunc(expression, func(call string) string {
		parts := sequenceArgument.FindStringSubmatch(call)
		schema := p.usedDatabase
		if p.path != nil {
			resolved, err := p.foundSchema(pathRelation, strings.TrimSuffix(parts[2], "'"))
			schema, refusal = resolved, cmp.Or(refusal, err)
		}
		return parts[1] + strings.ReplaceAll(schema, "'", "''") + "." + parts[2]
	})
	return qualified, refusal
}

// parseDefaultValueAsWritten parses a default value (literal or function
// call) as the document writes it.
func (p *Parser) parseDefaultValueAsWritten() (*ast.DefaultValue, error) {
	p.skipWhitespace()
	start := p.current.Start

	if p.current.MatchOperatorValue("(") {
		value, err := p.parseParenthesizedDefault()
		if err != nil {
			return nil, err
		}
		return p.extendDefaultExpression(value, start)
	}
	if p.current.MatchOperatorValue("[") {
		if p.target.known && !p.target.grammar.Columns.ArrayDefaults {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("%s has no array literal written in brackets", p.dialect))
		}
		value, err := p.parseArrayDefault()
		if err != nil {
			return nil, err
		}
		return p.extendDefaultExpression(value, start)
	}

	if tokens := p.sequenceReferenceTokens(); tokens > 0 {
		return p.extendDefaultExpression(p.readSequenceReference(tokens), start)
	}
	if tokens := p.nextValueTokens(); tokens > 0 {
		return p.extendDefaultExpression(p.readSequenceReference(tokens), start)
	}
	if p.nationalStringFollows() {
		return p.parseNationalStringDefault(start)
	}
	if p.current.MatchIdentifierValue("NOT") || p.opensWordOperand() {
		return p.parseWordOpenedDefault(start)
	}
	if p.signedOperandFollows() {
		return p.parseSignedDefault(start)
	}

	var value *ast.DefaultValue
	var uncalled string
	var err error
	first := p.current
	switch p.current.Type {
	case lexer.TokenString:
		// String literal
		value, err = p.handleStringLiteral()
	case lexer.TokenIdentifier:
		// Could be a function call or keyword like NULL, TRUE, FALSE
		value, uncalled, err = p.handleFunctionCallOrKeyword()
	case lexer.TokenOperator:
		// Could be a number (positive or negative) or just a number
		value, err = p.handleNumber()
	default:
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected default value, got %s", p.current.Type))
	}
	if err != nil {
		return nil, err
	}
	extended, err := p.extendDefaultExpression(value, start)
	if err != nil {
		return nil, err
	}
	// An operator after a name makes it an operand, which the server reads.
	if extended != value {
		return extended, nil
	}
	return p.loneDefault(first, value, uncalled, start)
}

// loneDefault applies the dialect's rules for a name to value, a default that
// holds no operator and opens with the token first at start. uncalled is the
// bare word value holds, if it holds one.
func (p *Parser) loneDefault(first lexer.Token, value *ast.DefaultValue, uncalled string, start int) (*ast.DefaultValue, error) {
	if p.isQuotedName(first) {
		return p.quotedNameDefault(first, value, start)
	}
	if err := p.refuseBareWord(uncalled, start); err != nil {
		return nil, err
	}
	return value, nil
}

// quotedNameDefault reads a default that opens with the quoted name at start
// and holds no operator, where value is what was read from it: the name, or the
// name with casts after it or parts qualifying it. SQLite reads the name alone
// as a string, so `DEFAULT ""` is the empty string rather than two quotes.
// MariaDB and ClickHouse read a column, and an engine that refuses a bare word
// refuses the name too: kept as a value, `DEFAULT "new"` was written as the
// string with its quotes.
func (p *Parser) quotedNameDefault(name lexer.Token, value *ast.DefaultValue, start int) (*ast.DefaultValue, error) {
	columns := p.target.grammar.Columns
	// A token the name rules do not spell, such as one with no closing quote,
	// is left to the reading of the column.
	text, alone := defaultlit.QuotedName(name.Value)
	switch {
	case !alone || !value.ValueSet:
		return value, nil
	case columns.QuotedNameStrings && value.Value == name.Value:
		return &ast.DefaultValue{Value: quotedStringConstant(text), ValueSet: true}, nil
	case columns.BareWordExpressions:
		return &ast.DefaultValue{Expression: value.Value}, nil
	case columns.BareWordRefusal != "" && p.atColumnEnd():
		return nil, ptaherr.At(start, fmt.Errorf("DEFAULT %s is a quoted name, not a string: write DEFAULT %s for the string; %s",
			value.Value, quotedStringConstant(text), columns.BareWordRefusal))
	default:
		return value, nil
	}
}

// parseParenthesizedDefault reads a default written as a parenthesized
// expression, and the casts after it, as written.
//
// It is the form pg_get_expr prints for an operator expression,
// ('X-'::text || (gen_random_uuid())::text), and so the form pg_dump writes.
// A cast written on a default is printed after a group: now()::date reads
// back as (now())::date. An empty group is refused at its opening
// parenthesis, as PostgreSQL refuses DEFAULT () with a syntax error.
func (p *Parser) parseParenthesizedDefault() (*ast.DefaultValue, error) {
	start := p.current.Start
	body, err := p.collectParenthesizedBody("DEFAULT expression")
	if err != nil {
		return nil, err
	}
	if body == "" {
		return nil, ptaherr.At(start, fmt.Errorf("empty DEFAULT expression"))
	}
	if err := p.refuseParenthesizedEmptyCall(start, p.previous.End); err != nil {
		return nil, err
	}
	group := p.input[start:p.previous.End]
	casts, err := p.parsePostgresCasts()
	if err != nil {
		return nil, err
	}
	return &ast.DefaultValue{Expression: group + casts}, nil
}

// parseArrayDefault reads a default written as an array literal, from the `[`
// at the cursor through the `]` that closes it: ClickHouse's SHOW CREATE TABLE
// prints `DEFAULT ['a', 'b']` for an Array(String) column. A dialect whose
// grammar declares no array defaults refuses the bracket before it is read,
// and a document read with no dialect takes it. A comma, a
// parenthesis or another array inside it is the literal's. The literal is kept
// as written, except that a run of whitespace and comments is one space, as
// [Parser.readDefaultOperands] writes an operator default: a `--` comment kept
// inside it would swallow the rest of the line a renderer writes. A bracket
// closed by the other kind is refused where it closes.
func (p *Parser) parseArrayDefault() (*ast.DefaultValue, error) {
	open := p.current.Start
	var literal strings.Builder
	var closers []string
	space := false
	for {
		switch {
		case p.isAtEnd() || p.current.Type == lexer.TokenSemicolon:
			return nil, ptaherr.At(open, fmt.Errorf("unterminated array literal in default"))
		case p.current.Type == lexer.TokenWhitespace || p.current.Type == lexer.TokenComment:
			space = true
			p.advance()
			continue
		case p.current.MatchOperatorValue("("):
			closers = append(closers, ")")
		case p.current.MatchOperatorValue("["):
			closers = append(closers, "]")
		case closesGroup(p.current) && p.current.Value != closers[len(closers)-1]:
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("%s closes a group the array literal in the default opened with another bracket", p.current.Value))
		case closesGroup(p.current):
			closers = closers[:len(closers)-1]
		}
		if space {
			literal.WriteString(" ")
			space = false
		}
		literal.WriteString(p.current.Value)
		p.advance()
		if len(closers) == 0 {
			return &ast.DefaultValue{Expression: literal.String()}, nil
		}
	}
}

// extendDefaultExpression reads the rest of a default that continues with a
// binary operator after its first operand, such as `now() + interval '1 day'`
// or `'X-' || gen_random_uuid()::text`, or with a comparison or a predicate,
// such as `a = 1 OR b = 3` or `x BETWEEN 1 AND 3`. The operators and words are
// those of [Parser.defaultContinues].
//
// The expression ends at a comma or a closing parenthesis outside any group,
// and at a word that opens a column clause written after a complete operand:
// in `DEFAULT (1) + 2 NOT NULL` the NOT NULL is the column's. Read into the
// default, it would leave the column nullable. A clause word right after an
// operator is an operand, as NULL is in `1 + NULL`, and so is one after IS,
// NOT, AND or OR: in `1 + 2 IS NOT NULL` the NOT NULL is the test's.
//
// A comment separates tokens as whitespace does, and is not kept: a `--`
// comment kept in the expression would swallow everything a renderer writes
// after the default on the same line. A run of whitespace and comments is one
// space.
//
// A version gate the dialect executes ends the expression after a complete
// operand too: in `DEFAULT 1 - 2 /*!80023 INVISIBLE */` the gate is the
// column's, as INVISIBLE would be without it. A dialect that does not execute
// the gate reads it as a comment.
//
// An engine whose descriptor sets [descriptor.ColumnGrammar.DefaultOperatorRefusal]
// takes the expression only in parentheses. The default is refused at its
// first operator once the whole expression is read, so the refusal can show
// the parenthesized form without the clause or gate after it. One whose
// [descriptor.ColumnGrammar.DefaultPredicates] leave a comparison or a
// predicate out refuses it where it continues the expression. One that sets
// [descriptor.ColumnGrammar.DefaultPipesRefusal] refuses a default from start
// on that holds ||, in parentheses or without, and one that sets
// [descriptor.ColumnGrammar.GroupedTupleRefusal] refuses one that writes a
// tuple in a group of its own.
func (p *Parser) extendDefaultExpression(value *ast.DefaultValue, start int) (*ast.DefaultValue, error) {
	end := p.current.Start
	p.skipWhitespace()
	if !p.defaultContinues() {
		text := strings.TrimSpace(p.input[start:end])
		if err := p.refuseDefaultPipes(text, start, end); err != nil {
			return nil, err
		}
		return value, p.refuseGroupedTuple(text, start)
	}
	operator := p.current
	first := value.Expression
	if first == "" {
		first = value.Value
	}
	// Keep the space written before the `+`, which the skip above or the
	// cast reader before it stepped over.
	if p.previous.Type == lexer.TokenWhitespace || p.previous.Type == lexer.TokenComment {
		first += " "
	}
	expression, err := p.readDefaultOperands(first)
	if err != nil {
		return nil, err
	}
	return p.operatorDefault(first, expression, operator, start)
}

// operatorDefault answers the operator default expression, read from start
// with first as its first operand, or refuses it at operator, its first
// operator, where the dialect takes such a default only in parentheses or
// reads || by the session's SQL mode.
func (p *Parser) operatorDefault(first, expression string, operator lexer.Token, start int) (*ast.DefaultValue, error) {
	if err := p.refuseDefaultPipes(expression, start, p.current.Start); err != nil {
		return nil, err
	}
	if err := p.refuseGroupedTuple(expression, start); err != nil {
		return nil, err
	}
	if refusal := p.target.grammar.Columns.DefaultOperatorRefusal; refusal != "" {
		return nil, ptaherr.At(operator.Start, fmt.Errorf(
			"%s is an operator expression outside parentheses: write DEFAULT (%s); %s",
			expression, p.withoutAtomGroup(first)+expression[len(strings.TrimSpace(first)):], refusal))
	}
	return &ast.DefaultValue{Expression: expression}, nil
}

// parseWordOpenedDefault reads a default that opens with NOT, as in
// `DEFAULT NOT a`, or with a word [Parser.opensWordOperand] names, as in
// `DEFAULT CASE WHEN a > 0 THEN 1 END + 1`, from the word at the cursor and
// at start to where [Parser.endsDefaultExpression] ends it.
//
// The NOT is a logical operator, so a dialect whose
// [descriptor.ColumnGrammar.DefaultPredicates] leave logical operators out
// refuses it. `DEFAULT NOT NULL` is the operator before NULL too: Oracle Free
// 23.26 and ClickHouse 24.10 and 26.10 store the default NOT NULL on a
// nullable column, and PostgreSQL 18, CockroachDB v26.4.1, YugabyteDB
// 2026.1.2, SQL Server 2022, MySQL 26.10 and MariaDB 12.3 answer a syntax
// error. Read as the value NOT, the column would take the string 'NOT' and
// NULL as its nullability.
func (p *Parser) parseWordOpenedDefault(start int) (*ast.DefaultValue, error) {
	operator := p.current
	expression, err := p.readDefaultOperands("")
	if err != nil {
		return nil, err
	}
	return p.operatorDefault("", expression, operator, start)
}

// opensWordOperand reports whether the cursor is at a word that opens the
// first operand of a default written without parentheses, on a dialect whose
// grammar reads it there: CASE where [descriptor.ColumnGrammar.CaseDefaults]
// is stated, and INTERVAL where [descriptor.ColumnGrammar.IntervalDefaults]
// is. Read as a value, the word ends the default, and the column definition
// is refused at the token after it.
func (p *Parser) opensWordOperand() bool {
	columns := p.target.grammar.Columns
	return columns.CaseDefaults && p.current.MatchIdentifierValue("CASE") ||
		columns.IntervalDefaults && p.current.MatchIdentifierValue("INTERVAL")
}

// nationalStringFollows reports whether the cursor is at the N of a Unicode
// string constant, N'x', on a dialect whose descriptor states
// [descriptor.ColumnGrammar.NationalStringDefaults], and leaves the parser
// where it is. The N is upper case and the quote follows it directly: SQL
// Server 2025 answers Msg 128, The name "n" is not permitted in this context,
// to DEFAULT n'x', and the same for "N" to DEFAULT N 'x'.
func (p *Parser) nationalStringFollows() bool {
	if !p.target.grammar.Columns.NationalStringDefaults || p.current.Type != lexer.TokenIdentifier || p.current.Value != "N" {
		return false
	}
	scan := *p.lexer
	next := scan.NextToken()
	return next.Type == lexer.TokenString && strings.HasPrefix(next.Value, "'") && next.Start == p.current.End
}

// parseNationalStringDefault reads a default that opens with a Unicode string
// constant, from the N at the cursor and at start. The constant alone is the
// string it holds; followed by an operator, it is the first operand of an
// expression kept as written, N and all.
func (p *Parser) parseNationalStringDefault(start int) (*ast.DefaultValue, error) {
	p.advance()
	value, err := p.handleStringLiteral()
	if err != nil {
		return nil, err
	}
	operand := &ast.DefaultValue{Expression: "N" + value.Value}
	extended, err := p.extendDefaultExpression(operand, start)
	if err != nil {
		return nil, err
	}
	// extendDefaultExpression hands back the operand it was given when no
	// operator follows it.
	if extended == operand {
		return value, nil
	}
	return extended, nil
}

// signedOperandFollows reports whether the cursor is at a sign written before
// a name, a call or a parenthesis rather than before a number, and leaves the
// parser where it is. On a dialect whose descriptor states
// [descriptor.ColumnGrammar.ArrayDefaults], an array literal is such an
// operand too, as in `DEFAULT -[1, 2][1]`.
func (p *Parser) signedOperandFollows() bool {
	if !p.current.MatchOperatorValue("-") && !p.current.MatchOperatorValue("+") {
		return false
	}
	scan := *p.lexer
	next := nextSignificantToken(&scan)
	return next.Type == lexer.TokenIdentifier && !isNumeric(next.Value) || next.MatchOperatorValue("(") ||
		next.MatchOperatorValue("[") && p.target.grammar.Columns.ArrayDefaults
}

// parseSignedDefault reads a default that opens with a sign written before a
// name, a call or a parenthesis, as in `DEFAULT -a`, `DEFAULT -abs(b)` or
// `DEFAULT -(1)`, from the sign at the cursor and at start, as an expression.
// Read as a value, `-a` would be written as the string '-a'. A dialect whose
// descriptor sets [descriptor.ColumnGrammar.DefaultOperatorRefusal] reads a
// sign outside parentheses only before a number, so the default is refused
// at the sign where no operator continues it.
//
// A sign before a word [Parser.opensWordOperand] names, as in
// `DEFAULT -CASE WHEN a > 0 THEN 1 END`, opens the expression the way the word
// does without it ([Parser.parseWordOpenedDefault]). Read as the name CASE,
// the operand ends at the word after it, and the column definition is refused
// there.
func (p *Parser) parseSignedDefault(start int) (*ast.DefaultValue, error) {
	sign := p.current
	p.advance()
	p.skipWhitespace()
	if p.opensWordOperand() {
		// The sign is no operand, so the word after it is read as the first.
		expression, err := p.readDefaultOperands("")
		if err != nil {
			return nil, err
		}
		return p.operatorDefault(sign.Value, sign.Value+expression, sign, start)
	}
	var operand *ast.DefaultValue
	var err error
	switch {
	case p.current.MatchOperatorValue("("):
		operand, err = p.parseParenthesizedDefault()
	case p.current.MatchOperatorValue("["):
		operand, err = p.parseArrayDefault()
	default:
		operand, _, err = p.handleFunctionCallOrKeyword()
	}
	if err != nil {
		return nil, err
	}
	text := operand.Expression
	if text == "" {
		text = operand.Value
	}
	value := &ast.DefaultValue{Expression: sign.Value + text}
	if refusal := p.target.grammar.Columns.DefaultOperatorRefusal; refusal != "" {
		// The space skipped here is still the token before the operator,
		// which the expression keeps.
		p.skipWhitespace()
		if !p.defaultContinues() {
			return nil, ptaherr.At(sign.Start, fmt.Errorf(
				"%s is an operator expression outside parentheses: write DEFAULT (%s); %s",
				value.Expression, value.Expression, refusal))
		}
	}
	return p.extendDefaultExpression(value, start)
}

// withoutAtomGroup answers the first operand of an operator default as the
// parenthesized form of a refusal writes it: a group around one token loses
// its parentheses, so `(1) + 2` is written DEFAULT (1 + 2). Any other operand
// is answered as written, without the space after it.
func (p *Parser) withoutAtomGroup(first string) string {
	first = strings.TrimSpace(first)
	if !strings.HasPrefix(first, "(") || !strings.HasSuffix(first, ")") {
		return first
	}
	scan := lexer.NewLexerWithOptions(first[1:len(first)-1], lexerOptions(p.dialect))
	var significant []lexer.Token
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			significant = append(significant, token)
		}
	}
	if len(significant) != 1 || significant[0].Type == lexer.TokenOperator || significant[0].Type == lexer.TokenUnknown {
		return first
	}
	return significant[0].Value
}

// refuseDefaultPipes refuses the default text, read between start and end,
// where it holds || and the dialect's descriptor sets
// [descriptor.ColumnGrammar.DefaultPipesRefusal], naming the CONCAT call the
// operands make, and answers nil everywhere else. The lexer emits || as two
// adjacent | tokens; `1 | 2` is a bitwise or and passes.
func (p *Parser) refuseDefaultPipes(text string, start, end int) error {
	refusal := p.target.grammar.Columns.DefaultPipesRefusal
	if refusal == "" {
		return nil
	}
	scan := p.lexer.Range(start, end)
	var previous lexer.Token
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.MatchOperatorValue("|") && previous.MatchOperatorValue("|") && previous.End == token.Start {
			return ptaherr.At(previous.Start, fmt.Errorf(
				"%s holds ||: write DEFAULT %s for a concatenation, or OR for a logical or; %s",
				text, p.concatenation(text), refusal))
		}
		previous = token
	}
	return nil
}

// refuseGroupedTuple refuses the default text, read from start, where it
// writes a tuple as a list in a group of its own and the dialect's descriptor
// sets [descriptor.ColumnGrammar.GroupedTupleRefusal], naming the tuple and
// the tuple that holds it, and answers nil everywhere else. The words of the
// descriptor's operator precedence tell a call, tuple((1, 2)), from a group,
// a IN ((1, 2)) ([precedence.RefuseGroupedTuple]).
func (p *Parser) refuseGroupedTuple(text string, start int) error {
	offset, err := precedence.RefuseGroupedTuple(text, p.target.operatorPrecedence, lexerOptions(p.dialect),
		p.target.grammar.Columns.GroupedTupleRefusal)
	if err != nil {
		return ptaherr.At(start+offset, err)
	}
	return nil
}

// concatenation answers expression written with CONCAT where it writes ||,
// in parentheses unless one group holds the whole of it. Each run of operands
// || joins becomes one CONCAT call where it stands, so in
// `coalesce('a' || 'b', 'c')` the call takes the first argument's place.
func (p *Parser) concatenation(expression string) string {
	options := lexerOptions(p.dialect)
	written := withConcat(expression, options)
	if strings.HasPrefix(written, "(") && closesAtEnd(written, options) {
		return written
	}
	return "(" + written + ")"
}

// withConcat rewrites each run of operands || joins in text as a CONCAT call,
// in every group and argument list, and keeps the rest as written.
func withConcat(text string, options lexer.Options) string {
	var tokens []lexer.Token
	scan := lexer.NewLexerWithOptions(text, options)
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		tokens = append(tokens, token)
	}
	var out, operand strings.Builder
	var operands []string
	flush := func() {
		operands = append(operands, operand.String())
		operand.Reset()
		out.WriteString(joinedByConcat(operands))
		operands = operands[:0]
	}
	for i := 0; i < len(tokens); i++ {
		token := tokens[i]
		switch {
		case token.MatchOperatorValue("("):
			closing := matchingParenthesis(tokens, i)
			if closing < 0 {
				operand.WriteString(text[token.Start:])
				i = len(tokens)
				continue
			}
			operand.WriteString("(" + withConcat(text[token.End:tokens[closing].Start], options) + ")")
			i = closing
		case token.MatchOperatorValue(","):
			flush()
			out.WriteString(",")
		case token.MatchOperatorValue("|") && i+1 < len(tokens) && tokens[i+1].MatchOperatorValue("|") && token.End == tokens[i+1].Start:
			operands = append(operands, operand.String())
			operand.Reset()
			i++
		default:
			operand.WriteString(token.Value)
		}
	}
	flush()
	return out.String()
}

// joinedByConcat answers one operand as written, and several as the CONCAT
// call that joins them, keeping the space before the first and after the
// last.
func joinedByConcat(operands []string) string {
	if len(operands) == 1 {
		return operands[0]
	}
	trimmed := make([]string, len(operands))
	for i, operand := range operands {
		trimmed[i] = strings.TrimSpace(operand)
	}
	first, last := operands[0], operands[len(operands)-1]
	leading := first[:len(first)-len(strings.TrimLeft(first, " \t\r\n"))]
	trailing := last[len(strings.TrimRight(last, " \t\r\n")):]
	return leading + "CONCAT(" + strings.Join(trimmed, ", ") + ")" + trailing
}

// readDefaultOperands reads an operator default from the operator at the
// cursor to where [Parser.endsDefaultExpression] ends it, and answers the
// whole expression with read, the text of the first operand, in front. read
// is empty before a word that opens the default, such as NOT.
//
// A CASE expression the default does not close with END, on a dialect whose
// grammar states [descriptor.ColumnGrammar.CaseDefaults], is refused where it
// opens. Kept as written, the expression would hold whatever followed the
// CASE up to the comma that ended it, and the server would refuse it.
func (p *Parser) readDefaultOperands(read string) (string, error) {
	var expr strings.Builder
	expr.WriteString(read)
	operand := strings.TrimSpace(read) != ""
	groups := defaultGroups{}
	space := false
	forms := defaultForms{}
	for !p.atStatementEnd() {
		if p.endsDefaultExpression(&groups, operand) {
			break
		}
		if groups.brackets == 0 {
			form, word := forms.at(p, operand)
			if err := p.refuseDefaultForm(strings.TrimSpace(expr.String()), form, word); err != nil {
				return "", err
			}
		}
		if p.current.Type != lexer.TokenWhitespace && p.current.Type != lexer.TokenComment {
			forms.previous = p.current
		}

		switch p.current.Type {
		case lexer.TokenWhitespace, lexer.TokenComment:
			// Space neither completes an operand nor asks for one.
			space = true
			p.advance()
			continue
		case lexer.TokenOperator:
			operand = p.current.Value == ")" || p.current.Value == "]"
		default:
			operand = !asksForOperand(p.current)
		}
		if space {
			expr.WriteString(" ")
			space = false
		}
		expr.WriteString(p.current.Value)
		p.advance()
	}
	if len(groups.cases) > 0 {
		return "", ptaherr.At(groups.cases[0].start, fmt.Errorf("unterminated CASE expression in default: END does not follow it"))
	}
	if groups.brackets > 0 {
		return "", unterminatedGroup(groups.open, "DEFAULT expression")
	}
	return strings.TrimSpace(expr.String()), nil
}

// defaultGroups are the groups open at a token of an operator default, as
// [Parser.endsDefaultExpression] counts them.
type defaultGroups struct {
	// brackets counts the parentheses and brackets open.
	brackets int
	// open is where the outermost of them opens.
	open int
	// cases holds each CASE expression whose END is still to come, the
	// outermost first.
	cases []openCase
}

// openCase is a CASE expression of an operator default whose END is still to
// come.
type openCase struct {
	// start is where the CASE opens.
	start int
	// brackets is how many parentheses and brackets are open at the CASE. Only
	// an END at that depth closes it: an END inside a call it holds, as in
	// dateDiff('day', start, end), is a column's name.
	brackets int
}

// endsDefaultExpression reports whether the token at the cursor ends an
// operator default: a comma or a closing bracket outside any parenthesis or
// bracket, or a part of the column after a complete operand outside any group.
// It records in groups each group the token opens or closes, an array
// literal's brackets among them, so the comma in `tags = ['a', 'b']` is the
// literal's.
//
// On a dialect whose grammar states [descriptor.ColumnGrammar.CaseDefaults],
// CASE opens a group too and END closes it, so the NULL in `1 + CASE WHEN a
// THEN NULL END` is the expression's. Read as a part of the column, NULL ends
// the default, and the column definition is refused at the ELSE or END after
// it.
func (p *Parser) endsDefaultExpression(groups *defaultGroups, operand bool) bool {
	if p.current.Type == lexer.TokenOperator {
		switch p.current.Value {
		case "(", "[":
			if groups.brackets == 0 {
				groups.open = p.current.Start
			}
			groups.brackets++
		case ")", "]":
			if groups.brackets == 0 {
				return true
			}
			groups.brackets--
		case ",":
			if groups.brackets == 0 {
				return true
			}
		}
	}
	if p.target.grammar.Columns.CaseDefaults {
		switch {
		case p.current.MatchIdentifierValue("CASE"):
			groups.cases = append(groups.cases, openCase{start: p.current.Start, brackets: groups.brackets})
		case p.current.MatchIdentifierValue("END") && len(groups.cases) > 0 && groups.cases[len(groups.cases)-1].brackets == groups.brackets:
			groups.cases = groups.cases[:len(groups.cases)-1]
		}
	}
	// A NOT before BETWEEN, IN or LIKE negates the predicate; before
	// anything else it opens the column's NOT NULL.
	return groups.brackets == 0 && len(groups.cases) == 0 && operand &&
		p.currentIsColumnPart() && !p.negatedPredicateFollows()
}

// negatedPredicateFollows reports whether the cursor is at a NOT that
// [negatedPredicateWord] follows, and leaves the parser where it is.
func (p *Parser) negatedPredicateFollows() bool {
	if !p.current.MatchIdentifierValue("NOT") {
		return false
	}
	scan := *p.lexer
	return negatedPredicateWord(nextSignificantToken(&scan))
}

// negatedPredicateWord reports whether token is BETWEEN, IN or LIKE, the
// predicates a NOT written after their first operand negates.
func negatedPredicateWord(token lexer.Token) bool {
	return token.MatchIdentifierValue("BETWEEN") || token.MatchIdentifierValue("IN") || token.MatchIdentifierValue("LIKE")
}

// defaultForm is a comparison or a predicate a default written without
// parentheses may hold, one per field of [descriptor.DefaultPredicates].
type defaultForm int

const (
	noDefaultForm defaultForm = iota
	comparisonForm
	doubleEqualsForm
	shiftForm
	distinctFromForm
	isForm
	logicalForm
	betweenForm
	inForm
	likeForm
)

// readBy reports whether an engine that states predicates reads the form in
// a default written without parentheses.
func (f defaultForm) readBy(predicates descriptor.DefaultPredicates) bool {
	if predicates.Refusal == "" {
		return true
	}
	switch f {
	case comparisonForm:
		return predicates.Comparison
	case doubleEqualsForm:
		return predicates.DoubleEquals
	case shiftForm:
		return predicates.Shift
	case distinctFromForm:
		return predicates.DistinctFrom
	case isForm:
		return predicates.Is
	case logicalForm:
		return predicates.Logical
	case betweenForm:
		return predicates.Between
	case inForm:
		return predicates.In
	case likeForm:
		return predicates.Like
	default:
		return true
	}
}

// defaultForms names the form each token of a default opens, as
// [Parser.readDefaultOperands] reads it outside any group.
type defaultForms struct {
	// previous is the last token read that is not whitespace or a comment.
	previous lexer.Token
	// between counts the BETWEEN predicates whose AND is still to come, so
	// that AND is the predicate's and not a logical operator.
	between int
}

// at answers the form the token at the cursor opens and how the refusal
// spells it: a comparison operator, a shift, IS, AND, OR, BETWEEN, IN, LIKE,
// or a NOT before an operand or before BETWEEN, IN or LIKE. operand reports
// that a complete operand precedes the token, which tells the NOT of NOT
// BETWEEN from a NOT before an operand. Any other token opens no form.
func (f *defaultForms) at(p *Parser, operand bool) (defaultForm, string) {
	token := p.current
	switch {
	case token.Type == lexer.TokenOperator:
		return f.comparisonAt(p)
	case token.MatchIdentifierValue("IS"):
		if p.distinctFromFollows() {
			return distinctFromForm, "IS"
		}
		return isForm, "IS"
	case token.MatchIdentifierValue("AND") && f.between > 0:
		f.between--
		return noDefaultForm, ""
	case token.MatchIdentifierValue("AND") || token.MatchIdentifierValue("OR"):
		return logicalForm, strings.ToUpper(token.Value)
	case token.MatchIdentifierValue("NOT") && f.previous.MatchIdentifierValue("IS"):
		return noDefaultForm, ""
	case token.MatchIdentifierValue("NOT") && operand:
		scan := *p.lexer
		form, word := f.predicateWord(nextSignificantToken(&scan))
		return form, "NOT " + word
	case token.MatchIdentifierValue("NOT"):
		return logicalForm, "NOT"
	case negatedPredicateWord(token):
		if token.MatchIdentifierValue("BETWEEN") {
			f.between++
		}
		return f.predicateWord(token)
	default:
		return noDefaultForm, ""
	}
}

// predicateWord answers the form of the BETWEEN, IN or LIKE token and its
// spelling in upper case.
func (f *defaultForms) predicateWord(token lexer.Token) (defaultForm, string) {
	word := strings.ToUpper(token.Value)
	switch word {
	case "BETWEEN":
		return betweenForm, word
	case "IN":
		return inForm, word
	case "LIKE":
		return likeForm, word
	default:
		return noDefaultForm, ""
	}
}

// comparisonAt answers the form and the spelling of the operator at the
// cursor, which the lexer emits one character at a time: comparisonForm for
// =, <>, !=, <, >, <=, >= and <=>, doubleEqualsForm for ==, and shiftForm for
// << and >>. A character that continues the operator before it opens
// nothing, and so does a run that spells no operator.
func (f *defaultForms) comparisonAt(p *Parser) (defaultForm, string) {
	token := p.current
	if !isComparisonCharacter(token) ||
		isComparisonCharacter(f.previous) && f.previous.End == token.Start {
		return noDefaultForm, ""
	}
	var spelled strings.Builder
	spelled.WriteString(token.Value)
	scan := *p.lexer
	for end := token.End; ; {
		next := scan.NextToken()
		if !isComparisonCharacter(next) || next.Start != end {
			break
		}
		spelled.WriteString(next.Value)
		end = next.End
	}
	switch spelled.String() {
	case "=", "<>", "!=", "<", ">", "<=", ">=", "<=>":
		return comparisonForm, spelled.String()
	case "==":
		return doubleEqualsForm, spelled.String()
	case "<<", ">>":
		return shiftForm, spelled.String()
	default:
		return noDefaultForm, ""
	}
}

// isComparisonCharacter reports whether token is one of the characters a
// comparison operator is written with.
func isComparisonCharacter(token lexer.Token) bool {
	return token.MatchOperatorValue("=") || token.MatchOperatorValue("<") ||
		token.MatchOperatorValue(">") || token.MatchOperatorValue("!")
}

// refuseDefaultForm refuses the token at the cursor, which opens form,
// spelled word, in the default read so far, where the dialect's
// [descriptor.ColumnGrammar.DefaultPredicates] leave the form out, and
// answers nil everywhere else.
func (p *Parser) refuseDefaultForm(read string, form defaultForm, word string) error {
	predicates := p.target.grammar.Columns.DefaultPredicates
	if form.readBy(predicates) {
		return nil
	}
	if read == "" {
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"the default opens with %s outside parentheses: %s", word, predicates.Refusal))
	}
	return ptaherr.At(p.current.Start, fmt.Errorf(
		"%s continues with %s outside parentheses: %s", read, word, predicates.Refusal))
}

// distinctFromFollows reports whether the IS at the cursor opens IS [NOT]
// DISTINCT FROM, and leaves the parser where it is.
func (p *Parser) distinctFromFollows() bool {
	scan := *p.lexer
	next := nextSignificantToken(&scan)
	if next.MatchIdentifierValue("NOT") {
		next = nextSignificantToken(&scan)
	}
	return next.MatchIdentifierValue("DISTINCT")
}

// asksForOperand reports whether token is a word an operand follows in a
// default: IS, AND, OR, NOT, or a word of [negatedPredicateWord]. A clause
// word after one is that operand, as NOT and NULL are in `1 + 2 IS NOT NULL`.
func asksForOperand(token lexer.Token) bool {
	return token.MatchIdentifierValue("IS") || token.MatchIdentifierValue("AND") ||
		token.MatchIdentifierValue("OR") || token.MatchIdentifierValue("NOT") || negatedPredicateWord(token)
}

// defaultContinues reports whether the token at the cursor continues a default
// after its first operand: a binary operator of [isDefaultBinaryOperator], a
// comparison operator, a shift, IS, AND, OR, BETWEEN, IN or LIKE, or a NOT
// before BETWEEN, IN or LIKE. A NOT before anything else opens the column's
// NOT NULL. On a dialect whose descriptor states
// [descriptor.ColumnGrammar.ElementAccess], a `[` continues it too: it indexes
// the operand before it, and [Parser.readDefaultOperands] reads the index as a
// group.
func (p *Parser) defaultContinues() bool {
	token := p.current
	switch {
	case isDefaultBinaryOperator(token):
		return true
	case token.MatchOperatorValue("["):
		return p.target.grammar.Columns.ElementAccess
	case isComparisonCharacter(token):
		form, _ := (&defaultForms{}).comparisonAt(p)
		return form != noDefaultForm
	case token.MatchIdentifierValue("IS") || token.MatchIdentifierValue("AND") || token.MatchIdentifierValue("OR"):
		return true
	default:
		return negatedPredicateWord(token) || p.negatedPredicateFollows()
	}
}

// currentIsColumnPart reports whether the token at the cursor belongs to the
// column rather than to a default expression that holds a complete operand:
// a word that opens a column clause, a word that opens a column option an
// owner of the dialect claims, or a version gate the dialect executes. Read
// into the default, ClickHouse's CODEC and TTL in `DEFAULT 1 + 1 CODEC(ZSTD)`
// would leave the column without them, and the refusal of MySQL's `DEFAULT
// now() + 1 ON UPDATE CURRENT_TIMESTAMP` would write ON UPDATE inside the
// parentheses it asks for.
func (p *Parser) currentIsColumnPart() bool {
	if isVersionGate(p.current) {
		return true
	}
	return p.opensNextOption(sqlext.ColumnOption)
}

// isVersionGate reports whether token is a MySQL `/*!NNNNN ... */` or a MariaDB
// `/*M!NNNNN ... */` gate the dialect executes, which the lexer emits as one
// TokenUnknown. A dialect that does not execute the gate emits a comment, and
// a comment separates the tokens of a default as whitespace does.
func isVersionGate(token lexer.Token) bool {
	if token.Type != lexer.TokenUnknown {
		return false
	}
	_, _, ok := executableCommentBody(token.Value)
	return ok
}

// isDefaultBinaryOperator reports whether token is a binary operator a default
// continues with after its first operand: `+ - * / % ^`, or `|`, which the
// lexer emits once for each half of `||`. Without it, `DEFAULT 5 - 2` ends
// after the 5, and the table definition is refused at the `-`.
func isDefaultBinaryOperator(token lexer.Token) bool {
	if token.Type != lexer.TokenOperator {
		return false
	}
	switch token.Value {
	case "+", "-", "*", "/", "%", "^", "|":
		return true
	default:
		return false
	}
}
