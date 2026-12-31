package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/core/sqlext"
	"ptah.run/internal/chlambda"
	"ptah.run/internal/lexer"
	routinebuiltin "ptah.run/internal/routineext/builtin"
	"ptah.run/internal/routineext/compound"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/tableref"
)

func (p *Parser) parseCreateRoutine(target string, statementStart int) (ast.Node, error) {
	if syntax := p.routineServices().Syntax; syntax != nil {
		return p.declareFunction(p.routineInUsedDatabase(syntax.Create(routineCursor{p}, target, statementStart)))
	}
	return p.parseRoutineBestEffort(target, statementStart)
}

func (p *Parser) parseCreateDefinerRoutine(statementStart int) (ast.Node, error) {
	if syntax := p.routineServices().Syntax; syntax != nil {
		return p.declareFunction(p.routineInUsedDatabase(syntax.Definer(routineCursor{p}, statementStart)))
	}
	return p.parseCreateDefinerRoutineBestEffort(statementStart)
}

func (p *Parser) parseCreateDefinerRoutineBestEffort(statementStart int) (ast.Node, error) {
	for !p.isAtEnd() && p.current.Type != lexer.TokenSemicolon {
		if err := p.checkTimeout(); err != nil {
			return nil, err
		}
		if p.current.MatchIdentifierValue("FUNCTION") || p.current.MatchIdentifierValue("PROCEDURE") {
			return p.parseCreateRawRoutineStatement(statementStart)
		}
		p.advance()
	}
	return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE DEFINER target"))
}

// replacingRoutine keeps OR REPLACE, or SQL Server's OR ALTER, on a routine
// parsed into a CreateFunctionNode or a RoutineNode. Without it the first node
// renders as a plain CREATE, which fails on a routine that exists instead of
// replacing it, and the reader keeps the first of two definitions where the
// server keeps the second. A routine kept as raw SQL carries its own text and
// is returned unchanged.
func replacingRoutine(node ast.Node, err error) (ast.Node, error) {
	if err != nil {
		return node, err
	}
	switch routine := node.(type) {
	case *ast.CreateFunctionNode:
		return routine.SetReplace(), nil
	case *ast.RoutineNode:
		routine.Replace = true
	}
	return node, nil
}

// routineInUsedDatabase puts the database a MySQL-family USE selected in
// front of the name of a routine node written without one; see
// [Parser.inUsedDatabase]. A routine grammar keeps the name as written, so the
// name is split as a table reference is.
//
// A function of PostgreSQL's grammar is a CreateFunctionNode, and takes the
// schema a SET search_path selected the same way. Its body is qualified as a
// view's query is on an engine whose routines bind their bodies, and checked
// by [Parser.sqlBodyOnPath] on any other.
func (p *Parser) routineInUsedDatabase(node ast.Node, err error) (ast.Node, error) {
	if err != nil || (p.usedDatabase == "" && p.unfollowed == nil) {
		return node, err
	}
	var name, body *string
	var language string
	switch routine := node.(type) {
	case *ast.RoutineNode:
		name, body, language = &routine.Name, &routine.Body.SQL, routine.Language
	case *ast.CreateFunctionNode:
		name, body, language = &routine.Name, &routine.Body, routine.Language
	default:
		return node, nil
	}
	if ref, ok := tableref.Parse(*name); ok && !ref.Qualified {
		kind := pathFunction
		if function, ok := node.(*ast.CreateFunctionNode); ok && function.IsProcedure() {
			kind = pathProcedure
		}
		qualified, err := p.createdOnPath(p.current.Start, []string{strings.TrimSpace(*name)}, kind)
		if err != nil {
			return nil, err
		}
		*name = strings.Join(qualified, ".")
	}
	if p.target.grammar.Routines.BindsBody {
		qualified, err := p.routineBodyOnPath(p.current.Start, *body)
		*body = qualified
		return node, err
	}
	return node, p.sqlBodyOnPath(*name, language, *body)
}

func (p *Parser) parseCreateFunction(statementStart int) (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "FUNCTION"); err != nil {
		return nil, err
	}
	p.skipWhitespace()

	if p.isBracketedRoutineNameStart() {
		return p.parseCreateRawBatchRoutine(statementStart)
	}

	functionName, err := p.parseQualifiedIdentifier("function name")
	if err != nil {
		return nil, fmt.Errorf("unsupported CREATE FUNCTION syntax: %w", err)
	}

	p.skipWhitespace()
	// Keep the typed routine grammar available for diagnostics. A lambda
	// starts with AS directly after the name.
	if p.target.grammar.Routines.Lambda && p.current.Value != "(" {
		if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
			return nil, fmt.Errorf("ClickHouse SQL function %q requires AS (x) -> expression: %w", functionName, err)
		}
		p.skipWhitespace()
		start := p.current.Start
		for !p.atStatementEnd() {
			p.advance()
		}
		body := p.rawStatementFragment(start, p.previous.End)
		if err := chlambda.Validate(functionName, body); err != nil {
			return nil, err
		}
		p.definitions++
		return ast.NewCreateFunction(functionName).SetBody(body), nil
	}
	parameters, err := p.collectParenthesizedBody("function parameters")
	if err != nil {
		return nil, err
	}

	p.definitions++
	function := ast.NewCreateFunction(functionName).SetParameters(parameters)
	raw, err := p.parseFunctionClauses(function)
	if err != nil {
		return nil, err
	}
	if raw {
		return ast.NewRawSQL(p.rawStatement(statementStart)), nil
	}
	if attach := p.routineServices().FunctionBody; attach != nil {
		attach(function)
	}
	return function, nil
}

func (p *Parser) isBracketedRoutineNameStart() bool {
	// Bracketed function names enter T-SQL's routine-body sub-language. The
	// compatibility parser preserves them as raw SQL without dialect metadata.
	return p.current.MatchOperatorValue("[")
}

func (p *Parser) parseCreateRawBatchRoutine(start int) (ast.Node, error) {
	return routinebuiltin.Raw(routineCursor{p}, start, "PROC")
}

func (p *Parser) parseCreateRawRoutineStatement(start int) (ast.Node, error) {
	return routinebuiltin.Raw(routineCursor{p}, start, "PROCEDURE")
}

func (p *Parser) collectParenthesizedBody(label string) (string, error) {
	p.skipWhitespace()
	open := p.current.Start
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return "", fmt.Errorf("expected '(' for %s: %w", label, err)
	}
	tokens, err := p.readGroup(open, label)
	if err != nil {
		return "", err
	}
	return lexer.SourceText(tokens), nil
}

func (p *Parser) parseFunctionClauses(function *ast.CreateFunctionNode) (bool, error) {
	for !p.isAtEnd() && p.current.Type != lexer.TokenSemicolon {
		if err := p.checkTimeout(); err != nil {
			return false, err
		}

		p.skipWhitespace()
		if p.isAtEnd() || p.current.Type == lexer.TokenSemicolon {
			return false, nil
		}
		if p.current.Type != lexer.TokenIdentifier {
			return false, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE FUNCTION syntax: expected function clause, got %s", p.current.Type))
		}

		raw, err := p.parseFunctionClause(function)
		if err != nil {
			return false, err
		}
		if raw {
			return true, nil
		}
	}
	return false, nil
}

func (p *Parser) parseFunctionClause(function *ast.CreateFunctionNode) (bool, error) {
	if p.claimOwnerSyntax(sqlext.RoutineOption, function.Name, func(value sqlext.Value) error {
		merged, err := function.Facets.Merge(value.Facets)
		if err == nil {
			function.Facets = merged
		}
		return err
	}) {
		p.ownerClaims[len(p.ownerClaims)-1].match.Claim.Definition = p.definitions
		return false, nil
	}
	keyword := strings.ToUpper(p.current.Value)
	switch keyword {
	case "RETURNS":
		return false, p.parseFunctionReturns(function)
	case "RETURN":
		return false, p.parseFunctionReturnBody(function)
	case "BEGIN":
		return p.parseFunctionBeginBody(function)
	case "AS":
		return false, p.parseFunctionBody(function)
	case "LANGUAGE":
		return false, p.parseFunctionLanguage(function)
	case "SECURITY":
		return false, p.parseFunctionSecurity(function)
	case "EXTERNAL":
		// EXTERNAL SECURITY is the SQL standard's spelling of SECURITY, which
		// PostgreSQL accepts with the same meaning.
		p.advance()
		p.skipWhitespace()
		return false, p.parseFunctionSecurity(function)
	case "IMMUTABLE", "STABLE", "VOLATILE":
		function.SetVolatility(keyword)
		p.advance()
		return false, nil
	case "SET":
		return false, p.parseFunctionSetting(function)
	case "NOT":
		return false, p.parseFunctionNotClause()
	default:
		if p.skipMySQLFunctionAttribute(keyword) {
			return false, nil
		}
		return false, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE FUNCTION clause: %s", p.current.Value))
	}
}

func (p *Parser) skipMySQLFunctionAttribute(keyword string) bool {
	switch keyword {
	case "DETERMINISTIC":
		p.advance()
		return true
	case "NOT":
		return p.skipOptionalFollowingKeyword("DETERMINISTIC")
	case "NO", "CONTAINS":
		return p.skipOptionalFollowingKeyword("SQL")
	case "READS", "MODIFIES":
		p.advance()
		p.skipWhitespace()
		if p.current.MatchIdentifierValue("SQL") {
			p.advance()
			p.skipWhitespace()
		}
		if p.current.MatchIdentifierValue("DATA") {
			p.advance()
		}
		return true
	case "SQL":
		p.advance()
		return true
	default:
		return false
	}
}

func (p *Parser) parseFunctionReturns(function *ast.CreateFunctionNode) error {
	if err := p.expect(lexer.TokenIdentifier, "RETURNS"); err != nil {
		return err
	}
	p.skipWhitespace()

	// The type ends at the first clause keyword outside parentheses. Reading a
	// keyword inside them as the end would cut RETURNS TABLE (rows int) short,
	// and a clause keyword missing from the list was read as part of the type:
	// RETURNS int COST 100 recorded a return type of "intCOST100".
	var returns []lexer.Token
	var groups openGroups
	for !p.isAtEnd() && p.current.Type != lexer.TokenSemicolon {
		groups.see(p.current)
		if groups.depth == 0 && len(returns) > 0 && p.current.Type == lexer.TokenIdentifier &&
			p.functionClauseStart() {
			function.SetReturns(lexer.SourceText(returns))
			return nil
		}
		returns = append(returns, p.current)
		p.advance()
	}
	if err := groups.unclosed("return type"); err != nil {
		return err
	}

	function.SetReturns(lexer.SourceText(returns))
	return nil
}

// isFunctionClauseKeyword reports the words that begin a CREATE FUNCTION
// clause, and so end the return type that precedes them. The MySQL family's
// characteristics are here as well as PostgreSQL's clauses.
func isFunctionClauseKeyword(word string) bool {
	switch strings.ToUpper(word) {
	case "AS", "BEGIN", "CONTAINS", "DETERMINISTIC", "LANGUAGE", "MODIFIES", "NO", "NOT", "READS", "RETURN",
		"SECURITY", "SQL", "IMMUTABLE", "STABLE", "VOLATILE",
		"RETURNS", "SET", "COST", "ROWS", "WINDOW", "SUPPORT",
		"TRANSFORM", "EXTERNAL":
		return true
	default:
		return false
	}
}

// functionClauseStart recognizes shared clauses and selected owner syntax.
func (p *Parser) functionClauseStart() bool {
	if isFunctionClauseKeyword(p.current.Value) {
		return true
	}
	_, found := p.ownerCandidate(sqlext.RoutineOption)
	return found
}

// parseFunctionNotClause reads the MySQL family's NOT DETERMINISTIC.
func (p *Parser) parseFunctionNotClause() error {
	start := p.current.Start
	p.advance()
	p.skipWhitespace()
	switch {
	case p.current.MatchIdentifierValue("DETERMINISTIC"):
	default:
		return ptaherr.At(start, fmt.Errorf("unsupported CREATE FUNCTION clause: NOT %s", p.current.Value))
	}
	p.advance()
	return nil
}

func (p *Parser) parseFunctionBody(function *ast.CreateFunctionNode) error {
	if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
		return err
	}
	p.skipWhitespace()

	if p.current.Type != lexer.TokenString {
		return ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE FUNCTION body: expected string literal after AS, got %s", p.current.Type))
	}

	body := p.current.Value
	text, ok := lexer.StringValue(body, p.stringLiteralOptions())
	if !ok {
		return ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE FUNCTION body: %s is not a complete string literal",
			abbreviatedToken(body)))
	}
	function.SetBody(text)
	if delimiter := p.routineServices().Delimiter; delimiter != nil {
		function.RoutineBody = &ast.RoutineBody{Delimiter: delimiter(body)}
	}
	p.advance()
	return nil
}

func (p *Parser) parseFunctionReturnBody(function *ast.CreateFunctionNode) error {
	if err := p.expect(lexer.TokenIdentifier, "RETURN"); err != nil {
		return err
	}
	p.skipWhitespace()

	var body []lexer.Token
	for !p.isAtEnd() && p.current.Type != lexer.TokenSemicolon {
		if err := p.checkTimeout(); err != nil {
			return err
		}

		body = append(body, p.current)
		p.advance()
	}

	function.SetReturnBody(lexer.SourceText(body))
	return nil
}

func (p *Parser) parseFunctionBeginBody(function *ast.CreateFunctionNode) (bool, error) {
	body, atomic, err := p.collectFunctionBeginBody()
	if err != nil {
		return false, err
	}
	if atomic {
		function.SetAtomicBody(body)
		return false, nil
	}
	return true, nil
}

func (p *Parser) collectFunctionBeginBody() (string, bool, error) {
	if err := p.expect(lexer.TokenIdentifier, "BEGIN"); err != nil {
		return "", false, err
	}

	var body strings.Builder
	body.WriteString("BEGIN")

	p.skipWhitespace()
	atomic := false
	if p.current.MatchIdentifierValue("ATOMIC") {
		atomic = true
		body.WriteString(" ATOMIC")
		p.advance()
	}

	blocks := compound.NewBlocks()
	blocks.Word("BEGIN")
	if atomic {
		blocks.Word("ATOMIC")
	}
	for !p.isAtEnd() {
		if err := p.checkTimeout(); err != nil {
			return "", false, err
		}

		blocks.Token(p.current)
		body.WriteString(p.current.Value)
		p.advance()
		if blocks.Depth() == 0 {
			return strings.TrimSpace(body.String()), atomic, nil
		}
	}

	return "", false, ptaherr.At(p.current.Start, fmt.Errorf("unterminated SQL function body"))
}

func (p *Parser) parseFunctionLanguage(function *ast.CreateFunctionNode) error {
	if err := p.expect(lexer.TokenIdentifier, "LANGUAGE"); err != nil {
		return err
	}
	p.skipWhitespace()

	if parse := p.routineServices().QuotedLanguage; parse != nil {
		if name, ok := parse(p.current, p.stringLiteralOptions()); ok {
			function.SetLanguage(name)
			p.advance()
			return nil
		}
	}
	language, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected function language: %w", err)
	}
	function.SetLanguage(language)
	return nil
}

func (p *Parser) parseFunctionSecurity(function *ast.CreateFunctionNode) error {
	if err := p.expect(lexer.TokenIdentifier, "SECURITY"); err != nil {
		return err
	}
	p.skipWhitespace()

	security, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected function security mode: %w", err)
	}
	function.SetSecurity(strings.ToUpper(security))
	return nil
}

// parseFunctionSetting reads one `SET` clause of a routine header.
//
// Three spellings mean two different things. `SET name = value` and `SET name TO value`
// both set the value, and a catalog reports one spelling for both, so both are
// recorded as `name=value`. `SET name FROM CURRENT` keeps its own words,
// because the server resolves it at definition time and no declared form can
// equal what the catalog reports back (stokaro/ptah#2356).
//
// A value runs to the end of the clause rather than to the first token: a
// search_path is a comma-separated list, and `pg_catalog, pg_temp` is one
// value.
func (p *Parser) parseFunctionSetting(function *ast.CreateFunctionNode) error {
	if err := p.expect(lexer.TokenIdentifier, "SET"); err != nil {
		return err
	}
	p.skipWhitespace()

	parts, err := p.parseIdentifierParts("a routine setting name")
	if err != nil {
		return err
	}
	for i, part := range parts {
		if strings.HasPrefix(part, `"`) {
			parts[i] = sqlident.UnquoteDoubleQuoted(part)
		}
	}
	name := strings.Join(parts, ".")
	p.skipWhitespace()

	if p.current.Type == lexer.TokenIdentifier && strings.EqualFold(p.current.Value, "FROM") {
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "CURRENT"); err != nil {
			return fmt.Errorf("expected CURRENT after FROM in a routine setting: %w", err)
		}
		function.AddSetting(name + " FROM CURRENT")
		return nil
	}

	switch {
	case p.current.Type == lexer.TokenOperator && p.current.Value == "=":
		p.advance()
	case p.current.Type == lexer.TokenIdentifier && strings.EqualFold(p.current.Value, "TO"):
		p.advance()
	default:
		return ptaherr.At(p.current.Start, fmt.Errorf("expected =, TO or FROM CURRENT in the %s routine setting",
			name))
	}
	p.skipWhitespace()

	value := p.readRoutineSettingValue()
	if value == "" {
		return fmt.Errorf("expected a value for the %s routine setting", name)
	}
	function.AddSetting(name + "=" + value)
	return nil
}

// readRoutineSettingValue consumes a setting's value, which ends where the next
// header clause begins.
func (p *Parser) readRoutineSettingValue() string {
	var parts []string
	for p.current.Type != lexer.TokenEOF {
		if p.current.Type == lexer.TokenSemicolon {
			break
		}
		if p.current.Type == lexer.TokenIdentifier && routinebuiltin.EndsSetting(p.current.Value) {
			break
		}
		if p.current.Type != lexer.TokenWhitespace && !p.current.IsLineComment() {
			parts = append(parts, p.current.Value)
		}
		p.advance()
	}
	return strings.Join(parts, "")
}
