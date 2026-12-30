package parser

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/core/sqlext"
	"ptah.run/internal/lexer"
	"ptah.run/internal/viewcheck"
	"ptah.run/internal/viewcolumns"
)

// parseCreateViewIfNotExists reads the IF NOT EXISTS after CREATE VIEW where
// the dialect's server takes it ([descriptor.StatementGrammar.ViewIfNotExists])
// and refuses it by name where the server refuses it: PostgreSQL 18.7 and
// YugabyteDB 2026.1 answer a syntax error at NOT, SQL Server 2025 Msg 156. A
// view named if is read as a name. [replacingView] refuses the guard after OR
// REPLACE.
func (p *Parser) parseCreateViewIfNotExists() (bool, error) {
	if !p.current.MatchIdentifierValue("IF") || !p.nextIsWord("NOT") {
		return false, nil
	}
	if p.dialect != "" && !p.target.grammar.Statements.ViewIfNotExists {
		return false, ptaherr.At(p.current.Start, fmt.Errorf("CREATE VIEW IF NOT EXISTS: %s takes no IF NOT EXISTS on CREATE VIEW", p.dialect))
	}
	if _, err := p.parseOptionalIfNotExists(); err != nil {
		return false, err
	}
	p.skipWhitespace()
	return true, nil
}

func (p *Parser) parseCreateView() (*ast.CreateViewNode, error) {
	return p.parseCreateViewNode()
}

// replacingView marks a view read after CREATE OR REPLACE as a replacement.
// One that also asks for IF NOT EXISTS is refused, as every server measured
// refuses it: MariaDB 12.3.4 answers ERROR 1221, Oracle Free 23.26 ORA-11541,
// and MySQL 26.10, ClickHouse 26.11 and CockroachDB 26.4 a syntax error.
func replacingView(view *ast.CreateViewNode, err error, statementStart int) (ast.Node, error) {
	if err != nil {
		return nil, err
	}
	if view.IfNotExists {
		return nil, ptaherr.At(statementStart, fmt.Errorf(
			"CREATE OR REPLACE VIEW IF NOT EXISTS: the server refuses OR REPLACE with IF NOT EXISTS"))
	}
	return view.SetReplace(), nil
}

// parseCreateSQLSecurityView reads the MySQL-family modifier before VIEW and
// keeps it on the node so a schema file can round-trip inspected view SQL.
func (p *Parser) parseCreateSQLSecurityView() (*ast.CreateViewNode, error) {
	if p.target.known && !p.target.viewSQLSecurity {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE VIEW SQL SECURITY for %s", p.dialect))
	}
	if err := p.expect(lexer.TokenIdentifier, "SQL"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "SECURITY"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	security := strings.ToUpper(p.current.Value)
	if p.current.Type != lexer.TokenIdentifier || (security != "DEFINER" && security != "INVOKER") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected DEFINER or INVOKER after SQL SECURITY, got %s", p.current.Value))
	}
	p.advance()
	p.skipWhitespace()
	view, err := p.parseCreateViewNode()
	if err != nil {
		return nil, err
	}
	view.Security = security
	return view, nil
}

func (p *Parser) parseCreateViewNode() (*ast.CreateViewNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "VIEW"); err != nil {
		return nil, err
	}
	p.skipWhitespace()

	ifNotExists, err := p.parseCreateViewIfNotExists()
	if err != nil {
		return nil, err
	}
	viewName, err := p.parseCreatedName("view name", pathRelation)
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	view := ast.NewCreateView(viewName)
	p.claimTypedViewColumns(view)
	columns, err := p.parseViewColumnAliases()
	if err != nil {
		return nil, err
	}
	options, err := p.parseRelationOptions("view")
	if err != nil {
		return nil, err
	}
	attributes, err := p.parseViewAttributes()
	if err != nil {
		return nil, err
	}
	p.claimOwnerViewClauses(sqlext.PlainViewClause, "view", viewName, &view.Facets)
	security := ""
	if p.current.MatchIdentifierValue("SQL") && p.nextIsWord("SECURITY") {
		if p.target.known {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE VIEW clause: SQL SECURITY"))
		}
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "SECURITY"); err != nil {
			return nil, err
		}
		p.skipWhitespace()
		security = strings.ToUpper(p.current.Value)
		if p.current.Type != lexer.TokenIdentifier || (security != "DEFINER" && security != "INVOKER") {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected DEFINER or INVOKER after SQL SECURITY, got %s", p.current.Value))
		}
		p.advance()
		p.skipWhitespace()
	}

	if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
		return nil, fmt.Errorf("expected AS after view name: %w", err)
	}

	bodyStart := p.current.Start
	body, withCheck, local := p.collectViewBody()
	if body == "" {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected view body after AS"))
	}
	if body, err = p.bodyOnPath(bodyStart, body); err != nil {
		return nil, err
	}

	// A catalog keeps `CREATE VIEW v (a, b) AS SELECT x, y` as `SELECT x AS a,
	// y AS b`, so the names are folded into the body here
	// (stokaro/ptah#3172).
	body, err = viewcolumns.WithAliases(body, p.dialect, columns)
	if err != nil {
		return nil, fmt.Errorf("view %s: %w", viewName, err)
	}

	view.SetBody(body).SetWithCheck(withCheck)
	view.IfNotExists = ifNotExists
	view.LocalCheck = local
	view.Options = options
	view.Attributes = attributes
	view.Security = security
	return view, nil
}

// viewAttributeWords are the words a WITH clause before a view's AS may hold
// where no target is known: SQL Server's, which no other engine writes there.
var viewAttributeWords = []string{"SCHEMABINDING", "VIEW_METADATA"}

// parseViewAttributes reads the WITH clause T-SQL writes before a view's AS,
// `WITH SCHEMABINDING, VIEW_METADATA`, into the words it holds, upper case
// and in the order written, and returns nil where no such clause stands. A
// WITH followed by a parenthesis is the PostgreSQL family's option list,
// which [Parser.parseRelationOptions] reads. A word the target's grammar does
// not list ([descriptor.StatementGrammar.ViewAttributes]) is refused, as is
// the clause on a target that lists none.
func (p *Parser) parseViewAttributes() ([]string, error) {
	if !p.current.MatchIdentifierValue("WITH") {
		return nil, nil
	}
	if next := p.peekSignificantToken(); next.MatchOperatorValue("(") {
		return nil, nil
	}
	allowed := viewAttributeWords
	if p.target.known {
		allowed = p.target.grammar.Statements.ViewAttributes
	}
	start := p.current.Start
	p.advance()
	var attributes []string
	for {
		p.skipWhitespace()
		word := strings.ToUpper(p.current.Value)
		if p.current.Type != lexer.TokenIdentifier || !slices.Contains(allowed, word) {
			return nil, ptaherr.At(start, fmt.Errorf("unsupported CREATE VIEW clause: WITH %s", p.current.Value))
		}
		attributes = append(attributes, word)
		p.advance()
		p.skipWhitespace()
		if !p.current.MatchOperatorValue(",") {
			return attributes, nil
		}
		p.advance()
	}
}

// collectViewBody reads a view's query to the end of the statement and splits
// off the WITH [CASCADED | LOCAL] CHECK OPTION clause that may end it, which
// it reports with its level. The clause is not part of the query: the server
// stores it apart from the body (information_schema.views.check_option), so a
// body that kept it would never match the body the server reports.
//
// On a dialect with batches the statement also ends at the batch separator
// line, as a T-SQL client ends it: SQL Server's tools write `CREATE VIEW v AS
// SELECT id FROM t` and `GO` with no semicolon between them, and the server
// receives the view without the GO. A body that kept the separator never
// matches the body the server reports, so every plan creates the view again.
func (p *Parser) collectViewBody() (body string, withCheck, local bool) {
	var tokens []lexer.Token
	for !p.atStatementEnd() {
		tokens = append(tokens, p.current)
		p.advance()
	}
	end, withCheck, local := viewcheck.Trailing(tokens)
	var text strings.Builder
	for _, token := range tokens[:end] {
		text.WriteString(token.Value)
	}
	return strings.TrimSpace(text.String()), withCheck, local
}

// parseRelationOptions reads the option list PostgreSQL takes between a view's
// name and AS: WITH (name [= value] [, ...]). It reads nothing and returns nil
// unless the current token is WITH and the next one opens a parenthesis, so a
// WITH that opens another clause is left to its own reader.
//
// Each option comes back as written, `name=value` or a bare name, with a
// string literal still in its quotes; the SQL frontend normalizes them. label
// names the object in an error.
func (p *Parser) parseRelationOptions(label string) ([]string, error) {
	if !p.current.MatchIdentifierValue("WITH") {
		return nil, nil
	}
	if next := p.peekSignificantToken(); !next.MatchOperatorValue("(") {
		return nil, nil
	}
	p.advance()
	p.skipWhitespace()
	p.advance()

	var options []string
	for {
		p.skipWhitespace()
		option, err := p.parseRelationOption(label)
		if err != nil {
			return nil, err
		}
		options = append(options, option)
		p.skipWhitespace()
		switch {
		case p.current.MatchOperatorValue(","):
			p.advance()
		case p.current.MatchOperatorValue(")"):
			p.advance()
			p.skipWhitespace()
			return options, nil
		default:
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in the %s options", label))
		}
	}
}

// parseRelationOption reads one option of a WITH list: its name, and the value
// after an equals sign where it has one. A double-quoted name is read without
// its quotes.
func (p *Parser) parseRelationOption(label string) (string, error) {
	name := p.collectRelationOptionPart(endsRelationOptionName)
	if len(name) > 1 && strings.HasPrefix(name, `"`) && strings.HasSuffix(name, `"`) {
		name = strings.ReplaceAll(name[1:len(name)-1], `""`, `"`)
	}
	if name == "" {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected an option name in the %s options", label))
	}
	p.skipWhitespace()
	if !p.current.MatchOperatorValue("=") {
		return name, nil
	}
	p.advance()
	p.skipWhitespace()
	value := p.collectRelationOptionPart(endsRelationOption)
	if value == "" {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected a value after %s= in the %s options", name, label))
	}
	return name + "=" + value, nil
}

// endsRelationOption reports whether token ends an option of a WITH list.
func endsRelationOption(token *lexer.Token) bool {
	return token.MatchOperatorValue(",") || token.MatchOperatorValue(")")
}

// endsRelationOptionName reports whether token ends an option's name: the end
// of the option, or the equals sign before its value.
func endsRelationOptionName(token *lexer.Token) bool {
	return endsRelationOption(token) || token.MatchOperatorValue("=")
}

// collectRelationOptionPart joins the tokens up to the one ends answers true
// for, leaving out whitespace and comments. A value is several tokens where it
// is a negative number, `-` and `1`, or a string literal with a doubled quote,
// which the lexer reads as two adjacent literals.
func (p *Parser) collectRelationOptionPart(ends func(*lexer.Token) bool) string {
	var part strings.Builder
	for !p.isAtEnd() && p.current.Type != lexer.TokenSemicolon {
		if ends(&p.current) {
			break
		}
		if p.current.Type != lexer.TokenWhitespace && p.current.Type != lexer.TokenComment {
			part.WriteString(p.current.Value)
		}
		p.advance()
	}
	return part.String()
}

// A type after the first column name belongs to the target's grammar.
// Leave untyped aliases to the common path that folds them into the body.
func (p *Parser) claimTypedViewColumns(view *ast.CreateViewNode) {
	if !p.current.MatchOperatorValue("(") {
		return
	}
	scan := p.scanAhead()
	scan.next() // (
	scan.next() // name
	if after := scan.next(); !after.MatchOperatorValue(",") && !after.MatchOperatorValue(")") {
		p.claimOwnerViewClauses(sqlext.PlainViewClause, "view", view.Name, &view.Facets)
	}
}

// parseViewColumnAliases reads the optional column name list that follows a
// view name, or returns nil when the view has none.
func (p *Parser) parseViewColumnAliases() ([]string, error) {
	if !p.current.MatchOperatorValue("(") {
		return nil, nil
	}
	p.advance()

	var names []string
	for {
		p.skipWhitespace()
		name, err := p.expectIdentifier()
		if err != nil {
			return nil, fmt.Errorf("expected view column name: %w", err)
		}
		names = append(names, name)
		p.skipWhitespace()

		if p.current.MatchOperatorValue(",") {
			p.advance()
			continue
		}
		if p.current.MatchOperatorValue(")") {
			p.advance()
			p.skipWhitespace()
			return names, nil
		}
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in view column list"))
	}
}
