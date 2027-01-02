package parser

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// parseTableStructureCopy reads `AS table` in place of a column list, and the
// clauses after it, and reports whether the statement had it. The cursor sits
// behind the name of the created table, or behind the clauses ClickHouse also
// takes ahead of AS, `ENGINE = Memory AS b`.
//
// The forms that take their columns from something a schema file does not
// declare are refused by name: a table function, `AS numbers(3)`, and CLONE AS,
// which copies the rows as well.
func (p *Parser) parseTableStructureCopy(table *ast.CreateTableNode) (bool, error) {
	p.skipWhitespace()
	if words := p.upcomingWords(2); len(words) == 2 && strings.EqualFold(words[0], "CLONE") && strings.EqualFold(words[1], "AS") {
		return false, ptaherr.At(p.current.Start, fmt.Errorf("%w: CREATE TABLE %s CLONE AS copies the rows of another table, which a schema does not hold; "+
			"write CREATE TABLE %s AS, which takes the structure alone", ptaherr.ErrUnsupportedFeature, table.Name, table.Name))
	}
	if p.copiedTable() == "" {
		return false, nil
	}
	p.advance()
	p.skipWhitespace()
	start := p.current.Start
	source, err := p.parseFoundName("name of the table whose structure is copied", pathRelation)
	if err != nil {
		return false, err
	}
	p.skipWhitespace()
	if p.current.MatchOperatorValue("(") {
		return false, ptaherr.At(start, fmt.Errorf("%w: CREATE TABLE %s AS %s(...) takes its columns from a table function, which only a server answers; "+
			"write the columns of %s out", ptaherr.ErrUnsupportedFeature, table.Name, source, table.Name))
	}
	table.StructureFrom = source
	return true, p.parseCreateTableSuffix(table)
}

// copiedTable returns the word after AS where AS names a table, or a table
// function, and opens no query, and "" anywhere else. The cursor does not move.
func (p *Parser) copiedTable() string {
	if !p.current.MatchIdentifierValue("AS") {
		return ""
	}
	scan := *p.lexer
	next := nextSignificantToken(&scan)
	if next.Type != lexer.TokenIdentifier && next.Type != lexer.TokenString || next.MatchOperatorValue("(") {
		return ""
	}
	if slices.ContainsFunc(queryWords, next.MatchIdentifierValue) {
		return ""
	}
	return next.Value
}

// endsStatement reports whether the cursor is at the end of the statement.
func (p *Parser) endsStatement() bool {
	return p.isAtEnd() || p.current.Type == lexer.TokenSemicolon
}

// refuseNoColumns refuses a CREATE TABLE that states no columns, as
// `CREATE TABLE ts ENGINE = TimeSeries` does, and names the engine the server
// would take them from.
func (p *Parser) refuseNoColumns(table *ast.CreateTableNode) error {
	from := "no engine gives it any"
	if engine := table.Options["ENGINE"]; engine != "" {
		from = fmt.Sprintf("only a server answers which columns the engine %s gives it", engineName(engine))
	}
	return ptaherr.At(p.current.Start, fmt.Errorf("%w: CREATE TABLE %s states no columns, and %s; write the columns of %s out",
		ptaherr.ErrUnsupportedFeature, table.Name, from, table.Name))
}

// engineName is the name of engine without its arguments, which may hold a
// password.
func engineName(engine string) string {
	name, _, _ := strings.Cut(engine, "(")
	return strings.TrimSpace(name)
}
