package parser

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// parseHashGrouping reads the parentheses ysql_dump writes around the first
// column. Only the server's default split can be represented by a plain key.
func (p *Parser) parseHashGrouping(position int) (ast.ConstraintColumn, error) {
	p.advance()
	p.skipWhitespace()
	column, err := p.expectIdentifier()
	if err != nil {
		return ast.ConstraintColumn{}, err
	}
	p.skipWhitespace()
	if p.current.MatchOperatorValue(",") {
		return ast.ConstraintColumn{}, ptaherr.At(p.current.Start, fmt.Errorf(
			"%w: hash sharding on multiple columns decides how %s splits the table, and Ptah can only keep this grouping on CREATE INDEX", ptaherr.ErrUnsupportedFeature, p.dialect))
	}
	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return ast.ConstraintColumn{}, err
	}
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("HASH") {
		return ast.ConstraintColumn{}, ptaherr.At(p.current.Start, fmt.Errorf("expected HASH after grouped %s key column %s", p.dialect, column))
	}
	if err := p.readKeyColumnSharding(column, position); err != nil {
		return ast.ConstraintColumn{}, err
	}
	return ast.ConstraintColumn{Name: column}, nil
}
