package parser

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/internal/lexer"
)

// ReadViewDefinition reads a stored CREATE VIEW statement. SQL Server can
// preserve ALTER VIEW or CREATE OR ALTER VIEW as the object's definition, so
// the catalog reader accepts those introductions as well.
func ReadViewDefinition(definition, dialect string) (*ast.CreateViewNode, error) {
	p := NewParser(definition, WithDialect(dialect))
	p.skipWhitespace()
	if err := p.readViewDefinitionPrefix(); err != nil {
		return nil, err
	}
	view, err := p.parseCreateViewNode()
	if err != nil {
		return nil, err
	}
	if p.current.Type == lexer.TokenSemicolon {
		p.advance()
		p.skipWhitespace()
	}
	if !p.isAtEnd() {
		return nil, fmt.Errorf("unexpected text after the view definition: %s", p.current.Value)
	}
	return view, nil
}

func (p *Parser) readViewDefinitionPrefix() error {
	sqlServer := p.routineServices().ReplacesWithAlter
	if sqlServer && p.current.MatchIdentifierValue("ALTER") {
		p.advance()
		p.skipWhitespace()
		return nil
	}
	if err := p.expect(lexer.TokenIdentifier, "CREATE"); err != nil {
		return err
	}
	p.skipWhitespace()
	switch {
	case sqlServer && p.current.MatchIdentifierValue("OR"):
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "ALTER"); err != nil {
			return err
		}
		p.skipWhitespace()
	case p.current.MatchIdentifierValue("TEMP"), p.current.MatchIdentifierValue("TEMPORARY"):
		p.advance()
		p.skipWhitespace()
	}
	return nil
}
