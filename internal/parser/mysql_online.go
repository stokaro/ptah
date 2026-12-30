package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// Online options affect execution, so they leave no change in a declaration.
func (p *Parser) onlineIndexOptions() error {
	if !p.target.grammar.Keys.Options {
		return nil
	}
	p.skipWhitespace()
	for p.current.MatchIdentifierValue("LOCK") || p.current.MatchIdentifierValue("ALGORITHM") {
		if err := p.onlineOption(); err != nil {
			return err
		}
		p.skipWhitespace()
	}
	return nil
}

func (p *Parser) onlineOption() error {
	option := strings.ToUpper(p.current.Value)
	p.advance()
	p.skipWhitespace()
	if p.current.MatchOperatorValue("=") {
		p.advance()
		p.skipWhitespace()
	}
	if p.current.Type == lexer.TokenIdentifier && onlineValue(option, strings.ToUpper(p.current.Value)) {
		p.advance()
		return nil
	}
	return ptaherr.At(p.current.Start, fmt.Errorf("invalid %s option %q", option, p.current.Value))
}

func onlineValue(option, value string) bool {
	if value == "DEFAULT" {
		return true
	}
	if option == "LOCK" {
		return value == "NONE" || value == "SHARED" || value == "EXCLUSIVE"
	}
	return value == "INPLACE" || value == "COPY" || value == "INSTANT" || value == "NOCOPY"
}

func (p *Parser) columnPosition() (ast.ColumnPosition, error) {
	if !p.target.grammar.Keys.Options {
		return ast.ColumnPosition{}, nil
	}
	switch {
	case p.current.MatchIdentifierValue("FIRST"):
		p.advance()
		return ast.ColumnPosition{First: true}, nil
	case p.current.MatchIdentifierValue("AFTER"):
		p.advance()
		p.skipWhitespace()
		name, err := p.expectIdentifier()
		return ast.ColumnPosition{After: name}, err
	}
	return ast.ColumnPosition{}, nil
}

func (p *Parser) parseChangeColumn() ([]ast.AlterOperation, error) {
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("COLUMN") {
		p.advance()
		p.skipWhitespace()
	}
	old, err := p.expectIdentifier()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()
	change, err := p.modifiedDefinition()
	if err != nil {
		return nil, err
	}
	if change.Column.Name == old {
		return []ast.AlterOperation{change}, nil
	}
	rename := &ast.RenameColumnOperation{OldName: old, NewName: change.Column.Name}
	return []ast.AlterOperation{rename, change}, nil
}
