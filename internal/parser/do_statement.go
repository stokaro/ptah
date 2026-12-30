package parser

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

func (p *Parser) parseDoStatement() (ast.Node, error) {
	start := p.current.Start
	p.advance()
	sql, err := p.collectDoStatement(start)
	if err != nil {
		return nil, err
	}
	read := p.routineServices().ReadDo
	if read == nil {
		return ast.NewRawSQL(sql), nil
	}
	body, language, err := read(sql, dialectlexer.Options(p.target.family), p.target.grammar.Routines.DefaultDoBlockLanguage)
	if err != nil {
		return nil, err
	}
	block := ast.NewDoBlock(sql)
	block.Body = body
	block.Language = language
	return block, nil
}

// collectDoStatement returns the text of the DO statement that begins at start,
// up to its semicolon or the end of the input. A statement whose last literal
// is missing its closing quote does not end there.
func (p *Parser) collectDoStatement(start int) (string, error) {
	for !p.isAtEnd() {
		if err := p.checkTimeout(); err != nil {
			return "", err
		}
		if p.current.Type == lexer.TokenSemicolon {
			sql := p.rawStatement(start)
			p.advance()
			return sql, nil
		}
		p.advance()
	}
	if p.previous.Type == lexer.TokenString {
		if _, closed := lexer.StringValue(p.previous.Value, lexerOptions(p.dialect)); !closed {
			return "", ptaherr.At(p.current.Start, fmt.Errorf("unterminated DO statement"))
		}
	}
	return p.rawStatement(start), nil
}
