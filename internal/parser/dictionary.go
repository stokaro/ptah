package parser

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/chdictionary"
)

func (p *Parser) parseDictionary(start int) (ast.Node, error) {
	if !p.target.grammar.Forms.Dictionaries {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE target: DICTIONARY"))
	}
	for !p.atStatementEnd() {
		p.advance()
	}
	d, err := chdictionary.Parse(p.rawStatementFragment(start, p.previous.End))
	if err != nil {
		return nil, err
	}
	if d.Schema == "" {
		d.Schema = p.usedDatabase
	}
	sql, err := chdictionary.Statement(d)
	if err != nil {
		return nil, err
	}
	p.definitions++
	return ast.NewRawSQL(sql), nil
}
