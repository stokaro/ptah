package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/internal/mssqlindex"
)

func (p *Parser) readSpecialIndex(target string, start int) (ast.Node, bool, error) {
	switch target {
	case "FULLTEXT":
		for !p.atStatementEnd() {
			p.advance()
		}
		sql := p.rawStatementFragment(start, p.previous.End)
		if _, _, err := mssqlindex.Parse(sql); err != nil {
			return nil, true, err
		}
		p.definitions++
		return ast.NewRawSQL(sql), true, nil
	case "CLUSTERED", "NONCLUSTERED":
		if !p.nextIsWord("COLUMNSTORE") {
			return nil, false, nil
		}
		if err := p.modeWords(target, "COLUMNSTORE", "INDEX"); err != nil {
			return nil, true, err
		}
		target += " COLUMNSTORE"
	case "COLUMNSTORE":
		if err := p.modeWords("COLUMNSTORE", "INDEX"); err != nil {
			return nil, true, err
		}
		target = mssqlindex.Secondary
	case "PRIMARY":
		if !p.nextIsWord("XML") {
			return nil, false, nil
		}
		if err := p.modeWords("PRIMARY", "XML", "INDEX"); err != nil {
			return nil, true, err
		}
		target = "PRIMARY XML"
	case "SPATIAL":
		if err := p.modeWords("SPATIAL", "INDEX"); err != nil {
			return nil, true, err
		}
	default:
		return nil, false, nil
	}
	return p.finishSpecialIndex(target)
}

func (p *Parser) finishSpecialIndex(target string) (ast.Node, bool, error) {
	index, err := p.parseCreateIndexAfterKeyword(target)
	if err != nil {
		return nil, true, err
	}
	p.skipWhitespace()
	if target == "SPATIAL" && p.current.MatchIdentifierValue("USING") {
		p.advance()
		p.skipWhitespace()
		index.Type, err = mssqlindex.Kind(target, len(index.Columns), nil, strings.ToUpper(p.current.Value))
		if err != nil {
			return nil, true, err
		}
		p.advance()
		p.skipWhitespace()
	}
	if index.Type != target && !strings.HasPrefix(index.Type, "SPATIAL ") {
		return nil, true, fmt.Errorf("unsupported access method on %s index", target)
	}
	if _, err := mssqlindex.Statement(index); err != nil {
		return nil, true, err
	}
	return index, true, nil
}
