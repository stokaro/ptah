package parser

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/lexer"
)

// atTableKeyword reports whether the current word is TABLE, or TABLES where
// DROP and RENAME take it as another spelling
// ([descriptor.StatementForms.PluralTables]).
func (p *Parser) atTableKeyword() bool {
	return p.current.MatchIdentifierValue("TABLE") ||
		(p.current.MatchIdentifierValue("TABLES") && (!p.target.known || p.target.grammar.Forms.PluralTables))
}

// parseDropTable reads DROP TABLE, with the cursor on its TABLE.
func (p *Parser) parseDropTable() (*ast.DropTableNode, error) {
	p.advance()
	p.skipWhitespace()

	ifExists := false
	if p.current.MatchIdentifierValue("IF") {
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "EXISTS"); err != nil {
			return nil, fmt.Errorf("expected EXISTS after DROP TABLE IF: %w", err)
		}
		p.skipWhitespace()
		ifExists = true
	}

	form, described := p.dropForm(descriptor.DropKindTable)
	if !described {
		form.List = true
	}
	tableNames, err := p.parseDropTableNames(form)
	if err != nil {
		return nil, err
	}

	dropTable := ast.NewDropTable(tableNames[0]).SetNames(tableNames)
	if ifExists {
		dropTable.SetIfExists()
	}

	p.skipWhitespace()
	if p.current.MatchIdentifierValue("CASCADE") {
		dropTable.SetCascade()
		p.advance()
	} else if p.current.MatchIdentifierValue("RESTRICT") {
		p.advance()
	}
	if described {
		p.parseDropSync(form)
	}
	if err := p.endStatement("DROP TABLE"); err != nil {
		return nil, err
	}
	return dropTable, nil
}

func (p *Parser) parseDropTableNames(form descriptor.Drop) ([]string, error) {
	var names []string
	for {
		tableName, err := p.parseTableName("table name")
		if err != nil {
			return nil, err
		}
		names = append(names, tableName)

		p.skipWhitespace()
		if !form.List || !p.current.MatchOperatorValue(",") {
			return names, nil
		}
		p.advance()
		p.skipWhitespace()
	}
}
