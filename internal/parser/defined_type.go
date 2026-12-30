package parser

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mssqltypes"
	"ptah.run/internal/tableref"
)

func (p *Parser) readAliasType(d *schemaext.SQLServerType) error {
	p.advance()
	p.skipWhitespace()
	base, err := p.parseColumnType()
	if err != nil {
		return err
	}
	d.Base = base
	p.skipWhitespace()
	d.Nullable = !p.current.MatchIdentifierValue("NOT")
	if !d.Nullable {
		p.advance()
		p.skipWhitespace()
	}
	if !d.Nullable || p.current.MatchIdentifierValue("NULL") {
		if err := p.expect(lexer.TokenIdentifier, "NULL"); err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) parseDefinedType(name string) (ast.Node, error) {
	ref, ok := tableref.Parse(name)
	if !ok {
		return nil, fmt.Errorf("invalid CREATE TYPE name %q", name)
	}
	d := schemaext.SQLServerType{Schema: ref.Schema, Name: ref.Name}
	if p.current.MatchIdentifierValue("FROM") {
		if err := p.readAliasType(&d); err != nil {
			return nil, err
		}
	} else {
		if err := p.readTableType(&d); err != nil {
			return nil, err
		}
	}
	if _, err := mssqltypes.Statement(d); err != nil {
		return nil, err
	}
	n := ast.NewCreateType(name, nil)
	n.Defined = &d
	return n, nil
}
func tableTypeColumns(d *schemaext.SQLServerType, table *ast.CreateTableNode) error {
	for _, c := range table.Columns {
		if c.Check != "" || c.Unique || c.AutoInc || c.Default != nil || c.GeneratedExpression != "" || c.Collate != "" || c.ForeignKey != nil {
			return fmt.Errorf("unsupported clause on table type %s column %s", d.Name, c.Name)
		}
		d.Columns = append(d.Columns, schemaext.TypeColumn{Name: c.Name, Type: c.Type, Nullable: c.Nullable && !c.Primary})
		if c.Primary {
			d.PrimaryKey = append(d.PrimaryKey, c.Name)
		}
	}
	for _, key := range table.Constraints {
		if key.Type != ast.PrimaryKeyConstraint || len(d.PrimaryKey) != 0 || key.Name != "" {
			return fmt.Errorf("unsupported constraint on table type %s", d.Name)
		}
		d.PrimaryKey = key.Columns
	}
	if len(table.Indexes) > 0 {
		return fmt.Errorf("standalone indexes on table type %s are unsupported", d.Name)
	}
	return nil
}

func (p *Parser) readTableType(d *schemaext.SQLServerType) error {
	for _, keyword := range []string{"AS", "TABLE"} {
		if err := p.expect(lexer.TokenIdentifier, keyword); err != nil {
			return err
		}
		p.skipWhitespace()
	}
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return err
	}
	table := ast.NewCreateTable(d.Name)
	if err := p.parseCreateTableElements(table); err != nil {
		return err
	}
	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return err
	}
	if err := tableTypeColumns(d, table); err != nil {
		return err
	}
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("WITH") {
		for _, token := range []string{"WITH", "(", "MEMORY_OPTIMIZED", "=", "ON", ")"} {
			if !p.current.MatchIdentifierValue(token) && !p.current.MatchOperatorValue(token) {
				return fmt.Errorf("table type %q accepts only WITH (MEMORY_OPTIMIZED = ON)", d.Name)
			}
			p.advance()
			p.skipWhitespace()
		}
		d.MemoryOptimized = true
	}
	return nil
}
