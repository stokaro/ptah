package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// parseAlterColumnOperation parses ALTER [COLUMN] name.
//
// Two grammars share the words. PostgreSQL, and MySQL for its default, follow
// the name with one action -- SET DEFAULT, DROP NOT NULL, TYPE -- that changes
// one property. SQL Server follows it with a whole new definition, which is
// what MODIFY states on MySQL. A document read without a dialect takes the
// action form when an action keyword follows the name, and the definition
// otherwise.
func (p *Parser) parseAlterColumnOperation() (ast.AlterOperation, error) {
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("COLUMN") {
		p.advance()
		p.skipWhitespace()
	} else if p.target.grammar.AlterTable.AlterColumnDefinition {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected COLUMN after ALTER"))
	}
	columnName, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected column name after ALTER COLUMN: %w", err)
	}
	p.skipWhitespace()
	switch {
	case p.target.grammar.AlterTable.AlterColumnDefinition:
		column, err := p.parseColumnDefinitionAfterName(nil, columnName)
		if err != nil {
			return nil, err
		}
		return &ast.ModifyColumnOperation{Column: column}, nil
	case p.current.Type == lexer.TokenIdentifier && alterColumnActionWords[strings.ToUpper(p.current.Value)]:
		return p.parseAlterColumnAction(columnName)
	case p.dialect == "":
		column, err := p.parseColumnDefinitionAfterName(nil, columnName)
		if err != nil {
			return nil, err
		}
		return &ast.ModifyColumnOperation{Column: column}, nil
	default:
		return nil, ptaherr.At(p.current.Start, fmt.Errorf(
			"expected an ALTER COLUMN %s action (SET, DROP or TYPE)", columnName))
	}
}

// alterColumnActionWords are the words that open an ALTER COLUMN action. Every
// one is recognized so that an action Ptah does not model is refused by name
// rather than read as the start of a column definition.
var alterColumnActionWords = map[string]bool{
	"SET": true, "DROP": true, "TYPE": true, "ADD": true, "RESET": true, "RESTART": true, "OPTIONS": true,
}

// parseAlterColumnAction reads the one action after ALTER COLUMN name.
//
// Read changes to defaults, nullability and types, plus adding an identity
// and dropping a stored expression. Refuse unmodeled actions by name so a
// statement cannot parse without changing the column it names.
func (p *Parser) parseAlterColumnAction(columnName string) (ast.AlterOperation, error) {
	start := p.current.Start
	first := strings.ToUpper(p.current.Value)
	p.advance()
	p.skipWhitespace()
	switch first {
	case "TYPE":
		return p.parseAlterColumnType(columnName)
	case "SET":
		switch {
		case p.current.MatchIdentifierValue("DEFAULT"):
			p.advance()
			p.skipWhitespace()
			value, err := p.parseDefaultValue()
			if err != nil {
				return nil, fmt.Errorf("expected default value after ALTER COLUMN %s SET DEFAULT: %w", columnName, err)
			}
			return &ast.AlterColumnOperation{ColumnName: columnName, Action: ast.AlterColumnSetDefault, Default: value}, nil
		case p.current.MatchIdentifierValue("NOT"):
			if err := p.expectWords("NOT", "NULL"); err != nil {
				return nil, fmt.Errorf("expected SET NOT NULL: %w", err)
			}
			return &ast.AlterColumnOperation{ColumnName: columnName, Action: ast.AlterColumnSetNotNull}, nil
		case p.current.MatchIdentifierValue("DATA"):
			if err := p.expectWords("DATA", "TYPE"); err != nil {
				return nil, fmt.Errorf("expected SET DATA TYPE: %w", err)
			}
			return p.parseAlterColumnType(columnName)
		}
	case "ADD":
		if p.current.MatchIdentifierValue("GENERATED") && (!p.target.known || p.target.identityColumns) {
			return p.parseAlterColumnAddIdentity(columnName)
		}
	case "DROP":
		if op, err := p.parseDropColumnAction(columnName); op != nil || err != nil {
			return op, err
		}
	}
	action := first
	if p.current.Type == lexer.TokenIdentifier {
		action += " " + strings.ToUpper(p.current.Value)
	}
	return nil, ptaherr.At(start, fmt.Errorf(
		"unsupported ALTER COLUMN %s %s: a schema file may set a column's default, "+
			"NOT NULL or type this way; declare anything else on the column itself",
		columnName, action))
}

// parseDropColumnAction reads a supported DROP action. A nil operation names
// an action the caller still needs to diagnose.
func (p *Parser) parseDropColumnAction(columnName string) (ast.AlterOperation, error) {
	switch {
	case p.current.MatchIdentifierValue("EXPRESSION") && (!p.target.known || p.target.grammar.Columns.DropStoredExpression):
		if p.target.known && !p.targetHas(capability.DropStoredGeneratedExpression) {
			return nil, fmt.Errorf("%w: ALTER COLUMN %s: DROP EXPRESSION requires PostgreSQL 13 or later", ptaherr.ErrUnsupportedFeature, columnName)
		}
		p.advance()
		return &ast.AlterColumnOperation{ColumnName: columnName, Action: ast.AlterColumnDropExpression}, nil
	case p.current.MatchIdentifierValue("DEFAULT"):
		p.advance()
		return &ast.AlterColumnOperation{ColumnName: columnName, Action: ast.AlterColumnDropDefault}, nil
	case p.current.MatchIdentifierValue("NOT"):
		if err := p.expectWords("NOT", "NULL"); err != nil {
			return nil, fmt.Errorf("expected DROP NOT NULL: %w", err)
		}
		return &ast.AlterColumnOperation{ColumnName: columnName, Action: ast.AlterColumnDropNotNull}, nil
	}
	return nil, nil
}

// parseAlterColumnType reads the type of ALTER COLUMN ... [SET DATA] TYPE and
// an optional USING expression, which runs to the end of the operation.
func (p *Parser) parseAlterColumnType(columnName string) (ast.AlterOperation, error) {
	p.skipWhitespace()
	columnType, err := p.parseColumnType()
	if err != nil {
		return nil, fmt.Errorf("expected type after ALTER COLUMN %s TYPE: %w", columnName, err)
	}
	operation := &ast.AlterColumnOperation{ColumnName: columnName, Action: ast.AlterColumnSetType, Type: columnType}
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("COLLATE") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf(
			"unsupported COLLATE in ALTER COLUMN %s TYPE: declare the collation on the column itself",
			columnName))
	}
	if !p.current.MatchIdentifierValue("USING") {
		return operation, nil
	}
	p.advance()
	tokens, start, err := p.captureTokens(func() bool {
		return p.current.MatchOperatorValue(",") || p.current.Type == lexer.TokenSemicolon
	}, "USING expression")
	if err != nil {
		return nil, err
	}
	operation.Using = lexer.SourceText(tokens)
	if operation.Using == "" {
		return nil, ptaherr.At(start, fmt.Errorf("expected an expression after USING"))
	}
	return operation, nil
}
