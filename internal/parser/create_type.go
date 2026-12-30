package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// parseCreateType parses CREATE TYPE statements (for enums).
func (p *Parser) parseCreateType() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "TYPE"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	// Get type name. A schema-qualified spelling is what Ptah's own renderer
	// emits whenever a schema is declared, so it has to parse here exactly as
	// it does for CREATE TABLE (issue #932).
	typeName, err := p.parseCreatedTypeName()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if p.target.grammar.Forms.AliasAndTableTypes {
		return p.parseDefinedType(typeName)
	}

	if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
		return nil, fmt.Errorf("expected AS after type name: %w", err)
	}

	p.skipWhitespace()

	// Dispatch on the forms after AS: ENUM (...), or a bare (...) composite,
	// which only a type owner reads.
	if p.current.Type == lexer.TokenIdentifier && strings.EqualFold(p.current.Value, "ENUM") {
		p.advance()
		p.skipWhitespace()
		p.declarePathObject(pathType, typeName)
		return p.parseEnumTypeBody(typeName)
	}
	if p.current.MatchOperatorValue("(") {
		return nil, p.refuseUserType("CREATE TYPE", typeName, "composite types")
	}
	return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ENUM or '(' after AS"))
}

// parseEnumTypeBody parses the `(value, ...)` body of CREATE TYPE ... AS ENUM.
func (p *Parser) parseEnumTypeBody(typeName string) (*ast.EnumNode, error) {
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return nil, fmt.Errorf("expected '(' for enum values: %w", err)
	}

	var values []string
	for {
		p.skipWhitespace()

		if p.current.Type == lexer.TokenOperator && p.current.Value == ")" {
			break
		}

		value, err := p.stringConstant("an enum label")
		if err != nil {
			return nil, err
		}
		values = append(values, value)

		p.skipWhitespace()

		if p.current.MatchOperatorValue(",") {
			p.advance()
			continue
		}

		if p.current.MatchOperatorValue(")") {
			break
		}

		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in enum values"))
	}

	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return nil, err
	}

	return ast.NewEnum(typeName, values...), nil
}

// refuseCreateDomain refuses a CREATE DOMAIN no owner claimed. A type
// owner reads the statement: the PostgreSQL owner for the PostgreSQL family
// and for a document of no target, and the Oracle owner for Oracle.
func (p *Parser) refuseCreateDomain() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "DOMAIN"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	name, err := p.parseQualifiedIdentifier("domain name")
	if err != nil {
		return nil, err
	}
	return nil, p.refuseUserType("CREATE DOMAIN", name, "domains")
}

// refuseUserType says why a statement creating a domain or a composite type
// was refused: its target hosts none, or the read did not select the type
// owner that reads it.
func (p *Parser) refuseUserType(statement, name, feature string) error {
	target := platform.NormalizeDialect(p.dialect)
	message := fmt.Sprintf("%s %s needs the type owner of its target, which this read did not select", statement, name)
	if p.target.known && !p.target.grammar.Statements.UserTypes {
		message = fmt.Sprintf("%s %s: %s has no %s, and refuses the statement", statement, name, target, feature)
	}
	return &ptaherr.CapabilityError{Dialect: target, Feature: feature, Err: ptaherr.ErrUnsupportedFeature, Message: message}
}
