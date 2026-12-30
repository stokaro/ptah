package parser

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

func (p *Parser) parseCreateSchema() (*ast.CreateSchemaNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "SCHEMA"); err != nil {
		return nil, err
	}
	name, ifNotExists, err := p.parseCreateNamespaceName("schema name")
	if err != nil {
		return nil, err
	}
	attributes, err := p.parseSchemaAttributes("CREATE SCHEMA")
	if err != nil {
		return nil, err
	}
	return &ast.CreateSchemaNode{Name: name, IfNotExists: ifNotExists, Charset: attributes.charset, Collate: attributes.collate}, nil
}

func (p *Parser) parseCreateDatabase() (*ast.CreateDatabaseNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "DATABASE"); err != nil {
		return nil, err
	}
	name, ifNotExists, err := p.parseCreateNamespaceName("database name")
	if err != nil {
		return nil, err
	}
	attributes, err := p.parseSchemaAttributes("CREATE DATABASE")
	if err != nil {
		return nil, err
	}
	return &ast.CreateDatabaseNode{Name: name, IfNotExists: ifNotExists, Charset: attributes.charset, Collate: attributes.collate}, nil
}

// refuseCreateExtension refuses CREATE EXTENSION. The statement reaches the
// shared grammar only when no owner claimed it, and an extension is its
// owner's object: the shared grammar has no node for one. On a named target
// whose descriptor has no extensions, every target outside the PostgreSQL
// family, the extension owner does not read the statement, and the target's
// own server refuses it as well, so a read that skipped it would be looser
// than both. Anywhere else the read selected no extension owner.
//
// The returned error satisfies errors.Is(err, [ptaherr.ErrUnsupportedFeature]).
func (p *Parser) refuseCreateExtension() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "EXTENSION"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if _, err := p.parseOptionalIfNotExists(); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected extension name: %w", err)
	}
	target := platform.NormalizeDialect(p.dialect)
	message := fmt.Sprintf("CREATE EXTENSION %s needs the PostgreSQL extension owner, which this read did not select", name)
	if p.target.known && !p.target.grammar.Statements.Extensions {
		message = fmt.Sprintf("CREATE EXTENSION %s: an extension is a PostgreSQL object, and %s refuses the statement", name, target)
	}
	return nil, &ptaherr.CapabilityError{Dialect: target, Feature: "PostgreSQL extensions", Err: ptaherr.ErrUnsupportedFeature, Message: message}
}

func (p *Parser) parseCreateNamespaceName(label string) (string, bool, error) {
	p.skipWhitespace()
	ifNotExists, err := p.parseOptionalIfNotExists()
	if err != nil {
		return "", false, err
	}
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return "", false, fmt.Errorf("expected %s: %w", label, err)
	}
	return name, ifNotExists, nil
}

// parseUse reads a USE statement. On a dialect whose USE selects a database,
// as the MySQL family's does, it selects the database the objects that follow
// are in, so a later unqualified name reads as qualified by it; see
// [Parser.inUsedDatabase]. Every other dialect's USE, and a dialect-neutral document's,
// changes nothing the schema holds.
//
// Measured on MySQL 8.4.11 with the pinned community binary v1.3.0, a schema
// file `CREATE DATABASE app; USE app; CREATE TABLE t (...)` compared with a
// whole server beside a dev server plans the table as app.t, and a second USE
// moves the tables after it into its database. Without this, t names no
// database, and the whole-server comparison refuses the file
// (stokaro/ptah#3926).
//
// ClickHouse's USE selects a database the same way: measured on ClickHouse
// 26.11, `USE other; CREATE VIEW t AS SELECT 1 AS x` creates other.t. A
// dialect whose USE switches to a database the schema does not hold, as SQL
// Server's does, is read by [Parser.parseSwitchingUse].
func (p *Parser) parseUse() error {
	if p.target.grammar.Statements.UseSwitchesDatabase {
		return p.parseSwitchingUse()
	}
	if !p.target.grammar.Statements.UseSelectsDatabase {
		p.skipSchemaNeutralStatement()
		return nil
	}
	p.advance()
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected database name after USE: %w", err)
	}
	p.selectSchema(name, false)
	p.skipSchemaNeutralStatement()
	return nil
}
