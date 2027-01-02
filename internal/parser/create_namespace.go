package parser

import (
	"errors"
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
	node := &ast.CreateDatabaseNode{Name: name, IfNotExists: ifNotExists, Charset: attributes.charset, Collate: attributes.collate}
	if p.target.grammar.Statements.DatabaseEngine {
		if err := p.parseDatabaseEngine(node); err != nil {
			return nil, err
		}
	}
	return node, nil
}

// parseDatabaseEngine reads the clauses ClickHouse takes after the name of a
// database, `[ENGINE = engine [SETTINGS ...]] [COMMENT 'text']`, in the order
// SHOW CREATE DATABASE prints them. The engine is kept as written, with its
// arguments and settings. ON CLUSTER is refused by name: which servers run a
// statement is not part of a schema.
func (p *Parser) parseDatabaseEngine(node *ast.CreateDatabaseNode) error {
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("ON") {
		return ptaherr.At(p.current.Start, fmt.Errorf("%w: CREATE DATABASE %s ON CLUSTER: a schema file declares the database alone; "+
			"leave ON CLUSTER out of it", ptaherr.ErrUnsupportedFeature, node.Name))
	}
	if p.current.MatchIdentifierValue("ENGINE") {
		p.advance()
		p.skipWhitespace()
		p.skipOptionEquals()
		engine, start, err := p.captureExpression(p.endsDatabaseEngine, "database ENGINE")
		if err != nil {
			return err
		}
		if engine == "" {
			return ptaherr.At(start, errors.New("expected an engine after ENGINE in CREATE DATABASE"))
		}
		node.Engine = engine
	}
	if p.current.MatchIdentifierValue("COMMENT") {
		p.advance()
		p.skipWhitespace()
		text, err := p.stringConstant("database comment")
		if err != nil {
			return err
		}
		node.Comment = text
	}
	return nil
}

// endsDatabaseEngine reports whether the current token ends the engine of a
// CREATE DATABASE: its COMMENT clause, or the end of the statement.
func (p *Parser) endsDatabaseEngine() bool {
	return p.current.Type == lexer.TokenEOF || p.current.Type == lexer.TokenSemicolon || p.current.MatchIdentifierValue("COMMENT")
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
