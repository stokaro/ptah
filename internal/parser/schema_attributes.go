package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/collatedkey"
	"ptah.run/internal/lexer"
)

// schemaAttributes are the default character set and collation a CREATE
// SCHEMA or CREATE DATABASE states, unquoted, each empty where it states none.
type schemaAttributes struct {
	charset string
	collate string
}

// parseSchemaAttributes reads the options after the name of a CREATE SCHEMA or
// CREATE DATABASE on a dialect whose descriptor gives a schema a default
// character set and collation, MySQL's and MariaDB's. On every other dialect
// the statement ends at its name.
//
// The grammar is the one both servers take, measured on MySQL 26.10 and
// MariaDB 12.3: each option is `[DEFAULT] {CHARACTER SET | CHARSET} [=] name`
// or `[DEFAULT] COLLATE [=] name`, in any order and with no comma between
// them, and a name is bare, backquoted or a string constant. `schema inspect
// --format sql` writes `CREATE SCHEMA IF NOT EXISTS app DEFAULT CHARACTER SET
// latin1 COLLATE latin1_swedish_ci` for a whole server, and without this read
// the reader refuses the file inspect writes.
//
// A second CHARACTER SET with another name is refused, as both servers refuse
// it with Error 1302. A second COLLATE with another name is refused too:
// MariaDB answers Error 1302, and MySQL keeps the last one and drops the
// first, which the model would repeat without saying so. The same name
// written twice, in any case, is one option, as both servers read it. Any
// other option is refused, MariaDB's COMMENT and MySQL's ENCRYPTION among
// them, because the model holds neither.
func (p *Parser) parseSchemaAttributes(statement string) (schemaAttributes, error) {
	var attributes schemaAttributes
	if !p.target.schemaAttributes {
		return attributes, nil
	}
	for {
		p.skipWhitespace()
		if p.isAtEnd() || p.current.Type == lexer.TokenSemicolon {
			return attributes, nil
		}
		start := p.current.Start
		option, err := p.schemaAttributeOption(statement)
		if err != nil {
			return attributes, err
		}
		p.skipWhitespace()
		if p.current.MatchOperatorValue("=") {
			p.advance()
			p.skipWhitespace()
		}
		name, ok := collatedkey.CollationName(p.current)
		if !ok {
			return attributes, ptaherr.At(p.current.Start, fmt.Errorf("expected a name after %s in %s, got %s",
				option, statement, abbreviatedToken(p.current.Value)))
		}
		p.advance()
		held := &attributes.collate
		if option == "CHARACTER SET" {
			held = &attributes.charset
		}
		if *held != "" && !strings.EqualFold(*held, name) {
			return attributes, ptaherr.At(start, fmt.Errorf("%s states %s twice, as %s and %s, and the schema has one",
				statement, option, *held, name))
		}
		*held = name
	}
}

// schemaAttributeOption reads the words of one option of a CREATE SCHEMA or
// CREATE DATABASE and answers "CHARACTER SET" or "COLLATE".
func (p *Parser) schemaAttributeOption(statement string) (string, error) {
	if p.current.MatchIdentifierValue("DEFAULT") {
		p.advance()
		p.skipWhitespace()
		if p.isAtEnd() || p.current.Type == lexer.TokenSemicolon {
			return "", ptaherr.At(p.current.Start, fmt.Errorf("expected CHARACTER SET or COLLATE after DEFAULT in %s", statement))
		}
	}
	switch {
	case p.current.MatchIdentifierValue("CHARACTER"):
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "SET"); err != nil {
			return "", fmt.Errorf("expected SET after CHARACTER in %s: %w", statement, err)
		}
		return "CHARACTER SET", nil
	case p.current.MatchIdentifierValue("CHARSET"):
		p.advance()
		return "CHARACTER SET", nil
	case p.current.MatchIdentifierValue("COLLATE"):
		p.advance()
		return "COLLATE", nil
	default:
		return "", ptaherr.At(p.current.Start, fmt.Errorf("unsupported %s option: %s", statement, abbreviatedToken(p.current.Value)))
	}
}
