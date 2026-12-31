package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sourcepos"
)

// parseCommentStatement parses COMMENT ON statements (PostgreSQL).
//
// The target between ON and IS is kept as it was written rather than read
// into parts here, because its shape depends on the kind of object: a
// qualified name, a name with an argument list (FUNCTION f(int)), a name ON
// a table (TRIGGER t ON orders, CONSTRAINT c ON DOMAIN d), a two-word kind
// (MATERIALIZED VIEW) or a form of its own (CAST (a AS b)). The reader that
// applies the statement decides which of them it models and refuses the rest
// by name, so every form has to parse. The target ends at the IS that is
// outside any parentheses and followed by a string literal or NULL.
//
// The literal is the opposite: it is read here, in whichever spelling the file
// used, and written into the node as one standard single-quoted string. The
// reader then meets one spelling of the text, whether the file continued it
// on the next line, escaped it, or wrote it between dollar quotes. NULL stays
// unquoted so the reader can distinguish clearing a comment from the text NULL.
// A table constraint uses a typed comment operation so rendering executes it.
func (p *Parser) parseCommentStatement() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "COMMENT"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	if err := p.expect(lexer.TokenIdentifier, "ON"); err != nil {
		return nil, fmt.Errorf("expected ON after COMMENT: %w", err)
	}

	p.skipWhitespace()

	start := p.current.Start
	depth := 0
	for {
		if p.isAtEnd() || p.current.Type == lexer.TokenSemicolon {
			return nil, ptaherr.At(start, fmt.Errorf("expected IS and the comment text after the object"))
		}
		switch {
		case p.current.MatchOperatorValue("("):
			depth++
		case p.current.MatchOperatorValue(")"):
			depth--
		}
		if depth == 0 && p.current.Type == lexer.TokenIdentifier && strings.EqualFold(p.current.Value, "IS") &&
			p.current.Start > start {
			isAt := p.current.Start
			p.advance()
			p.skipWhitespace()
			target, err := p.commentTargetOnPath(start, strings.TrimSpace(p.input[start:isAt]))
			if err != nil {
				return nil, err
			}
			if p.current.MatchIdentifierValue("NULL") {
				p.advance()
				node, err := constraintCommentNode(target, "", "NULL")
				return node, sourcepos.Shift(err, start)
			}
			text, err := p.stringConstant("the comment text")
			if err != nil {
				return nil, err
			}
			node, err := constraintCommentNode(target, text, quotedStringConstant(text))
			return node, sourcepos.Shift(err, start)
		}
		p.advance()
	}
}
