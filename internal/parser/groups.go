package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// A parenthesized group cannot run past its statement, so a group that reaches
// a semicolon, a batch separator or the end of the document misses its closing
// parenthesis. A reader that went on would take the statements behind it into
// the group, and they would leave the schema without a word
// (stokaro/ptah#7651).

// endsGroups reports a token no group runs past.
func (p *Parser) endsGroups() bool {
	return p.current.Type == lexer.TokenSemicolon || p.current.Type == lexer.TokenEOF || p.atBatchEnd()
}

// unterminatedGroup refuses the group that opens at open and that its statement
// ends without closing.
func unterminatedGroup(open int, label string) error {
	return ptaherr.At(open, fmt.Errorf("unterminated %s", label))
}

// readGroup reads the group whose opening parenthesis stands at open, from the
// token after it through the parenthesis that closes it, and returns the tokens
// in between.
func (p *Parser) readGroup(open int, label string) ([]lexer.Token, error) {
	var tokens []lexer.Token
	for depth := 1; ; p.advance() {
		if err := p.checkTimeout(); err != nil {
			return nil, err
		}
		switch {
		case p.endsGroups():
			return nil, unterminatedGroup(open, label)
		case p.current.MatchOperatorValue("("):
			depth++
		case p.current.MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				p.advance()
				return tokens, nil
			}
		}
		tokens = append(tokens, p.current)
	}
}

// tokenValues joins the values of tokens, as the document wrote them.
func tokenValues(tokens []lexer.Token) string {
	var text strings.Builder
	for _, token := range tokens {
		text.WriteString(token.Value)
	}
	return text.String()
}

// openGroups follows the parentheses a scan passes, for a scan that ends at
// something else than the parenthesis that closes them.
type openGroups struct {
	depth int
	// open is where the outermost group still open stands.
	open int
}

func (g *openGroups) see(token lexer.Token) {
	switch {
	case token.MatchOperatorValue("("):
		if g.depth == 0 {
			g.open = token.Start
		}
		g.depth++
	case token.MatchOperatorValue(")") && g.depth > 0:
		g.depth--
	}
}

// unclosed refuses the outermost group still open, and answers nil when every
// group was closed.
func (g *openGroups) unclosed(label string) error {
	if g.depth == 0 {
		return nil
	}
	return unterminatedGroup(g.open, label)
}
