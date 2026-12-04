package chsource

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/lexer"
)

// The names of the column option patterns.
const (
	sqlCodec     = "codec"
	sqlColumnTTL = "column-ttl"
)

// columnPatterns claim the storage clauses of a column definition: CODEC and
// its parenthesized list, and TTL and its expression, which runs to the next
// clause of the column.
func columnPatterns() []sqlext.Pattern {
	return []sqlext.Pattern{
		{Name: sqlCodec, Site: sqlext.ColumnOption, Words: []string{"CODEC"}, Targeted: true},
		{Name: sqlColumnTTL, Site: sqlext.ColumnOption, Words: []string{"TTL"}, Targeted: true},
	}
}

// isColumnClaim reports whether a claim is a column option the owner reads.
func isColumnClaim(claim sqlext.Claim) bool {
	return claim.Pattern == sqlCodec || claim.Pattern == sqlColumnTTL
}

// columnClaims combines the column options of one column definition, which
// the claims share by their definition number, into one declaration. The
// column's last claim carries it; the others carry nothing.
type columnClaims struct {
	storage map[int]chschema.ColumnStorage
	last    map[int]int
}

func (c *columnClaims) read(target string, position int, claim sqlext.Claim) error {
	if c.storage == nil {
		c.storage, c.last = make(map[int]chschema.ColumnStorage), make(map[int]int)
	}
	storage := c.storage[claim.Definition]
	tokens := newSQLTokens(target, claim)
	start := tokens.position(tokens.current())
	tokens.next() // CODEC or TTL
	switch claim.Pattern {
	case sqlCodec:
		if storage.Codec != "" {
			return ptaherr.At(start, fmt.Errorf("column %s: CODEC is written twice", claim.Subject))
		}
		codec, err := tokens.codecList(claim.Subject)
		if err != nil {
			return err
		}
		storage.Codec = codec
	default:
		if storage.TTL != "" {
			return ptaherr.At(start, fmt.Errorf("column %s: TTL is written twice", claim.Subject))
		}
		expression := strings.TrimSpace(tokens.rest())
		if expression == "" {
			return ptaherr.At(start, fmt.Errorf("column %s: expected an expression after TTL", claim.Subject))
		}
		storage.TTL = expression
	}
	c.storage[claim.Definition] = storage
	c.last[claim.Definition] = position
	return nil
}

// values places each column's declaration on its last claim.
func (c *columnClaims) values(values []sqlext.Value) error {
	for definition, position := range c.last {
		storage := c.storage[definition]
		declared := &chschema.DesiredColumn{Codec: storage.Codec, TTL: storage.TTL}
		if err := chschema.ValidateDesiredColumn(declared); err != nil {
			return err
		}
		facets, err := schemaext.NewFacets(declared)
		if err != nil {
			return err
		}
		if facets, err = facets.WithTargetScope(chschema.ColumnKind, platform.ClickHouse); err != nil {
			return err
		}
		values[position] = sqlext.Value{Facets: facets}
	}
	return nil
}

// codecList reads the parenthesized list after CODEC, which has to be the
// rest of the claim, and returns what the parentheses hold, trimmed.
func (t *sqlTokens) codecList(column string) (string, error) {
	t.skipWhitespace()
	open := t.current()
	if !open.MatchOperatorValue("(") {
		return "", ptaherr.At(t.position(open), fmt.Errorf("column %s: expected ( after CODEC", column))
	}
	depth := 0
	for {
		token := t.current()
		switch {
		case token.Type == lexer.TokenEOF:
			return "", ptaherr.At(t.position(open), fmt.Errorf("column %s: the list after CODEC does not close", column))
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		}
		t.pos++
		if depth > 0 {
			continue
		}
		list := strings.TrimSpace(t.text[open.End:token.Start])
		if list == "" {
			return "", ptaherr.At(t.position(open), fmt.Errorf("column %s: CODEC names no codec", column))
		}
		t.skipWhitespace()
		if rest := t.current(); rest.Type != lexer.TokenEOF {
			return "", ptaherr.At(t.position(rest), fmt.Errorf("column %s: unexpected %q after CODEC(%s)", column, rest.Value, list))
		}
		return list, nil
	}
}
