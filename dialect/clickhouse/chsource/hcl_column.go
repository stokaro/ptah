package chsource

import (
	"fmt"
	"strings"

	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// The owner's attributes of the reader's column block.
const (
	hclCodec     = "codec"
	hclColumnTTL = "ttl"
)

// columnHCLBlock adds `codec` and `ttl` to the reader's column block. Each
// takes an sql() call or a string: `codec = sql("Delta(8), ZSTD(1)")` is the
// list inside CODEC(...), and `ttl = sql("ts + INTERVAL 1 DAY")` the
// expression after TTL. The writer writes both as sql() calls.
func columnHCLBlock() hclext.Block {
	return hclext.Block{Site: hclext.ColumnAttributes, Type: "column", Attributes: []hclext.Attribute{
		{Name: hclCodec, Kind: hclext.SQL}, {Name: hclColumnTTL, Kind: hclext.SQL},
	}}
}

// decodeHCLColumn reads a column's storage clauses into the owner's setting,
// bound to the clickhouse target. A column that writes neither attribute has
// no facets; the document's claim still says that it holds neither clause.
func decodeHCLColumn(claim hclext.Claim) (schemaext.Facets, error) {
	codec, codecWritten := claim.Attributes[hclCodec]
	ttl, ttlWritten := claim.Attributes[hclColumnTTL]
	if !codecWritten && !ttlWritten {
		return schemaext.Facets{}, nil
	}
	var storage chschema.ColumnStorage
	if codecWritten {
		list, err := columnClause(claim.Name, hclCodec, codec.Text, true)
		if err != nil {
			return schemaext.Facets{}, err
		}
		storage.Codec = list
	}
	if ttlWritten {
		expression, err := columnClause(claim.Name, hclColumnTTL, ttl.Text, false)
		if err != nil {
			return schemaext.Facets{}, err
		}
		storage.TTL = expression
	}
	return columnFacets(storage)
}

// columnClause reads the text of a column's codec list or TTL expression,
// trimmed. The renderer writes it into the column definition as it is, so
// text that would end the definition early, or swallow what follows it, is
// refused: an empty value, an unbalanced parenthesis, a comment, a semicolon,
// text the lexer cannot read, and, in a TTL, a top-level comma. A codec list
// separates its codecs with commas, and one written as `CODEC(...)` is
// refused, since the renderer adds the keyword itself.
func columnClause(column, attribute, text string, codec bool) (string, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return "", fmt.Errorf("%w: column %s: %s is empty; leave the attribute out for a column without one",
			schemaext.ErrInvalidValue, column, attribute)
	}
	scan := lexer.NewLexerWithOptions(text, dialectlexer.Options(platform.ClickHouse))
	depth, first := 0, true
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		switch {
		case token.Type == lexer.TokenWhitespace:
			continue
		case token.Type == lexer.TokenComment, token.Type == lexer.TokenSemicolon, token.Type == lexer.TokenUnknown:
			return "", fmt.Errorf("%w: column %s: %s %q holds %q, which would end the column definition",
				schemaext.ErrInvalidValue, column, attribute, text, token.Value)
		case codec && first && token.MatchIdentifierValue("CODEC"):
			return "", fmt.Errorf("%w: column %s: write the codec list without CODEC(...): %q",
				schemaext.ErrInvalidValue, column, text)
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case !codec && depth == 0 && token.MatchOperatorValue(","):
			depth = -1
		}
		first = false
		if depth < 0 {
			return "", fmt.Errorf("%w: column %s: %s %q ends the column definition at %q",
				schemaext.ErrInvalidValue, column, attribute, text, token.Value)
		}
	}
	if depth != 0 {
		return "", fmt.Errorf("%w: column %s: %s %q does not close its parentheses", schemaext.ErrInvalidValue, column, attribute, text)
	}
	return text, nil
}

// columnFacets is the declaration of storage, bound to the clickhouse target.
func columnFacets(storage chschema.ColumnStorage) (schemaext.Facets, error) {
	declared := &chschema.DesiredColumn{Codec: storage.Codec, TTL: storage.TTL}
	if err := chschema.ValidateDesiredColumn(declared); err != nil {
		return schemaext.Facets{}, err
	}
	facets, err := schemaext.NewFacets(declared)
	if err != nil {
		return schemaext.Facets{}, err
	}
	return facets.WithTargetScope(chschema.ColumnKind, platform.ClickHouse)
}

// encodeHCLColumns writes each column's clauses, declared or read, as its
// `codec` and `ttl` attributes, in that order. A clause the column does not
// have is left out, which the document's claim reads back as absent.
func encodeHCLColumns(columns []hclext.SlotFacets) ([]hclext.SlotAttributes, error) {
	written := make([]hclext.SlotAttributes, 0, len(columns))
	for _, column := range columns {
		storage, err := chschema.Column(column.Facets)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", column.Slot, err)
		}
		var attributes []hclext.EncodedAttribute
		for _, clause := range []struct{ name, text string }{{hclCodec, storage.Codec}, {hclColumnTTL, storage.TTL}} {
			if clause.text != "" {
				attributes = append(attributes, hclext.EncodedAttribute{Name: clause.name, Value: hclext.Value{Kind: hclext.SQL, Text: clause.text}})
			}
		}
		if len(attributes) > 0 {
			written = append(written, hclext.SlotAttributes{Slot: column.Slot, Attributes: attributes})
		}
	}
	return written, nil
}
