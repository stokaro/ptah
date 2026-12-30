package indexkey

import (
	"fmt"
	"strconv"
	"strings"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

// Annotation reads the fields of a Go index directive. A plain column
// list keeps the compact model. Other keys need structured parts, including
// the plain columns alongside them.
func Annotation(list string) ([]string, []schemamodel.IndexPart, error) {
	tokens := significantTokens(list, "")
	var fields []string
	var parts []schemamodel.IndexPart
	structured := false
	start, depth := 0, 0
	for i := 0; i <= len(tokens); i++ {
		if i < len(tokens) {
			token := tokens[i]
			switch {
			case token.MatchOperatorValue("("):
				depth++
			case token.MatchOperatorValue(")"):
				depth--
			case token.Type == lexer.TokenSemicolon:
				return nil, nil, fmt.Errorf("index fields cannot contain a statement separator")
			}
			if depth < 0 {
				return nil, nil, fmt.Errorf("unexpected ')' in index fields")
			}
			if depth != 0 || !token.MatchOperatorValue(",") {
				continue
			}
		}
		if depth != 0 || i == start {
			return nil, nil, fmt.Errorf("empty or incomplete index field %d", len(parts)+1)
		}
		part, detail, err := annotationPart(list, tokens[start:i])
		if err != nil {
			return nil, nil, err
		}
		structured = structured || detail
		fields = append(fields, part.Name)
		if part.Expr != "" {
			fields[len(fields)-1] = part.Expr
		}
		parts = append(parts, part)
		start = i + 1
	}
	if !structured {
		parts = nil
	}
	return fields, parts, nil
}

func annotationPart(list string, tokens []lexer.Token) (schemamodel.IndexPart, bool, error) {
	desc, direction := trailingSortDirection(tokens)
	head := tokens[:len(tokens)-direction]
	part := schemamodel.IndexPart{Desc: desc}
	switch {
	case len(head) == 1 && isNameToken(head[0]):
		part.Name = sqlident.UnquoteDoubleQuoted(head[0].Value)
		return part, direction != 0, nil
	case isBalancedGroup(head):
		part.Expr = textOf(list, head[1:len(head)-1])
	case isCall(head):
		if len(head) == 4 && head[1].MatchOperatorValue("(") {
			if n, err := strconv.ParseUint(head[2].Value, 10, 32); err == nil {
				if n == 0 {
					return part, false, fmt.Errorf("index prefix must be positive")
				}
				part.Name = sqlident.UnquoteDoubleQuoted(head[0].Value)
				part.Prefix = head[2].Value
				return part, true, nil
			}
		}
		part.Expr = textOf(list, head)
	default:
		return part, false, fmt.Errorf("invalid index field %q: use a column, column(length), function call or parenthesized expression", textOf(list, tokens))
	}
	return part, true, nil
}

// FormatAnnotation quotes ambiguous column names. Parentheses distinguish
// an expression such as f(10) from a column with a prefix length.
func FormatAnnotation(index schemamodel.Index) string {
	if len(index.Parts) == 0 {
		terms := make([]string, len(index.Fields))
		for i, name := range index.Fields {
			terms[i] = annotationColumn(name)
		}
		return strings.Join(terms, ",")
	}
	terms := make([]string, 0, len(index.Parts))
	for _, part := range index.Parts {
		term := part.Name
		if part.Expr != "" {
			term = "(" + part.Expr + ")"
		} else {
			term = annotationColumn(term)
			if part.Prefix != "" {
				term += "(" + part.Prefix + ")"
			}
		}
		if part.Desc {
			term += " DESC"
		}
		terms = append(terms, term)
	}
	return strings.Join(terms, ",")
}

// Compact and structured indexes share the same column grammar. Bare
// punctuation can turn a literal name into a prefix, call or sort direction.
func annotationColumn(name string) string {
	for i, r := range name {
		if r == '_' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || i > 0 && r >= '0' && r <= '9' {
			continue
		}
		return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
	}
	return name
}
