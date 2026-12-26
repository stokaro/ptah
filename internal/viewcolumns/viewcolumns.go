// Package viewcolumns rewrites a view's SELECT list so its output columns carry
// the names the declaration gives them.
//
// PostgreSQL accepts both spellings and stores one: `CREATE VIEW v (a, b) AS
// SELECT x, y` is kept as `SELECT x AS a, y AS b`, which is what
// pg_get_viewdef reports and what a reader hands the comparison. A declaration
// that rendered the alias list would therefore never match its own catalog row,
// and the view would be planned for replacement on every run
// (stokaro/ptah#3172).
//
// Rewriting the declaration into the spelling the catalog keeps costs nothing a
// caller can observe -- the two statements create the same view -- and leaves
// the body comparison exactly as it was.
package viewcolumns

import (
	"fmt"
	"slices"
	"strings"
	"unicode"
)

// ErrUnreadableSelectList marks a body whose SELECT list this package declines
// to rewrite.
//
// A view is refused rather than rewritten wrongly: a mis-split select list
// produces a view with the author's columns under the wrong names, which no
// diagnostic downstream could report.
var ErrUnreadableSelectList = fmt.Errorf("view body select list cannot be read")

// WithAliases returns body with each item of its select list aliased to the
// matching name. The names of a set operation are the ones of its first
// branch, so in `SELECT 1 UNION ALL SELECT 2` the first item takes the name.
//
// The body is read as SQL of dialect, or by dialect-neutral rules where it is
// empty, so a comment and a string hide what they hold. An item's own alias,
// written with AS or without it, is replaced by the name from the view's
// column list. A comment of the list stays where it is.
//
// An item whose end or alias cannot be told for sure, an empty name, or a
// count that does not match the select list is refused with
// [ErrUnreadableSelectList].
func WithAliases(body, dialect string, names []string) (string, error) {
	if len(names) == 0 {
		return body, nil
	}
	body = strings.TrimSpace(body)
	list, err := readSelectList(body, dialect)
	if err != nil {
		return "", err
	}
	if len(list.items) != len(names) {
		return "", fmt.Errorf("%w: %d select items for %d declared columns",
			ErrUnreadableSelectList, len(list.items), len(names))
	}
	var rewritten strings.Builder
	rewritten.WriteString(strings.TrimSpace(body[:list.start]))
	for i, item := range list.items {
		name := strings.TrimSpace(names[i])
		if name == "" {
			return "", fmt.Errorf("%w: column %d has no name", ErrUnreadableSelectList, i+1)
		}
		end, err := item.expressionEnd()
		if err != nil {
			return "", fmt.Errorf("column %d: %w", i+1, err)
		}
		if i > 0 {
			rewritten.WriteString(",")
		}
		rewritten.WriteString(item.named(body, end, name))
	}
	if suffix := strings.TrimSpace(body[list.end:]); suffix != "" {
		separate(&rewritten)
		rewritten.WriteString(suffix)
	}
	return rewritten.String(), nil
}

// separate writes a space unless what is written already ends in white space.
func separate(text *strings.Builder) {
	written := text.String()
	if written != "" && !unicode.IsSpace(rune(written[len(written)-1])) {
		text.WriteString(" ")
	}
}

// named is the item with its expression, which ends at end, aliased to name,
// and white space before it. An item with a comment keeps its text around the
// expression: the line break that ends a line comment has to stay, or the
// comment hides what follows it.
func (i selectItem) named(body string, end int, name string) string {
	last := i.tokens[len(i.tokens)-1].End
	if !i.commented {
		return " " + body[i.tokens[0].Start:end] + " AS " + name
	}
	text := body[i.start:end] + " AS " + name + body[last:i.end]
	if !unicode.IsSpace(rune(text[0])) {
		text = " " + text
	}
	return text
}

// expressionEnd is the offset at which the item's expression ends and its own
// alias, if it has one, begins.
func (i selectItem) expressionEnd() (int, error) {
	if len(i.tokens) == 0 {
		return 0, fmt.Errorf("%w: a select item is empty", ErrUnreadableSelectList)
	}
	for at, token := range i.tokens {
		if token.Value == "*" && token.depth == 0 && (at == 0 || i.tokens[at-1].Value == ".") {
			return 0, fmt.Errorf("%w: an item is a star, which expands to a number of columns the declaration cannot count",
				ErrUnreadableSelectList)
		}
	}
	at := slices.IndexFunc(i.tokens, func(token listToken) bool { return token.depth == 0 && token.is("AS") })
	if at >= 0 {
		alias := i.tokens[at+1:]
		if at == 0 || len(alias) == 0 || !isAliasIdentifier(i.text(alias)) {
			return 0, fmt.Errorf("%w: existing AS alias cannot be read", ErrUnreadableSelectList)
		}
		return i.tokens[at-1].End, nil
	}
	return i.bareAliasStart()
}

// bareAliasStart is the end of the item's expression where the item has no AS:
// the token before the last one where the last one is an alias of its own, and
// the item's end otherwise.
//
// Two operands in a row are an expression and its alias, unless the second is
// a word that goes on with the expression, as in `double precision`,
// `INTERVAL '1' DAY` and `x IS NULL`. Where neither reading is certain the
// item is refused.
func (i selectItem) bareAliasStart() (int, error) {
	last := len(i.tokens) - 1
	end := i.tokens[last].End
	if last == 0 || !i.tokens[last].names() || i.tokens[last].continues() || !i.endsOperand(last-1) {
		return end, nil
	}
	if i.timeZone(last) {
		return end, nil
	}
	before := last - 1
	if literalWords[strings.ToUpper(i.tokens[last].Value)] {
		return 0, fmt.Errorf("%w: %s after an expression is no operator and no alias", ErrUnreadableSelectList, i.tokens[last].Value)
	}
	// Three operands in a row are not an expression and an alias, unless the
	// first two are one type name, as in `x::double precision label`.
	if before > 0 && i.tokens[before].word() && !i.tokens[before].continues() && !i.timeZone(before) &&
		!i.tokens[before].is("END") && i.endsOperand(before-1) {
		return 0, fmt.Errorf("%w: cannot tell the expression from its alias in %q", ErrUnreadableSelectList, i.text(i.tokens))
	}
	return i.tokens[before].End, nil
}

// endsOperand reports whether an expression can end at the item's token at.
func (i selectItem) endsOperand(at int) bool {
	token := i.tokens[at]
	switch {
	case token.Value == ")":
		return !i.closesOperatorCall(at)
	case token.Value == "]" || token.quoted():
		return true
	case !token.word():
		return false
	}
	return !operandFollows[strings.ToUpper(token.Value)] && !i.timeZoneOperator(at)
}

// closesOperatorCall reports whether the parenthesis at ends
// `OPERATOR(schema.+)`, after which an operand follows.
func (i selectItem) closesOperatorCall(at int) bool {
	for open := at - 1; open > 0; open-- {
		if i.tokens[open].Value == "(" && i.tokens[open].depth == 0 {
			return i.tokens[open-1].is("OPERATOR")
		}
	}
	return false
}

// timeZone reports whether the token at ends the type `timestamp with time
// zone`.
func (i selectItem) timeZone(at int) bool {
	return at >= 2 && i.tokens[at].is("ZONE") && i.tokens[at-1].is("TIME") && (i.tokens[at-2].is("WITH") || i.tokens[at-2].is("WITHOUT"))
}

// timeZoneOperator reports whether the token at ends the operator `AT TIME
// ZONE`.
func (i selectItem) timeZoneOperator(at int) bool {
	return at >= 2 && i.tokens[at].is("ZONE") && i.tokens[at-1].is("TIME") && i.tokens[at-2].is("AT")
}

// isAliasIdentifier accepts one unquoted or quoted SQL identifier after AS.
// A suffix this reader cannot identify is refused instead of being discarded.
func isAliasIdentifier(alias string) bool {
	if alias == "" {
		return false
	}
	switch alias[0] {
	case '"', '`':
		return isQuotedAlias(alias, alias[0], alias[0])
	case '[':
		return isQuotedAlias(alias, '[', ']')
	}
	for i, r := range alias {
		if i == 0 {
			if r != '_' && !unicode.IsLetter(r) {
				return false
			}
			continue
		}
		if r != '_' && r != '$' && !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			return false
		}
	}
	return true
}

func isQuotedAlias(alias string, open, closing byte) bool {
	if len(alias) < 3 || alias[0] != open || alias[len(alias)-1] != closing {
		return false
	}
	for i := 1; i < len(alias)-1; i++ {
		if alias[i] != closing {
			continue
		}
		if i+1 >= len(alias)-1 || alias[i+1] != closing {
			return false
		}
		i++
	}
	return true
}
