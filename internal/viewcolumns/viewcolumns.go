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

	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/tableref"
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
	return withAliases(body, dialect, names, selectItem.named)
}

// WithCatalogNames preserves the output names of a stored view when its query
// and its ordinal column names are reported separately. An item that already
// emits the catalog name is left as written. Other items receive an explicit
// alias in the dialect's spelling.
func WithCatalogNames(body, dialect string, names []string) (string, error) {
	if len(names) == 0 {
		return "", fmt.Errorf("%w: the catalog reports no output columns", ErrUnreadableSelectList)
	}
	return withAliases(body, dialect, names, func(item selectItem, end int, name string) string {
		if item.emits(dialect, end, name) {
			return item.body[item.start:item.end]
		}
		return item.named(end, sqlident.Ident(dialect, sqlident.CatalogName(dialect, name)))
	})
}

// ProjectsWildcard reports whether a query block expands a star into the
// current columns of its source. A subquery or CTE may depend on those
// columns even when the outer query selects only one of them.
func ProjectsWildcard(body, dialect string) bool {
	tokens, _, err := significantTokens(body, dialect)
	if err != nil {
		return false
	}
	for i, start := range tokens {
		if start.is("TABLE") && (i == 0 || tableQueryBoundary(tokens[i-1])) {
			return true
		}
		if !start.is("SELECT") {
			continue
		}
		end := len(body)
		if boundary := slices.IndexFunc(tokens[i+1:], func(token listToken) bool { return token.depth < start.depth }); boundary >= 0 {
			end = tokens[i+1+boundary].Start
		}
		list, err := readSelectList(body[start.Start:end], dialect)
		if err == nil && slices.ContainsFunc(list.items, selectItem.expands) {
			return true
		}
	}
	return false
}

func tableQueryBoundary(token listToken) bool {
	if token.MatchOperatorValue("(") || token.MatchOperatorValue(")") {
		return true
	}
	return token.word() && slices.Contains([]string{"UNION", "INTERSECT", "EXCEPT", "ALL", "DISTINCT"}, strings.ToUpper(token.Value))
}

func withAliases(body, dialect string, names []string, spell func(selectItem, int, string) string) (string, error) {
	parts, err := cutQuery(strings.TrimSpace(body), dialect)
	if err != nil {
		return "", err
	}
	body = parts.body
	list, err := readSelectList(body, dialect)
	if err != nil {
		return "", err
	}
	if len(list.items) != len(names) {
		return "", fmt.Errorf("%w: %d select items for %d declared columns",
			ErrUnreadableSelectList, len(list.items), len(names))
	}
	var rewritten strings.Builder
	rewritten.WriteString(parts.prefix)
	rewritten.WriteString(strings.TrimSpace(body[:list.start]))
	for i, item := range list.items {
		name := names[i]
		if strings.TrimSpace(name) == "" {
			return "", fmt.Errorf("%w: column %d has no name", ErrUnreadableSelectList, i+1)
		}
		end, err := item.expressionEnd()
		if err != nil {
			return "", fmt.Errorf("column %d: %w", i+1, err)
		}
		if i > 0 {
			rewritten.WriteString(",")
		}
		text := spell(item, end, name)
		if i == 0 && list.start > len("SELECT") && item.tokens[0].Start == list.start {
			// DISTINCT(a) stays as it is written, so the view a server keeps
			// by its text is not another one for a space.
			text = strings.TrimSpace(text)
		}
		rewritten.WriteString(text)
	}
	if suffix := strings.TrimSpace(body[list.end:]); suffix != "" {
		separate(&rewritten)
		rewritten.WriteString(suffix)
	}
	rewritten.WriteString(parts.suffix)
	return rewritten.String(), nil
}

// emits checks the name of an explicit alias or a simple column reference.
func (i selectItem) emits(dialect string, expressionEnd int, catalogName string) bool {
	last := i.tokens[len(i.tokens)-1]
	if !last.names() {
		return false
	}
	if expressionEnd == last.End {
		for index, token := range i.tokens {
			if index%2 == 0 && !token.names() || index%2 == 1 && token.Value != "." {
				return false
			}
		}
	}
	written := last.Value
	if name, ok := sqlident.ReadName(dialect, written); ok {
		return name == catalogName
	}
	if last.quoted() {
		ref, ok := tableref.Parse(written)
		return ok && !ref.Qualified && ref.Name == catalogName
	}
	return sqlident.StoredName(dialect, written) == catalogName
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
func (i selectItem) named(end int, name string) string {
	name = strings.TrimSpace(name)
	last := i.tokens[len(i.tokens)-1].End
	if !i.commented {
		return " " + i.body[i.tokens[0].Start:end] + " AS " + name
	}
	text := i.body[i.start:end] + " AS " + name + i.body[last:i.end]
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
	if i.expands() {
		return 0, fmt.Errorf("%w: an item is a star, which expands to a number of columns the declaration cannot count",
			ErrUnreadableSelectList)
	}
	at := slices.IndexFunc(i.tokens, func(token listToken) bool { return token.depth == 0 && token.is("AS") })
	if at >= 0 {
		alias := i.tokens[at+1:]
		if i.transactSQL && at > 0 && len(alias) == 1 && alias[0].literal() {
			return i.tokens[at-1].End, nil
		}
		if at == 0 || len(alias) == 0 || !isAliasIdentifier(i.text(alias)) {
			return 0, fmt.Errorf("%w: existing AS alias cannot be read", ErrUnreadableSelectList)
		}
		return i.tokens[at-1].End, nil
	}
	return i.bareAliasStart()
}

// expands reports whether the item is a star that stands for several columns:
// `*`, `t.*`, or one of them with a modifier such as ClickHouse's EXCEPT. A star
// that an operator follows is a single value, the whole row, as in `t.*::text`
// and `t.* IS NOT NULL`. The empty item of `SELECT FROM t`, which PostgreSQL
// reads as a query of no columns, is none.
func (i selectItem) expands() bool {
	if len(i.tokens) == 0 {
		return false
	}
	at := 0
	for at+2 < len(i.tokens) && i.tokens[at+1].Value == "." {
		at += 2
	}
	if star := i.tokens[at]; star.Type != lexer.TokenOperator || star.Value != "*" {
		return false
	}
	if at == 0 || at+1 == len(i.tokens) {
		return true
	}
	next := i.tokens[at+1]
	word := strings.ToUpper(next.Value)
	return next.Type != lexer.TokenOperator && (!next.word() || !infixWords[word] && !rowTests[word])
}

// bareAliasStart is the end of the item's expression where the item has no AS.
//
// A name after an expression can be its alias or a part of it, as in
// `a IS JSON OBJECT` and `INTERVAL 1 WEEK`, and leaving out a part changes the
// values the view returns. So the name goes only where the tokens before it
// are an expression that nothing can go on with. An item that is an expression
// to its end, and one that cannot end in an alias, stay whole. Any other item
// is refused.
func (i selectItem) bareAliasStart() (int, error) {
	last := len(i.tokens) - 1
	end := i.tokens[last].End
	reader := expressionReader{body: i.body, tokens: i.tokens}
	known := reader.expression()
	alias := i.tokens[last]
	if i.transactSQL && known && last > 0 && alias.literal() && i.tokens[last-1].End < alias.Start {
		// `f(a) 'n'` names the column n. Only a string the expression has no place
		// for is that alias: `a AT TIME ZONE 'UTC'` ends in none.
		if reader.at == last {
			return i.tokens[last-1].End, nil
		}
		if i.namesBeforeString() {
			return 0, fmt.Errorf("%w: cannot tell the expression from its alias in %q; write AS before the alias",
				ErrUnreadableSelectList, i.text(i.tokens))
		}
	}
	if known && reader.at == len(i.tokens) || last == 0 || !alias.names() || !i.tokens[last-1].endsOperand() || reader.unitless && alias.unit() {
		return end, nil
	}
	if !known || reader.at != last || alias.word() && belongsToExpression(alias.Value) {
		return 0, fmt.Errorf("%w: cannot tell the expression from its alias in %q; write AS before the alias, or put the expression in parentheses",
			ErrUnreadableSelectList, i.text(i.tokens))
	}
	return i.tokens[last-1].End, nil
}

// namesBeforeString reports an item that is a column name and a string, as in
// `a 'n'` and `t.a 'n'`. The expression reader takes it for a typed literal, such
// as DATE '2020-01-01', which only the words of [typedLiteralWords] begin.
func (i selectItem) namesBeforeString() bool {
	last := len(i.tokens) - 1
	name := i.tokens[last-1]
	return name.names() && (last == 1 || i.tokens[last-2].Value == ".") && !typedLiteralWords[strings.ToUpper(name.Value)]
}

// typedLiteralWords are the words a string behind them makes one literal with.
var typedLiteralWords = wordSet("DATE INTERVAL TIME TIMESTAMP")

// belongsToExpression reports a word that is no alias wherever it stands: an
// operator, and a word this reader has a rule for only in some places, so one
// that is left over is a rule it lacks.
func belongsToExpression(word string) bool {
	word = strings.ToUpper(word)
	return infixWords[word] || openingWords[word] || expressionWords[word]
}

// isAliasIdentifier accepts one unquoted or quoted SQL identifier after AS. The
// lexer keeps a # in a name only where the dialect does, as Oracle and SQL
// Server do.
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
		if r != '_' && r != '$' && r != '#' && !unicode.IsLetter(r) && !unicode.IsDigit(r) {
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
