package viewcolumns

import (
	"fmt"
	"strings"
)

// FirstQuery returns where in body the query starts and ends that names the
// columns of a view: the first branch of a set operation, without the WITH
// clause before it and the parentheses around it. [WithAliases] and [OwnNames]
// read that part of the body.
func FirstQuery(body, dialect string) (start, end int, err error) {
	tokens, _, err := significantTokens(body, dialect)
	if err != nil {
		return 0, 0, err
	}
	end = len(body)
	for len(tokens) > 0 {
		switch {
		case tokens[0].is("SELECT"):
			return tokens[0].Start, end, nil
		case tokens[0].Value == "(":
			closing := 1
			for tokens[closing].depth > tokens[0].depth {
				closing++
			}
			end = tokens[closing].Start
			tokens = tokens[1:closing]
		case tokens[0].is("WITH"):
			depth := tokens[0].depth
			at := 1
			for at < len(tokens) && (tokens[at].depth > depth || !tokens[at].is("SELECT")) {
				at++
			}
			tokens = tokens[at:]
		default:
			tokens = nil
		}
	}
	return 0, 0, fmt.Errorf("%w: no SELECT keyword", ErrUnreadableSelectList)
}

// OwnNames returns the name each item of body's select list has when the view
// names no columns: its alias, or the last name of the column it is, as
// written. An expression without an alias has none, and its name is empty. Of
// an item whose alias cannot be told from its expression the last word is
// taken, since a server creates a column for no other item.
//
// A list that holds a star is refused with [ErrUnreadableSelectList].
func OwnNames(body, dialect string) ([]string, error) {
	list, err := readSelectList(strings.TrimSpace(body), dialect)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(list.items))
	for position, item := range list.items {
		if len(item.tokens) == 0 || item.star() {
			return nil, fmt.Errorf("%w: item %d is a star or is empty", ErrUnreadableSelectList, position+1)
		}
		last := item.tokens[len(item.tokens)-1]
		end, err := item.expressionEnd()
		if last.names() && (err != nil || end < last.Start || item.isColumn()) {
			names[position] = last.Value
		}
	}
	return names, nil
}

// star reports an item that expands to the columns of a relation.
func (i selectItem) star() bool {
	last := len(i.tokens) - 1
	return i.tokens[last].Value == "*" && i.tokens[last].depth == 0 && (last == 0 || i.tokens[last-1].Value == ".")
}

// isColumn reports an item that is one column, with or without the relation
// and the schema it is qualified by.
func (i selectItem) isColumn() bool {
	for position, token := range i.tokens {
		if position%2 == 0 && !token.names() || position%2 == 1 && token.Value != "." {
			return false
		}
	}
	return len(i.tokens)%2 == 1
}
