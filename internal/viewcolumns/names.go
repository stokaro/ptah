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

// Column is what one item of a view's select list says about the name of its
// column where the view names no columns.
type Column struct {
	// Text is the item as the query has it, with its alias.
	Text string
	// Name is the alias, or the last name of the column the item is, as
	// written. It is empty for an expression without an alias and where Steps
	// holds the names.
	Name string
	// Steps are the names of a path into a document, such as t.doc.a.b and
	// t.doc.a[0]. Which one names the column depends on what the first of them
	// is: Oracle takes the first step behind the document.
	Steps []string
}

// Columns reads the names the select list of body gives the columns of an
// Oracle view. A column in parentheses or behind a plus sign keeps its name. Of
// an item whose alias cannot be told from its expression the last word is the
// name, since the server creates a column for no other item.
//
// A list that holds a star is refused with [ErrUnreadableSelectList].
func Columns(body, dialect string) ([]Column, error) {
	list, err := readSelectList(strings.TrimSpace(body), dialect)
	if err != nil {
		return nil, err
	}
	columns := make([]Column, len(list.items))
	for position, item := range list.items {
		if len(item.tokens) == 0 || item.star() {
			return nil, fmt.Errorf("%w: item %d is a star or is empty", ErrUnreadableSelectList, position+1)
		}
		columns[position].Text = item.text(item.tokens)
		path := item.path()
		last := item.tokens[len(item.tokens)-1]
		end, err := item.expressionEnd()
		switch {
		case last.names() && len(path) == 0 && (err != nil || end < last.Start):
			columns[position].Name = last.Value
		case len(path) > relationParts || len(path) > 0 && !last.names() && last.Value != ")":
			columns[position].Steps = path
		case len(path) > 0:
			columns[position].Name = path[len(path)-1]
		}
	}
	return columns, nil
}

// relationParts is how many names a column has at most: its schema, its table
// and its own.
const relationParts = 3

// star reports an item that expands to the columns of a relation.
func (i selectItem) star() bool {
	last := len(i.tokens) - 1
	return i.tokens[last].Value == "*" && i.tokens[last].depth == 0 && (last == 0 || i.tokens[last-1].Value == ".")
}

// path is the names of the one column an item is, with the relation and the
// schema it is qualified by and the steps into a document behind it, and empty
// for any other item. Parentheses around the column and a plus sign in front of
// it change nothing.
func (i selectItem) path() []string {
	tokens := i.tokens
	for len(tokens) > 1 && (tokens[0].Value == "+" || tokens[0].Value == "(" && tokens[len(tokens)-1].Value == ")") {
		if tokens[0].Value == "(" {
			tokens = tokens[:len(tokens)-1]
		}
		tokens = tokens[1:]
	}
	var names []string
	for at := 0; at < len(tokens); at++ {
		if !tokens[at].names() {
			return nil
		}
		names = append(names, tokens[at].Value)
		for at+1 < len(tokens) && tokens[at+1].Value == "[" {
			for at < len(tokens)-1 && tokens[at].Value != "]" {
				at++
			}
		}
		if at++; at < len(tokens) && (tokens[at].Value != "." || at+1 == len(tokens)) {
			return nil
		}
	}
	return names
}
