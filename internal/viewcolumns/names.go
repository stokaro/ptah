package viewcolumns

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"ptah.run/internal/lexer"
)

// FirstQuery returns where in body the query starts and ends that names the
// columns of a view: the first branch of a set operation, without the WITH
// clause before it and the parentheses around it. [WithAliases] and [Columns]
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

// startsWithUnique reports a select list that starts with UNIQUE, which Oracle
// reads as DISTINCT, and not with a column of that name: an expression follows.
func startsWithUnique(list []listToken) bool {
	if len(list) < 2 || !list[0].is("UNIQUE") {
		return false
	}
	next := list[1]
	return next.quoted() || next.Value == "(" || next.word() && !next.startsClause() && !next.is("AS")
}

// Column is what one item of a view's select list says about the name of its
// column where the view names no columns. At most one of Name and Unnamed is
// set. Neither is where the text alone does not prove it, and then only the
// server knows the name.
type Column struct {
	// Text is the item as the query has it, with its alias.
	Text string
	// Name is the name the column has for certain, as written: the alias, or
	// the last name of the column the item is.
	Name string
	// Unnamed reports an item that is a call or a calculation with nothing
	// behind it, or a bare constant, so the query gives its column no name.
	Unnamed bool
	// Words are the names in the item, keywords among them, as written. The
	// column has the name of one of them where the query gives it any.
	Words []string
}

// Columns reads the names the select list of body gives the columns of an
// Oracle view. A column in parentheses or behind a plus sign keeps its name.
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
		columns[position] = Column{Text: item.text(item.tokens), Name: item.columnName(), Unnamed: item.unnamed(), Words: item.words()}
	}
	return columns, nil
}

// words are the names of the item and its keywords, as written, and each end of
// the letters behind a number: 1e3n is the number 1e3 and the name n.
func (i selectItem) words() []string {
	var words []string
	for _, token := range i.tokens {
		if token.word() && !token.number() || token.quoted() && !token.literal() {
			words = append(words, token.Value)
		}
	}
	if i.endsInLettersOfANumber() {
		letters := i.tokens[len(i.tokens)-1].Value
		for at, r := range letters {
			if at > 0 && unicode.IsLetter(r) {
				words = append(words, letters[at:])
			}
		}
	}
	return words
}

// columnName is the name the item gives its column for certain, and empty where
// it gives none or the text leaves a doubt.
func (i selectItem) columnName() string {
	last := i.tokens[len(i.tokens)-1]
	if path := i.path(); len(path) > 0 {
		// A longer path goes on into a document, and which of its steps names
		// the column depends on what the first of them is.
		if len(path) > relationParts {
			return ""
		}
		return path[len(path)-1]
	}
	if end, err := i.expressionEnd(); err != nil || end >= last.End || !last.names() {
		return ""
	}
	return last.Value
}

// relationParts is how many names a column has at most: its schema, its table
// and its own.
const relationParts = 3

// unnamed reports an item whose text proves that it gives its column no name: a
// call, a calculation or a CASE with nothing behind it, or a bare constant.
func (i selectItem) unnamed() bool {
	reader := expressionReader{body: i.body, tokens: i.tokens}
	if !reader.expression() || reader.at != len(i.tokens) || len(i.path()) > 0 {
		return false
	}
	first, last := i.tokens[0], i.tokens[len(i.tokens)-1]
	switch {
	case i.endsInLettersOfANumber():
		return false
	case len(i.tokens) == 1:
		return first.literal() || first.number()
	case first.Value == "(" && last.Value == ")" && i.oneGroup():
		return i.inside().unnamed()
	case first.is("CASE"):
		return last.is("END")
	case i.calculates():
		return true
	}
	return last.Value == ")" && first.names()
}

// oneGroup reports that the first parenthesis of the item closes at its end.
func (i selectItem) oneGroup() bool {
	depth := i.tokens[0].depth
	return !slices.ContainsFunc(i.tokens[1:len(i.tokens)-1], func(token listToken) bool { return token.depth <= depth })
}

// inside is the item without its first and its last parenthesis.
func (i selectItem) inside() selectItem {
	i.tokens = slices.Clone(i.tokens[1 : len(i.tokens)-1])
	for at := range i.tokens {
		i.tokens[at].depth--
	}
	return i
}

// calculates reports an operator outside every parenthesis of the item, with
// the operand it needs behind it.
func (i selectItem) calculates() bool {
	depth := i.tokens[0].depth
	return slices.ContainsFunc(i.tokens[:len(i.tokens)-1], func(token listToken) bool {
		return token.depth == depth && token.Type == lexer.TokenOperator && strings.ContainsAny(token.Value, "+-*/|")
	})
}

// endsInLettersOfANumber reports an item with letters right behind a number at
// its end, which may be a part of the number, as in 1.5f, or a name, as in 1n.
func (i selectItem) endsInLettersOfANumber() bool {
	at := len(i.tokens) - 1
	last := i.tokens[at]
	return last.number() && strings.ContainsFunc(last.Value, unicode.IsLetter) ||
		at > 0 && last.word() && i.tokens[at-1].number() && i.tokens[at-1].End == last.Start
}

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
	for at, token := range tokens {
		if at%2 == 0 && !token.names() || at%2 == 1 && token.Value != "." {
			return nil
		}
		if at%2 == 0 {
			names = append(names, token.Value)
		}
	}
	if len(tokens)%2 == 0 {
		return nil
	}
	return names
}

// Renamed reports two queries of a view that are one but for the names they
// give its columns, and returns the names of each: the alias or the column of an
// item, and the text of an item that has neither. It is false where the queries
// differ in anything else, and where one of them cannot be read.
func Renamed(held, declared, dialect string) (from, to []string, renamed bool) {
	from, heldQuery, okHeld := namesApart(held, dialect)
	to, declaredQuery, okDeclared := namesApart(declared, dialect)
	if !okHeld || !okDeclared || heldQuery != declaredQuery || slices.Equal(from, to) {
		return nil, nil, false
	}
	return from, to, true
}

// namesApart returns the names body gives the columns of a view, and body with
// other names in their place and each run of white space as one space.
func namesApart(body, dialect string) (names []string, query string, ok bool) {
	start, end, err := FirstQuery(body, dialect)
	if err != nil {
		return nil, "", false
	}
	columns, err := Columns(body[start:end], dialect)
	if err != nil {
		return nil, "", false
	}
	numbered := make([]string, len(columns))
	for position, column := range columns {
		names = append(names, cmp.Or(column.Name, column.Text))
		numbered[position] = fmt.Sprintf("c%d", position+1)
	}
	aliased, err := WithAliases(body[start:end], dialect, numbered)
	if err != nil {
		return nil, "", false
	}
	return names, strings.Join(strings.Fields(body[:start]+aliased+body[end:]), " "), true
}
