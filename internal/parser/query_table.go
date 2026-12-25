package parser

import (
	"slices"
	"strings"

	"ptah.run/internal/lexer"
)

// This file reads the two ways a statement creates a table from a query:
// SELECT ... INTO, which the parser steps over and notes, and CREATE TABLE ...
// AS SELECT, whose query it keeps on the table. The linters and the migration
// readers accept both, and the schema read refuses them, since no reader knows
// the columns a query returns.

// SelectInto is a SELECT ... INTO that creates a table.
type SelectInto struct {
	// Table is the name after INTO, as written.
	Table string
	// Temporary reports TEMP or TEMPORARY before the name.
	Temporary bool
	// Start is where INTO stands in the text.
	Start int
}

// SelectedInto returns every SELECT ... INTO of the document that creates a
// table, in order. A temporary table named by its name alone, such as SQL
// Server's #d, is not marked Temporary: the caller knows the target's rule.
func (p *Parser) SelectedInto() []SelectInto {
	return p.selectedInto
}

// intoFinder follows the words of a statement the parser steps over, outside
// parentheses, to find the INTO of a SELECT. The INTO of an INSERT, a MERGE or
// an OUTPUT clause writes to a table that exists, and is told apart by the
// statement it stands in.
type intoFinder struct {
	depth     int
	selecting bool
	// before is the last token that is not whitespace or a comment.
	before lexer.Token
}

// observeInto reads the current token of a statement being stepped over, and
// notes the table of a SELECT ... INTO. Where the target writes SELECT ... INTO
// to variables and files alone, it creates no table.
func (p *Parser) observeInto(finder *intoFinder) {
	if p.target.grammar.Statements.SelectIntoVariables {
		return
	}
	token := p.current
	switch token.Type {
	case lexer.TokenWhitespace, lexer.TokenComment, lexer.TokenUnknown:
		return
	case lexer.TokenOperator:
		switch token.Value {
		case "(":
			finder.depth++
		case ")":
			finder.depth--
		}
	case lexer.TokenIdentifier:
		// A word after a dot or an @ is part of a name, such as the T-SQL
		// variable @into.
		if finder.depth == 0 && !finder.before.MatchOperatorValue(".") && !finder.before.MatchOperatorValue("@") {
			p.observeIntoWord(finder, token)
		}
	}
	finder.before = token
}

func (p *Parser) observeIntoWord(finder *intoFinder, token lexer.Token) {
	switch strings.ToUpper(token.Value) {
	case "SELECT":
		finder.selecting = true
	case "INSERT", "UPDATE", "DELETE", "MERGE":
		// Only a dialect with batches lets one of these, reserved there, start
		// the next statement with no semicolon after a SELECT. Elsewhere the
		// word names a column or its alias, as in `SELECT a update INTO d`.
		if p.target.batches {
			finder.selecting = false
		}
	case "INTO":
		if !finder.selecting {
			return
		}
		if target, creates := p.intoTarget(); creates {
			target.Start = token.Start
			p.selectedInto = append(p.selectedInto, target)
		}
	}
}

// intoTarget reads what follows the INTO at the cursor, and reports whether it
// names a table: a variable, OUTFILE and DUMPFILE do not.
func (p *Parser) intoTarget() (SelectInto, bool) {
	scan := *p.lexer
	token := nextSignificantToken(&scan)
	var target SelectInto
	for slices.ContainsFunc([]string{"GLOBAL", "LOCAL", "TEMP", "TEMPORARY", "UNLOGGED", "TABLE"}, token.MatchIdentifierValue) {
		target.Temporary = target.Temporary || token.MatchIdentifierValue("TEMP") || token.MatchIdentifierValue("TEMPORARY")
		token = nextSignificantToken(&scan)
	}
	if token.Type == lexer.TokenEOF || token.Type == lexer.TokenSemicolon || token.MatchOperatorValue("@") ||
		token.MatchIdentifierValue("OUTFILE") || token.MatchIdentifierValue("DUMPFILE") {
		return SelectInto{}, false
	}
	var name strings.Builder
	name.WriteString(token.Value)
	// A dot joins the next part on, and a part may be empty, as in tempdb..d.
	for next := nextSignificantToken(&scan); next.MatchOperatorValue("."); next = nextSignificantToken(&scan) {
		name.WriteString(next.Value)
		part := nextSignificantToken(&scan)
		for part.MatchOperatorValue(".") {
			name.WriteString(part.Value)
			part = nextSignificantToken(&scan)
		}
		name.WriteString(part.Value)
	}
	target.Table = name.String()
	return target, true
}

// atTableQuery reports whether the cursor opens the query a CREATE TABLE takes
// columns from: AS or SELECT, and the forms a target reads without AS, a
// parenthesized query among them. On a dialect with batches no
// statement takes a query without AS, so a SELECT there opens the next one,
// which needs no semicolon before it.
func (p *Parser) atTableQuery() bool {
	if p.current.MatchIdentifierValue("AS") {
		return true
	}
	if p.current.MatchIdentifierValue("SELECT") {
		return !p.target.batches
	}
	if !p.target.grammar.Statements.TableQueryWithoutAs {
		return false
	}
	if p.current.MatchOperatorValue("(") {
		return p.opensParenthesizedQuery()
	}
	return slices.ContainsFunc([]string{"IGNORE", "REPLACE", "TABLE", "VALUES"}, p.current.MatchIdentifierValue)
}

// opensParenthesizedQuery reports whether the parentheses the cursor opens hold
// a query.
func (p *Parser) opensParenthesizedQuery() bool {
	scan := *p.lexer
	token := nextSignificantToken(&scan)
	for token.MatchOperatorValue("(") {
		token = nextSignificantToken(&scan)
	}
	return slices.ContainsFunc(queryWords, token.MatchIdentifierValue)
}

// queryWords are the words a query opens with.
var queryWords = []string{"SELECT", "WITH", "TABLE", "VALUES"}

// atQuery reports whether the cursor opens a query.
func (p *Parser) atQuery() bool {
	if p.current.MatchOperatorValue("(") {
		return p.opensParenthesizedQuery()
	}
	return slices.ContainsFunc(queryWords, p.current.MatchIdentifierValue)
}
