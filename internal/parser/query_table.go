package parser

import (
	"slices"
	"strings"

	"ptah.run/core/platform"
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
// notes the table of a SELECT ... INTO. The MySQL family and Oracle write
// SELECT ... INTO to variables and files alone, and create no table with it.
func (p *Parser) observeInto(finder *intoFinder) {
	if p.target.family == platform.MySQL || p.target.family == platform.Oracle {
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
		if finder.depth == 0 && !finder.before.MatchOperatorValue(".") {
			p.observeIntoWord(finder, token)
		}
	}
	finder.before = token
}

func (p *Parser) observeIntoWord(finder *intoFinder, token lexer.Token) {
	switch strings.ToUpper(token.Value) {
	case "SELECT":
		finder.selecting = true
	case "INSERT", "UPDATE", "DELETE", "MERGE", "REPLACE", "UPSERT":
		// The same words name columns in a select list, and REPLACE and
		// UPDATE are functions.
		if next := p.peekSignificantToken(); !finder.inSelectList() && !next.MatchOperatorValue("(") {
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

// inSelectList reports whether the token before the current one asks for an
// item of a select list.
func (f *intoFinder) inSelectList() bool {
	return f.before.MatchIdentifierValue("SELECT") || f.before.MatchOperatorValue(",") ||
		slices.ContainsFunc([]string{"AS", "DISTINCT", "ALL"}, f.before.MatchIdentifierValue)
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
// columns from: AS or SELECT, and on the MySQL family the forms it reads
// without AS, a parenthesized query among them.
func (p *Parser) atTableQuery() bool {
	if p.current.MatchIdentifierValue("AS") || p.current.MatchIdentifierValue("SELECT") {
		return true
	}
	if p.target.family != platform.MySQL {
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
