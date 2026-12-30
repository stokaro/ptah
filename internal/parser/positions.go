package parser

import (
	"ptah.run/core/ast"
	"ptah.run/internal/sourcepos"
)

func (p *Parser) recordStatementStarts(nodes []ast.Node, start int) {
	if p.statementStarts == nil {
		p.statementStarts = make(map[ast.Node]int)
	}
	for _, node := range nodes {
		p.statementStarts[node] = start
	}
}

// StatementStart returns the byte offset, in the text given to [NewParser],
// where the statement that produced node begins, for a node this parse
// returned at the top level. A node another parse produced, such as a
// statement an owner declined and the shared grammar read by itself, has none.
//
// A refusal raised after the parse, about what a statement declares, has no
// position of its own; this is the one it can name.
func (p *Parser) StatementStart(node ast.Node) (int, bool) {
	start, found := p.statementStarts[node]
	return start, found
}

// ColumnStart returns the offset of a column declaration in a CREATE TABLE
// body. It does not report positions for ALTER TABLE column operations.
func (p *Parser) ColumnStart(column *ast.ColumnNode) (int, bool) {
	start, found := p.columnStarts[column]
	return start, found
}

// SourceOffset translates a parser offset back to the original input, which
// can differ when a script specifies client delimiters.
func (p *Parser) SourceOffset(offset int) int { return p.origins.Of(offset) }

func (p *Parser) recordColumnTypeStart(column *ast.ColumnNode, start int) {
	if p.columnTypeStarts == nil {
		p.columnTypeStarts = make(map[*ast.ColumnNode]int)
	}
	p.columnTypeStarts[column] = start
}

// ColumnTypeStart returns the byte offset, in the text given to [NewParser],
// where the type of a column definition this parse read begins. A refusal of
// the type a column declares names this position rather than the start of
// the statement, which may be lines above it.
func (p *Parser) ColumnTypeStart(column *ast.ColumnNode) (int, bool) {
	start, found := p.columnTypeStarts[column]
	return start, found
}

// Locate gives err, which carries a byte offset in the text given to
// [NewParser], the line and column of that offset, as [Parser.ParseContext]
// does for a refusal of its own.
func (p *Parser) Locate(err error) error {
	return sourcepos.Resolve(err, p.source, p.origins.Of)
}
