package sqlserverbatch

import (
	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlbatch"
)

// EndsInModule reports that text, whose engine nobody named, ends inside a
// trigger or a routine written as only T-SQL writes one. The server reads the
// rest of the batch as its body, so a statement put after text becomes part of
// the module and never runs on its own.
//
// Other engines mark the end of a body, with a quote, a BEGIN ... END or a
// semicolon, and their spellings are not reported. A CREATE VIEW is not either:
// it reads alike on every engine, and SQL Server refuses a batch with a
// statement after it (Msg 156) rather than losing the statement.
//
// Oracle spells CREATE PROCEDURE p AS BEGIN as T-SQL does, so it is reported.
// CREATE OR REPLACE is not T-SQL.
func EndsInModule(text string) bool {
	described, _ := platform.Lookup(platform.SQLServer)
	options := dialectlexer.Options(platform.SQLServer)
	batches := sqlbatch.Batches(text, options, described.Scripts.BatchSeparator)
	if len(batches) == 0 || batches[len(batches)-1].End < len(text) {
		return false
	}
	batch := text[batches[len(batches)-1].Start:]
	tokens := rawTokens(batch)
	if joined, err := JoinWords(batch, tokens); err == nil {
		tokens = joined
	}
	p := &parser{text: batch, tokens: tokens}
	for index := range p.tokens {
		opens := index == 0 || p.tokens[index-1].Type == lexer.TokenSemicolon
		if opens && p.module(index) && p.unmarkedModule(index) {
			return true
		}
	}
	return false
}

// unmarkedModule reports that the CREATE or ALTER of a module at index is
// written as only T-SQL writes it.
func (p *parser) unmarkedModule(index int) bool {
	if p.is(index+1, "OR", "ALTER") {
		return true
	}
	kind := p.word(index + 1)
	after := p.afterName(index + 2)
	switch {
	case after == index+2:
		return false
	case kind == "PROC":
		return true
	case kind == "TRIGGER":
		return p.unmarkedTrigger(after)
	case kind == "PROCEDURE", kind == "FUNCTION" && p.op(after, "("):
		return p.unmarkedBody(after)
	default:
		return false
	}
}

// unmarkedTrigger reports the T-SQL order of a trigger's clauses at index, after
// its name: the table, then the event. Every other engine writes the event first,
// and an ALTER TRIGGER of PostgreSQL has none.
func (p *parser) unmarkedTrigger(index int) bool {
	if p.word(index) != "ON" {
		return false
	}
	next := p.afterName(index + 1)
	if p.is(index+1, "ALL", "SERVER") {
		next = index + 3
	}
	switch p.word(next) {
	case "WITH", "FOR", "AFTER", "INSTEAD":
		return true
	default:
		return false
	}
}

// startsBody reports that the body of a T-SQL routine can start at index, after
// its AS: a statement, a semicolon, which many write in front of WITH, or the end
// of the text. SQL Server creates a procedure with no body.
func (p *parser) startsBody(index int) bool {
	return index >= len(p.tokens) || p.tokens[index].Type == lexer.TokenSemicolon || p.startsStatement(index)
}

// unmarkedBody reports that the body of a T-SQL routine follows the AS of the
// routine whose parameters start at index. PostgreSQL writes a string there, and
// MySQL has no AS before its body.
func (p *parser) unmarkedBody(index int) bool {
	for ; index < len(p.tokens) && p.tokens[index].Type != lexer.TokenSemicolon; index++ {
		switch {
		case p.op(index, "("):
			closing := p.closingParenthesis(index)
			if closing < 0 {
				return false
			}
			index = closing
		case p.op(index, "@"):
			// The name of a parameter, which may spell a keyword.
			index++
		case p.is(index, "EXECUTE", "AS"), p.is(index, "EXEC", "AS"):
			index++
		case p.word(index) == "AS" && p.startsBody(index+1):
			return true
		case p.startsStatement(index):
			return false
		}
	}
	return false
}
