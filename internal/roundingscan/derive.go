package roundingscan

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/parser"
	"ptah.run/internal/tableref"
	"ptah.run/internal/typechange"
)

// HeldColumn answers, for a table as a statement names it and a column of it,
// the table's name as the scan reads it and the type the database holds, as
// its catalog spells it. found is false for a table or column the database
// does not hold, such as one an earlier statement of the same plan creates:
// it holds no value yet.
type HeldColumn func(table tableref.Ref, column string) (name, heldType string, found bool)

// FromStatements reads statements, written for dialect, with the dialect's
// parser and lists each column type change they make that would change a
// value the column holds ([typechange.Engine.Loses]), in statement order. The
// type held is what held answers for the column's first conversion, and the
// type an earlier statement of the list converts it to for a later one, so a
// column widened and then narrowed is read as it is narrowed. A change on a
// dialect that states no condition for its kind is left out, as [Changes]
// leaves it out.
//
// It is how a saved plan's statements are read as they will run, whatever
// records the plan file carries. Only an ALTER TABLE statement is parsed. One
// the parser cannot read is refused with an error when its words can make a
// column type change (TYPE, MODIFY, CHANGE, or ALTER COLUMN), since what it
// converts cannot be told; any other is skipped.
func FromStatements(dialect string, statements []string, held HeldColumn) ([]Change, error) {
	described, found := platform.Lookup(dialect)
	if !found || described.Rounding.Decimal == "" && described.Rounding.Temporal == "" {
		return nil, nil
	}
	engine := typechange.EngineOf(described.Comparison)
	type key struct{ table, column string }
	converted := make(map[key]string)
	var changes []Change
	for i, statement := range statements {
		words := statementWords(dialect, statement)
		if len(words) < 2 || words[0] != "alter" || words[1] != "table" {
			continue
		}
		conversions, err := parser.ReadColumnTypeChanges(statement, parser.WithDialect(dialect))
		if err != nil {
			if !changesATypeLexically(words) {
				continue
			}
			return nil, fmt.Errorf("statement %d of the plan alters a table in a form this build cannot read, so it "+
				"cannot tell whether a column type change rounds stored values: %w", i+1, err)
		}
		for _, conversion := range conversions {
			column, ok := statementName(dialect, lexer.Token{Type: lexer.TokenIdentifier, Value: conversion.Column})
			if !ok {
				continue
			}
			ref, ok := statementTable(dialect, conversion.Table)
			if !ok {
				continue
			}
			name, heldType, found := held(ref, column)
			if !found {
				continue
			}
			at := key{table: name, column: column}
			if earlier, ok := converted[at]; ok {
				heldType = earlier
			}
			converted[at] = conversion.Type
			loss, loses := engine.Loses(heldType, conversion.Type)
			change := Change{
				Table: name, Column: column, HeldType: strings.TrimSpace(heldType),
				DeclaredType: strings.TrimSpace(conversion.Type), Temporal: loss.Temporal,
			}
			if !loses || template(described.Rounding, change) == "" {
				continue
			}
			changes = append(changes, change)
		}
	}
	return changes, nil
}

// statementWords lists the words of statement, lowercased, as the dialect's
// lexer reads them: a comment, a literal and a quoted name are not words.
func statementWords(dialect, statement string) []string {
	var words []string
	lex := lexer.NewLexerWithOptions(statement, dialectlexer.Options(dialect))
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		if token.Type == lexer.TokenIdentifier && token.Value != "" && !strings.ContainsAny(token.Value[:1], "\"`[") {
			words = append(words, strings.ToLower(token.Value))
		}
	}
	return words
}

// changesATypeLexically reports whether words hold one of the words that
// introduce a column type change in some dialect: TYPE, MODIFY or CHANGE, or
// ALTER COLUMN, which on SQL Server always restates the type.
func changesATypeLexically(words []string) bool {
	for i, word := range words {
		switch word {
		case "type", "modify", "change":
			return true
		case "alter":
			if i > 0 && i+1 < len(words) && words[i+1] == "column" {
				return true
			}
		}
	}
	return false
}
