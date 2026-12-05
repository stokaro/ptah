package roundingscan

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlsafety"
	"ptah.run/internal/tableref"
	"ptah.run/internal/typechange"
)

// Held is a column of the database that a name a statement writes can mean.
type Held struct {
	// Table is the table's name as the scan reads it.
	Table string
	// Column is the column's name as the catalog spells it.
	Column string
	// Type is the type the database holds, as its catalog spells it.
	Type string
}

// HeldColumn answers the columns of the database that table and column, as a
// statement names them, can mean, and none where the database holds no such
// column. Engines fold a name written without quotes differently, and some
// compare names without regard to case, so an answer that keeps every column
// whose name differs only in letter case reads each column the statement can
// convert.
type HeldColumn func(table tableref.Ref, column string) []Held

// FromStatements reads statements, written for dialect, and lists each column
// type change they make that would change a value the column holds
// ([typechange.Engine.Loses]), in statement order. The type held is what held
// answers for the column's first conversion, and the type an earlier
// statement of the list converts it to for a later one, so a column widened
// and then narrowed is read as it is narrowed. A dialect that states no
// condition at all lists nothing. One that states conditions but none for a
// change's kind lists the change, as [Changes] does, and [Refuse] refuses it.
//
// It is how a saved plan's statements are read as they will run, whatever
// records the plan file carries. Each ALTER TABLE is read for the types it
// converts ([conversions]); a statement that holds several is divided into the
// statements the server runs from it first ([statementsOf]). An executable comment of the MySQL family is read as the
// SQL it holds, whatever version it names
// ([sqlsafety.SQLForAssessment]): the plan may run on a server that runs it.
// A type is read as the server stores it ([declaredType]), so a synonym or a
// quoted name converts the column it names. A conversion of a column in a
// table an earlier statement creates, or of a column an earlier statement
// adds, holds no value the plan did not write, and is left out; one created
// only IF NOT EXISTS is left out only where the database does not hold the
// column already.
//
// It returns an error, and no changes, for a statement whose statement
// boundaries the dialect's reader cannot find, for an ALTER TABLE that
// converts a type in a form this build cannot read, for a table name it cannot
// place, for a
// converted column the database does not hold and no earlier statement
// creates, and for a conversion from or to a type this build reads no values
// of, where either type holds digits ([typechange.Engine.Reads]): what such a
// statement converts, or which values it holds, cannot be told.
func FromStatements(dialect string, statements []string, held HeldColumn) ([]Change, error) {
	described, found := platform.Lookup(dialect)
	if !found || !states(described.Rounding) {
		return nil, nil
	}
	derivation := derivation{
		dialect: dialect, rules: described.Rounding, engine: typechange.EngineOf(described.Comparison), held: held,
		created: make(map[string]creation), converted: make(map[Held]string),
	}
	for i, statement := range statements {
		parts, err := statementsOf(dialect, sqlsafety.SQLForAssessment(statement, dialect))
		if err != nil {
			return nil, fmt.Errorf("statement %d of the plan cannot be read, so the column types it converts cannot be told: %w", i+1, err)
		}
		for _, part := range parts {
			if err := derivation.read(part); err != nil {
				return nil, fmt.Errorf("statement %d of the plan %w", i+1, err)
			}
		}
	}
	return derivation.changes, nil
}

// derivation is the state [FromStatements] keeps across the statements of a
// plan.
type derivation struct {
	dialect string
	rules   descriptor.Rounding
	engine  typechange.Engine
	held    HeldColumn
	// created holds the tables earlier statements create and the columns
	// they add, by [createdKey].
	created map[string]creation
	// converted holds the type the last statement read converted each column
	// to.
	converted map[Held]string
	changes   []Change
}

// creation is how a statement creates a table or adds a column.
type creation int

const (
	// notCreated is a statement that creates nothing.
	notCreated creation = iota
	// createdIfMissing is CREATE TABLE IF NOT EXISTS or ADD COLUMN IF NOT
	// EXISTS, which leave an object the database holds as it is.
	createdIfMissing
	// createdAlways is a creation that fails where the object exists, so a
	// later statement meets the object it made.
	createdAlways
)

// read reads one statement of the plan.
func (d *derivation) read(statement string) error {
	if table, how := createdTable(d.dialect, statement); how != notCreated {
		ref, placed := writtenTable(d.dialect, table)
		if placed {
			d.create(createdKey(ref, ""), how)
		}
		return nil
	}
	altered, ok := readAlteration(d.dialect, statement)
	if !ok {
		if isAlterTable(d.dialect, statement) {
			return fmt.Errorf("alters a table in a form this build cannot read, so it cannot tell whether a column " +
				"type change rounds stored values")
		}
		return nil
	}
	ref, placed := writtenTable(d.dialect, altered.table)
	if !placed {
		return fmt.Errorf("alters the table %s, a name this build cannot place in a schema, so it cannot tell "+
			"which values a column type change rounds", altered.table)
	}
	for _, operation := range altered.operations {
		if column, how := addedColumn(d.dialect, operation); how != notCreated {
			d.create(createdKey(ref, column), how)
		}
	}
	read, err := conversions(d.dialect, statement)
	if err != nil {
		return fmt.Errorf("alters a table in a form this build cannot read, so it cannot tell whether a column "+
			"type change rounds stored values: %w", err)
	}
	for _, conversion := range read {
		if err := d.convert(conversion); err != nil {
			return err
		}
	}
	return nil
}

// create records a creation under key, keeping the stronger of two: a table
// created always and then again IF NOT EXISTS is still one the plan made.
func (d *derivation) create(key string, how creation) {
	d.created[key] = max(d.created[key], how)
}

// convert lists the change conversion makes to each column it can mean that
// would change a value the column holds.
func (d *derivation) convert(conversion parser.ColumnTypeChange) error {
	column, named := statementName(d.dialect, lexer.Token{Type: lexer.TokenIdentifier, Value: conversion.Column})
	ref, placed := writtenTable(d.dialect, conversion.Table)
	if !named || !placed {
		return fmt.Errorf("converts column %s of table %s, names this build cannot read, so it cannot tell "+
			"which values the conversion rounds", conversion.Column, conversion.Table)
	}
	created := max(d.created[createdKey(ref, "")], d.created[createdKey(ref, column)])
	if created == createdAlways {
		return nil
	}
	matches := d.held(ref, column)
	switch {
	case len(matches) == 0 && created == createdIfMissing:
		return nil
	case len(matches) == 0:
		return fmt.Errorf("converts column %s of table %s, which the database does not hold under that name and "+
			"no earlier statement creates, so Ptah cannot read the values it would convert",
			conversion.Column, conversion.Table)
	}
	declared := declaredType(d.dialect, d.rules, conversion.Type)
	for _, match := range matches {
		heldType := strings.TrimSpace(match.Type)
		if earlier, ok := d.converted[match]; ok {
			heldType = earlier
		}
		d.converted[match] = declared
		var loss typechange.Loss
		loses := false
		if d.own(heldType) && d.own(declared) {
			loss, loses = d.engine.Loses(heldType, declared)
		}
		if !loses && d.unread(heldType, declared) {
			return fmt.Errorf("converts column %s of table %s from %s to %s, a type this build reads no values of, "+
				"so it cannot tell whether the conversion rounds stored values", conversion.Column, conversion.Table,
				heldType, declared)
		}
		if !loses {
			continue
		}
		d.changes = append(d.changes, Change{
			Table: match.Table, Column: match.Column, HeldType: heldType, DeclaredType: declared, Temporal: loss.Temporal,
		})
	}
	return nil
}

// unread reports a conversion between two types that are not one spelling,
// from or to a type this build reads no values of, where either type holds
// digits: [typechange.Engine.Loses] answers no loss for it because it cannot
// read it, not because the values keep their digits. A type that is not one of
// the dialect's own ([derivation.own]) is read as no values at all, so a domain
// named number or datetime is not read as the type another dialect gives that
// name. A conversion between two types that hold no digits, such as text under
// a JSON type, rounds nothing.
func (d *derivation) unread(held, declared string) bool {
	if typeKey(held) == typeKey(declared) {
		return false
	}
	heldOwn, declaredOwn := d.own(held), d.own(declared)
	digits := heldOwn && d.engine.HoldsDigits(held) || declaredOwn && d.engine.HoldsDigits(declared)
	read := heldOwn && declaredOwn && d.engine.Reads(held) && d.engine.Reads(declared)
	return digits && !read
}

// own reports whether typ begins with one of the dialect's own type names
// ([descriptor.Rounding.BuiltIns]), compared in lower case, or the dialect
// lists none. A name [declaredType] kept in its quotes is never one.
func (d *derivation) own(typ string) bool {
	if len(d.rules.BuiltIns) == 0 {
		return true
	}
	name := strings.ToLower(strings.TrimSpace(typ))
	if end := strings.IndexAny(name, " (["); end >= 0 {
		name = name[:end]
	}
	return slices.Contains(d.rules.BuiltIns, name)
}

// leadingName is the piece token begins a type spelling with: the name it
// reads as, unquoted where the dialect's catalog holds that name
// ([catalogName]), and otherwise token as written.
func leadingName(dialect string, rules descriptor.Rounding, token lexer.Token) typePiece {
	name, ok := statementName(dialect, token)
	if ok && !catalogName(rules, token, name) {
		name, ok = token.Value, false
	}
	return typePiece{text: cmp.Or(name, token.Value), word: ok}
}

// catalogName reports whether name, read from token, may stand for a type of
// the dialect's: token is not quoted, the rules list no catalog names, or name
// is one of them ([descriptor.Rounding.CatalogNames]). On PostgreSQL a quoted
// "float" names the user's type, since the catalog calls the built-in float8.
func catalogName(rules descriptor.Rounding, token lexer.Token, name string) bool {
	quoted := token.Value != "" && strings.ContainsRune("\"`[", rune(token.Value[0]))
	return !quoted || len(rules.CatalogNames) == 0 || slices.Contains(rules.CatalogNames, name)
}

// typeKey is a type spelling in lower case with its spaces taken out, so two
// spellings of one type that differ in nothing else compare equal.
func typeKey(typ string) string {
	return strings.Join(strings.Fields(strings.ToLower(typ)), "")
}

// declaredType is typ, a type a statement converts a column to, as the server
// stores it. A name the dialect quotes at its start is read back,
// `[decimal](8, 1)` as decimal(8, 1), and each name the rules list as a
// synonym of another ([descriptor.Rounding.Synonyms]) where a type's name
// stands is replaced by that other, DEC(8,1) as decimal(8,1). A type's name
// stands at the start, and after an opening parenthesis or a comma, except
// that inside parentheses a word followed by another word, which is not one
// synonym with it, names a ClickHouse tuple element, and the type follows it.
func declaredType(dialect string, rules descriptor.Rounding, typ string) string {
	var pieces []typePiece
	lex := lexer.NewLexerWithOptions(strings.TrimSpace(typ), dialectlexer.Options(dialect))
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		switch {
		case token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment:
			pieces = append(pieces, typePiece{text: " ", space: true})
		case len(pieces) == 0:
			pieces = append(pieces, leadingName(dialect, rules, token))
		default:
			_, quoted := statementName(dialect, token)
			word := keyword([]lexer.Token{token}, 0) != ""
			pieces = append(pieces, typePiece{text: token.Value, word: word, name: quoted && !word})
		}
	}
	var b strings.Builder
	nameStands, depth := true, 0
	for i := 0; i < len(pieces); i++ {
		piece := pieces[i]
		switch {
		case piece.space:
			b.WriteString(piece.text)
			continue
		case nameStands && piece.word:
			// Inside parentheses a run of words followed by another word
			// begins with a tuple element's name, not with a type.
			if synonym, last, ok := synonymAt(rules.Synonyms, pieces, i); ok && (depth == 0 || !nextIsWord(pieces, last)) {
				b.WriteString(synonym)
				i, nameStands = last, false
				continue
			}
			b.WriteString(piece.text)
			nameStands = depth > 0 && nextIsWord(pieces, i)
			continue
		case nameStands && piece.name && depth > 0:
			b.WriteString(piece.text)
			continue
		}
		b.WriteString(piece.text)
		switch piece.text {
		case "(":
			depth++
		case ")":
			depth--
		}
		nameStands = piece.text == "(" || piece.text == ","
	}
	return strings.TrimSpace(b.String())
}

// typePiece is one token of a type spelling: a space, an unquoted word, a
// quoted name, or anything else.
type typePiece struct {
	text              string
	space, word, name bool
}

// synonymAt reads the longest run of words from pieces[i] on that synonyms
// lists, and returns the type it names and the index of its last word.
func synonymAt(synonyms map[string]string, pieces []typePiece, i int) (string, int, bool) {
	var words []int
	for j := i; j < len(pieces) && len(words) < maxSynonymWords; j++ {
		if pieces[j].space {
			continue
		}
		if !pieces[j].word {
			break
		}
		words = append(words, j)
	}
	for k := len(words); k > 0; k-- {
		var key []string
		for _, j := range words[:k] {
			key = append(key, strings.ToLower(pieces[j].text))
		}
		if synonym, ok := synonyms[strings.Join(key, " ")]; ok {
			return synonym, words[k-1], true
		}
	}
	return "", i, false
}

// maxSynonymWords is the most words a synonym spans, as ClickHouse's NATIONAL
// CHARACTER LARGE OBJECT does.
const maxSynonymWords = 4

// nextIsWord reports whether the piece after pieces[i], past spaces, is a word
// or a quoted name.
func nextIsWord(pieces []typePiece, i int) bool {
	for j := i + 1; j < len(pieces); j++ {
		if !pieces[j].space {
			return pieces[j].word || pieces[j].name
		}
	}
	return false
}

// createdKey is the key under which [derivation] records a table, or a column
// of it, that an earlier statement creates: the names in lower case, so a
// spelling that differs only in case counts, and the schema only where the
// statement writes one.
func createdKey(ref tableref.Ref, column string) string {
	key := strings.ToLower(ref.Name)
	if ref.Qualified {
		key = strings.ToLower(ref.Schema) + "." + key
	}
	return key + "\x00" + strings.ToLower(column)
}

// writtenTable reads a table name as a statement writes it: name, schema.name,
// or the three-part database.schema.name or catalog.schema.name, whose first
// part names the database the connection reads.
func writtenTable(dialect, written string) (tableref.Ref, bool) {
	var parts []string
	for _, token := range words(dialect, written) {
		if name, ok := statementName(dialect, token); ok {
			parts = append(parts, name)
		}
	}
	switch len(parts) {
	case 1:
		return tableref.Ref{Name: parts[0]}, true
	case 2, 3:
		return tableref.Ref{Schema: parts[len(parts)-2], Name: parts[len(parts)-1], Qualified: true}, true
	default:
		return tableref.Ref{}, false
	}
}

// isAlterTable reports whether statement begins ALTER [ONLINE | IGNORE] TABLE.
func isAlterTable(dialect, statement string) bool {
	tokens := words(dialect, statement)
	i := 1
	if word := keyword(tokens, i); word == "online" || word == "ignore" {
		i++
	}
	return keyword(tokens, 0) == "alter" && keyword(tokens, i) == "table"
}
