package roundingscan

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/lexer"
	"ptah.run/internal/parser"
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
// change's kind, as ClickHouse states none for an array, lists the change, as
// [Changes] does; [Partition] parts it from the changes a scan reads.
//
// It is how a saved plan's statements are read as they will run, whatever
// records the plan file carries. Each ALTER TABLE is read for the types it
// converts ([conversions]); a statement that holds several is divided at its
// semicolons first. A conversion of a column in a table an earlier statement
// creates, or of a column an earlier statement adds, holds no value the plan
// did not write, and is left out. It returns an error, and no changes, for an
// ALTER TABLE that converts a type in a form this build cannot read, for a
// table name it cannot place, and for a converted column the database does
// not hold and no earlier statement creates: what such a statement converts,
// or which values it holds, cannot be told.
func FromStatements(dialect string, statements []string, held HeldColumn) ([]Change, error) {
	described, found := platform.Lookup(dialect)
	if !found || !states(described.Rounding) {
		return nil, nil
	}
	derivation := derivation{
		dialect: dialect, rules: described.Rounding, engine: typechange.EngineOf(described.Comparison), held: held,
		created: make(map[string]bool), converted: make(map[Held]string),
	}
	for i, statement := range statements {
		for _, part := range splitStatements(dialect, statement) {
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
	created map[string]bool
	// converted holds the type the last statement read converted each column
	// to.
	converted map[Held]string
	changes   []Change
}

// read reads one statement of the plan.
func (d *derivation) read(statement string) error {
	if table, ok := createdTable(d.dialect, statement); ok {
		ref, placed := writtenTable(d.dialect, table)
		if placed {
			d.created[createdKey(ref, "")] = true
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
		if column, added := addedColumn(d.dialect, operation); added {
			d.created[createdKey(ref, column)] = true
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

// convert lists the change conversion makes to each column it can mean that
// would change a value the column holds.
func (d *derivation) convert(conversion parser.ColumnTypeChange) error {
	column, named := statementName(d.dialect, lexer.Token{Type: lexer.TokenIdentifier, Value: conversion.Column})
	ref, placed := writtenTable(d.dialect, conversion.Table)
	if !named || !placed {
		return fmt.Errorf("converts column %s of table %s, names this build cannot read, so it cannot tell "+
			"which values the conversion rounds", conversion.Column, conversion.Table)
	}
	if d.created[createdKey(ref, "")] || d.created[createdKey(ref, column)] {
		return nil
	}
	matches := d.held(ref, column)
	if len(matches) == 0 {
		return fmt.Errorf("converts column %s of table %s, which the database does not hold under that name and "+
			"no earlier statement creates, so Ptah cannot read the values it would convert",
			conversion.Column, conversion.Table)
	}
	for _, match := range matches {
		heldType := match.Type
		if earlier, ok := d.converted[match]; ok {
			heldType = earlier
		}
		d.converted[match] = conversion.Type
		loss, loses := d.engine.Loses(heldType, conversion.Type)
		if !loses {
			continue
		}
		d.changes = append(d.changes, Change{
			Table: match.Table, Column: match.Column, HeldType: strings.TrimSpace(heldType),
			DeclaredType: strings.TrimSpace(conversion.Type), Temporal: loss.Temporal,
		})
	}
	return nil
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
